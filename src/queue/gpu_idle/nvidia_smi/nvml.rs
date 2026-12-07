//! Native Linux NVML probing via `libc::dlopen("libnvidia-ml.so.1")`
//!
//! Dynamically loads the NVIDIA Management Library once per process so GPU
//! utilization, power, memory, and compute-process queries run in-process
//! without spawning `nvidia-smi`. If the library, driver, or any required
//! symbol is absent, callers fall back to `nvidia-smi`

use std::collections::{HashMap, HashSet};
#[cfg(test)]
use std::ffi::CString;
use std::ffi::{CStr, c_char, c_uint, c_ulonglong, c_void};
use std::mem::{size_of, transmute_copy};
use std::sync::OnceLock;

use tracing::debug;

use super::GpuReading;
use crate::queue::gpu::GpuUuid;

/// Shared library soname installed by the NVIDIA Linux driver
const NVML_LIB_NAME: &CStr = c"libnvidia-ml.so.1";

/// NVML return status (`nvmlReturn_t`, C enum represented as `unsigned int`)
pub(super) type NvmlReturn = c_uint;

/// Opaque device handle (`nvmlDevice_t = struct nvmlDevice_st*`)
pub(super) type NvmlDevice = *mut c_void;

pub(super) const NVML_SUCCESS: NvmlReturn = 0;
pub(super) const NVML_ERROR_NOT_SUPPORTED: NvmlReturn = 3;
pub(super) const NVML_ERROR_INSUFFICIENT_SIZE: NvmlReturn = 7;
pub(super) const NVML_ERROR_NO_DATA: NvmlReturn = 21;

/// `NVML_DEVICE_UUID_V2_BUFFER_SIZE` from `nvml.h` (guaranteed large enough including NUL)
const UUID_BUFFER_SIZE: usize = 96;

/// Initial process info buffer size; avoids a second query in the common case
const INITIAL_PROCESS_CAPACITY: usize = 32;

/// Upper bound on process entries per GPU to prevent OOM on corrupt counts
const MAX_PROCESS_CAPACITY: usize = 65_536;

/// Upper bound on `NVML_ERROR_INSUFFICIENT_SIZE` retries per GPU
const MAX_PROCESS_RETRIES: usize = 8;

/// C ABI layout of `nvmlUtilization_t`
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct NvmlUtilization {
    pub gpu: c_uint,
    pub memory: c_uint,
}

/// C ABI layout of `nvmlMemory_t` (v1, bytes)
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct NvmlMemory {
    pub total: c_ulonglong,
    pub free: c_ulonglong,
    pub used: c_ulonglong,
}

/// C ABI layout of `nvmlProcessInfo_v2_t` / `nvmlProcessInfo_t`
///
/// Both `nvmlDeviceGetComputeRunningProcesses_v3` and `_v2` accept this exact
/// struct layout; the deprecated unversioned symbol used a smaller v1 struct
/// and is intentionally not loaded
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct NvmlProcessInfo {
    pub pid: c_uint,
    pub used_gpu_memory: c_ulonglong,
    pub gpu_instance_id: c_uint,
    pub compute_instance_id: c_uint,
}

type NvmlInitV2Fn = unsafe extern "C" fn() -> NvmlReturn;
type NvmlShutdownFn = unsafe extern "C" fn() -> NvmlReturn;
type NvmlErrorStringFn = unsafe extern "C" fn(NvmlReturn) -> *const c_char;
type NvmlDeviceGetCountV2Fn = unsafe extern "C" fn(*mut c_uint) -> NvmlReturn;
type NvmlDeviceGetHandleByIndexV2Fn = unsafe extern "C" fn(c_uint, *mut NvmlDevice) -> NvmlReturn;
type NvmlDeviceGetUuidFn = unsafe extern "C" fn(NvmlDevice, *mut c_char, c_uint) -> NvmlReturn;
type NvmlDeviceGetUtilizationRatesFn =
    unsafe extern "C" fn(NvmlDevice, *mut NvmlUtilization) -> NvmlReturn;
type NvmlDeviceGetPowerUsageFn = unsafe extern "C" fn(NvmlDevice, *mut c_uint) -> NvmlReturn;
type NvmlDeviceGetEnforcedPowerLimitFn =
    unsafe extern "C" fn(NvmlDevice, *mut c_uint) -> NvmlReturn;
type NvmlDeviceGetMemoryInfoFn = unsafe extern "C" fn(NvmlDevice, *mut NvmlMemory) -> NvmlReturn;
type NvmlDeviceGetComputeRunningProcessesFn =
    unsafe extern "C" fn(NvmlDevice, *mut c_uint, *mut NvmlProcessInfo) -> NvmlReturn;

/// RAII guard for a `dlopen` handle so failed loads never leak the library
struct DlHandle(*mut c_void);

impl Drop for DlHandle {
    fn drop(&mut self) {
        // SAFETY: `self.0` is a valid non-null handle returned by `libc::dlopen`
        unsafe {
            libc::dlclose(self.0);
        }
    }
}

/// Loaded and initialized `libnvidia-ml.so.1` handle with resolved symbols
pub(super) struct Nvml {
    shutdown: Option<NvmlShutdownFn>,
    error_string: Option<NvmlErrorStringFn>,
    device_get_count: NvmlDeviceGetCountV2Fn,
    device_get_handle_by_index: NvmlDeviceGetHandleByIndexV2Fn,
    device_get_uuid: NvmlDeviceGetUuidFn,
    device_get_utilization_rates: NvmlDeviceGetUtilizationRatesFn,
    device_get_power_usage: NvmlDeviceGetPowerUsageFn,
    device_get_enforced_power_limit: Option<NvmlDeviceGetEnforcedPowerLimitFn>,
    device_get_memory_info: NvmlDeviceGetMemoryInfoFn,
    device_get_compute_running_processes: NvmlDeviceGetComputeRunningProcessesFn,
    // kept last so `Nvml::drop` calls `nvmlShutdown` before `DlHandle::drop` calls `dlclose`
    _lib: DlHandle,
}

// SAFETY: NVML is documented by NVIDIA as thread-safe after `nvmlInit_v2`, and
// the library handle is never mutated or closed while `&Nvml` references exist
unsafe impl Send for Nvml {}
// SAFETY: same as `Send` above
unsafe impl Sync for Nvml {}

impl Drop for Nvml {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown {
            // SAFETY: `Nvml` is only constructed after `nvmlInit_v2` returned `NVML_SUCCESS`
            unsafe {
                let _ = shutdown();
            }
        }
    }
}

static NVML: OnceLock<Result<Nvml, String>> = OnceLock::new();

/// Whether the process-wide NVML initialization already ran and failed, or
/// static CRT linking disables `dlopen` (e.g. `*-unknown-linux-musl` builds)
pub(super) fn is_unavailable() -> bool {
    cfg!(target_feature = "crt-static") || matches!(NVML.get(), Some(Err(_)))
}

/// Return the process-wide initialized NVML handle, loading it once on first call
pub(super) fn global() -> Result<&'static Nvml, String> {
    if cfg!(target_feature = "crt-static") {
        return Err("static CRT linking disables dlopen for libnvidia-ml.so.1".to_owned());
    }
    NVML.get_or_init(|| match Nvml::load_cstr(NVML_LIB_NAME) {
        Ok(nvml) => {
            debug!("Loaded native NVML from libnvidia-ml.so.1");
            Ok(nvml)
        }
        Err(err) => {
            debug!(error = %err, "Native NVML unavailable; will use nvidia-smi fallback");
            Err(err)
        }
    })
    .as_ref()
    .map_err(Clone::clone)
}

impl Nvml {
    /// Load NVML from a specific library path or soname (used in tests and default loader)
    pub(super) fn load_cstr(library: &CStr) -> Result<Self, String> {
        // SAFETY: `library` is a valid NUL-terminated C string
        let raw = unsafe { libc::dlopen(library.as_ptr(), libc::RTLD_LAZY | libc::RTLD_LOCAL) };
        if raw.is_null() {
            let reason = last_dlerror().unwrap_or_else(|| "unknown dlopen error".to_owned());
            return Err(format!("dlopen {}: {reason}", library.to_string_lossy()));
        }
        let lib = DlHandle(raw);

        // SAFETY: `lib.0` is a live `dlopen` handle for the duration of symbol resolution
        let init: NvmlInitV2Fn = unsafe { require_symbol(lib.0, c"nvmlInit_v2")? };
        // SAFETY: same as above
        let shutdown: Option<NvmlShutdownFn> = unsafe { load_symbol(lib.0, c"nvmlShutdown") };
        // SAFETY: same as above
        let error_string: Option<NvmlErrorStringFn> =
            unsafe { load_symbol(lib.0, c"nvmlErrorString") };
        // SAFETY: same as above
        let device_get_count: NvmlDeviceGetCountV2Fn =
            unsafe { require_symbol(lib.0, c"nvmlDeviceGetCount_v2")? };
        // SAFETY: same as above
        let device_get_handle_by_index: NvmlDeviceGetHandleByIndexV2Fn =
            unsafe { require_symbol(lib.0, c"nvmlDeviceGetHandleByIndex_v2")? };
        // SAFETY: same as above
        let device_get_uuid: NvmlDeviceGetUuidFn =
            unsafe { require_symbol(lib.0, c"nvmlDeviceGetUUID")? };
        // SAFETY: same as above
        let device_get_utilization_rates: NvmlDeviceGetUtilizationRatesFn =
            unsafe { require_symbol(lib.0, c"nvmlDeviceGetUtilizationRates")? };
        // SAFETY: same as above
        let device_get_power_usage: NvmlDeviceGetPowerUsageFn =
            unsafe { require_symbol(lib.0, c"nvmlDeviceGetPowerUsage")? };
        // SAFETY: same as above
        let device_get_enforced_power_limit: Option<NvmlDeviceGetEnforcedPowerLimitFn> =
            unsafe { load_symbol(lib.0, c"nvmlDeviceGetEnforcedPowerLimit") };
        // SAFETY: same as above
        let device_get_memory_info: NvmlDeviceGetMemoryInfoFn =
            unsafe { require_symbol(lib.0, c"nvmlDeviceGetMemoryInfo")? };
        // SAFETY: both `_v3` and `_v2` share the exact `nvmlProcessInfo_v2_t` ABI
        let device_get_compute_running_processes: NvmlDeviceGetComputeRunningProcessesFn = unsafe {
            load_symbol(lib.0, c"nvmlDeviceGetComputeRunningProcesses_v3")
                .or_else(|| load_symbol(lib.0, c"nvmlDeviceGetComputeRunningProcesses_v2"))
                .ok_or_else(|| {
                    "missing NVML symbol nvmlDeviceGetComputeRunningProcesses_v3/_v2".to_owned()
                })?
        };

        // SAFETY: `init` was resolved from the loaded NVML library with matching signature
        let status = unsafe { init() };
        if status != NVML_SUCCESS {
            return Err(format_nvml_error(error_string, "nvmlInit_v2", status));
        }

        Ok(Self {
            shutdown,
            error_string,
            device_get_count,
            device_get_handle_by_index,
            device_get_uuid,
            device_get_utilization_rates,
            device_get_power_usage,
            device_get_enforced_power_limit,
            device_get_memory_info,
            device_get_compute_running_processes,
            _lib: lib,
        })
    }

    /// Load NVML from a UTF-8 path (convenience wrapper for tests)
    #[cfg(test)]
    pub(super) fn load_path(path: &std::path::Path) -> Result<Self, String> {
        let raw = path
            .to_str()
            .ok_or_else(|| format!("non-UTF-8 library path {}", path.display()))?;
        let cstr = CString::new(raw).map_err(|_| format!("NUL byte in path {}", path.display()))?;
        Self::load_cstr(&cstr)
    }

    /// Read utilization, power, enforced power limit, and framebuffer memory for every GPU
    pub(super) fn read(&self) -> Result<Vec<GpuReading>, String> {
        let count = self.device_count()?;
        let mut readings = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
        for index in 0..count {
            let device = self.device_by_index(index)?;
            let uuid = self.device_uuid(device)?;
            let util = self.device_utilization(device)?;
            let power_watts = self.device_power_watts(device)?;
            let power_limit_watts = self.device_power_limit_watts(device)?;
            let (memory_used_bytes, memory_total_bytes) = self.device_memory(device)?;
            readings.push(GpuReading {
                index,
                uuid,
                util,
                power_watts,
                power_limit_watts,
                memory_used_bytes,
                memory_total_bytes,
            });
        }
        Ok(readings)
    }

    /// Read each GPU's enforced power limit in watts
    pub(super) fn power_limits(&self) -> Result<HashMap<GpuUuid, f64>, String> {
        if self.device_get_enforced_power_limit.is_none() {
            return Err("NVML symbol nvmlDeviceGetEnforcedPowerLimit not available".to_owned());
        }
        let count = self.device_count()?;
        let mut limits = HashMap::new();
        for index in 0..count {
            let device = self.device_by_index(index)?;
            let uuid = self.device_uuid(device)?;
            if let Some(limit) = self.device_power_limit_watts(device)? {
                limits.insert(uuid, limit);
            }
        }
        Ok(limits)
    }

    /// PIDs holding a CUDA compute context, grouped by GPU UUID
    pub(super) fn compute_apps(&self) -> Result<HashMap<GpuUuid, HashSet<i32>>, String> {
        let count = self.device_count()?;
        let mut apps: HashMap<GpuUuid, HashSet<i32>> = HashMap::new();
        for index in 0..count {
            let device = self.device_by_index(index)?;
            let uuid = self.device_uuid(device)?;
            let pids = self.device_compute_pids(device)?;
            if !pids.is_empty() {
                apps.entry(uuid).or_default().extend(pids);
            }
        }
        Ok(apps)
    }

    fn device_count(&self) -> Result<u32, String> {
        let mut count: c_uint = 0;
        // SAFETY: `count` is a valid out-pointer for `nvmlDeviceGetCount_v2`
        let status = unsafe { (self.device_get_count)(&raw mut count) };
        if status != NVML_SUCCESS {
            return Err(self.format_error("nvmlDeviceGetCount_v2", status));
        }
        Ok(count)
    }

    fn device_by_index(&self, index: u32) -> Result<NvmlDevice, String> {
        let mut device: NvmlDevice = std::ptr::null_mut();
        // SAFETY: `device` is a valid out-pointer for `nvmlDeviceGetHandleByIndex_v2`
        let status = unsafe { (self.device_get_handle_by_index)(index, &raw mut device) };
        if status != NVML_SUCCESS {
            return Err(self.format_error("nvmlDeviceGetHandleByIndex_v2", status));
        }
        if device.is_null() {
            return Err(format!(
                "nvmlDeviceGetHandleByIndex_v2({index}) returned null handle"
            ));
        }
        Ok(device)
    }

    fn device_uuid(&self, device: NvmlDevice) -> Result<GpuUuid, String> {
        let mut buf = [0_u8; UUID_BUFFER_SIZE];
        let len = c_uint::try_from(buf.len()).unwrap_or(96);
        // SAFETY: `buf` is a writable `UUID_BUFFER_SIZE`-byte buffer matching `nvmlDeviceGetUUID`
        let status =
            unsafe { (self.device_get_uuid)(device, buf.as_mut_ptr().cast::<c_char>(), len) };
        if status != NVML_SUCCESS {
            return Err(self.format_error("nvmlDeviceGetUUID", status));
        }
        let text = CStr::from_bytes_until_nul(&buf)
            .map_err(|_| "nvmlDeviceGetUUID returned unterminated string".to_owned())?
            .to_str()
            .map_err(|err| format!("nvmlDeviceGetUUID returned invalid UTF-8: {err}"))?;
        GpuUuid::parse(text.trim())
    }

    fn device_utilization(&self, device: NvmlDevice) -> Result<Option<f64>, String> {
        let mut util = NvmlUtilization::default();
        // SAFETY: `util` is a valid `nvmlUtilization_t` out-pointer
        let status = unsafe { (self.device_get_utilization_rates)(device, &raw mut util) };
        match status {
            NVML_SUCCESS => {
                let pct = f64::from(util.gpu);
                Ok((0.0..=100.0).contains(&pct).then_some(pct))
            }
            NVML_ERROR_NOT_SUPPORTED | NVML_ERROR_NO_DATA => Ok(None),
            other => Err(self.format_error("nvmlDeviceGetUtilizationRates", other)),
        }
    }

    fn device_power_watts(&self, device: NvmlDevice) -> Result<Option<f64>, String> {
        let mut milliwatts: c_uint = 0;
        // SAFETY: `milliwatts` is a valid out-pointer for `nvmlDeviceGetPowerUsage`
        let status = unsafe { (self.device_get_power_usage)(device, &raw mut milliwatts) };
        match status {
            NVML_SUCCESS => Ok(Some(f64::from(milliwatts) / 1000.0)),
            NVML_ERROR_NOT_SUPPORTED | NVML_ERROR_NO_DATA => Ok(None),
            other => Err(self.format_error("nvmlDeviceGetPowerUsage", other)),
        }
    }

    fn device_power_limit_watts(&self, device: NvmlDevice) -> Result<Option<f64>, String> {
        let Some(get_limit) = self.device_get_enforced_power_limit else {
            return Ok(None);
        };
        let mut milliwatts: c_uint = 0;
        // SAFETY: `milliwatts` is a valid out-pointer for `nvmlDeviceGetEnforcedPowerLimit`
        let status = unsafe { get_limit(device, &raw mut milliwatts) };
        match status {
            NVML_SUCCESS => Ok((milliwatts > 0).then(|| f64::from(milliwatts) / 1000.0)),
            NVML_ERROR_NOT_SUPPORTED | NVML_ERROR_NO_DATA => Ok(None),
            other => Err(self.format_error("nvmlDeviceGetEnforcedPowerLimit", other)),
        }
    }

    fn device_memory(&self, device: NvmlDevice) -> Result<(Option<u64>, Option<u64>), String> {
        let mut memory = NvmlMemory::default();
        // SAFETY: `memory` is a valid `nvmlMemory_t` out-pointer
        let status = unsafe { (self.device_get_memory_info)(device, &raw mut memory) };
        match status {
            NVML_SUCCESS => Ok((Some(memory.used), Some(memory.total))),
            NVML_ERROR_NOT_SUPPORTED | NVML_ERROR_NO_DATA => Ok((None, None)),
            other => Err(self.format_error("nvmlDeviceGetMemoryInfo", other)),
        }
    }

    fn device_compute_pids(&self, device: NvmlDevice) -> Result<Vec<i32>, String> {
        collect_compute_processes(
            |count, buf| {
                // SAFETY: `buf` is an initialized writable slice of `*count` `nvmlProcessInfo_v2_t` elements
                unsafe {
                    (self.device_get_compute_running_processes)(device, count, buf.as_mut_ptr())
                }
            },
            |status| self.format_error("nvmlDeviceGetComputeRunningProcesses", status),
        )
    }

    fn format_error(&self, op: &str, status: NvmlReturn) -> String {
        format_nvml_error(self.error_string, op, status)
    }
}

/// Query compute running processes, growing the buffer on `NVML_ERROR_INSUFFICIENT_SIZE`
pub(super) fn collect_compute_processes<Q, E>(
    mut query: Q,
    mut format_err: E,
) -> Result<Vec<i32>, String>
where
    Q: FnMut(&mut c_uint, &mut [NvmlProcessInfo]) -> NvmlReturn,
    E: FnMut(NvmlReturn) -> String,
{
    let mut buf = vec![NvmlProcessInfo::default(); INITIAL_PROCESS_CAPACITY];
    for _ in 0..MAX_PROCESS_RETRIES {
        let capacity = c_uint::try_from(buf.len())
            .map_err(|_| format!("NVML process buffer length {} exceeds u32", buf.len()))?;
        let mut count = capacity;
        let status = query(&mut count, &mut buf);
        match status {
            NVML_SUCCESS => {
                let returned = usize::try_from(count)
                    .ok()
                    .filter(|&n| n <= buf.len())
                    .ok_or_else(|| {
                        format!(
                            "nvmlDeviceGetComputeRunningProcesses returned count {count} > buffer {}",
                            buf.len()
                        )
                    })?;
                let mut pids = Vec::with_capacity(returned);
                for info in &buf[..returned] {
                    let pid = i32::try_from(info.pid).map_err(|_| {
                        format!(
                            "nvmlDeviceGetComputeRunningProcesses returned invalid pid {}",
                            info.pid
                        )
                    })?;
                    pids.push(pid);
                }
                return Ok(pids);
            }
            NVML_ERROR_INSUFFICIENT_SIZE => {
                let required = usize::try_from(count).unwrap_or(usize::MAX);
                if required > MAX_PROCESS_CAPACITY {
                    return Err(format!(
                        "nvmlDeviceGetComputeRunningProcesses requested {required} entries (limit {MAX_PROCESS_CAPACITY})"
                    ));
                }
                // add headroom because new CUDA processes can spawn between retries
                let grown = required
                    .max(buf.len().saturating_mul(2))
                    .saturating_add(16)
                    .min(MAX_PROCESS_CAPACITY);
                if grown <= buf.len() {
                    return Err(format!(
                        "nvmlDeviceGetComputeRunningProcesses exceeded capacity limit {MAX_PROCESS_CAPACITY}"
                    ));
                }
                buf.resize(grown, NvmlProcessInfo::default());
            }
            other => return Err(format_err(other)),
        }
    }
    Err(format!(
        "nvmlDeviceGetComputeRunningProcesses exceeded {MAX_PROCESS_RETRIES} retries"
    ))
}

unsafe fn load_symbol<F: Copy>(handle: *mut c_void, name: &CStr) -> Option<F> {
    const {
        assert!(size_of::<F>() == size_of::<*mut c_void>());
    }
    // SAFETY: caller guarantees `handle` is a valid `dlopen` handle
    let ptr = unsafe { libc::dlsym(handle, name.as_ptr()) };
    if ptr.is_null() {
        return None;
    }
    // SAFETY: POSIX guarantees non-null `dlsym` pointers convert to C function pointers
    Some(unsafe { transmute_copy::<*mut c_void, F>(&ptr) })
}

unsafe fn require_symbol<F: Copy>(handle: *mut c_void, name: &CStr) -> Result<F, String> {
    // SAFETY: forwarded from caller
    unsafe { load_symbol(handle, name) }
        .ok_or_else(|| format!("missing NVML symbol {}", name.to_string_lossy()))
}

fn last_dlerror() -> Option<String> {
    // SAFETY: `libc::dlerror` returns null or a thread-local NUL-terminated error string on Linux
    let err = unsafe { libc::dlerror() };
    if err.is_null() {
        return None;
    }
    // SAFETY: `err` is non-null and NUL-terminated per POSIX `dlerror`
    Some(
        unsafe { CStr::from_ptr(err) }
            .to_string_lossy()
            .into_owned(),
    )
}

fn format_nvml_error(
    error_string: Option<NvmlErrorStringFn>,
    op: &str,
    status: NvmlReturn,
) -> String {
    if let Some(to_str) = error_string {
        // SAFETY: `nvmlErrorString` returns a static NUL-terminated string (or null)
        let ptr = unsafe { to_str(status) };
        if !ptr.is_null() {
            // SAFETY: non-null static C string returned by `nvmlErrorString`
            let detail = unsafe { CStr::from_ptr(ptr) }.to_string_lossy();
            return format!("{op} failed: {detail} (code {status})");
        }
    }
    format!("{op} failed with NVML error {status}")
}

#[cfg(test)]
mod tests {
    use std::ffi::c_uint;
    use std::mem::{align_of, offset_of, size_of};
    use std::path::Path;
    #[cfg(not(target_feature = "crt-static"))]
    use std::process::Command;

    use super::{
        MAX_PROCESS_CAPACITY, NVML_ERROR_INSUFFICIENT_SIZE, NVML_ERROR_NOT_SUPPORTED, NVML_SUCCESS,
        Nvml, NvmlMemory, NvmlProcessInfo, NvmlReturn, NvmlUtilization, collect_compute_processes,
    };
    #[cfg(not(target_feature = "crt-static"))]
    use crate::queue::gpu::GpuUuid;

    #[test]
    fn nvml_c_struct_layouts_match_header_abi() {
        assert_eq!(size_of::<NvmlReturn>(), 4);
        assert_eq!(align_of::<NvmlReturn>(), 4);

        assert_eq!(size_of::<NvmlUtilization>(), 8);
        assert_eq!(align_of::<NvmlUtilization>(), 4);
        assert_eq!(offset_of!(NvmlUtilization, gpu), 0);
        assert_eq!(offset_of!(NvmlUtilization, memory), 4);

        assert_eq!(size_of::<NvmlMemory>(), 24);
        assert_eq!(align_of::<NvmlMemory>(), 8);
        assert_eq!(offset_of!(NvmlMemory, total), 0);
        assert_eq!(offset_of!(NvmlMemory, free), 8);
        assert_eq!(offset_of!(NvmlMemory, used), 16);

        assert_eq!(size_of::<NvmlProcessInfo>(), 24);
        assert_eq!(align_of::<NvmlProcessInfo>(), 8);
        assert_eq!(offset_of!(NvmlProcessInfo, pid), 0);
        assert_eq!(offset_of!(NvmlProcessInfo, used_gpu_memory), 8);
        assert_eq!(offset_of!(NvmlProcessInfo, gpu_instance_id), 16);
        assert_eq!(offset_of!(NvmlProcessInfo, compute_instance_id), 20);
    }

    #[test]
    fn compute_processes_grows_buffer_on_insufficient_size() {
        let mut calls = 0_usize;
        let expected: Vec<u32> = (1000..1040).collect();

        let pids = collect_compute_processes(
            |count, buf| {
                calls += 1;
                if usize::try_from(*count).unwrap() < expected.len() {
                    *count = c_uint::try_from(expected.len()).unwrap();
                    return NVML_ERROR_INSUFFICIENT_SIZE;
                }
                for (slot, pid) in buf.iter_mut().zip(&expected) {
                    slot.pid = *pid;
                    slot.used_gpu_memory = 1024;
                    slot.gpu_instance_id = u32::MAX;
                    slot.compute_instance_id = u32::MAX;
                }
                *count = c_uint::try_from(expected.len()).unwrap();
                NVML_SUCCESS
            },
            |status| format!("err {status}"),
        )
        .unwrap();

        assert_eq!(calls, 2);
        assert_eq!(
            pids,
            expected
                .into_iter()
                .map(|p| i32::try_from(p).unwrap())
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn compute_processes_rejects_excessive_or_corrupt_counts_and_errors() {
        // requesting more than MAX_PROCESS_CAPACITY fails without OOM
        let too_many = collect_compute_processes(
            |count, _| {
                *count = c_uint::try_from(MAX_PROCESS_CAPACITY + 1).unwrap();
                NVML_ERROR_INSUFFICIENT_SIZE
            },
            |status| format!("err {status}"),
        );
        assert!(too_many.is_err());

        // returning a count larger than the buffer on NVML_SUCCESS fails safely
        let overflow = collect_compute_processes(
            |count, buf| {
                *count = c_uint::try_from(buf.len() + 5).unwrap();
                NVML_SUCCESS
            },
            |status| format!("err {status}"),
        );
        assert!(overflow.is_err());

        // non-retryable NVML error fails immediately rather than returning empty PIDs
        let mut calls = 0_usize;
        let unsupported = collect_compute_processes(
            |_, _| {
                calls += 1;
                NVML_ERROR_NOT_SUPPORTED
            },
            |status| format!("nvml error {status}"),
        );
        assert_eq!(calls, 1);
        assert!(unsupported.unwrap_err().contains("nvml error 3"));
    }

    #[test]
    fn load_nonexistent_library_returns_error() {
        let err = Nvml::load_path(Path::new("/nonexistent/libnvidia-ml-missing.so.1"))
            .err()
            .unwrap();
        assert!(err.contains("dlopen"), "unexpected error: {err}");
    }

    #[cfg(not(target_feature = "crt-static"))]
    #[test]
    fn dlopen_round_trip_against_fake_nvml_shared_library() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("fake_nvml.c");
        let so = dir.path().join("libfake_nvml.so");
        let c_code = r#"
#include <string.h>
#include <stdint.h>

typedef unsigned int nvmlReturn_t;
typedef void* nvmlDevice_t;

typedef struct {
    unsigned int gpu;
    unsigned int memory;
} nvmlUtilization_t;

typedef struct {
    unsigned long long total;
    unsigned long long free;
    unsigned long long used;
} nvmlMemory_t;

typedef struct {
    unsigned int pid;
    unsigned long long usedGpuMemory;
    unsigned int gpuInstanceId;
    unsigned int computeInstanceId;
} nvmlProcessInfo_v2_t;

static int shutdown_called = 0;

nvmlReturn_t nvmlInit_v2(void) { return 0; }
nvmlReturn_t nvmlShutdown(void) { shutdown_called = 1; return 0; }
const char* nvmlErrorString(nvmlReturn_t code) {
    return code == 3 ? "Not Supported" : "Other";
}
nvmlReturn_t nvmlDeviceGetCount_v2(unsigned int *count) {
    *count = 2;
    return 0;
}
nvmlReturn_t nvmlDeviceGetHandleByIndex_v2(unsigned int idx, nvmlDevice_t *dev) {
    *dev = (nvmlDevice_t)(uintptr_t)(idx + 1);
    return 0;
}
nvmlReturn_t nvmlDeviceGetUUID(nvmlDevice_t dev, char *uuid, unsigned int len) {
    uintptr_t id = (uintptr_t)dev;
    const char *s = id == 1
        ? "GPU-11111111-2222-3333-4444-555555555555"
        : "GPU-66666666-7777-8888-9999-aaaaaaaaaaaa";
    if (len == 0) return 7;
    strncpy(uuid, s, len - 1);
    uuid[len - 1] = '\0';
    return 0;
}
nvmlReturn_t nvmlDeviceGetUtilizationRates(nvmlDevice_t dev, nvmlUtilization_t *util) {
    if ((uintptr_t)dev == 2) return 3; /* NVML_ERROR_NOT_SUPPORTED (e.g. MIG) */
    util->gpu = 42;
    util->memory = 17;
    return 0;
}
nvmlReturn_t nvmlDeviceGetPowerUsage(nvmlDevice_t dev, unsigned int *power) {
    if ((uintptr_t)dev == 2) return 3;
    *power = 123450; /* 123.45 W */
    return 0;
}
nvmlReturn_t nvmlDeviceGetEnforcedPowerLimit(nvmlDevice_t dev, unsigned int *limit) {
    if ((uintptr_t)dev == 2) return 3;
    *limit = 575000; /* 575 W */
    return 0;
}
nvmlReturn_t nvmlDeviceGetMemoryInfo(nvmlDevice_t dev, nvmlMemory_t *mem) {
    if ((uintptr_t)dev == 1) {
        mem->total = 32ULL * 1024 * 1024 * 1024;
        mem->used = 4ULL * 1024 * 1024 * 1024;
        mem->free = mem->total - mem->used;
        return 0;
    }
    return 3;
}
/* Export only _v2 to also exercise the _v3 -> _v2 symbol fallback */
nvmlReturn_t nvmlDeviceGetComputeRunningProcesses_v2(
    nvmlDevice_t dev,
    unsigned int *infoCount,
    nvmlProcessInfo_v2_t *infos
) {
    if ((uintptr_t)dev == 2) {
        *infoCount = 0;
        return 0;
    }
    if (*infoCount < 40) {
        *infoCount = 40;
        return 7; /* NVML_ERROR_INSUFFICIENT_SIZE */
    }
    for (unsigned int i = 0; i < 40; i++) {
        infos[i].pid = 2000 + i;
        infos[i].usedGpuMemory = 1048576;
        infos[i].gpuInstanceId = 0xFFFFFFFFU;
        infos[i].computeInstanceId = 0xFFFFFFFFU;
    }
    *infoCount = 40;
    return 0;
}
"#;
        std::fs::write(&src, c_code).unwrap();
        let cc = std::env::var_os("CC").unwrap_or_else(|| "cc".into());
        let status = Command::new(cc)
            .args(["-shared", "-fPIC", "-O2", "-o"])
            .arg(&so)
            .arg(&src)
            .status()
            .unwrap();
        assert!(status.success(), "failed to compile fake NVML library");

        let nvml = Nvml::load_path(&so).unwrap();

        let gpu0 = GpuUuid::parse("GPU-11111111-2222-3333-4444-555555555555").unwrap();
        let gpu1 = GpuUuid::parse("GPU-66666666-7777-8888-9999-aaaaaaaaaaaa").unwrap();

        let readings = nvml.read().unwrap();
        assert_eq!(readings.len(), 2);
        assert_eq!(readings[0].index, 0);
        assert_eq!(readings[0].uuid, gpu0);
        assert_eq!(readings[0].util, Some(42.0));
        assert_eq!(readings[0].power_watts, Some(123.45));
        assert_eq!(readings[0].power_limit_watts, Some(575.0));
        assert_eq!(readings[0].memory_used_bytes, Some(4 * 1024 * 1024 * 1024));
        assert_eq!(
            readings[0].memory_total_bytes,
            Some(32 * 1024 * 1024 * 1024)
        );
        // unsupported fields on GPU 1 become None instead of failing the reading
        assert_eq!(readings[1].index, 1);
        assert_eq!(readings[1].uuid, gpu1);
        assert_eq!(readings[1].util, None);
        assert_eq!(readings[1].power_watts, None);
        assert_eq!(readings[1].power_limit_watts, None);
        assert_eq!(readings[1].memory_used_bytes, None);
        assert_eq!(readings[1].memory_total_bytes, None);

        let limits = nvml.power_limits().unwrap();
        assert_eq!(limits.len(), 1);
        assert_eq!(limits.get(&gpu0), Some(&575.0));

        let apps = nvml.compute_apps().unwrap();
        assert_eq!(apps.len(), 1);
        let gpu0_pids = apps.get(&gpu0).unwrap();
        assert_eq!(gpu0_pids.len(), 40);
        assert!(gpu0_pids.contains(&2000));
        assert!(gpu0_pids.contains(&2039));
    }
}

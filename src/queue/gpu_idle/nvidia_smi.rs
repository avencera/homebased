//! GPU readings and compute-process probes via native NVML or `nvidia-smi`
//!
//! On dynamically-linked Linux builds, tries `libnvidia-ml.so.1` first on a
//! single detached OS worker thread so periodic probes run in-process without
//! spawning `nvidia-smi`, cannot accumulate blocking tasks, and never hold
//! Tokio runtime shutdown open if the driver stalls. When NVML is absent,
//! disabled (static musl CRT or a scripted `nvidia-smi` shim on `PATH`),
//! stalls, or returns an error (and on non-Linux hosts), falls back to one
//! bounded `nvidia-smi` child process. A field the driver cannot report reads
//! `[N/A]` (or `NVML_ERROR_NOT_SUPPORTED`) and is missing, never zero, so a
//! failed or partial probe never makes a GPU look idle

#[cfg(target_os = "linux")]
mod nvml;

use std::collections::{HashMap, HashSet};
#[cfg(any(target_os = "linux", test))]
use std::future::Future;
#[cfg(any(target_os = "linux", test))]
use std::io::Read;
#[cfg(any(target_os = "linux", test))]
use std::path::Path;
#[cfg(target_os = "linux")]
use std::sync::OnceLock;
#[cfg(any(target_os = "linux", test))]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(any(target_os = "linux", test))]
use std::sync::{Arc, mpsc};
use std::time::Duration;
#[cfg(any(target_os = "linux", test))]
use std::time::Instant;

#[cfg(any(target_os = "linux", test))]
use tokio::sync::oneshot;
#[cfg(any(target_os = "linux", test))]
use tracing::debug;

use crate::queue::gpu::GpuUuid;
use crate::queue::lease_guard::parse_compute_apps;

/// Fields of one reading, in query order
const READING_FIELDS: &str =
    "index,uuid,utilization.gpu,power.draw,enforced.power.limit,memory.used,memory.total";

const MIB: u64 = 1024 * 1024;

/// One GPU at one moment
#[derive(Debug, Clone, PartialEq)]
pub struct GpuReading {
    /// Device index in PCI bus order
    pub index: u32,
    /// GPU UUID
    pub uuid: GpuUuid,
    /// Utilization percent
    pub util: Option<f64>,
    /// Power draw in watts
    pub power_watts: Option<f64>,
    /// Enforced power limit in watts
    pub power_limit_watts: Option<f64>,
    /// Framebuffer memory in use, in bytes
    pub memory_used_bytes: Option<u64>,
    /// Framebuffer memory size, in bytes
    pub memory_total_bytes: Option<u64>,
}

fn number(field: &str) -> Option<f64> {
    let field = field.trim();
    if field.starts_with('[') {
        return None;
    }
    field.parse().ok().filter(|value: &f64| value.is_finite())
}

fn mebibytes(field: &str) -> Option<u64> {
    number(field)
        .filter(|value| *value >= 0.0)
        .map(|value| (value as u64).saturating_mul(MIB))
}

/// Readings from `--format=csv,noheader,nounits` output of [`READING_FIELDS`]
///
/// Lines without an index and a UUID are skipped
#[must_use]
pub fn parse_readings(output: &str) -> Vec<GpuReading> {
    output
        .lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.split(',').map(str::trim).collect();
            let [index, uuid, util, power, limit, used, total] = fields.as_slice() else {
                return None;
            };
            Some(GpuReading {
                index: index.parse().ok()?,
                uuid: GpuUuid::parse(uuid).ok()?,
                util: number(util).filter(|value| (0.0..=100.0).contains(value)),
                power_watts: number(power).filter(|value| *value >= 0.0),
                power_limit_watts: number(limit).filter(|value| *value > 0.0),
                memory_used_bytes: mebibytes(used),
                memory_total_bytes: mebibytes(total),
            })
        })
        .collect()
}

/// Power limits from `--query-gpu=uuid,enforced.power.limit` output
#[must_use]
pub fn parse_power_limits(output: &str) -> HashMap<GpuUuid, f64> {
    output
        .lines()
        .filter_map(|line| {
            let (uuid, limit) = line.split_once(',')?;
            let uuid = GpuUuid::parse(uuid.trim()).ok()?;
            Some((uuid, number(limit).filter(|value| *value > 0.0)?))
        })
        .collect()
}

/// Run one CSV query, such as `--query-gpu=<fields>`
async fn run(query: &str, timeout: Duration) -> Result<String, String> {
    run_program("nvidia-smi", query, timeout).await
}

async fn run_program(program: &str, query: &str, timeout: Duration) -> Result<String, String> {
    let mut command = tokio::process::Command::new(program);
    crate::run_env::scrub(command.as_std_mut())
        .arg(query)
        .arg("--format=csv,noheader,nounits");
    command.kill_on_drop(true);
    let output = tokio::time::timeout(timeout, command.output())
        .await
        .map_err(|_| format!("nvidia-smi did not answer within {timeout:?}"))?
        .map_err(|error| format!("nvidia-smi could not run: {error}"))?;
    if !output.status.success() {
        return Err(format!("nvidia-smi exited with {}", output.status));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Single detached OS worker for blocking NVML calls
///
/// Running NVML outside Tokio's blocking pool guarantees a hung NVIDIA driver
/// ioctl cannot accumulate threads across ticks or block `Runtime::drop` on
/// daemon shutdown
#[cfg(any(target_os = "linux", test))]
struct NvmlWorker {
    busy: Arc<AtomicBool>,
    tx: mpsc::SyncSender<Box<dyn FnOnce() + Send + 'static>>,
}

#[cfg(any(target_os = "linux", test))]
struct BusyReset(Arc<AtomicBool>);

#[cfg(any(target_os = "linux", test))]
impl Drop for BusyReset {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[cfg(any(target_os = "linux", test))]
impl NvmlWorker {
    fn spawn() -> Result<Self, String> {
        let (tx, rx) = mpsc::sync_channel::<Box<dyn FnOnce() + Send + 'static>>(1);
        std::thread::Builder::new()
            .name("hb-nvml".to_owned())
            .spawn(move || {
                while let Ok(job) = rx.recv() {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                }
            })
            .map_err(|err| format!("spawn NVML worker thread: {err}"))?;
        Ok(Self {
            busy: Arc::new(AtomicBool::new(false)),
            tx,
        })
    }

    /// Dispatch `op` if the worker is idle; returns `Err` immediately when a prior call is still running
    fn dispatch<T, F>(&self, op: F) -> Result<oneshot::Receiver<Result<T, String>>, &'static str>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, String> + Send + 'static,
    {
        if self
            .busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err("NVML worker busy with a stalled probe");
        }
        let guard = BusyReset(Arc::clone(&self.busy));
        let (reply_tx, reply_rx) = oneshot::channel();
        let job = Box::new(move || {
            let guard = guard;
            let result = op();
            // clear busy before waking the caller so an immediate follow-up probe
            // never sees a transient Busy after the previous call already finished
            drop(guard);
            let _ = reply_tx.send(result);
        });
        match self.tx.try_send(job) {
            Ok(()) => Ok(reply_rx),
            Err(mpsc::TrySendError::Full(_)) => Err("NVML worker queue full"),
            Err(mpsc::TrySendError::Disconnected(_)) => Err("NVML worker stopped"),
        }
    }
}

/// Whether `path` starts with a `#!` shebang, indicating a scripted `nvidia-smi` shim
///
/// Integration tests and local harnesses replace `nvidia-smi` on `PATH` with a
/// shell script; honoring script shims prevents native NVML from bypassing them
/// on Linux hosts with a real NVIDIA driver while real ELF `nvidia-smi` binaries
/// (or containers without `nvidia-smi`) still use NVML natively
#[cfg(any(target_os = "linux", test))]
fn is_script_shim(path: &Path) -> bool {
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let mut magic = [0_u8; 2];
    file.read_exact(&mut magic).is_ok() && magic == *b"#!"
}

#[cfg(target_os = "linux")]
fn prefer_cli_shim() -> bool {
    static PREFER_SHIM: OnceLock<bool> = OnceLock::new();
    *PREFER_SHIM.get_or_init(|| {
        let shim = which::which("nvidia-smi")
            .ok()
            .is_some_and(|path| is_script_shim(&path));
        if shim {
            debug!("Detected scripted nvidia-smi shim on PATH; bypassing native NVML");
        }
        shim
    })
}

#[cfg(target_os = "linux")]
fn global_worker() -> Option<&'static NvmlWorker> {
    if nvml::is_unavailable() || prefer_cli_shim() {
        return None;
    }
    static WORKER: OnceLock<Result<NvmlWorker, String>> = OnceLock::new();
    match WORKER.get_or_init(NvmlWorker::spawn) {
        Ok(worker) => Some(worker),
        Err(err) => {
            debug!(error = %err, "NVML worker unavailable; falling back to nvidia-smi");
            None
        }
    }
}

#[cfg(any(target_os = "linux", test))]
async fn try_nvml_or_fallback<T, NvmlOp, FallbackOp, FallbackFut>(
    worker: Option<&NvmlWorker>,
    timeout: Duration,
    nvml_op: NvmlOp,
    fallback: FallbackOp,
) -> Result<T, String>
where
    T: Send + 'static,
    NvmlOp: FnOnce() -> Result<T, String> + Send + 'static,
    FallbackOp: FnOnce(Duration) -> FallbackFut,
    FallbackFut: Future<Output = Result<T, String>>,
{
    let Some(worker) = worker else {
        return fallback(timeout).await;
    };
    let started = Instant::now();
    // cap NVML wait to half the probe timeout so a stalled driver leaves budget for CLI fallback
    let nvml_budget = (timeout / 2).max(Duration::from_millis(1));
    match worker.dispatch(nvml_op) {
        Ok(reply_rx) => match tokio::time::timeout(nvml_budget, reply_rx).await {
            Ok(Ok(Ok(value))) => return Ok(value),
            Ok(Ok(Err(err))) => {
                debug!(error = %err, "NVML query failed; falling back to nvidia-smi");
            }
            Ok(Err(_)) => {
                debug!("NVML worker dropped reply; falling back to nvidia-smi");
            }
            Err(_) => {
                debug!(
                    budget = ?nvml_budget,
                    "NVML query timed out; falling back to nvidia-smi"
                );
            }
        },
        Err(reason) => {
            debug!(reason, "Skipping NVML; falling back to nvidia-smi");
        }
    }

    let remaining = timeout.saturating_sub(started.elapsed());
    if remaining.is_zero() {
        return Err(format!("nvidia-smi did not answer within {timeout:?}"));
    }
    fallback(remaining).await
}

/// Read every GPU once
///
/// # Errors
///
/// Both NVML and `nvidia-smi` are unavailable, fail, or exceed `timeout`
pub async fn read(timeout: Duration) -> Result<Vec<GpuReading>, String> {
    let fallback = |budget| async move {
        run(&format!("--query-gpu={READING_FIELDS}"), budget)
            .await
            .map(|output| parse_readings(&output))
    };
    #[cfg(target_os = "linux")]
    {
        try_nvml_or_fallback(
            global_worker(),
            timeout,
            || nvml::global()?.read(),
            fallback,
        )
        .await
    }
    #[cfg(not(target_os = "linux"))]
    {
        fallback(timeout).await
    }
}

/// Read each GPU's enforced power limit
///
/// # Errors
///
/// Both NVML and `nvidia-smi` are unavailable, fail, or exceed `timeout`
pub async fn power_limits(timeout: Duration) -> Result<HashMap<GpuUuid, f64>, String> {
    let fallback = |budget| async move {
        run("--query-gpu=uuid,enforced.power.limit", budget)
            .await
            .map(|output| parse_power_limits(&output))
    };
    #[cfg(target_os = "linux")]
    {
        try_nvml_or_fallback(
            global_worker(),
            timeout,
            || nvml::global()?.power_limits(),
            fallback,
        )
        .await
    }
    #[cfg(not(target_os = "linux"))]
    {
        fallback(timeout).await
    }
}

/// PIDs holding a CUDA context, per GPU
///
/// # Errors
///
/// Both NVML and `nvidia-smi` are unavailable, fail, or exceed `timeout`
pub async fn compute_apps(timeout: Duration) -> Result<HashMap<GpuUuid, HashSet<i32>>, String> {
    let fallback = |budget| async move {
        run("--query-compute-apps=gpu_uuid,pid", budget)
            .await
            .map(|output| parse_compute_apps(&output))
    };
    #[cfg(target_os = "linux")]
    {
        try_nvml_or_fallback(
            global_worker(),
            timeout,
            || nvml::global()?.compute_apps(),
            fallback,
        )
        .await
    }
    #[cfg(not(target_os = "linux"))]
    {
        fallback(timeout).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use super::{
        MIB, NvmlWorker, is_script_shim, parse_power_limits, parse_readings, run_program,
        try_nvml_or_fallback,
    };
    use crate::queue::gpu::GpuUuid;

    #[test]
    fn readings_treat_not_available_fields_as_missing() {
        let output = "\
0, GPU-6f3c1d2e-0000-1111-2222-333344445555, 0, 6.12, 575.00, 29000, 32607
1, GPU-7a4d2e3f-0000-1111-2222-333344445555, [N/A], [N/A], [N/A], [N/A], 24564
garbage line
";
        let readings = parse_readings(output);
        assert_eq!(readings.len(), 2);
        let first = &readings[0];
        assert_eq!(first.index, 0);
        assert_eq!(first.util, Some(0.0));
        assert_eq!(first.power_watts, Some(6.12));
        assert_eq!(first.power_limit_watts, Some(575.0));
        assert_eq!(first.memory_used_bytes, Some(29000 * MIB));
        let mig = &readings[1];
        assert_eq!(
            (mig.util, mig.power_watts, mig.memory_used_bytes),
            (None, None, None)
        );
        assert_eq!(mig.memory_total_bytes, Some(24564 * MIB));

        let limits =
            parse_power_limits("GPU-6f3c1d2e-0000-1111-2222-333344445555, 575.00\nGPU-x, [N/A]\n");
        assert_eq!(
            limits.get(&GpuUuid::parse("GPU-6f3c1d2e-0000-1111-2222-333344445555").unwrap()),
            Some(&575.0)
        );
        assert_eq!(limits.len(), 1);
    }

    #[test]
    fn script_shim_detection_distinguishes_scripts_from_elf_binaries() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("shim");
        let elf = dir.path().join("real");
        std::fs::write(&script, "#!/bin/sh\necho ok\n").unwrap();
        std::fs::write(&elf, b"\x7fELF\x02\x01\x01\x00").unwrap();

        assert!(is_script_shim(&script));
        assert!(!is_script_shim(&elf));
        assert!(!is_script_shim(&dir.path().join("missing")));
    }

    #[tokio::test]
    async fn nvml_success_skips_nvidia_smi_fallback() {
        let worker = NvmlWorker::spawn().unwrap();
        let fallback_calls = Arc::new(AtomicUsize::new(0));
        let fallback_calls_clone = Arc::clone(&fallback_calls);

        let value = try_nvml_or_fallback(
            Some(&worker),
            Duration::from_secs(2),
            || Ok(42_u32),
            move |_| async move {
                fallback_calls_clone.fetch_add(1, Ordering::SeqCst);
                Ok(99_u32)
            },
        )
        .await
        .unwrap();

        assert_eq!(value, 42);
        assert_eq!(fallback_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn nvml_error_or_unavailable_falls_back_to_nvidia_smi() {
        let worker = NvmlWorker::spawn().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let fake_smi = dir.path().join("fake-nvidia-smi");
        std::fs::write(
            &fake_smi,
            "#!/bin/sh\necho '0, GPU-6f3c1d2e-0000-1111-2222-333344445555, 12, 55.50, 450.00, 1024, 16384'\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&fake_smi, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let program = fake_smi.to_str().unwrap().to_owned();

        // NVML returns error -> falls back to nvidia-smi subprocess
        let program_err = program.clone();
        let readings = try_nvml_or_fallback(
            Some(&worker),
            Duration::from_secs(2),
            || Err("driver not loaded".to_owned()),
            move |budget| async move {
                run_test_program(&program_err, "--query-gpu=x", budget)
                    .await
                    .map(|out| parse_readings(&out))
            },
        )
        .await
        .unwrap();
        assert_eq!(readings.len(), 1);
        assert_eq!(readings[0].util, Some(12.0));
        assert_eq!(readings[0].power_watts, Some(55.5));
        assert_eq!(readings[0].power_limit_watts, Some(450.0));

        // no NVML worker -> skips NVML closure entirely and runs fallback
        let nvml_calls = Arc::new(AtomicUsize::new(0));
        let nvml_calls_clone = Arc::clone(&nvml_calls);
        let readings_skipped = try_nvml_or_fallback(
            None,
            Duration::from_secs(2),
            move || {
                nvml_calls_clone.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            },
            move |budget| async move {
                run_test_program(&program, "--query-gpu=x", budget)
                    .await
                    .map(|out| parse_readings(&out))
            },
        )
        .await
        .unwrap();
        assert_eq!(nvml_calls.load(Ordering::SeqCst), 0);
        assert_eq!(readings_skipped, readings);
    }

    /// Retry Linux `ETXTBSY` when a freshly written test script races a concurrent test `fork`
    async fn run_test_program(
        program: &str,
        query: &str,
        timeout: Duration,
    ) -> Result<String, String> {
        for _ in 0..5 {
            match run_program(program, query, timeout).await {
                Err(err) if err.contains("Text file busy") => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                other => return other,
            }
        }
        run_program(program, query, timeout).await
    }

    #[test]
    fn stalled_nvml_falls_back_skips_queued_calls_and_does_not_block_runtime_shutdown() {
        let worker = NvmlWorker::spawn().unwrap();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let started_runtime = Instant::now();

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            // first probe stalls inside NVML past half-budget and falls back to CLI
            let first = try_nvml_or_fallback(
                Some(&worker),
                Duration::from_millis(120),
                move || {
                    let _ = release_rx.recv();
                    Ok(1_u32)
                },
                |_| async { Ok(100_u32) },
            )
            .await
            .unwrap();
            assert_eq!(first, 100);

            // while first call is still stalled, second probe skips NVML immediately without waiting
            let second_started = Instant::now();
            let second = try_nvml_or_fallback(
                Some(&worker),
                Duration::from_secs(5),
                || Ok(2_u32),
                |_| async { Ok(200_u32) },
            )
            .await
            .unwrap();
            assert_eq!(second, 200);
            assert!(
                second_started.elapsed() < Duration::from_millis(100),
                "second probe waited on stalled worker: {:?}",
                second_started.elapsed()
            );
        });

        // dropping the Tokio runtime must return immediately even while the detached worker is blocked
        drop(runtime);
        assert!(
            started_runtime.elapsed() < Duration::from_secs(1),
            "runtime drop blocked on stalled NVML worker: {:?}",
            started_runtime.elapsed()
        );

        // release the stalled thread so it exits cleanly before the test ends
        let _ = release_tx.send(());
    }
}

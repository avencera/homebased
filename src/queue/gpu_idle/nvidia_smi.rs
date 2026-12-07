//! GPU readings and compute-process probes via native NVML or `nvidia-smi`
//!
//! On dynamically-linked Linux builds, tries `libnvidia-ml.so.1` first on a
//! single detached OS worker thread serialized by a 1-permit semaphore so
//! concurrent probes (such as lease guard and GPU idle watcher) share NVML
//! cleanly without spawning `nvidia-smi`, cannot accumulate blocking tasks,
//! and never hold Tokio runtime shutdown open if the driver stalls. When NVML
//! is absent, disabled (static musl CRT or a scripted `nvidia-smi` shim on
//! `PATH`), or returns an error (and on non-Linux hosts), falls back to one
//! bounded `nvidia-smi` child process. A driver timeout fails without spawning
//! `nvidia-smi` into the same wedged kernel call. A field the driver cannot
//! report reads `[N/A]` (or `NVML_ERROR_NOT_SUPPORTED`) and is missing, never
//! zero, so a failed or partial probe never makes a GPU look idle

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
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::time::Duration;
#[cfg(any(target_os = "linux", test))]
use std::time::Instant;

#[cfg(any(target_os = "linux", test))]
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot};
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

#[cfg(any(target_os = "linux", test))]
struct WorkerState {
    next_id: u64,
    active_job: Option<u64>,
    stalled: bool,
}

#[cfg(any(target_os = "linux", test))]
enum NvmlCallError {
    /// NVML returned an error or failed to initialize; caller may fall back to `nvidia-smi`
    Failed(String),
    /// NVML driver call exceeded `timeout` or is still stalled from an earlier timeout
    TimedOut(String),
}

/// Single detached OS worker for blocking NVML calls
///
/// Running NVML outside Tokio's blocking pool guarantees a hung NVIDIA driver
/// ioctl cannot accumulate threads across ticks or block `Runtime::drop` on
/// daemon shutdown, while the 1-permit semaphore serializes normal overlapping
/// probes (lease guard + GPU idle watcher) without falling back to `nvidia-smi`
#[cfg(any(target_os = "linux", test))]
struct NvmlWorker {
    gate: Arc<Semaphore>,
    state: Arc<Mutex<WorkerState>>,
    stalled_notify: Arc<Notify>,
    tx: mpsc::SyncSender<Box<dyn FnOnce() + Send + 'static>>,
}

#[cfg(any(target_os = "linux", test))]
struct WorkerGuard {
    state: Arc<Mutex<WorkerState>>,
    // dropped after `WorkerGuard::drop` clears `active_job`/`stalled`
    _permit: OwnedSemaphorePermit,
}

#[cfg(any(target_os = "linux", test))]
impl Drop for WorkerGuard {
    fn drop(&mut self) {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        guard.active_job = None;
        guard.stalled = false;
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
            gate: Arc::new(Semaphore::new(1)),
            state: Arc::new(Mutex::new(WorkerState {
                next_id: 0,
                active_job: None,
                stalled: false,
            })),
            stalled_notify: Arc::new(Notify::new()),
            tx,
        })
    }

    fn is_stalled(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .stalled
    }

    fn mark_stalled(&self, job_id: u64) {
        let should_notify = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.active_job == Some(job_id) {
                guard.stalled = true;
                true
            } else {
                false
            }
        };
        if should_notify {
            self.stalled_notify.notify_waiters();
        }
    }

    async fn run<T, F>(&self, timeout: Duration, op: F) -> Result<T, NvmlCallError>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, String> + Send + 'static,
    {
        if self.is_stalled() {
            return Err(NvmlCallError::TimedOut(
                "NVML probe skipped while a prior driver call is stalled".to_owned(),
            ));
        }

        let started = Instant::now();
        let notified = self.stalled_notify.notified();
        tokio::pin!(notified);
        // register before checking `stalled` so we cannot miss a stall transition
        notified.as_mut().enable();
        if self.is_stalled() {
            return Err(NvmlCallError::TimedOut(
                "NVML probe skipped while a prior driver call is stalled".to_owned(),
            ));
        }

        let permit = tokio::select! {
            biased;
            () = &mut notified => {
                return Err(NvmlCallError::TimedOut(
                    "NVML probe skipped while a prior driver call is stalled".to_owned(),
                ));
            }
            acquired = tokio::time::timeout(timeout, Arc::clone(&self.gate).acquire_owned()) => {
                match acquired {
                    Ok(Ok(permit)) => permit,
                    Ok(Err(_)) => return Err(NvmlCallError::Failed("NVML worker closed".to_owned())),
                    Err(_) => {
                        return Err(NvmlCallError::TimedOut(format!(
                            "NVML probe did not answer within {timeout:?}"
                        )));
                    }
                }
            }
        };

        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err(NvmlCallError::TimedOut(format!(
                "NVML probe did not answer within {timeout:?}"
            )));
        }

        let job_id = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            guard.next_id = guard.next_id.wrapping_add(1);
            guard.active_job = Some(guard.next_id);
            guard.stalled = false;
            guard.next_id
        };
        let worker_guard = WorkerGuard {
            state: Arc::clone(&self.state),
            _permit: permit,
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        let job = Box::new(move || {
            let guard = worker_guard;
            let result = op();
            // release permit and clear state before waking the caller so an immediate
            // follow-up probe never waits unnecessarily
            drop(guard);
            let _ = reply_tx.send(result);
        });
        if self.tx.try_send(job).is_err() {
            return Err(NvmlCallError::Failed("NVML worker unavailable".to_owned()));
        }

        match tokio::time::timeout(remaining, reply_rx).await {
            Ok(Ok(Ok(value))) => Ok(value),
            Ok(Ok(Err(err))) => Err(NvmlCallError::Failed(err)),
            Ok(Err(_)) => Err(NvmlCallError::Failed(
                "NVML worker dropped reply".to_owned(),
            )),
            Err(_) => {
                self.mark_stalled(job_id);
                Err(NvmlCallError::TimedOut(format!(
                    "NVML probe did not answer within {timeout:?}"
                )))
            }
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
    match worker.run(timeout, nvml_op).await {
        Ok(value) => Ok(value),
        Err(NvmlCallError::TimedOut(err)) => {
            // do not spawn nvidia-smi into a wedged driver ioctl
            debug!(error = %err, "NVML probe timed out or stalled");
            Err(err)
        }
        Err(NvmlCallError::Failed(err)) => {
            if worker.is_stalled() {
                return Err("NVML probe skipped while a prior driver call is stalled".to_owned());
            }
            debug!(error = %err, "NVML query failed; falling back to nvidia-smi");
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(format!("nvidia-smi did not answer within {timeout:?}"));
            }
            fallback(remaining).await
        }
    }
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
    async fn nvml_success_and_concurrent_overlap_skip_nvidia_smi_fallback() {
        let worker = Arc::new(NvmlWorker::spawn().unwrap());
        let fallback_calls = Arc::new(AtomicUsize::new(0));

        // two overlapping probes (like lease_guard + gpu_idle) serialize on NVML
        // instead of sending the second probe to nvidia-smi
        let w1 = Arc::clone(&worker);
        let fb1 = Arc::clone(&fallback_calls);
        let w2 = Arc::clone(&worker);
        let fb2 = Arc::clone(&fallback_calls);

        let (first, second) = tokio::join!(
            try_nvml_or_fallback(
                Some(&w1),
                Duration::from_secs(2),
                || {
                    std::thread::sleep(Duration::from_millis(40));
                    Ok(11_u32)
                },
                move |_| async move {
                    fb1.fetch_add(1, Ordering::SeqCst);
                    Ok(99_u32)
                },
            ),
            try_nvml_or_fallback(
                Some(&w2),
                Duration::from_secs(2),
                || Ok(22_u32),
                move |_| async move {
                    fb2.fetch_add(1, Ordering::SeqCst);
                    Ok(99_u32)
                },
            )
        );

        assert_eq!(first.unwrap(), 11);
        assert_eq!(second.unwrap(), 22);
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
    fn stalled_nvml_fails_without_spawning_cli_and_does_not_block_runtime_shutdown() {
        let worker = NvmlWorker::spawn().unwrap();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        // watchdog guarantees the blocked worker always exits even if a regression
        // makes `drop(runtime)` wait, so the test fails its assertion instead of hanging
        let watchdog_tx = release_tx.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(1500));
            let _ = watchdog_tx.send(());
        });

        let fallback_calls = Arc::new(AtomicUsize::new(0));
        let started_runtime = Instant::now();

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            // first probe stalls inside NVML and times out without spawning nvidia-smi
            let fb1 = Arc::clone(&fallback_calls);
            let first = try_nvml_or_fallback(
                Some(&worker),
                Duration::from_millis(100),
                move || {
                    let _ = release_rx.recv();
                    Ok(1_u32)
                },
                move |_| async move {
                    fb1.fetch_add(1, Ordering::SeqCst);
                    Ok(100_u32)
                },
            )
            .await;
            assert!(first.is_err());

            // while first call is still stalled, second probe fails fast without waiting or spawning CLI
            let second_started = Instant::now();
            let fb2 = Arc::clone(&fallback_calls);
            let second = try_nvml_or_fallback(
                Some(&worker),
                Duration::from_secs(5),
                || Ok(2_u32),
                move |_| async move {
                    fb2.fetch_add(1, Ordering::SeqCst);
                    Ok(200_u32)
                },
            )
            .await;
            assert!(second.is_err());
            assert!(
                second_started.elapsed() < Duration::from_millis(100),
                "second probe waited on stalled worker: {:?}",
                second_started.elapsed()
            );
            assert_eq!(fallback_calls.load(Ordering::SeqCst), 0);
        });

        // dropping the Tokio runtime must return immediately even while the detached worker is blocked
        drop(runtime);
        assert!(
            started_runtime.elapsed() < Duration::from_secs(1),
            "runtime drop blocked on stalled NVML worker: {:?}",
            started_runtime.elapsed()
        );

        let _ = release_tx.send(());
    }
}

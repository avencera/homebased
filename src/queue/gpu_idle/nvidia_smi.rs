//! GPU readings and compute-process probes via native NVML or `nvidia-smi`
//!
//! On Linux, tries dynamically loaded `libnvidia-ml.so.1` first so periodic
//! probes run in-process without spawning `nvidia-smi`. When NVML is absent,
//! fails to initialize, or returns an error (and on non-Linux hosts), falls
//! back to one bounded `nvidia-smi` child process. A field the driver cannot
//! report reads `[N/A]` (or `NVML_ERROR_NOT_SUPPORTED`) and is missing, never
//! zero, so a failed or partial probe never makes a GPU look idle

#[cfg(target_os = "linux")]
mod nvml;

use std::collections::{HashMap, HashSet};
#[cfg(any(target_os = "linux", test))]
use std::future::Future;
use std::time::Duration;
#[cfg(any(target_os = "linux", test))]
use std::time::Instant;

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
async fn try_nvml_or_fallback<T, NvmlOp, FallbackOp, FallbackFut>(
    timeout: Duration,
    skip_nvml: bool,
    nvml_op: NvmlOp,
    fallback: FallbackOp,
) -> Result<T, String>
where
    T: Send + 'static,
    NvmlOp: FnOnce() -> Result<T, String> + Send + 'static,
    FallbackOp: FnOnce(Duration) -> FallbackFut,
    FallbackFut: Future<Output = Result<T, String>>,
{
    if skip_nvml {
        return fallback(timeout).await;
    }
    let started = Instant::now();
    match tokio::time::timeout(timeout, tokio::task::spawn_blocking(nvml_op)).await {
        Ok(Ok(Ok(value))) => Ok(value),
        Ok(Ok(Err(err))) => {
            debug!(error = %err, "NVML query failed; falling back to nvidia-smi");
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(format!("nvidia-smi did not answer within {timeout:?}"));
            }
            fallback(remaining).await
        }
        Ok(Err(join_err)) => {
            debug!(error = %join_err, "NVML blocking task failed; falling back to nvidia-smi");
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(format!("nvidia-smi did not answer within {timeout:?}"));
            }
            fallback(remaining).await
        }
        Err(_) => Err(format!("NVML probe did not answer within {timeout:?}")),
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
            timeout,
            nvml::is_unavailable(),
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
            timeout,
            nvml::is_unavailable(),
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
            timeout,
            nvml::is_unavailable(),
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
    use std::time::Duration;

    use super::{MIB, parse_power_limits, parse_readings, run_program, try_nvml_or_fallback};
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

    #[tokio::test]
    async fn nvml_success_skips_nvidia_smi_fallback() {
        let fallback_calls = Arc::new(AtomicUsize::new(0));
        let fallback_calls_clone = Arc::clone(&fallback_calls);

        let value = try_nvml_or_fallback(
            Duration::from_secs(2),
            false,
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
            Duration::from_secs(2),
            false,
            || Err("driver not loaded".to_owned()),
            move |budget| async move {
                run_program(&program_err, "--query-gpu=x", budget)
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

        // NVML already known unavailable -> skips NVML closure entirely and runs fallback
        let nvml_calls = Arc::new(AtomicUsize::new(0));
        let nvml_calls_clone = Arc::clone(&nvml_calls);
        let readings_skipped = try_nvml_or_fallback(
            Duration::from_secs(2),
            true,
            move || {
                nvml_calls_clone.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            },
            move |budget| async move {
                run_program(&program, "--query-gpu=x", budget)
                    .await
                    .map(|out| parse_readings(&out))
            },
        )
        .await
        .unwrap();
        assert_eq!(nvml_calls.load(Ordering::SeqCst), 0);
        assert_eq!(readings_skipped, readings);
    }
}

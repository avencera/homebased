//! Bounded retries of an identity-keyed request while a daemon answers `daemon_busy`
//!
//! `daemon_busy` means an internal daemon call timed out, and the work it
//! started may still finish after the caller stops waiting. Sending the
//! identical request again is safe only when the daemon keys it by an identity
//! the request carries, such as a message UUID, a submit request UUID, or a
//! report's text within its run: a retry then returns what an earlier attempt
//! saved instead of doing the work twice. Every caller here sends such a request

use std::future::Future;
use std::time::Duration;

use crate::error::AppError;

/// Waits between the attempts of a CLI command. The daemon has stalled for
/// over a minute when the disk was slow, so the schedule covers about 90 seconds
const CLI_DELAYS: [Duration; 6] = [
    Duration::from_secs(2),
    Duration::from_secs(4),
    Duration::from_secs(8),
    Duration::from_secs(15),
    Duration::from_secs(30),
    Duration::from_secs(30),
];

/// Waits between the attempts the daemon makes itself before it falls back to
/// the slower backoff of the work it retries, so a due message still goes out
/// within seconds of a short stall
const DAEMON_DELAYS: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
];

/// Milliseconds to wait between attempts instead of either schedule, so
/// integration tests see every attempt without waiting minutes
pub const TEST_DELAY_MS_ENV: &str = "HOMEBASED_TEST_BUSY_RETRY_MS";

/// Whether `error` is the daemon's `daemon_busy`
#[must_use]
pub const fn busy(error: &AppError) -> bool {
    matches!(error, AppError::DaemonBusy)
}

/// The waits between the attempts of one identity-keyed request
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BusyRetry {
    delays: Vec<Duration>,
}

impl BusyRetry {
    /// The schedule for a CLI command, about 90 seconds over seven attempts
    #[must_use]
    pub fn cli() -> Self {
        Self::with_delays(&CLI_DELAYS)
    }

    /// The schedule for a send the daemon makes itself, about 7 seconds over
    /// four attempts
    #[must_use]
    pub fn daemon() -> Self {
        Self::with_delays(&DAEMON_DELAYS)
    }

    /// A single attempt, for a request whose unknown outcome a retry must not chase
    #[must_use]
    pub const fn once() -> Self {
        Self { delays: Vec::new() }
    }

    fn with_delays(delays: &[Duration]) -> Self {
        let test_delay = std::env::var(TEST_DELAY_MS_ENV)
            .ok()
            .and_then(|millis| millis.trim().parse().ok())
            .map(Duration::from_millis);
        let delays = match test_delay {
            Some(delay) => vec![delay; delays.len()],
            None => delays.to_vec(),
        };
        Self { delays }
    }

    /// How many attempts the schedule makes at most
    #[must_use]
    pub fn attempts(&self) -> usize {
        self.delays.len() + 1
    }

    /// Run `attempt` until it succeeds, fails with an error `retries` does not
    /// accept, or the schedule ends, and return its last result
    ///
    /// `on_retry` hears each error that is retried and the wait before the
    /// next attempt. The caller must hand every attempt the same request
    ///
    /// # Errors
    ///
    /// The last attempt's error
    pub async fn run<T, F, Fut>(
        &self,
        retries: impl Fn(&AppError) -> bool,
        mut on_retry: impl FnMut(&AppError, Duration),
        mut attempt: F,
    ) -> Result<T, AppError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, AppError>>,
    {
        let mut delays = self.delays.iter();
        loop {
            let error = match attempt().await {
                Err(error) if retries(&error) => error,
                result => return result,
            };
            let Some(delay) = delays.next() else {
                return Err(error);
            };
            on_retry(&error, *delay);
            tokio::time::sleep(*delay).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::{BusyRetry, busy};
    use crate::error::AppError;

    fn instant(attempts: usize) -> BusyRetry {
        BusyRetry {
            delays: vec![std::time::Duration::ZERO; attempts - 1],
        }
    }

    #[tokio::test]
    async fn retries_busy_until_success_and_stops_at_the_end_of_the_schedule() {
        let calls = AtomicUsize::new(0);
        let mut heard = Vec::new();
        let result = instant(4)
            .run(
                busy,
                |error, _| heard.push(error.code()),
                || async {
                    match calls.fetch_add(1, Ordering::Relaxed) {
                        0 | 1 => Err(AppError::DaemonBusy),
                        _ => Ok("sent"),
                    }
                },
            )
            .await;
        assert_eq!(result.unwrap(), "sent");
        assert_eq!(calls.load(Ordering::Relaxed), 3);
        assert_eq!(heard, ["daemon_busy", "daemon_busy"]);

        let calls = AtomicUsize::new(0);
        let result: Result<(), _> = instant(4)
            .run(
                busy,
                |_, _| {},
                || async {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Err(AppError::DaemonBusy)
                },
            )
            .await;
        assert!(matches!(result, Err(AppError::DaemonBusy)));
        assert_eq!(calls.load(Ordering::Relaxed), 4);
    }

    #[tokio::test]
    async fn returns_an_error_it_does_not_retry_at_once() {
        let calls = AtomicUsize::new(0);
        let result: Result<(), _> = instant(4)
            .run(
                busy,
                |_, _| {},
                || async {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Err(AppError::Internal {
                        message: "boom".into(),
                    })
                },
            )
            .await;
        assert!(matches!(result, Err(AppError::Internal { .. })));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(BusyRetry::once().attempts(), 1);
    }
}

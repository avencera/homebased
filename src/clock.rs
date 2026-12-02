//! Wall-clock time for code that simulation tests drive
//!
//! The queue actor, the store, and the event senders read the time through
//! [`Clock`]. The daemon always uses [`Clock::System`]. Simulation tests use
//! [`Clock::Tokio`], whose wall time moves with tokio's clock, so a test on a
//! paused runtime controls both the timers and every stored timestamp, and a
//! seed replays the same run

use chrono::{DateTime, Utc};

/// Source of the current wall-clock time
#[derive(Debug, Clone, Copy, Default)]
pub enum Clock {
    /// The host's real clock
    #[default]
    System,
    /// `origin` plus the time tokio's clock has moved since `start`
    ///
    /// On a runtime with paused time this only moves when the runtime
    /// advances it, so it never depends on the host's clock or load
    Tokio {
        /// Wall time at `start`
        origin: DateTime<Utc>,
        /// Tokio instant that maps to `origin`
        start: tokio::time::Instant,
    },
}

impl Clock {
    /// A clock that reads `origin` now and then follows tokio's clock
    #[must_use]
    pub fn following_tokio(origin: DateTime<Utc>) -> Self {
        Self::Tokio {
            origin,
            start: tokio::time::Instant::now(),
        }
    }

    /// The current wall-clock time
    #[must_use]
    pub fn now(&self) -> DateTime<Utc> {
        match self {
            Self::System => Utc::now(),
            Self::Tokio { origin, start } => {
                let elapsed = tokio::time::Instant::now().saturating_duration_since(*start);
                // a test never runs long enough for this to overflow
                *origin + chrono::Duration::from_std(elapsed).unwrap_or(chrono::Duration::MAX)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::TimeZone;

    use super::Clock;

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_tokio_clock_moves_only_with_paused_time() {
        let origin = chrono::Utc.with_ymd_and_hms(2030, 1, 1, 0, 0, 0).unwrap();
        let clock = Clock::following_tokio(origin);
        assert_eq!(clock.now(), origin);
        tokio::time::sleep(Duration::from_secs(90 * 60)).await;
        assert_eq!(clock.now(), origin + chrono::Duration::minutes(90));
    }
}

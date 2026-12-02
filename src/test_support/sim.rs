//! Seeded simulation runs: which seeds run, a deterministic RNG, and the
//! replay command a failure prints
//!
//! Each seed runs on its own current-thread tokio runtime with paused time,
//! so timers fire in a fixed order and simulated hours cost nothing. Pick the
//! seeds with environment variables:
//!
//! - `HOMEBASED_SIM_SEED=<n>` replays one seed
//! - `HOMEBASED_SIM_SEEDS=<count>` sweeps `count` seeds from
//!   `HOMEBASED_SIM_START` (default 0)
//!
//! Without either, a test runs its fixed seed set

use std::future::Future;
use std::ops::Range;
use std::panic::AssertUnwindSafe;

/// SplitMix64: small, fast, and the same on every platform
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A value in `0..bound`; `bound` must be positive
    pub(crate) fn below(&mut self, bound: u64) -> u64 {
        self.next_u64() % bound
    }

    /// True `percent` times in a hundred
    pub(crate) fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    /// A value in `range`, which must not be empty
    pub(crate) fn range(&mut self, range: Range<u64>) -> u64 {
        range.start + self.below(range.end - range.start)
    }

    /// One item of `items`, or `None` when it is empty
    pub(crate) fn pick<'a, T>(&mut self, items: &'a [T]) -> Option<&'a T> {
        if items.is_empty() {
            return None;
        }
        let index = usize::try_from(self.below(items.len() as u64)).ok()?;
        items.get(index)
    }
}

/// A temporary directory for one seed's database, in memory where the host
/// has `/dev/shm`, since each commit's fsync is most of a seed's run time
pub(crate) fn scratch_dir() -> Result<tempfile::TempDir, String> {
    let shm = std::path::Path::new("/dev/shm");
    let dir = if shm.is_dir() {
        tempfile::tempdir_in(shm)
    } else {
        tempfile::tempdir()
    };
    dir.map_err(|error| format!("simulation directory: {error}"))
}

/// The seeds to run: a replayed seed, a sweep, or `fixed`
pub(crate) fn seeds(fixed: Range<u64>) -> Vec<u64> {
    let read = |name: &str| {
        std::env::var(name).ok().map(|value| {
            value
                .parse::<u64>()
                .unwrap_or_else(|_| panic!("{name} is not a number"))
        })
    };
    if let Some(seed) = read("HOMEBASED_SIM_SEED") {
        return vec![seed];
    }
    if let Some(count) = read("HOMEBASED_SIM_SEEDS") {
        let start = read("HOMEBASED_SIM_START").unwrap_or(0);
        return (start..start.saturating_add(count)).collect();
    }
    fixed.collect()
}

/// Run `run` once per seed on a fresh paused current-thread runtime
///
/// A seed whose run returns an error or panics fails the test with the seed
/// and the command that replays it. `test` is the test's path inside the
/// library, such as `daemon::actors::queue::tests::sim::queue_simulation`
pub(crate) fn run_seeds<F, Fut>(test: &str, seeds: &[u64], run: F)
where
    F: Fn(u64) -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    for &seed in seeds {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap_or_else(|error| panic!("simulation runtime: {error}"));
        let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| runtime.block_on(run(seed))));
        // actors and tasks still on the runtime must not outlive this seed
        runtime.shutdown_background();
        let failure = match outcome {
            Ok(Ok(())) => continue,
            Ok(Err(message)) => message,
            Err(panic) => panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
                .unwrap_or_else(|| "panicked".into()),
        };
        panic!("{}", failure_report(test, seed, &failure));
    }
}

/// The message a failed seed prints
pub(crate) fn failure_report(test: &str, seed: u64, failure: &str) -> String {
    format!(
        "simulation {test} failed at seed {seed}: {failure}\n\
         replay: HOMEBASED_SIM_SEED={seed} cargo test --lib {test} -- --exact --nocapture"
    )
}

#[cfg(test)]
mod tests {
    use super::{Rng, failure_report};

    #[test]
    fn a_seed_gives_the_same_sequence_every_time() {
        let draw = |seed| {
            let mut rng = Rng::new(seed);
            (0..4).map(|_| rng.below(1000)).collect::<Vec<_>>()
        };
        assert_eq!(draw(7), draw(7));
        assert_ne!(draw(7), draw(8));
    }

    #[test]
    fn a_failure_names_its_seed_and_replay_command() {
        let report = failure_report("a::b", 42, "boom");
        assert_eq!(
            report,
            "simulation a::b failed at seed 42: boom\n\
             replay: HOMEBASED_SIM_SEED=42 cargo test --lib a::b -- --exact --nocapture"
        );
    }
}

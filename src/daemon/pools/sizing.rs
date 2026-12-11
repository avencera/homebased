//! How many machines a pool asks for, from one moment of its class
//!
//! Sizing counts ready jobs of the pool's class and the free slots its
//! machines offer. Placement moves a job from the first set into the second,
//! so the coordinator holds the class in [`PlacementLocks`] while it places
//! and while it sizes: the two reads then see the class with no placement
//! half done

use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::daemon::keyed_locks::{KeyedGuard, KeyedLocks};
use crate::error::AppError;
use crate::pool::{ComingSlots, PoolReach};
use crate::queue::ci::JobClass;

/// The coordinator's CI placement sections, one per job class: moving a
/// ready CI job of a class into its slot, from marking it placed through
/// the send, and sizing the class's pools run one at a time
///
/// Placing a job changes only its own class's ready jobs and free slots, so
/// different classes never wait on each other
#[derive(Clone, Default)]
pub(crate) struct PlacementLocks(KeyedLocks<JobClass>);

impl PlacementLocks {
    /// Wait for `class` and hold it until the guard drops
    pub(crate) async fn hold(&self, class: JobClass) -> KeyedGuard<JobClass> {
        self.0.lock(class).await
    }
}

/// What sizing reads, so a simulation can drive it with an in-memory Fleet
pub(super) trait SizingReads {
    /// How sizing asks a joined machine for its free slots
    type Machine;

    /// Kill limits of the ready jobs of the pool's class that have no slot
    async fn ready_kills(&self) -> Result<Vec<Duration>, AppError>;

    /// Free slots of the pool's class `machine` offers now
    async fn free_slots(&self, machine: &Self::Machine) -> u32;
}

/// One machine the pool has, as sizing counts its slots
pub(super) enum LiveSlots<M> {
    /// Requested or booting: every slot it will offer is coming
    Coming {
        /// When cloudlease deletes it; `None` while its create has no lease
        ends_at: Option<DateTime<Utc>>,
    },
    /// Joined: it says how many slots are free
    Joined {
        /// Where to ask
        machine: M,
        /// When cloudlease deletes it
        ends_at: Option<DateTime<Utc>>,
    },
}

/// Slots per machine, and how many more machines the pool may have
#[derive(Debug, Clone, Copy)]
pub(super) struct SizingLimits {
    pub(super) slots: u32,
    pub(super) room: u32,
}

/// How many machines to ask for now: ready jobs with no slot that a new
/// machine could run to their kill limit, less the slots of machines still
/// booting and free slots on joined ones, within the pool's limit
pub(super) async fn wanted_machines<R: SizingReads>(
    reads: &R,
    locks: &PlacementLocks,
    class: &JobClass,
    reach: &PoolReach,
    live: &[LiveSlots<R::Machine>],
    limits: SizingLimits,
) -> Result<u32, AppError> {
    // no job moves from ready into a slot while this reads. Ready jobs are
    // read first: a job that ends meanwhile only frees a slot the second
    // read then sees, and a job its end makes ready waits one pass
    let _placing = locks.hold(class.clone()).await;
    // a job only a machine the pool has can run waits for its slot; a new
    // machine would idle out without it
    let kills: Vec<Duration> = reads
        .ready_kills()
        .await?
        .into_iter()
        .filter(|kill| reach.new_machine_can_run(*kill))
        .collect();
    // checked first so an idle pool asks its machines nothing
    if kills.is_empty() {
        return Ok(0);
    }
    let slots = limits.slots.max(1);
    let mut coming = Vec::with_capacity(live.len());
    for machine in live {
        coming.push(match machine {
            LiveSlots::Coming { ends_at } => ComingSlots {
                ends_at: *ends_at,
                free: slots,
            },
            LiveSlots::Joined { machine, ends_at } => ComingSlots {
                ends_at: *ends_at,
                free: reads.free_slots(machine).await,
            },
        });
    }
    // a free slot on a machine that ends before a job's kill limit does not
    // take the job, so it must not stand in for a new machine
    let missing = reach.jobs_without_slot(kills, coming);
    Ok(missing.div_ceil(slots).min(limits.room))
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::time::Duration;

    use chrono::Utc;
    use uuid::Uuid;

    use super::{LiveSlots, PlacementLocks, SizingLimits, SizingReads, wanted_machines};
    use crate::error::AppError;
    use crate::pool::{
        ComingSlots, DEFAULT_IDLE_LIMIT, DEFAULT_JOB_RETRIES, DEFAULT_MIN_FREE_DISK_GIB,
        DEFAULT_STALL_AFTER, Pool, PoolReach, PoolSettings, PoolState,
    };
    use crate::queue::ci::{JobClass, SlotCapacity};
    use crate::test_support::sim::{Rng, run_seeds, seeds};

    const TEST: &str = "daemon::pools::sizing::tests::sizing_sees_no_half_done_placement";
    const MACHINES: usize = 3;
    const CAPACITY: u32 = 2;
    const KILL: Duration = Duration::from_secs(10 * 60);
    const ROUNDS: usize = 40;
    const ROOM: u32 = 8;

    /// One pool's class on an in-memory Fleet
    #[derive(Debug, Default)]
    struct Class {
        ready: u32,
        running: [u32; MACHINES],
        /// Jobs placed and on their way to a machine: no longer ready, not
        /// yet in the machine's slot count
        sending: [u32; MACHINES],
    }

    impl Class {
        fn free(&self, machine: usize) -> u32 {
            CAPACITY - self.running[machine] - self.sending[machine]
        }

        /// Machines the class needs with every placement finished
        fn needed(&self, reach: &PoolReach) -> u32 {
            let coming = (0..MACHINES)
                .map(|machine| ComingSlots {
                    ends_at: None,
                    free: self.free(machine),
                })
                .collect();
            let kills = vec![KILL; self.ready as usize];
            reach
                .jobs_without_slot(kills, coming)
                .div_ceil(CAPACITY)
                .min(ROOM)
        }
    }

    struct Sim {
        class: RefCell<Class>,
        rng: RefCell<Rng>,
        /// What the class needed when sizing read its ready jobs
        needed_at_read: RefCell<Option<u32>>,
        reach: PoolReach,
    }

    impl Sim {
        /// A seeded wait of up to 20 ms, as a store call or a peer answer
        async fn latency(&self) {
            let millis = self.rng.borrow_mut().below(20);
            tokio::time::sleep(Duration::from_millis(millis)).await;
        }

        /// Placement as `ci_api::place_ready` does it: read slots, then hold
        /// the class while it marks the job placed and sends it to the machine
        async fn place(&self, locks: &PlacementLocks, class: &JobClass) {
            self.latency().await;
            let target = {
                let class = self.class.borrow();
                (class.ready > 0)
                    .then(|| (0..MACHINES).find(|machine| class.free(*machine) > 0))
                    .flatten()
            };
            let Some(machine) = target else {
                return;
            };
            let _placing = locks.hold(class.clone()).await;
            {
                let mut class = self.class.borrow_mut();
                class.ready -= 1;
                class.sending[machine] += 1;
            }
            self.latency().await;
            let mut class = self.class.borrow_mut();
            class.sending[machine] -= 1;
            class.running[machine] += 1;
        }
    }

    impl SizingReads for Sim {
        type Machine = usize;

        async fn ready_kills(&self) -> Result<Vec<Duration>, AppError> {
            self.latency().await;
            let class = self.class.borrow();
            *self.needed_at_read.borrow_mut() = Some(class.needed(&self.reach));
            Ok(vec![KILL; class.ready as usize])
        }

        async fn free_slots(&self, machine: &usize) -> u32 {
            self.latency().await;
            // a machine counts a job once it lands, not while it is sent
            let class = self.class.borrow();
            CAPACITY - class.running[*machine]
        }
    }

    fn open_pool() -> Pool {
        let deadline_at = Utc::now() + chrono::Duration::hours(6);
        Pool {
            name: "afv".parse().unwrap(),
            settings: PoolSettings {
                machine_class: "do-c16".parse().unwrap(),
                max_machines: 8,
                deadline_at,
                slots: SlotCapacity::default(),
                idle_limit: DEFAULT_IDLE_LIMIT,
                stall_after: DEFAULT_STALL_AFTER,
                min_free_disk_gib: DEFAULT_MIN_FREE_DISK_GIB,
                env_file: None,
                spend_cap_cents: None,
                job_retries: DEFAULT_JOB_RETRIES,
                setup: None,
            },
            run_request: Uuid::now_v7(),
            run: None,
            state: PoolState::Open,
            created_at: deadline_at - chrono::Duration::hours(6),
            last_error: None,
            create_failures: None,
            cost: None,
        }
    }

    /// Placement and sizing race on seeded latencies while jobs arrive and
    /// end; every sizing pass must ask for the machines the class needed at
    /// one moment with no placement half done
    async fn simulate(seed: u64) -> Result<(), String> {
        let pool = open_pool();
        let sim = Sim {
            class: RefCell::new(Class::default()),
            rng: RefCell::new(Rng::new(seed)),
            needed_at_read: RefCell::new(None),
            reach: PoolReach::new(&pool, &[], Utc::now()),
        };
        let locks = PlacementLocks::default();
        let class = pool.name.class().clone();
        let live: Vec<LiveSlots<usize>> = (0..MACHINES)
            .map(|machine| LiveSlots::Joined {
                machine,
                ends_at: None,
            })
            .collect();
        let limits = SizingLimits {
            slots: CAPACITY,
            room: ROOM,
        };
        for round in 0..ROUNDS {
            {
                let mut rng = sim.rng.borrow_mut();
                let mut class = sim.class.borrow_mut();
                class.ready += u32::try_from(rng.below(3)).unwrap_or(0);
                // jobs end only between rounds, so each pass has one right answer
                for running in &mut class.running {
                    if *running > 0 && rng.chance(40) {
                        *running -= 1;
                    }
                }
            }
            let placing = async {
                for _ in 0..2 {
                    sim.place(&locks, &class).await;
                }
            };
            let sizing = async {
                sim.latency().await;
                wanted_machines(&sim, &locks, &class, &sim.reach, &live, limits).await
            };
            let ((), wanted) = tokio::join!(placing, sizing);
            let wanted = wanted.map_err(|error| error.to_string())?;
            let needed = sim
                .needed_at_read
                .borrow_mut()
                .take()
                .ok_or("sizing never read the ready jobs")?;
            if wanted != needed {
                return Err(format!(
                    "round {round}: sizing asked for {wanted} machines, the class needed {needed}"
                ));
            }
        }
        Ok(())
    }

    #[test]
    fn sizing_sees_no_half_done_placement() {
        run_seeds(TEST, &seeds(0..64), simulate);
    }
}

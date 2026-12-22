//! The time that the jobs follow: the system's, and one that a test moves.

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant, SystemTime},
};

use pravel::BoxFuture;
use tokio::{
    sync::{oneshot, watch},
    time::timeout,
};

use crate::ScheduleError;

/// How long `SystemClock` sleeps at most, so that a changed system time is noticed.
const LONGEST_SLEEP: Duration = Duration::from_secs(60);

/// How long `MockClock::advance` waits for an application to wait on the clock.
const SERVING_WAIT: Duration = Duration::from_secs(5);

/// The time that the jobs follow. Provided by `ScheduleModule`; a test replaces it with [`MockClock`].
pub trait ScheduleClock: Send + Sync + 'static {
    /// Returns the time of day, for cron jobs.
    fn now(&self) -> SystemTime;
    /// Returns the time since the clock was made, which never goes back, for intervals and timeouts.
    fn elapsed(&self) -> Duration;
    /// Waits for `duration` or less: the caller looks at the time again.
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()>;
}

/// The clock of the system. Sleeps 60 seconds at most, so that a changed system time is noticed.
pub struct SystemClock {
    started: Instant,
}

impl SystemClock {
    /// Creates a clock whose `elapsed` starts at zero now.
    pub fn new() -> Self {
        Self {
            started: Instant::now(),
        }
    }
}

impl Default for SystemClock {
    /// Creates a clock whose `elapsed` starts at zero now.
    fn default() -> Self {
        Self::new()
    }
}

impl ScheduleClock for SystemClock {
    /// Returns the time of day of the system.
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }

    /// Returns the time since `new`, on the monotonic clock.
    fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }

    /// Sleeps for `duration`, but for 60 seconds at most.
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration.min(LONGEST_SLEEP)))
    }
}

/// Someone who waits for the clock to reach a time.
struct Sleeper {
    deadline: Duration,
    wake: oneshot::Sender<()>,
}

/// What a `MockClock` knows.
struct MockState {
    now: SystemTime,
    elapsed: Duration,
    sleepers: Vec<Sleeper>,
}

/// The state of a mock clock, and how many times someone has started to wait for it.
struct MockInner {
    state: Mutex<MockState>,
    waits: watch::Sender<u64>,
}

/// A clock that moves only when told (a test double for the clock of `ScheduleModule`).
#[derive(Clone)]
pub struct MockClock {
    inner: Arc<MockInner>,
}

impl MockClock {
    /// Creates a clock that stands at `now`.
    pub fn new(now: SystemTime) -> Self {
        Self {
            inner: Arc::new(MockInner {
                state: Mutex::new(MockState {
                    now,
                    elapsed: Duration::ZERO,
                    sleepers: Vec::new(),
                }),
                waits: watch::channel(0).0,
            }),
        }
    }

    /// Locks the state. Poison is ignored.
    fn state(&self) -> MutexGuard<'_, MockState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Moves forward, stopping at every due time on the way, and returns when each run that became due has
    /// started. Fails with `NotServing` when no application waits on the clock within 5 seconds of real time.
    pub async fn advance(&self, by: Duration) -> Result<(), ScheduleError> {
        let target = self.state().elapsed.saturating_add(by);
        // Lets the jobs look at the registry first, so that a change made just before this call is seen.
        self.kick(None).await?;
        loop {
            self.wait_for_sleeper().await?;
            let before = {
                let mut state = self.state();
                state.sleepers.retain(|sleeper| !sleeper.wake.is_closed());
                let earliest = state
                    .sleepers
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, sleeper)| sleeper.deadline)
                    .map(|(position, sleeper)| (position, sleeper.deadline));
                match earliest {
                    Some((position, deadline)) if deadline <= target => {
                        let passed = deadline.saturating_sub(state.elapsed);
                        state.elapsed = state.elapsed.max(deadline);
                        state.now += passed;
                        let sleeper = state.sleepers.swap_remove(position);
                        let before = *self.inner.waits.borrow();
                        // The sleeper may be gone since the check above; the loop then looks again.
                        let _ = sleeper.wake.send(());
                        before
                    }
                    _ => {
                        let passed = target.saturating_sub(state.elapsed);
                        state.elapsed = target.max(state.elapsed);
                        state.now += passed;
                        return Ok(());
                    }
                }
            };
            self.wait_until_waiting_again(before).await?;
        }
    }

    /// Sets the time of day without moving `elapsed`, as when the system time is changed by hand, and returns once
    /// the jobs have looked at the time again. Fails with `NotServing` when nothing waits on the clock.
    #[cfg(test)]
    pub(crate) async fn set_time(&self, now: SystemTime) -> Result<(), ScheduleError> {
        self.kick(Some(now)).await
    }

    /// Wakes everyone, after setting the time of day when `now` is given, and returns once someone waits again.
    async fn kick(&self, now: Option<SystemTime>) -> Result<(), ScheduleError> {
        self.wait_for_sleeper().await?;
        let before = {
            let mut state = self.state();
            if let Some(now) = now {
                state.now = now;
            }
            let before = *self.inner.waits.borrow();
            for sleeper in std::mem::take(&mut state.sleepers) {
                // A sleeper that is gone needs no wake.
                let _ = sleeper.wake.send(());
            }
            before
        };
        self.wait_until_waiting_again(before).await
    }

    /// Waits until someone sleeps on the clock. Fails with `NotServing` after five seconds.
    async fn wait_for_sleeper(&self) -> Result<(), ScheduleError> {
        let mut waits = self.inner.waits.subscribe();
        let found = async {
            loop {
                {
                    let mut state = self.state();
                    state.sleepers.retain(|sleeper| !sleeper.wake.is_closed());
                    if !state.sleepers.is_empty() {
                        return;
                    }
                }
                if waits.changed().await.is_err() {
                    return;
                }
            }
        };
        timeout(SERVING_WAIT, found)
            .await
            .map_err(|_| ScheduleError::NotServing)
    }

    /// Waits until someone has started to sleep again after `before` sleeps were counted.
    async fn wait_until_waiting_again(&self, before: u64) -> Result<(), ScheduleError> {
        let mut waits = self.inner.waits.subscribe();
        let seen = waits.wait_for(|waits| *waits > before);
        match timeout(SERVING_WAIT, seen).await {
            Ok(_) => Ok(()),
            Err(_) => Err(ScheduleError::NotServing),
        }
    }
}

impl ScheduleClock for MockClock {
    /// Returns the time that the clock stands at.
    fn now(&self) -> SystemTime {
        self.state().now
    }

    /// Returns how far the clock has been moved.
    fn elapsed(&self) -> Duration {
        self.state().elapsed
    }

    /// Waits until the clock has been moved by `duration`.
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        if duration.is_zero() {
            return Box::pin(std::future::ready(()));
        }
        let (wake, woken) = oneshot::channel();
        {
            let mut state = self.state();
            let deadline = state.elapsed.saturating_add(duration);
            state.sleepers.push(Sleeper { deadline, wake });
            // Counted under the lock, so that whoever reads the count there has seen every sleeper.
            self.inner.waits.send_modify(|waits| *waits += 1);
        }
        Box::pin(async move {
            let _ = woken.await;
        })
    }
}

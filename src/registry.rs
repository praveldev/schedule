//! The jobs of an application (`SchedulerRegistry`), what each of them knows, and how a run starts.

use std::{
    fmt,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use pravel::{AppError, Exception, Outcome};
use tokio::{
    sync::{Notify, watch},
    task::JoinHandle,
};

use crate::{
    ScheduleClock, ScheduleKind,
    schedule::{DeclaredJob, JobFn, Schedule, Spec, Timing, erase},
};

/// How long the driver waits when no job is due soon. The system clock wakes it earlier to read the time again.
const IDLE: Duration = Duration::from_secs(3600);

/// Locks a mutex. Poison is ignored: a panic in a run must not take the registry with it.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The kind of a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobKind {
    /// Runs on a cron expression (`@Cron`).
    Cron,
    /// Runs every period (`@Interval`).
    Interval,
    /// Runs once (`@Timeout`).
    Timeout,
}

/// Why the registry refused a call.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleError {
    /// A job of that name exists already.
    Duplicate(String),
    /// There is no job of that name.
    NotFound(String),
    /// The schedule is wrong: the text says how.
    Invalid(String),
    /// No application is running the jobs: a `MockClock` was moved with nothing waiting on it.
    NotServing,
}

impl fmt::Display for ScheduleError {
    /// Writes the text of the error.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Duplicate(name) => write!(f, "the job `{name}` exists already"),
            Self::NotFound(name) => write!(f, "there is no job `{name}`"),
            Self::Invalid(reason) => f.write_str(reason),
            Self::NotServing => f.write_str("no application is running the jobs"),
        }
    }
}

impl std::error::Error for ScheduleError {}

/// When a job is due next.
#[derive(Clone, Copy)]
enum Next {
    /// A time of day, for cron jobs.
    Wall(SystemTime),
    /// A time of the monotonic clock, for intervals and timeouts.
    Mono(Duration),
}

/// What changes about a job.
struct JobState {
    /// Whether the job is started: it runs when its time comes.
    started: bool,
    next: Option<Next>,
    last: Option<SystemTime>,
    /// Set when the job left the registry.
    gone: bool,
}

/// One job.
pub(crate) struct Job {
    pub(crate) name: String,
    /// `Class::method`, for messages; the name for a job added at run time.
    handler: String,
    timing: Timing,
    wait: bool,
    run: JobFn,
    state: Mutex<JobState>,
    /// The runs going now.
    running: AtomicUsize,
}

/// Where the application stands.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Before the server starts: jobs are stored.
    Waiting,
    /// The driver runs the jobs.
    Serving,
    /// Shutting down: nothing starts any more.
    Closed,
}

/// The jobs, and how far the application is.
struct Registered {
    jobs: Vec<Arc<Job>>,
    phase: Phase,
}

/// What the registry, its handles and the server share.
pub(crate) struct Shared {
    clock: Arc<dyn ScheduleClock>,
    registered: Mutex<Registered>,
    /// Tells the driver that something changed.
    pub(crate) wake: Notify,
    /// How many runs are going, `fire` included.
    running: watch::Sender<usize>,
}

/// A run that is going. Counts for the drain, and for `wait_for_idle`.
struct RunGuard {
    shared: Arc<Shared>,
    job: Arc<Job>,
}

impl RunGuard {
    /// Counts a run.
    fn new(shared: &Arc<Shared>, job: &Arc<Job>) -> Self {
        job.running.fetch_add(1, Ordering::SeqCst);
        shared.running.send_modify(|count| *count += 1);
        lock(&job.state).last = Some(shared.clock.now());
        Self {
            shared: shared.clone(),
            job: job.clone(),
        }
    }

    /// Runs the job in a task of its own, so that a panic is an error like any other (SC-R14). The guard stays with
    /// the run, also when nobody waits for the handle. A `scheduled` run logs its error, and a timeout leaves the
    /// registry after it (SC-R11).
    fn launch(self, scheduled: bool) -> JoinHandle<Result<(), Exception>> {
        tokio::spawn(async move {
            let run = self.job.run.clone();
            let result = match tokio::spawn(async move { run().await }).await {
                Ok(result) => result,
                Err(error) => Err(Exception::from(error)),
            };
            if scheduled {
                if let Err(error) = &result {
                    tracing::error!("job `{}` failed: {error}", self.job.name);
                }
                if matches!(self.job.timing, Timing::Timeout(_)) {
                    lock(&self.shared.registered)
                        .jobs
                        .retain(|job| !Arc::ptr_eq(job, &self.job));
                }
            }
            result
        })
    }
}

impl Drop for RunGuard {
    /// Stops counting the run.
    fn drop(&mut self) {
        self.job.running.fetch_sub(1, Ordering::SeqCst);
        self.shared
            .running
            .send_modify(|count| *count = count.saturating_sub(1));
    }
}

impl Shared {
    /// Creates the shared state of a registry that follows `clock`.
    pub(crate) fn new(clock: Arc<dyn ScheduleClock>) -> Arc<Self> {
        Arc::new(Self {
            clock,
            registered: Mutex::new(Registered {
                jobs: Vec::new(),
                phase: Phase::Waiting,
            }),
            wake: Notify::new(),
            running: watch::channel(0).0,
        })
    }

    /// Returns the clock.
    pub(crate) fn clock(&self) -> &Arc<dyn ScheduleClock> {
        &self.clock
    }

    /// Computes when a job is due, counting from now.
    fn first_due(&self, job: &Job) -> Option<Next> {
        match &job.timing {
            Timing::Cron(plan) => plan.next_after(self.clock.now()).map(Next::Wall),
            Timing::Interval(period) => Some(Next::Mono(self.clock.elapsed() + *period)),
            Timing::Timeout(delay) => Some(Next::Mono(self.clock.elapsed() + *delay)),
        }
    }

    /// Checks a declaration and stores the job. `fixed` is the name of a job added at run time. Fails when the
    /// schedule is wrong or the name is taken.
    fn store(
        &self,
        fixed: Option<String>,
        handler: &str,
        spec: &Spec,
        run: JobFn,
    ) -> Result<Arc<Job>, StoreError> {
        let timing = Timing::check(spec, self.clock.now()).map_err(StoreError::Invalid)?;
        let mut registered = lock(&self.registered);
        let name = match (fixed, &spec.name) {
            (Some(fixed), _) => fixed,
            (None, Some(given)) => given.clone(),
            (None, None) => unique_name(&registered.jobs, handler),
        };
        if let Some(existing) = registered.jobs.iter().find(|job| job.name == name) {
            return Err(StoreError::Taken(name, existing.handler.clone()));
        }
        tracing::info!("Scheduled {{{name}, {}}}", timing.describe());
        let job = Arc::new(Job {
            name,
            handler: handler.to_owned(),
            timing,
            wait: spec.wait,
            run,
            state: Mutex::new(JobState {
                started: !spec.disabled,
                next: None,
                last: None,
                gone: false,
            }),
            running: AtomicUsize::new(0),
        });
        if registered.phase == Phase::Serving {
            self.schedule(&job);
        }
        registered.jobs.push(job.clone());
        drop(registered);
        self.wake.notify_one();
        Ok(job)
    }

    /// Sets the first due time of a started job.
    fn schedule(&self, job: &Job) {
        let first = self.first_due(job);
        let mut state = lock(&job.state);
        if state.started && state.next.is_none() {
            state.next = first;
        }
    }

    /// Takes the jobs that `ScheduleModule` collected (`getProviders` of the explorer). Fails with
    /// `InvalidHandler` for the first one that is wrong.
    pub(crate) fn register(&self, declared: &[Arc<DeclaredJob>]) -> Result<(), AppError> {
        for job in declared {
            let stored = self.store(None, job.handler, &job.spec, job.run.clone());
            stored.map_err(|error| AppError::invalid_handler(job.handler, error.text()))?;
        }
        Ok(())
    }

    /// Starts the clock of every started job: the server has started.
    pub(crate) fn begin_serving(&self) {
        let jobs = {
            let mut registered = lock(&self.registered);
            if registered.phase != Phase::Waiting {
                return;
            }
            registered.phase = Phase::Serving;
            registered.jobs.clone()
        };
        for job in &jobs {
            self.schedule(job);
        }
        self.wake.notify_one();
    }

    /// Stops new runs (SC-R18).
    pub(crate) fn close(&self) {
        lock(&self.registered).phase = Phase::Closed;
        self.wake.notify_one();
    }

    /// Drops the jobs (SC-R19), and with them what they hold.
    pub(crate) fn clear(&self) {
        let jobs = std::mem::take(&mut lock(&self.registered).jobs);
        for job in &jobs {
            lock(&job.state).gone = true;
        }
    }

    /// Waits until no run is going.
    pub(crate) async fn idle(&self) {
        let mut count = self.running.subscribe();
        // The sender lives in `self`, so this cannot fail.
        let _ = count.wait_for(|count| *count == 0).await;
    }

    /// Starts every run that is due, and returns how long until the next one.
    pub(crate) fn fire_due(self: &Arc<Self>) -> Duration {
        let jobs = {
            let registered = lock(&self.registered);
            if registered.phase != Phase::Serving {
                return IDLE;
            }
            registered.jobs.clone()
        };
        let (now, elapsed) = (self.clock.now(), self.clock.elapsed());
        let mut wait = IDLE;
        for job in &jobs {
            let mut state = lock(&job.state);
            if !state.started || state.gone {
                continue;
            }
            let (fire, next) = due(job, state.next, now, elapsed);
            state.next = next;
            if matches!(job.timing, Timing::Timeout(_)) && fire {
                // It stays in the registry until the run is over.
                state.started = false;
                state.gone = true;
            }
            let until = match next {
                Some(Next::Wall(at)) => at.duration_since(now).unwrap_or_default(),
                Some(Next::Mono(at)) => at.saturating_sub(elapsed),
                None => IDLE,
            };
            wait = wait.min(until);
            drop(state);
            if fire {
                self.start_run(job);
            }
        }
        wait
    }

    /// Starts one run in a task of its own, unless the job waits for the previous one (SC-R8) or the application
    /// has begun to stop.
    fn start_run(self: &Arc<Self>, job: &Arc<Job>) {
        if job.wait && job.running.load(Ordering::SeqCst) > 0 {
            tracing::debug!(
                "job `{}` is skipped: the previous run is not done",
                job.name
            );
            return;
        }
        // Held until the run is counted, so that no run starts after `close` has returned.
        let registered = lock(&self.registered);
        if registered.phase == Phase::Serving {
            // The run reports for itself; the handle is not needed.
            drop(RunGuard::new(self, job).launch(true));
        }
    }
}

/// Why a job was not stored.
enum StoreError {
    Invalid(String),
    /// The name is taken, by the job of this handler.
    Taken(String, String),
}

impl StoreError {
    /// Returns the text that goes into `AppError::InvalidHandler`.
    fn text(&self) -> String {
        match self {
            Self::Invalid(reason) => reason.clone(),
            Self::Taken(name, owner) => format!("the job `{name}` exists already, as `{owner}`"),
        }
    }
}

/// Finds a name for a job that was not named: `handler`, then `handler (2)`, `handler (3)` (SC-R2).
fn unique_name(jobs: &[Arc<Job>], handler: &str) -> String {
    let taken = |name: &str| jobs.iter().any(|job| job.name == name);
    if !taken(handler) {
        return handler.to_owned();
    }
    (2..)
        .map(|number| format!("{handler} ({number})"))
        .find(|name| !taken(name))
        .unwrap_or_else(|| handler.to_owned())
}

/// Decides whether a job runs now, and when it is due after that.
fn due(job: &Job, next: Option<Next>, now: SystemTime, elapsed: Duration) -> (bool, Option<Next>) {
    match (&job.timing, next) {
        (Timing::Cron(plan), Some(Next::Wall(at))) if at <= now => {
            let late = now.duration_since(at).unwrap_or_default();
            if late > plan.threshold {
                tracing::warn!(
                    "job `{}` was due {late:?} ago, which is more than its threshold: skipped",
                    job.name
                );
                (false, plan.next_after(now).map(Next::Wall))
            } else {
                // From now, not from `at`: the times that passed meanwhile are not made up for.
                (true, plan.next_after(now).map(Next::Wall))
            }
        }
        (Timing::Interval(period), Some(Next::Mono(at))) if at <= elapsed => {
            let period_ms = period.as_millis().max(1);
            let missed = (elapsed - at).as_millis() / period_ms;
            let step = u64::try_from(period_ms * (missed + 1)).unwrap_or(u64::MAX);
            (true, Some(Next::Mono(at + Duration::from_millis(step))))
        }
        (Timing::Timeout(_), Some(Next::Mono(at))) if at <= elapsed => (true, None),
        (_, next) => (false, next),
    }
}

/// The jobs of the application (`SchedulerRegistry`). Take it from `ScheduleModule`, which exports it.
pub struct SchedulerRegistry {
    pub(crate) shared: Arc<Shared>,
}

impl SchedulerRegistry {
    /// Adds a job at run time (`addCronJob`, `addInterval`, `addTimeout`). It starts at once, or with the
    /// application. Fails when the name is taken or the schedule is invalid. The name of `schedule`, if any, is
    /// ignored.
    pub fn add_job<K, F, Fut>(
        &self,
        name: impl Into<String>,
        schedule: Schedule<K>,
        run: F,
    ) -> Result<JobHandle, ScheduleError>
    where
        K: ScheduleKind,
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output: Outcome> + Send + 'static,
    {
        let name = name.into();
        let stored = self
            .shared
            .store(Some(name.clone()), &name, &schedule.spec, erase(run));
        match stored {
            Ok(job) => Ok(self.handle(job)),
            Err(StoreError::Taken(name, _)) => Err(ScheduleError::Duplicate(name)),
            Err(StoreError::Invalid(reason)) => Err(ScheduleError::Invalid(reason)),
        }
    }

    /// Returns a job (`getCronJob`). Fails when there is none of that name.
    pub fn get_job(&self, name: &str) -> Result<JobHandle, ScheduleError> {
        let registered = lock(&self.shared.registered);
        match registered.jobs.iter().find(|job| job.name == name) {
            Some(job) => Ok(self.handle(job.clone())),
            None => Err(ScheduleError::NotFound(name.to_owned())),
        }
    }

    /// Lists the jobs by name (`getCronJobs`, `getIntervals`, `getTimeouts`).
    pub fn get_jobs(&self) -> Vec<JobHandle> {
        let mut jobs = lock(&self.shared.registered).jobs.clone();
        jobs.sort_by(|left, right| left.name.cmp(&right.name));
        jobs.into_iter().map(|job| self.handle(job)).collect()
    }

    /// Tells whether a job of that name exists (`doesExist`).
    pub fn does_exist(&self, name: &str) -> bool {
        let registered = lock(&self.shared.registered);
        registered.jobs.iter().any(|job| job.name == name)
    }

    /// Stops and removes a job (`deleteCronJob`). A run that is going finishes. Fails when there is none.
    pub fn delete_job(&self, name: &str) -> Result<(), ScheduleError> {
        let mut registered = lock(&self.shared.registered);
        let Some(position) = registered.jobs.iter().position(|job| job.name == name) else {
            return Err(ScheduleError::NotFound(name.to_owned()));
        };
        let job = registered.jobs.remove(position);
        drop(registered);
        let mut state = lock(&job.state);
        state.started = false;
        state.gone = true;
        drop(state);
        self.shared.wake.notify_one();
        Ok(())
    }

    /// Waits until no job is running. For tests.
    pub async fn wait_for_idle(&self) {
        self.shared.idle().await;
    }

    /// Makes a handle on a job.
    fn handle(&self, job: Arc<Job>) -> JobHandle {
        JobHandle {
            job,
            shared: self.shared.clone(),
        }
    }
}

/// One job (`CronJob`). Cloning gives another handle on the same job.
#[derive(Clone)]
pub struct JobHandle {
    job: Arc<Job>,
    shared: Arc<Shared>,
}

impl JobHandle {
    /// Returns the name.
    pub fn name(&self) -> &str {
        &self.job.name
    }

    /// Returns the kind.
    pub fn kind(&self) -> JobKind {
        match self.job.timing {
            Timing::Cron(_) => JobKind::Cron,
            Timing::Interval(_) => JobKind::Interval,
            Timing::Timeout(_) => JobKind::Timeout,
        }
    }

    /// Returns when it runs next (`nextDate`), or `None` when it is stopped or the application is not serving.
    pub fn next_date(&self) -> Option<SystemTime> {
        if lock(&self.shared.registered).phase != Phase::Serving {
            return None;
        }
        let state = lock(&self.job.state);
        if state.gone || !state.started {
            return None;
        }
        match state.next? {
            Next::Wall(at) => Some(at),
            Next::Mono(at) => {
                Some(self.shared.clock.now() + at.saturating_sub(self.shared.clock.elapsed()))
            }
        }
    }

    /// Returns when the last run started (`lastDate`).
    pub fn last_date(&self) -> Option<SystemTime> {
        lock(&self.job.state).last
    }

    /// Tells whether a run is going (`isCallbackRunning`).
    pub fn is_running(&self) -> bool {
        self.job.running.load(Ordering::SeqCst) > 0
    }

    /// Starts a stopped job (`start`). Its time counts from now. Does nothing when it is started.
    pub fn start(&self) {
        {
            let mut state = lock(&self.job.state);
            if state.gone || state.started {
                return;
            }
            state.started = true;
        }
        // Read after `started` is set: `begin_serving` in between then finds the job started.
        if lock(&self.shared.registered).phase == Phase::Serving {
            self.shared.schedule(&self.job);
        }
        self.shared.wake.notify_one();
    }

    /// Stops it (`stop`). A run that is going finishes; the job stays in the registry.
    pub fn stop(&self) {
        let mut state = lock(&self.job.state);
        state.started = false;
        state.next = None;
        drop(state);
        self.shared.wake.notify_one();
    }

    /// Runs it now and waits for it (`fireOnTick`), whether it is started or not. Fails with the error of the job,
    /// which is not logged.
    pub async fn fire(&self) -> pravel::Result<()> {
        let run = RunGuard::new(&self.shared, &self.job).launch(false);
        run.await.map_err(Exception::from)?
    }
}

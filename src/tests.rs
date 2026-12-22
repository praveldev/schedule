//! The rules SC-R1 to SC-R20, with a clock that the test moves. Each test has a thread and a runtime of its own.

use std::{
    cell::RefCell,
    io,
    sync::{
        Arc, Once,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use jiff::{Timestamp, tz::TimeZone};
use pravel::{
    AppError, BoxFuture, ExecutionContext, Factory, OnApplicationBootstrap, ShutdownHandle,
    prelude::*,
};
use pravel_testing::Test;
use tokio::{
    sync::{Semaphore, mpsc},
    task::{JoinHandle, yield_now},
};

use crate::{
    CronExpression, JobHandle, JobKind, MockClock, Schedule, ScheduleClock, ScheduleError,
    ScheduleKind, ScheduleModule, SchedulerRegistry, cron, interval, schedule::system_zone,
    timeout,
};

// The log of a test

thread_local! {
    /// What the current thread has logged.
    static LOG: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Writes the log to the buffer of the thread that logs.
struct LogWriter;

impl io::Write for LogWriter {
    /// Appends to the buffer.
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        LOG.with(|log| log.borrow_mut().extend_from_slice(bytes));
        Ok(bytes.len())
    }

    /// Does nothing.
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Starts to record what this thread logs.
fn capture() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .without_time()
            .with_writer(|| LogWriter)
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    LOG.with(|log| log.borrow_mut().clear());
}

/// Returns the lines of the log that contain `text`.
fn logged(text: &str) -> Vec<String> {
    LOG.with(|log| {
        String::from_utf8_lossy(&log.borrow())
            .lines()
            .filter(|line| line.contains(text))
            .map(str::to_owned)
            .collect()
    })
}

// The application of a test

/// An application with nothing but the jobs that a test adds.
#[module(imports = [ScheduleModule])]
struct Empty;

/// A served application.
struct Served {
    clock: MockClock,
    registry: Arc<SchedulerRegistry>,
    stop: ShutdownHandle,
    serving: JoinHandle<std::result::Result<(), AppError>>,
}

impl Served {
    /// Asks the application to stop and waits until it has.
    async fn close(self) {
        self.stop.shutdown();
        self.serving.await.unwrap().unwrap();
    }

    /// Moves the clock by `milliseconds` and waits for the runs that start.
    async fn advance(&self, milliseconds: u64) {
        let by = Duration::from_millis(milliseconds);
        self.clock.advance(by).await.unwrap();
        self.registry.wait_for_idle().await;
    }

    /// Moves the clock from one run of `job` to the next until `end`, and returns when each run started, as
    /// read in `zone`.
    async fn runs_until(&self, job: &JobHandle, end: &str, zone: &str) -> Vec<String> {
        let (end, zone) = (at(end), TimeZone::get(zone).unwrap());
        let mut runs = Vec::new();
        while let Some(next) = job.next_date() {
            if next > end {
                break;
            }
            let by = next.duration_since(self.clock.now()).unwrap();
            self.clock.advance(by).await.unwrap();
            self.registry.wait_for_idle().await;
            let last = Timestamp::try_from(job.last_date().unwrap()).unwrap();
            runs.push(
                last.to_zoned_datetime(zone.clone())
                    .strftime("%d %H:%M %z")
                    .to_string(),
            );
        }
        runs
    }
}

/// Reads an RFC 3339 time.
fn at(text: &str) -> SystemTime {
    SystemTime::try_from(text.parse::<Timestamp>().unwrap()).unwrap()
}

/// The time at which most tests begin.
fn noon() -> SystemTime {
    at("2027-05-10T12:00:00Z")
}

/// Serves [`Empty`] with `provided` as its clock; `mock` is the clock that the test moves.
async fn serve_with(mock: MockClock, provided: Arc<dyn ScheduleClock>) -> Served {
    let module = Test::create_testing_module::<Empty>()
        .override_provider::<dyn ScheduleClock>()
        .use_value(provided)
        .compile()
        .await
        .unwrap();
    let registry = module.get::<SchedulerRegistry>().unwrap();
    let app = module.create_application();
    let stop = app.shutdown_handle();
    let serving = tokio::spawn(app.serve_connected());
    mock.advance(Duration::ZERO).await.unwrap();
    Served {
        clock: mock,
        registry,
        stop,
        serving,
    }
}

/// Serves [`Empty`] with a mock clock that stands at `now`.
async fn serve(now: SystemTime) -> Served {
    let clock = MockClock::new(now);
    serve_with(clock.clone(), Arc::new(clock)).await
}

/// Counts runs.
#[derive(Clone, Default)]
struct Runs(Arc<AtomicUsize>);

impl Runs {
    /// Returns how many runs there have been.
    fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }

    /// Returns a job that counts its runs.
    fn job(&self) -> impl Fn() -> std::future::Ready<()> + Send + Sync + use<> {
        let runs = self.0.clone();
        move || {
            runs.fetch_add(1, Ordering::SeqCst);
            std::future::ready(())
        }
    }

    /// Returns a job that counts its starts and then waits for a permit of `gate`.
    fn blocked(
        &self,
        gate: &Arc<Semaphore>,
    ) -> impl Fn() -> BoxFuture<'static, ()> + Send + Sync + use<> {
        let (runs, gate) = (self.0.clone(), gate.clone());
        move || {
            let (runs, gate) = (runs.clone(), gate.clone());
            Box::pin(async move {
                runs.fetch_add(1, Ordering::SeqCst);
                gate.acquire().await.unwrap().forget();
            })
        }
    }
}

/// Lets the other tasks of the runtime go on.
async fn settle() {
    for _ in 0..100 {
        yield_now().await;
    }
}

/// Returns the reason for which `add_job` refuses `schedule`.
fn refused<K: ScheduleKind>(registry: &SchedulerRegistry, schedule: Schedule<K>) -> String {
    match registry.add_job("bad", schedule, || async {}) {
        Err(ScheduleError::Invalid(reason)) => reason,
        other => panic!("not refused: {:?}", other.map(|job| job.next_date())),
    }
}

// Declaring

/// SC-R1: a mistake fails `init` before any hook runs; in an application context all jobs are in the registry.
#[tokio::test]
async fn sc_r1_every_schedule_is_checked_at_the_start() {
    let error = Factory::create_application_context::<BadApp>()
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("invalid handler `Bad::run`: an interval is at least 1 millisecond"),
        "{error}"
    );
    assert!(!BOOTED.load(std::sync::atomic::Ordering::SeqCst));

    let module = Test::create_testing_module::<TwiceApp>()
        .compile()
        .await
        .unwrap();
    let registry = module.get::<SchedulerRegistry>().unwrap();
    let _context = module.create_application_context().await.unwrap();
    let names: Vec<_> = registry
        .get_jobs()
        .iter()
        .map(|job| job.name().to_owned())
        .collect();
    assert_eq!(names, ["Twice::run", "Twice::run (2)"]);
}

/// Set by the hook of [`Bad`].
static BOOTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// A class with a wrong schedule.
#[injectable]
struct Bad;

impl pravel::Discoverable for Bad {
    /// Offers the job.
    fn discover(self: &Arc<Self>, found: &mut pravel::Discovered) {
        interval(0).bind(found, "Bad::run", || async {});
    }
}

impl OnApplicationBootstrap for Bad {
    /// Records that a hook ran.
    async fn on_application_bootstrap(&self) -> Result<()> {
        BOOTED.store(true, Ordering::SeqCst);
        Ok(())
    }
}

/// The root of the first half of SC-R1.
#[module(imports = [ScheduleModule], providers = [Bad])]
struct BadApp;

/// SC-R2: a class with two schedules on one method.
#[injectable]
struct Twice;

impl pravel::Discoverable for Twice {
    /// Offers the two jobs.
    fn discover(self: &Arc<Self>, found: &mut pravel::Discovered) {
        interval(5).bind(found, "Twice::run", || async {});
        interval(6).bind(found, "Twice::run", || async {});
    }
}

/// The root of the second half of SC-R1.
#[module(imports = [ScheduleModule], providers = [Twice])]
struct TwiceApp;

/// SC-R2 and SC-X7: a given name that is taken is an error, at the start and at run time.
#[tokio::test]
async fn sc_r2_a_given_name_is_unique() {
    let error = Factory::create_application_context::<NamedTwiceApp>()
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("the job `clean-up` exists already, as `First::clean_up`"),
        "{error}"
    );

    let app = serve(noon()).await;
    app.registry.add_job("a", interval(5), || async {}).unwrap();
    let error = app.registry.add_job("a", timeout(5), || async {}).err();
    assert_eq!(error, Some(ScheduleError::Duplicate("a".to_owned())));
    assert_eq!(error.unwrap().to_string(), "the job `a` exists already");
    app.close().await;
}

/// Two jobs with one name.
#[injectable]
struct Named;

impl pravel::Discoverable for Named {
    /// Offers the two jobs.
    fn discover(self: &Arc<Self>, found: &mut pravel::Discovered) {
        interval(5)
            .name("clean-up")
            .bind(found, "First::clean_up", || async {});
        interval(5)
            .name("clean-up")
            .bind(found, "OtherTasks::clean_up", || async {});
    }
}

/// The root of SC-X7.
#[module(imports = [ScheduleModule], providers = [Named])]
struct NamedTwiceApp;

/// SC-R3: five fields mean second 0; day of month and day of week combine with "or".
#[tokio::test]
async fn sc_r3_five_fields_and_both_days() {
    let app = serve(at("2027-08-01T00:00:00Z")).await;
    let schedule = cron("0 12 13 * FRI").time_zone("UTC");
    let job = app.registry.add_job("a", schedule, || async {}).unwrap();
    let runs = app.runs_until(&job, "2027-08-21T00:00:00Z", "UTC").await;
    assert_eq!(runs, ["06 12:00 +0000", "13 12:00 +0000", "20 12:00 +0000"]);
    let schedule = cron("0 12 15 * FRI").time_zone("UTC");
    let other = app.registry.add_job("b", schedule, || async {}).unwrap();
    assert_eq!(other.next_date(), Some(at("2027-08-27T12:00:00Z")));
    app.close().await;
}

/// SC-R4: every value of `CronExpression` is accepted.
#[tokio::test]
async fn sc_r4_every_common_expression_is_accepted() {
    let app = serve(noon()).await;
    let values = CronExpression::ALL;
    // The list has every constant of the file.
    let declared = include_str!("expressions.rs").matches("pub const ").count();
    assert_eq!(values.len(), declared);
    for (number, value) in values.iter().enumerate() {
        let added = app
            .registry
            .add_job(number.to_string(), cron(*value), || async {});
        assert!(added.is_ok(), "{value}: {:?}", added.err());
    }
    app.close().await;
}

/// SC-R5: each job is logged when it is registered.
#[tokio::test]
async fn sc_r5_a_registered_job_is_logged() {
    capture();
    let app = serve(noon()).await;
    let schedule = cron("0 0 3 * * *").time_zone("Europe/Paris");
    app.registry
        .add_job("TasksService::clean_up", schedule, || async {})
        .unwrap();
    let line = "Scheduled {TasksService::clean_up, 0 0 3 * * *, Europe/Paris}";
    assert_eq!(logged(line).len(), 1);
    app.close().await;
}

/// SC-X8 to SC-X11: what is wrong with a schedule is said.
#[tokio::test]
async fn sc_x_a_wrong_schedule_is_refused() {
    let app = serve(noon()).await;
    let registry = &app.registry;
    let reason = refused(registry, cron("0 25 * * *"));
    assert!(
        reason.starts_with("`0 25 * * *` is not a cron expression: "),
        "{reason}"
    );
    assert_eq!(
        refused(registry, cron("0 0 30 2 *")),
        "`0 0 30 2 *` never runs"
    );
    let reason = refused(registry, cron("0 0 * * *").time_zone("Europe/Pariss"));
    assert!(reason.starts_with("the time zone `Europe/Pariss` is not known"));
    assert!(reason.ends_with("enable the feature `bundled-tz` of pravel-schedule"));
    assert_eq!(
        refused(registry, interval(0)),
        "an interval is at least 1 millisecond"
    );
    assert!(!registry.does_exist("bad"));
    app.close().await;
}

// Running

/// Records, at `on_application_bootstrap`, whether the job of this class has a next time already.
#[injectable]
impl Early {
    /// Takes the dependencies of the class.
    fn constructor(registry: SchedulerRegistry);

    /// A job.
    #[pravel::on(interval(10))]
    fn run() {
        let _ = &self.registry;
    }
}

impl OnApplicationBootstrap for Early {
    /// Fails when the jobs have started already.
    async fn on_application_bootstrap(&self) -> Result<()> {
        let job = self.registry.get_job("Early::run")?;
        assert_eq!(job.next_date(), None);
        assert!(!SEEN.swap(true, Ordering::SeqCst));
        Ok(())
    }
}

/// Set by the hook of [`Early`].
static SEEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The root of SC-R6.
#[module(imports = [ScheduleModule], providers = [Early])]
struct EarlyApp;

/// SC-R6: jobs start after every `on_application_bootstrap`; an interval first runs after one period.
#[tokio::test]
async fn sc_r6_jobs_start_after_bootstrap() {
    let clock = MockClock::new(noon());
    let module = Test::create_testing_module::<EarlyApp>()
        .override_provider::<dyn ScheduleClock>()
        .use_value(Arc::new(clock.clone()))
        .compile()
        .await
        .unwrap();
    let registry = module.get::<SchedulerRegistry>().unwrap();
    let app = module.create_application();
    let stop = app.shutdown_handle();
    let serving = tokio::spawn(app.serve_connected());
    clock.advance(Duration::from_millis(9)).await.unwrap();
    assert!(SEEN.load(Ordering::SeqCst));
    let job = registry.get_job("Early::run").unwrap();
    assert_eq!(job.last_date(), None);
    assert_eq!(job.kind(), JobKind::Interval);
    clock.advance(Duration::from_millis(1)).await.unwrap();
    registry.wait_for_idle().await;
    assert_eq!(job.last_date(), Some(noon() + Duration::from_millis(10)));
    stop.shutdown();
    serving.await.unwrap().unwrap();
}

/// SC-R7: nothing runs after `init` alone or in an application context, and a mock clock says that nothing
/// waits on it.
#[tokio::test(start_paused = true)]
async fn sc_r7_nothing_runs_without_serving() {
    let clock = MockClock::new(noon());
    let module = Test::create_testing_module::<Empty>()
        .override_provider::<dyn ScheduleClock>()
        .use_value(Arc::new(clock.clone()))
        .compile()
        .await
        .unwrap();
    let registry = module.get::<SchedulerRegistry>().unwrap();
    let _context = module.create_application_context().await.unwrap();
    let runs = Runs::default();
    let job = registry.add_job("a", interval(1), runs.job()).unwrap();
    assert_eq!(job.next_date(), None);
    let moved = clock.advance(Duration::from_secs(1)).await;
    assert_eq!(moved, Err(ScheduleError::NotServing));
    assert_eq!(runs.count(), 0);
    assert_eq!(
        ScheduleError::NotServing.to_string(),
        "no application is running the jobs"
    );
}

/// SC-R8: runs overlap, unless the job waits for the previous one; the schedule is kept either way.
#[tokio::test]
async fn sc_r8_runs_overlap_unless_told_to_wait() {
    capture();
    let app = serve(noon()).await;
    let gate = Arc::new(Semaphore::new(0));
    let (overlapping, waiting) = (Runs::default(), Runs::default());
    let first = app
        .registry
        .add_job("overlap", interval(10), overlapping.blocked(&gate))
        .unwrap();
    let schedule = interval(10).wait_for_completion(true);
    let second = app
        .registry
        .add_job("wait", schedule, waiting.blocked(&gate))
        .unwrap();
    app.clock.advance(Duration::from_millis(30)).await.unwrap();
    settle().await;
    assert_eq!((overlapping.count(), waiting.count()), (3, 1));
    assert!(first.is_running() && second.is_running());
    assert_eq!(logged("job `wait` is skipped").len(), 2);
    gate.add_permits(4);
    app.registry.wait_for_idle().await;
    assert!(!first.is_running() && !second.is_running());
    app.clock.advance(Duration::from_millis(10)).await.unwrap();
    settle().await;
    assert_eq!((overlapping.count(), waiting.count()), (4, 2));
    gate.add_permits(2);
    app.close().await;
}

/// SC-R8: a `fire` whose caller gives up still counts as a run.
#[tokio::test]
async fn sc_r8_a_dropped_fire_stays_a_run() {
    let app = serve(noon()).await;
    let gate = Arc::new(Semaphore::new(0));
    let runs = Runs::default();
    let schedule = interval(10).disabled(true);
    let job = app
        .registry
        .add_job("a", schedule, runs.blocked(&gate))
        .unwrap();
    tokio::select! {
        biased;
        _ = job.fire() => panic!("the job cannot end"),
        () = settle() => {}
    }
    assert!(job.is_running());
    gate.add_permits(1);
    app.registry.wait_for_idle().await;
    assert!(!job.is_running());
    app.close().await;
}

/// SC-R9: a cron run that is later than its threshold is skipped with a warning; one that is within it runs
/// once, and the times that passed are not made up for.
#[tokio::test]
async fn sc_r9_a_late_cron_run() {
    capture();
    let app = serve(noon()).await;
    let runs = Runs::default();
    let schedule = cron("* * * * * *").time_zone("UTC");
    let job = app.registry.add_job("a", schedule, runs.job()).unwrap();
    let late = noon() + Duration::from_secs(60);
    app.clock.set_time(late).await.unwrap();
    app.registry.wait_for_idle().await;
    assert_eq!(runs.count(), 0);
    assert_eq!(logged("which is more than its threshold: skipped").len(), 1);
    assert_eq!(job.next_date(), Some(late + Duration::from_secs(1)));
    let later = late + Duration::from_millis(5500);
    app.clock.set_time(later).await.unwrap();
    app.registry.wait_for_idle().await;
    assert_eq!(runs.count(), 1);
    assert_eq!(job.next_date(), Some(late + Duration::from_secs(6)));
    app.close().await;
}

/// A mock clock whose monotonic time can jump, as after a machine slept.
struct JumpingClock {
    mock: MockClock,
    jumped: Arc<AtomicU64>,
}

impl ScheduleClock for JumpingClock {
    /// Returns the time of the mock.
    fn now(&self) -> SystemTime {
        self.mock.now()
    }

    /// Returns the time of the mock, and the jumps.
    fn elapsed(&self) -> Duration {
        self.mock.elapsed() + Duration::from_millis(self.jumped.load(Ordering::SeqCst))
    }

    /// Sleeps on the mock.
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        self.mock.sleep(duration)
    }
}

/// SC-R9: an interval that missed several periods runs once and keeps its rhythm.
#[tokio::test]
async fn sc_r9_a_late_interval_keeps_its_rhythm() {
    let mock = MockClock::new(noon());
    let jumped = Arc::new(AtomicU64::new(0));
    let clock = JumpingClock {
        mock: mock.clone(),
        jumped: jumped.clone(),
    };
    let app = serve_with(mock.clone(), Arc::new(clock)).await;
    let runs = Runs::default();
    let job = app.registry.add_job("a", interval(10), runs.job()).unwrap();
    jumped.store(35, Ordering::SeqCst);
    mock.set_time(noon()).await.unwrap();
    app.registry.wait_for_idle().await;
    assert_eq!(runs.count(), 1);
    // The next one is due at 40 ms, and the clock shows 35.
    assert_eq!(job.next_date(), Some(noon() + Duration::from_millis(5)));
    app.close().await;
}

/// SC-R10: when the time is set back, a cron job does not repeat what it ran, and intervals are not affected.
#[tokio::test]
async fn sc_r10_time_set_back() {
    let app = serve(noon()).await;
    let (daily, often) = (Runs::default(), Runs::default());
    let schedule = cron("0 0 13 * * *").time_zone("UTC");
    app.registry
        .add_job("daily", schedule, daily.job())
        .unwrap();
    app.registry
        .add_job("often", interval(600_000), often.job())
        .unwrap();
    app.advance(3_600_000).await;
    assert_eq!((daily.count(), often.count()), (1, 6));
    app.clock.set_time(noon()).await.unwrap();
    app.advance(3_600_000).await;
    assert_eq!((daily.count(), often.count()), (1, 12));
    app.close().await;
}

/// SC-R11: a timeout runs once and leaves the registry when its run is over.
#[tokio::test]
async fn sc_r11_a_timeout_leaves_the_registry() {
    let app = serve(noon()).await;
    let gate = Arc::new(Semaphore::new(0));
    let runs = Runs::default();
    let job = app
        .registry
        .add_job("once", timeout(5), runs.blocked(&gate))
        .unwrap();
    assert_eq!(job.kind(), JobKind::Timeout);
    app.clock.advance(Duration::from_millis(50)).await.unwrap();
    settle().await;
    assert!(job.is_running() && app.registry.does_exist("once"));
    assert_eq!(job.next_date(), None);
    gate.add_permits(1);
    app.registry.wait_for_idle().await;
    assert!(!app.registry.does_exist("once"));
    app.advance(50).await;
    assert_eq!(runs.count(), 1);
    app.close().await;
}

/// A guard that lets nothing through.
struct Deny(Runs);

impl CanActivate for Deny {
    /// Counts the call and refuses.
    async fn can_activate(&self, _context: &ExecutionContext) -> Result<bool> {
        self.0.0.fetch_add(1, Ordering::SeqCst);
        Ok(false)
    }
}

/// SC-R12: no global guard runs around a job.
#[tokio::test]
async fn sc_r12_no_guard_around_a_job() {
    let clock = MockClock::new(noon());
    let module = Test::create_testing_module::<Empty>()
        .override_provider::<dyn ScheduleClock>()
        .use_value(Arc::new(clock.clone()))
        .compile()
        .await
        .unwrap();
    let registry = module.get::<SchedulerRegistry>().unwrap();
    let asked = Runs::default();
    let mut app = module.create_application();
    app.use_global_guards(Deny(asked.clone()));
    let stop = app.shutdown_handle();
    let serving = tokio::spawn(app.serve_connected());
    let runs = Runs::default();
    registry.add_job("a", interval(5), runs.job()).unwrap();
    clock.advance(Duration::from_millis(5)).await.unwrap();
    registry.wait_for_idle().await;
    assert_eq!((runs.count(), asked.count()), (1, 0));
    stop.shutdown();
    serving.await.unwrap().unwrap();
}

// Failing

/// SC-R13: an error of a job is logged and the job goes on; `fire` returns it without a log.
#[tokio::test]
async fn sc_r13_an_error_is_logged() {
    capture();
    let app = serve(noon()).await;
    let job = app
        .registry
        .add_job("TasksService::clean_up", interval(5), || async {
            "x".parse::<u8>()
        })
        .unwrap();
    app.advance(10).await;
    let line = "job `TasksService::clean_up` failed: invalid digit found in string";
    assert_eq!(logged(line).len(), 2);
    let error = job.fire().await.err().unwrap().to_string();
    assert_eq!(error, "invalid digit found in string");
    assert_eq!(logged(line).len(), 2);
    app.close().await;
}

/// SC-R14: a panic is logged like an error and the job goes on.
#[tokio::test]
async fn sc_r14_a_panic_is_logged() {
    capture();
    let app = serve(noon()).await;
    let runs = Runs::default();
    let started = runs.0.clone();
    let job = app
        .registry
        .add_job("a", interval(5), move || {
            let started = started.clone();
            async move {
                if started.fetch_add(1, Ordering::SeqCst) < 100 {
                    panic!("boom");
                }
            }
        })
        .unwrap();
    app.advance(10).await;
    assert_eq!(runs.count(), 2);
    let lines = logged("job `a` failed: ");
    assert_eq!(lines.len(), 2);
    assert!(lines.iter().all(|line| line.contains("boom")), "{lines:?}");
    assert!(job.fire().await.is_err());
    assert!(!job.is_running());
    app.close().await;
}

// Time zones

/// Runs `expression` in Paris from `start` to `end` and returns when it ran.
async fn in_paris(expression: &str, start: &str, end: &str) -> Vec<String> {
    let app = serve(at(start)).await;
    let schedule = cron(expression).time_zone("Europe/Paris");
    let job = app.registry.add_job("a", schedule, || async {}).unwrap();
    let runs = app.runs_until(&job, end, "Europe/Paris").await;
    app.close().await;
    runs
}

/// SC-R15: clocks go forward. A fixed time in the gap runs right after it; a wildcard skips the missing times.
#[tokio::test]
async fn sc_r15_clocks_go_forward() {
    let fixed = in_paris(
        "0 30 2 * * *",
        "2027-03-27T12:00:00+01:00",
        "2027-03-29T12:00:00+02:00",
    )
    .await;
    assert_eq!(fixed, ["28 03:00 +0200", "29 02:30 +0200"]);
    let wildcard = in_paris(
        "0 30 * * * *",
        "2027-03-28T00:00:00+01:00",
        "2027-03-28T05:00:00+02:00",
    )
    .await;
    assert_eq!(
        wildcard,
        [
            "28 00:30 +0100",
            "28 01:30 +0100",
            "28 03:30 +0200",
            "28 04:30 +0200"
        ]
    );
}

/// SC-R16: clocks go back. A fixed time runs once, the first time; a wildcard runs in both hours.
#[tokio::test]
async fn sc_r16_clocks_go_back() {
    let fixed = in_paris(
        "0 30 2 * * *",
        "2027-10-30T12:00:00+02:00",
        "2027-11-01T12:00:00+01:00",
    )
    .await;
    assert_eq!(fixed, ["31 02:30 +0200", "01 02:30 +0100"]);
    let wildcard = in_paris(
        "0 30 * * * *",
        "2027-10-31T01:00:00+02:00",
        "2027-10-31T04:00:00+01:00",
    )
    .await;
    assert_eq!(
        wildcard,
        [
            "31 01:30 +0200",
            "31 02:30 +0200",
            "31 02:30 +0100",
            "31 03:30 +0100"
        ]
    );
}

/// SC-R17: without a zone of the system, UTC is used, with a warning.
#[test]
fn sc_r17_utc_without_a_system_zone() {
    capture();
    let missing = TimeZone::get("No/Such").map(|_| ()).unwrap_err();
    assert_eq!(system_zone(Err(missing)), TimeZone::UTC);
    assert_eq!(logged("using UTC").len(), 1);
}

// Stopping

/// SC-R18 and SC-R20: shutdown stops new runs and waits for those that are going, `fire` included; a job
/// added meanwhile is stored and never runs.
#[tokio::test]
async fn sc_r18_shutdown_waits_for_running_jobs() {
    let app = serve(noon()).await;
    let gate = Arc::new(Semaphore::new(0));
    let (scheduled, fired) = (Runs::default(), Runs::default());
    let job = app
        .registry
        .add_job("a", interval(10), scheduled.blocked(&gate))
        .unwrap();
    let manual = app
        .registry
        .add_job("b", timeout(60_000), fired.blocked(&gate))
        .unwrap();
    app.clock.advance(Duration::from_millis(10)).await.unwrap();
    let firing = tokio::spawn({
        let manual = manual.clone();
        async move { manual.fire().await }
    });
    settle().await;
    app.stop.shutdown();
    settle().await;
    assert!(!app.serving.is_finished());
    assert_eq!(job.next_date(), None);
    let late = Runs::default();
    let added = app
        .registry
        .add_job("late", interval(1), late.job())
        .unwrap();
    assert_eq!(added.next_date(), None);
    gate.add_permits(1);
    settle().await;
    assert!(!app.serving.is_finished(), "one run is still going");
    gate.add_permits(1);
    app.serving.await.unwrap().unwrap();
    firing.await.unwrap().unwrap();
    assert_eq!((scheduled.count(), fired.count(), late.count()), (1, 1, 0));
}

/// SC-R18: the drain gives up after the shutdown timeout of the application.
#[tokio::test(start_paused = true)]
async fn sc_r18_the_drain_has_a_limit() {
    let clock = MockClock::new(noon());
    let module = Test::create_testing_module::<Empty>()
        .override_provider::<dyn ScheduleClock>()
        .use_value(Arc::new(clock.clone()))
        .compile()
        .await
        .unwrap();
    let registry = module.get::<SchedulerRegistry>().unwrap();
    let mut app = module.create_application();
    app.set_shutdown_timeout(Some(Duration::from_secs(5)));
    let stop = app.shutdown_handle();
    let serving = tokio::spawn(app.serve_connected());
    registry
        .add_job("a", interval(5), std::future::pending::<()>)
        .unwrap();
    clock.advance(Duration::from_millis(5)).await.unwrap();
    stop.shutdown();
    serving.await.unwrap().unwrap();
}

/// A class that a job of it keeps alive.
struct Held;

/// SC-R19: `on_application_shutdown` drops the jobs and what they hold.
#[tokio::test]
async fn sc_r19_shutdown_drops_the_jobs() {
    let app = serve(noon()).await;
    let registry = app.registry.clone();
    let held = Arc::new(Held);
    let weak = Arc::downgrade(&held);
    registry
        .add_job("a", interval(5), move || {
            let _held = held.clone();
            async {}
        })
        .unwrap();
    app.close().await;
    assert!(weak.upgrade().is_none());
    assert!(registry.get_jobs().is_empty());
}

// The registry

/// The calls of the registry and of a handle: get, list by name, delete, stop, start, disabled.
#[tokio::test]
async fn jobs_are_managed_at_run_time() {
    let app = serve(noon()).await;
    let registry = &app.registry;
    let runs = Runs::default();
    let gate = Arc::new(Semaphore::new(0));
    registry
        .add_job("b", interval(10).name("ignored"), runs.job())
        .unwrap();
    let job = registry
        .add_job("a", interval(10).disabled(true), runs.blocked(&gate))
        .unwrap();
    let names: Vec<_> = registry
        .get_jobs()
        .iter()
        .map(|job| job.name().to_owned())
        .collect();
    assert_eq!(names, ["a", "b"]);
    assert!(!registry.does_exist("ignored"));
    assert_eq!(job.next_date(), None);
    registry.get_job("b").unwrap().stop();
    app.advance(25).await;
    assert_eq!(runs.count(), 0);
    job.start();
    job.start();
    assert_eq!(job.next_date(), Some(noon() + Duration::from_millis(35)));
    app.clock.advance(Duration::from_millis(10)).await.unwrap();
    settle().await;
    assert_eq!(runs.count(), 1);
    registry.delete_job("a").unwrap();
    assert!(job.is_running(), "a run that is going finishes");
    gate.add_permits(1);
    registry.wait_for_idle().await;
    job.start();
    app.advance(50).await;
    assert_eq!(runs.count(), 1);
    let missing = ScheduleError::NotFound("a".to_owned());
    assert_eq!(registry.get_job("a").err(), Some(missing.clone()));
    assert_eq!(registry.delete_job("a"), Err(missing.clone()));
    assert_eq!(missing.to_string(), "there is no job `a`");
    app.close().await;
}

/// `advance` over three due times starts the three runs in order, each at its time.
#[tokio::test]
async fn advance_stops_at_every_due_time() {
    let app = serve(noon()).await;
    let (sender, mut received) = mpsc::unbounded_channel();
    let mut jobs = Vec::new();
    for delay in [30, 10, 20] {
        let sender = sender.clone();
        let job = app
            .registry
            .add_job(delay.to_string(), timeout(delay), move || {
                sender.send(delay).unwrap();
                async {}
            });
        jobs.push((delay, job.unwrap()));
    }
    app.advance(100).await;
    for (delay, job) in &jobs {
        let due = noon() + Duration::from_millis(*delay);
        assert_eq!(job.last_date(), Some(due));
    }
    for delay in [10, 20, 30] {
        assert_eq!(received.try_recv().unwrap(), delay);
    }
    app.close().await;
}

/// The clock of the system runs an interval on real time.
#[tokio::test]
async fn the_system_clock_runs_jobs() {
    let context = Test::create_testing_module::<Empty>()
        .compile()
        .await
        .unwrap();
    let registry = context.get::<SchedulerRegistry>().unwrap();
    let app = context.create_application();
    let stop = app.shutdown_handle();
    let serving = tokio::spawn(app.serve_connected());
    let (sender, mut received) = mpsc::unbounded_channel();
    registry
        .add_job("a", interval(20), move || {
            // The test stops listening before the job stops.
            let _ = sender.send(());
            async {}
        })
        .unwrap();
    received.recv().await.unwrap();
    received.recv().await.unwrap();
    stop.shutdown();
    serving.await.unwrap().unwrap();
}

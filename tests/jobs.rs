//! The attributes of a job under `#[injectable]`, each with each option, as an application writes them.

#![allow(clippy::unwrap_used)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use pravel::{Result, prelude::*};
use pravel_schedule::{
    CronExpression, JobKind, MockClock, ScheduleClock, ScheduleModule, SchedulerRegistry, cron,
    interval,
};
use pravel_testing::Test;

/// Counts the runs.
pub struct Totals {
    runs: AtomicUsize,
}

#[injectable]
impl Totals {
    /// Creates a count of zero.
    fn new() -> Self {
        Self {
            runs: AtomicUsize::new(0),
        }
    }
}

/// A class with jobs, which another class injects.
#[injectable]
impl Tasks {
    /// Takes the dependencies of the class.
    fn constructor(totals: Totals);

    /// A job.
    #[cron(
        "0 0 3 * * *",
        name = "nightly",
        time_zone = "Europe/Paris",
        wait_for_completion = true,
        threshold = 500,
        disabled = false
    )]
    async fn clean_up() -> Result<()> {
        self.totals.runs.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    /// A job.
    #[cron(CronExpression::EVERY_HOUR)]
    fn hourly() {}

    /// A job.
    #[interval(10, name = "report", wait_for_completion = true, disabled = false)]
    #[interval(20, disabled = true)]
    fn report() {
        self.totals.runs.fetch_add(1, Ordering::SeqCst);
    }

    /// A job.
    #[pravel_schedule::timeout(5, name = "warm-up", disabled = false)]
    async fn warm_up() {
        self.totals.runs.fetch_add(1, Ordering::SeqCst);
    }

    /// A job.
    #[pravel_schedule::timeout(5)]
    fn once() {}

    /// Says that the class is an ordinary provider too.
    pub fn is_ready() -> bool {
        let _ = &self.totals;
        true
    }
}

/// Injects the class that has the jobs.
#[injectable]
pub struct Consumer {
    tasks: Arc<Tasks>,
}

/// The application.
#[module(imports = [ScheduleModule], providers = [Totals, Tasks, Consumer])]
struct AppModule;

/// SC-R2: every attribute and option reaches the registry, and the jobs run on the instance that others inject.
#[tokio::test]
async fn jobs_of_a_class_run() {
    let clock = MockClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let module = Test::create_testing_module::<AppModule>()
        .override_provider::<dyn ScheduleClock>()
        .use_value(Arc::new(clock.clone()))
        .compile()
        .await
        .unwrap();
    let registry = module.get::<SchedulerRegistry>().unwrap();
    let totals = module.get::<Totals>().unwrap();
    let consumer = module.get::<Consumer>().unwrap();
    let app = module.create_application();
    let stop = app.shutdown_handle();
    let serving = tokio::spawn(app.serve_connected());
    clock.advance(Duration::from_millis(10)).await.unwrap();
    registry.wait_for_idle().await;

    let jobs: Vec<_> = registry
        .get_jobs()
        .iter()
        .map(|job| (job.name().to_owned(), job.kind(), job.next_date().is_some()))
        .collect();
    let job = |name: &str, kind, scheduled| (name.to_owned(), kind, scheduled);
    // The two timeouts have run and left.
    assert_eq!(
        jobs,
        [
            job("Tasks::hourly", JobKind::Cron, true),
            job("Tasks::report", JobKind::Interval, false),
            job("nightly", JobKind::Cron, true),
            job("report", JobKind::Interval, true),
        ]
    );
    assert_eq!(totals.runs.load(Ordering::SeqCst), 2);
    registry.get_job("nightly").unwrap().fire().await.unwrap();
    assert_eq!(totals.runs.load(Ordering::SeqCst), 3);
    assert!(consumer.tasks.is_ready());
    stop.shutdown();
    serving.await.unwrap().unwrap();
    // The names that `interval` and `cron` import are the functions of the crate.
    let _ = (interval(1), cron("* * * * *"));
}

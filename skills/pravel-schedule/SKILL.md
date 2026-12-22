---
name: pravel-schedule
description: "Scheduled jobs for Pravel (Rust), the counterpart of @nestjs/schedule. Use when adding a cron job, interval, timeout, periodic task, @Cron, @Interval, @Timeout, ScheduleModule or SchedulerRegistry."
---

# pravel-schedule

## Install

```toml
pravel = { git = "https://github.com/praveldev/pravel" }
pravel-schedule = { git = "https://github.com/praveldev/schedule" }
```

Or `pravel add pravel-schedule`. Feature `bundled-tz` puts time zone data in the binary, for images without `/usr/share/zoneinfo`.

## Minimal example

```rust
use std::sync::atomic::{AtomicU32, Ordering};

use pravel::prelude::*;
use pravel_schedule::{ScheduleModule, SchedulerRegistry, cron};

/// Holds the jobs.
pub struct TasksService {
    runs: AtomicU32,
}

#[injectable]
impl TasksService {
    /// Starts at no run.
    pub fn new() -> Self {
        Self { runs: AtomicU32::new(0) }
    }

    /// Runs at three in the night.
    #[cron("0 0 3 * * *", name = "nightly", time_zone = "Europe/Paris")]
    async fn clean_up(&self) -> Result<()> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// The application.
#[module(imports = [ScheduleModule], providers = [TasksService], exports = [TasksService, SchedulerRegistry])]
pub struct AppModule;

/// Runs the job by hand: jobs start by themselves only in an application that listens.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let mut app = Factory::create_application_context::<AppModule>().await?;
    let job = app.get::<SchedulerRegistry>().get_job("nightly").expect("the job is registered");
    job.fire().await.expect("the job succeeds");
    assert_eq!(app.get::<TasksService>().runs.load(Ordering::SeqCst), 1);
    app.close().await
}
```

## Common tasks

Import the function of the same name as the attribute: `use pravel_schedule::{cron, interval, timeout};`.

| Task | Code |
|---|---|
| Cron, 5 fields or 6 with seconds in front | `#[cron("*/10 * * * * *")]` |
| NestJS constant | `#[cron(CronExpression::EVERY_HOUR)]` |
| Every `ms`, first after one period | `#[interval(5000)]` |
| Once, `ms` after the start | `#[timeout(5000)]` |
| Name (default `Class::method`) | `name = "report"` |
| Register but do not start | `disabled = expr` |
| No overlapping runs (cron, interval) | `wait_for_completion = true` |
| Zone (cron; default: system) | `time_zone = "Europe/Paris"` |
| Skip a late run (cron; default 10000 ms) | `threshold = 500` |

At run time, inject `SchedulerRegistry` (exported by `ScheduleModule`):

| Task | Code |
|---|---|
| Add a job | `registry.add_job("name", interval(1000), \|\| async {})?` |
| With options | `cron("0 * * * * *").time_zone("Europe/Paris").wait_for_completion(true)` as the schedule |
| Find, list, check, remove | `get_job(name)?`, `get_jobs()`, `does_exist(name)`, `delete_job(name)?` |
| On a `JobHandle` | `start()`, `stop()`, `fire().await?`, `next_date()`, `last_date()`, `is_running()` |

A job returns `()` or a `Result`; the future given to `add_job` must be `'static`, so clone what it uses.

## Rules that are easy to get wrong

- Every instance of the application runs every job. With several nodes, lock inside the method, set `disabled = ..` on all but one, or use `pravel-queue`.
- Jobs run only in an application served with `listen` or `serve_connected`, after `on_application_bootstrap`. Not after `init` alone, and not in an application context (`fire()` still works).
- Runs overlap by default. An error of a scheduled run is logged; nothing else catches it. Guards, interceptors and filters do not run around a job.
- Import `ScheduleModule` once. Jobs are methods of an `#[injectable]` class in `providers`. In a controller or with `scope = REQUEST` they do not compile.
- A wrong expression, an unknown zone, an interval of 0 or a name used twice stops the start of the application.
- Shutdown stops new runs and waits for running ones; call `enable_shutdown_hooks()` to have signals shut down.

## Testing

Replace the clock with `MockClock` and serve the application.

```rust
use std::{
    sync::atomic::{AtomicU32, Ordering},
    time::{Duration, SystemTime},
};

use pravel::prelude::*;
use pravel_schedule::{MockClock, ScheduleClock, ScheduleModule, SchedulerRegistry, interval};
use pravel_testing::Test;

/// How often the job ran.
static RUNS: AtomicU32 = AtomicU32::new(0);

/// Holds the job.
pub struct Ticker;

#[injectable]
impl Ticker {
    /// Creates the class.
    pub fn new() -> Self {
        Self
    }

    /// Runs every second.
    #[interval(1000)]
    fn tick() {
        RUNS.fetch_add(1, Ordering::SeqCst);
    }
}

/// The application.
#[module(imports = [ScheduleModule], providers = [Ticker])]
pub struct AppModule;

/// Moves the clock by one period and sees one run.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let clock = MockClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let module = Test::create_testing_module::<AppModule>()
        .override_provider::<dyn ScheduleClock>()
        .use_value(Arc::new(clock.clone()))
        .compile()
        .await?;
    let registry = module.get::<SchedulerRegistry>()?;
    let app = module.create_application();
    let stop = app.shutdown_handle();
    let serving = tokio::spawn(app.serve_connected());
    clock.advance(Duration::from_secs(1)).await.expect("the application serves");
    registry.wait_for_idle().await;
    assert_eq!(RUNS.load(Ordering::SeqCst), 1);
    stop.shutdown();
    serving.await.expect("the task ends")
}
```

## Do not

- Not `ScheduleModule.forRoot()` but `imports = [ScheduleModule]`.
- Not `new CronJob(..)` with `addCronJob` but `registry.add_job(name, cron(".."), closure)`.

Not supported: a lock across nodes, `utcOffset`, `initialDelay`, `unrefTimeout`, a `Date` as a cron time, and `cronJobs: false` and the other switches of `forRoot`.

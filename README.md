![Pravel Schedule: cron jobs, intervals and timeouts](assets/banner.png)

# Pravel Schedule

[![CI](https://github.com/praveldev/schedule/actions/workflows/ci.yml/badge.svg)](https://github.com/praveldev/schedule/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](Cargo.toml)

> **Status: in development and not ready for production.** `pravel-schedule` is an extension of [Pravel](https://github.com/praveldev/pravel), a Rust framework with the structure of NestJS. It is not on crates.io, and its API may change before 1.0.

`pravel-schedule` is the counterpart of `@nestjs/schedule`: cron jobs, intervals and timeouts. Every Rust block on this page is a doctest.

```toml
pravel-schedule = { git = "https://github.com/praveldev/schedule" }
```

**Every node runs every job.** With several instances of an application, take a lock inside the method, turn the job off on all but one with `disabled = ..`, or move the work to a [queue](https://github.com/praveldev/queue).

## A job

NestJS:

```ts
@Injectable()
export class TasksService {
  @Cron('0 0 3 * * *', { name: 'nightly', timeZone: 'Europe/Paris' })
  cleanUp() {}
}

@Module({ imports: [ScheduleModule.forRoot()], providers: [TasksService] })
export class AppModule {}
```

pravel:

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

Without macros, the class says itself which methods are jobs:

```rust
use std::sync::Arc;

use pravel::{Discoverable, Discovered, Result};
use pravel_schedule::{CronExpression, cron};

/// Holds the jobs.
struct Tasks;

impl Tasks {
    /// The job.
    async fn clean_up(&self) -> Result<()> {
        Ok(())
    }
}

impl Discoverable for Tasks {
    /// Offers the job to `ScheduleModule`.
    fn discover(self: &Arc<Self>, found: &mut Discovered) {
        let this = self.clone();
        cron(CronExpression::EVERY_HOUR).bind(found, "Tasks::clean_up", move || {
            let this = this.clone();
            async move { this.clean_up().await }
        });
    }
}

/// Compiles.
fn main() {}
```

In a module written by hand, `module.discover(&instance)` calls it.

## Options

| Attribute | Meaning |
|---|---|
| `#[cron("..")]` | Five fields, or six with seconds in front. `CronExpression` has the constants of NestJS |
| `#[interval(ms)]` | Every `ms` milliseconds, the first time after one period |
| `#[timeout(ms)]` | Once, `ms` milliseconds after the start |
| `name = ".."` | The name in `SchedulerRegistry`. Default: `Class::method` |
| `disabled = expr` | Registered and not started |
| `wait_for_completion = true` | Skips a run while the previous one is going |
| `time_zone = ".."` | `cron` only; the zone of the system by default. The feature `bundled-tz` puts the zone data into the binary |
| `threshold = ms` | `cron` only: a run later than this is skipped, 10,000 by default |

Bring the function of the same name into scope: `use pravel_schedule::cron;`. `SchedulerRegistry` adds, finds, stops, starts and deletes jobs at run time. In a test, replace the clock: `override_provider::<dyn ScheduleClock>()` with a `MockClock`, then `advance`.

## Differences from NestJS

- Jobs run only in an application served with `listen` or `serve_connected`, after `on_application_bootstrap`. Nothing runs after `init` alone or in an application context.
- Guards, interceptors and filters do not run around a job. An error is logged.
- The methods are in an injectable class: in a controller or with `scope = REQUEST` they do not compile.
- Shutdown stops new runs and waits for those that are going.

## Not supported yet

A lock across nodes, `utcOffset`, `initialDelay`, `unrefTimeout`, a `Date` instead of a cron expression, and `cronJobs: false` and the other switches of `forRoot`.

## For AI assistants

[skills/pravel-schedule](skills/pravel-schedule/SKILL.md) is an agent skill: one file with what an assistant needs to use this crate. Copy the folder to `.claude/skills/` of your project, or to the place where your tool looks for skills. Its Rust blocks run as tests. [AGENTS.md](AGENTS.md) is for assistants that work on this repository.

## Contributing

Issues and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md). Report a vulnerability in private, as [SECURITY.md](SECURITY.md) describes. What changed is in the [changelog](CHANGELOG.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in `pravel-schedule` by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.

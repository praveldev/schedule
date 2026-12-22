//! Scheduled jobs for pravel, the counterpart of `@nestjs/schedule`.
//!
//! A job is a method of a class in `providers`, marked with `#[cron]`, `#[interval]` or `#[timeout]` under
//! `#[injectable]`. The class offers it with [`Discoverable`](pravel::Discoverable), and [`ScheduleModule`] collects
//! it and runs it. By hand:
//!
//! ```
//! use std::sync::Arc;
//! use pravel::{Discoverable, Discovered, Result};
//! use pravel_schedule::{CronExpression, cron};
//!
//! struct Tasks;
//!
//! impl Tasks {
//!     /// The job.
//!     async fn clean_up(&self) -> Result<()> { Ok(()) }
//! }
//!
//! impl Discoverable for Tasks {
//!     /// Offers the job.
//!     fn discover(self: &Arc<Self>, found: &mut Discovered) {
//!         let this = self.clone();
//!         cron(CronExpression::EVERY_HOUR).bind(found, "Tasks::clean_up", move || {
//!             let this = this.clone();
//!             async move { this.clean_up().await }
//!         });
//!     }
//! }
//! ```
//!
//! Guards, interceptors and filters do not run around a job. Each instance of an application runs every job.

mod clock;
mod expressions;
mod module;
mod registry;
mod schedule;
mod server;

#[cfg(test)]
mod tests;

pub use clock::{MockClock, ScheduleClock, SystemClock};
pub use expressions::CronExpression;
pub use module::ScheduleModule;
pub use registry::{JobHandle, JobKind, ScheduleError, SchedulerRegistry};
pub use schedule::{Cron, Interval, Schedule, ScheduleKind, Timeout, cron, interval, timeout};

/// Compiles the Rust blocks of the README as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

/// Compiles the Rust blocks of the agent skill as doctests.
#[cfg(doctest)]
#[doc = include_str!("../skills/pravel-schedule/SKILL.md")]
pub struct SkillDoctests;

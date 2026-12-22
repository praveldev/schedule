//! Declaring a schedule, and checking it (`@Cron`, `@Interval`, `@Timeout` with their options).

use std::{
    marker::PhantomData,
    sync::Arc,
    time::{Duration, SystemTime},
};

use croner::{
    Cron as Pattern,
    parser::{CronParser, Seconds, Year},
};
use jiff::{Timestamp, tz::TimeZone};
use pravel::{BoxFuture, Discovered, Exception, Outcome};

use crate::JobKind;

/// What a job does when it runs: one future for each run.
pub(crate) type JobFn = Arc<dyn Fn() -> BoxFuture<'static, Result<(), Exception>> + Send + Sync>;

/// How late a cron run may start before it is skipped (`threshold`), in milliseconds. NestJS has 250.
const DEFAULT_THRESHOLD_MS: u64 = 10_000;

/// Prevents implementing [`ScheduleKind`] outside this crate.
mod sealed {
    /// Marker of the three kinds.
    pub trait Sealed {}
}

/// Kinds of schedules. Sealed.
pub trait ScheduleKind: sealed::Sealed + Send + Sync + 'static {
    /// The kind, as the registry reports it.
    #[doc(hidden)]
    const KIND: JobKind;
}

/// A job that runs on a cron expression (`@Cron`).
pub enum Cron {}

/// A job that runs every period (`@Interval`).
pub enum Interval {}

/// A job that runs once (`@Timeout`).
pub enum Timeout {}

impl sealed::Sealed for Cron {}
impl sealed::Sealed for Interval {}
impl sealed::Sealed for Timeout {}

impl ScheduleKind for Cron {
    const KIND: JobKind = JobKind::Cron;
}

impl ScheduleKind for Interval {
    const KIND: JobKind = JobKind::Interval;
}

impl ScheduleKind for Timeout {
    const KIND: JobKind = JobKind::Timeout;
}

/// Everything a declaration says, whatever its kind.
#[derive(Clone)]
pub(crate) struct Spec {
    pub(crate) kind: JobKind,
    /// The cron expression; empty for the other kinds.
    pub(crate) expression: String,
    pub(crate) zone: Option<String>,
    pub(crate) threshold_ms: u64,
    /// The period of an interval, or the delay of a timeout.
    pub(crate) period_ms: u64,
    pub(crate) wait: bool,
    pub(crate) disabled: bool,
    pub(crate) name: Option<String>,
}

/// A job that a class offers to `ScheduleModule` with [`Schedule::bind`].
pub(crate) struct DeclaredJob {
    /// `Class::method`.
    pub(crate) handler: &'static str,
    pub(crate) spec: Spec,
    pub(crate) run: JobFn,
}

/// When a job runs, and its options (`CronOptions`). `K` is [`Cron`], [`Interval`] or [`Timeout`].
#[must_use = "a schedule does nothing until it is bound to a method with `bind` or given to `SchedulerRegistry::add_job`"]
pub struct Schedule<K: ScheduleKind> {
    pub(crate) spec: Spec,
    kind: PhantomData<fn() -> K>,
}

/// Starts the declaration of a cron job (`@Cron`). Five fields, or six with seconds in front. The expression is
/// checked when the application initializes.
pub fn cron(expression: impl Into<String>) -> Schedule<Cron> {
    Schedule::new(expression.into(), 0)
}

/// Starts the declaration of a job that runs every `milliseconds`, the first time after one period (`@Interval`).
pub fn interval(milliseconds: u64) -> Schedule<Interval> {
    Schedule::new(String::new(), milliseconds)
}

/// Starts the declaration of a job that runs once, `milliseconds` after the start (`@Timeout`).
pub fn timeout(milliseconds: u64) -> Schedule<Timeout> {
    Schedule::new(String::new(), milliseconds)
}

impl<K: ScheduleKind> Schedule<K> {
    /// Creates a declaration with the defaults of NestJS.
    fn new(expression: String, period_ms: u64) -> Self {
        Self {
            spec: Spec {
                kind: K::KIND,
                expression,
                zone: None,
                threshold_ms: DEFAULT_THRESHOLD_MS,
                period_ms,
                wait: false,
                disabled: false,
                name: None,
            },
            kind: PhantomData,
        }
    }

    /// Names the job in the registry (`name`). Default: `Class::method`.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.spec.name = Some(name.into());
        self
    }

    /// Registers the job without starting it (`disabled`). `JobHandle::start` starts it.
    pub fn disabled(mut self, disabled: bool) -> Self {
        self.spec.disabled = disabled;
        self
    }

    /// Offers the job to `ScheduleModule`. `handler` is its name unless `name` gave one, as in
    /// `TasksService::clean_up`. `#[injectable]` writes this call in the `impl Discoverable` of the class.
    ///
    /// `run` is called once for each run. Its future may return `()` or a `Result`; an error is logged.
    pub fn bind<F, Fut>(self, found: &mut Discovered, handler: &'static str, run: F)
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output: Outcome> + Send + 'static,
    {
        found.add(DeclaredJob {
            handler,
            spec: self.spec,
            run: erase(run),
        });
    }
}

impl Schedule<Cron> {
    /// Reads the expression in this IANA time zone (`timeZone`). Default: the zone of the system.
    pub fn time_zone(mut self, name: impl Into<String>) -> Self {
        self.spec.zone = Some(name.into());
        self
    }

    /// Sets how many milliseconds late a run may start; a later one is skipped (`threshold`). Default: 10,000.
    pub fn threshold(mut self, milliseconds: u64) -> Self {
        self.spec.threshold_ms = milliseconds;
        self
    }

    /// Skips a run while the previous one is going (`waitForCompletion`). Default: `false`, runs overlap.
    pub fn wait_for_completion(mut self, wait: bool) -> Self {
        self.spec.wait = wait;
        self
    }
}

impl Schedule<Interval> {
    /// Skips a run while the previous one is going. Default: `false`, runs overlap, as with `setInterval`.
    pub fn wait_for_completion(mut self, wait: bool) -> Self {
        self.spec.wait = wait;
        self
    }
}

/// Erases the type of a job, so that the registry keeps all of them alike. The function runs inside the future, so
/// that a panic in a method that is not `async` is caught with the others.
pub(crate) fn erase<F, Fut>(run: F) -> JobFn
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output: Outcome> + Send + 'static,
{
    let run = Arc::new(run);
    Arc::new(move || {
        let run = run.clone();
        Box::pin(async move { run().await.into_outcome() })
    })
}

/// A schedule that has been checked.
pub(crate) enum Timing {
    /// Boxed: a plan is far larger than a period.
    Cron(Box<CronPlan>),
    Interval(Duration),
    Timeout(Duration),
}

/// A cron expression, with the zone that it is read in.
pub(crate) struct CronPlan {
    pattern: Pattern,
    zone: TimeZone,
    /// For the log: the name of the zone.
    zone_label: String,
    expression: String,
    pub(crate) threshold: Duration,
}

impl Timing {
    /// Checks a declaration. `now` tells whether a cron expression has a next time at all. Fails with the text that
    /// goes into `AppError::InvalidHandler` and `ScheduleError::Invalid` (SC-X8 to SC-X11).
    pub(crate) fn check(spec: &Spec, now: SystemTime) -> Result<Self, String> {
        match spec.kind {
            JobKind::Cron => CronPlan::check(spec, now).map(|plan| Self::Cron(Box::new(plan))),
            JobKind::Interval if spec.period_ms == 0 => {
                Err("an interval is at least 1 millisecond".to_owned())
            }
            JobKind::Interval => Ok(Self::Interval(Duration::from_millis(spec.period_ms))),
            JobKind::Timeout => Ok(Self::Timeout(Duration::from_millis(spec.period_ms))),
        }
    }

    /// Describes the schedule for the log line of SC-R5.
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Cron(plan) => format!("{}, {}", plan.expression, plan.zone_label),
            Self::Interval(period) => format!("every {} ms", period.as_millis()),
            Self::Timeout(delay) => format!("once after {} ms", delay.as_millis()),
        }
    }
}

impl CronPlan {
    /// Parses the expression and the zone, and looks for a first time.
    fn check(spec: &Spec, now: SystemTime) -> Result<Self, String> {
        let expression = spec.expression.clone();
        let pattern = CronParser::builder()
            .seconds(Seconds::Optional)
            .year(Year::Disallowed)
            .build()
            .parse(&expression)
            .map_err(|error| format!("`{expression}` is not a cron expression: {error}"))?;
        let (zone, zone_label) = match &spec.zone {
            Some(name) => (
                TimeZone::get(name).map_err(|_| unknown_zone(name))?,
                name.clone(),
            ),
            None => {
                let zone = system_zone(TimeZone::try_system());
                let label = zone.iana_name().unwrap_or("system").to_owned();
                (zone, label)
            }
        };
        let plan = Self {
            pattern,
            zone,
            zone_label,
            expression,
            threshold: Duration::from_millis(spec.threshold_ms),
        };
        if plan.next_after(now).is_none() {
            return Err(format!("`{}` never runs", plan.expression));
        }
        Ok(plan)
    }

    /// Returns the first time after `after` that the expression matches, or `None` when there is none.
    pub(crate) fn next_after(&self, after: SystemTime) -> Option<SystemTime> {
        let zoned = Timestamp::try_from(after)
            .ok()?
            .to_zoned_datetime(self.zone.clone());
        let next = self.pattern.find_next_occurrence(&zoned, false).ok()?;
        SystemTime::try_from(&next).ok()
    }
}

/// Returns the zone of the system, or UTC with a warning when it cannot be found (SC-R17).
pub(crate) fn system_zone(found: Result<TimeZone, jiff::Error>) -> TimeZone {
    match found {
        Ok(zone) => zone,
        Err(error) => {
            tracing::warn!("the time zone of the system is not known ({error}); using UTC");
            TimeZone::UTC
        }
    }
}

/// The text of SC-X10.
fn unknown_zone(name: &str) -> String {
    format!(
        "the time zone `{name}` is not known. Check the name; if the system has no time zone data, enable the feature `bundled-tz` of pravel-schedule"
    )
}

//! SC-X1: an attribute without its first argument.

use pravel::prelude::*;
use pravel_schedule::{cron, interval, timeout};

/// A class with jobs.
#[injectable]
impl Tasks {
    /// A job.
    #[cron]
    fn first() {}

    /// A job.
    #[interval]
    fn second() {}

    /// A job.
    #[timeout]
    fn third() {}
}

/// Not reached.
fn main() {}

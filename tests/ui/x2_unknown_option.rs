//! SC-X2: an option that the schedule does not have.

use pravel::prelude::*;
use pravel_schedule::{interval, timeout};

/// A class with jobs.
#[injectable]
impl Tasks {
    /// A job.
    #[interval(5, time_zone = "UTC")]
    fn first() {}

    /// A job.
    #[timeout(5, wait_for_completion = true)]
    fn second() {}
}

/// Not reached.
fn main() {}

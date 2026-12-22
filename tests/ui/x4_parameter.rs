//! SC-X4: a job is called without arguments.

use pravel::prelude::*;
use pravel_schedule::interval;

/// A class with a job.
#[injectable]
impl Tasks {
    /// A job.
    #[interval(5)]
    fn run(count: u8) {}
}

/// Not reached.
fn main() {}

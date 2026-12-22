//! SC-X6: the jobs of a class are in one block.

use pravel::prelude::*;
use pravel_schedule::interval;

/// A class with jobs.
struct Tasks;

#[injectable]
impl Tasks {
    /// Creates the class.
    fn new() -> Self {
        Self
    }

    /// A job.
    #[interval(5)]
    fn first() {}
}

#[injectable]
impl Tasks {
    /// A job.
    #[interval(5)]
    fn second() {}
}

/// Not reached.
fn main() {}

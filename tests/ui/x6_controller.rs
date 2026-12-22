//! SC-X6: a controller cannot have a job in its block.

use pravel::prelude::*;
use pravel_schedule::interval;

/// A controller.
#[controller("tasks")]
impl Tasks {
    /// A job.
    #[interval(5)]
    fn run() {}
}

/// Not reached.
fn main() {}

//! SC-X6: there is no request when a job runs.

use pravel::prelude::*;
use pravel_schedule::interval;

/// A class of each request.
struct Tasks;

#[injectable(scope = REQUEST)]
impl Tasks {
    /// Creates the class.
    fn new() -> Self {
        Self
    }

    /// A job.
    #[interval(5)]
    fn run() {}
}

/// Not reached.
fn main() {}

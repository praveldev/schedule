//! SC-X5: a job returns `()` or a `Result`.

use pravel::prelude::*;
use pravel_schedule::interval;

/// A class with a job.
#[injectable]
impl Tasks {
    /// A job.
    #[interval(5)]
    fn run() -> u8 {
        0
    }
}

/// Not reached.
fn main() {}

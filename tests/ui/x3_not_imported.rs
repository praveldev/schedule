//! SC-X3: the function of the attribute is not imported.

use pravel::prelude::*;

/// A class with a job.
#[injectable]
impl Tasks {
    /// A job.
    #[cron("* * * * *")]
    fn run() {}
}

/// Not reached.
fn main() {}

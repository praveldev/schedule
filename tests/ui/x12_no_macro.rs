//! SC-X12: the attribute in a block without a macro of pravel.

/// A class with a job.
struct Tasks;

impl Tasks {
    /// A job.
    #[cron("* * * * *")]
    fn run(&self) {}
}

/// Not reached.
fn main() {}

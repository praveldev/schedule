//! The server that runs the jobs: one task that waits for the earliest due time.

use std::sync::Arc;

use pravel::{AppError, BoxFuture, ConnectedServer, HandlerRegistry, RunningServer};

use crate::registry::Shared;

/// Runs the jobs of a `ScheduleModule` as a server of the application, so that they start after the last
/// `on_application_bootstrap`, and stop with the HTTP port (SC-R6, SC-R18).
pub(crate) struct ScheduleServer {
    pub(crate) shared: Arc<Shared>,
}

impl ConnectedServer for ScheduleServer {
    /// Does nothing: this comes before the jobs are collected, and `start` after.
    fn register(&mut self, _handlers: &HandlerRegistry<'_>) -> Result<(), AppError> {
        Ok(())
    }

    /// Starts the clock of every job and returns the future that runs them until shutdown.
    fn start(
        self: Box<Self>,
        shutdown: BoxFuture<'static, ()>,
    ) -> BoxFuture<'static, Result<RunningServer, AppError>> {
        Box::pin(async move {
            let shared = self.shared;
            shared.begin_serving();
            let running: RunningServer = Box::pin(async move {
                tokio::select! {
                    () = drive(shared.clone()) => {}
                    () = shutdown => {}
                }
                shared.close();
                // The drain of the application gives up after the shutdown timeout.
                shared.idle().await;
                Ok(())
            });
            Ok(running)
        })
    }
}

/// Starts every run that is due, then waits for the clock, a change of the registry, or the end of the task.
/// Never returns.
async fn drive(shared: Arc<Shared>) {
    loop {
        let changed = shared.wake.notified();
        tokio::pin!(changed);
        // A change that comes while the jobs are inspected is not lost.
        changed.as_mut().enable();
        let wait = shared.fire_due();
        tokio::select! {
            () = &mut changed => {}
            () = shared.clock().sleep(wait) => {}
        }
    }
}

//! The module that runs the jobs (`ScheduleModule`).

use std::sync::Arc;

use pravel::{
    BeforeApplicationShutdown, Export, Module, ModuleBuilder, OnApplicationShutdown, ProviderCell,
    Result, ShutdownSignal,
};

use crate::{
    SchedulerRegistry, SystemClock, clock::ScheduleClock, registry::Shared, schedule::DeclaredJob,
    server::ScheduleServer,
};

/// Runs the jobs of the application (`ScheduleModule.forRoot()`). Import it once, in any module, and list the
/// classes with `#[cron]`, `#[interval]` and `#[timeout]` methods in `providers`. Exports [`SchedulerRegistry`].
///
/// Jobs start after every `on_application_bootstrap`, in an application served with `listen` or
/// `serve_connected`. Nothing runs after `init` alone or in an application context.
///
/// Each instance of the application runs each job. With several nodes, take a lock inside the method, read
/// `disabled = ..` from the environment, or use a queue.
pub struct ScheduleModule {
    registry: Arc<SchedulerRegistry>,
}

impl Module for ScheduleModule {
    type Imports = ();

    /// Creates the registry, with the clock of the system unless a test replaced `dyn ScheduleClock`.
    async fn create((): ()) -> Result<Self> {
        let clock = ProviderCell::<dyn ScheduleClock>::new()
            .get_or_init(async { Ok(Arc::new(SystemClock::new()) as Arc<dyn ScheduleClock>) })
            .await?;
        let registry = ProviderCell::<SchedulerRegistry>::new()
            .get_or_init(async {
                Ok(Arc::new(SchedulerRegistry {
                    shared: Shared::new(clock),
                }))
            })
            .await?;
        Ok(Self { registry })
    }

    /// Collects the jobs that classes offer, connects the server that runs them, and schedules the shutdown hooks.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        let shared = self.registry.shared.clone();
        module.connect(ScheduleServer {
            shared: shared.clone(),
        });
        module.collect::<DeclaredJob, _>(move |jobs| shared.register(&jobs));
        module.before_application_shutdown(self);
        module.on_application_shutdown(self);
    }
}

impl Export<SchedulerRegistry> for ScheduleModule {
    /// Returns the registry, the same one for every importer.
    fn export(&self) -> Arc<SchedulerRegistry> {
        self.registry.clone()
    }
}

impl BeforeApplicationShutdown for ScheduleModule {
    /// Stops new runs (SC-R18). The drain of the application waits for those that are going.
    async fn before_application_shutdown(&self, _signal: Option<ShutdownSignal>) -> Result<()> {
        self.registry.shared.close();
        Ok(())
    }
}

impl OnApplicationShutdown for ScheduleModule {
    /// Drops the jobs (SC-R19): they hold their classes, which may hold the registry.
    async fn on_application_shutdown(&self, _signal: Option<ShutdownSignal>) -> Result<()> {
        self.registry.shared.clear();
        Ok(())
    }
}

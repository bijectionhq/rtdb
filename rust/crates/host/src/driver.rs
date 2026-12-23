//! One process's supervision (Pass O §2, §3.1): the [`HostDriver`] Active Object owns the process's one choice among its
//! component futures, its drain, its kill and the agent's exit request, and is the only writer of the
//! [`HostLifecycle`] Monitor Object that health, the ready file, embedding and tests wait on.
//! [`HostHandle`](crate::handle::HostHandle) is the passive side callers hold.

use std::any::Any;
use std::time::Duration;

use futures::{FutureExt, future::BoxFuture};
use rtdb_effects::actor::{Desk, Sources, drive_exclusive};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use supervision::{Cause, HostAct, HostEvent, HostSource, Supervising};

mod supervision;
#[cfg(test)]
mod tests;

/// The addresses a serving process is reached at.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Addresses {
    /// The process probe endpoint, when configured.
    pub probe: Option<rtdb_net::NetAddress>,
    /// Control’s operator-only mutual TLS endpoint.
    pub operator: Option<rtdb_net::NetAddress>,
    /// Where verified peers reach a node or control process.
    pub peer: Option<rtdb_net::NetAddress>,
    /// Where the node's client front terminates client TLS: pgwire under ALPN `postgresql`, when the node serves it,
    /// and its gRPC services, Flight SQL among them, under `h2`.
    pub client: Option<rtdb_net::NetAddress>,
    /// A local deployment node's loopback listener for pgwire, in plaintext.
    pub local_pgwire: Option<rtdb_net::NetAddress>,
    /// A local deployment node's loopback listener for its gRPC services, in plaintext.
    pub local_grpc: Option<rtdb_net::NetAddress>,
    /// The single listener of a worker or the edge.
    pub listen: Option<rtdb_net::NetAddress>,
    /// The node's member id, once it has published its member record.
    pub node: Option<String>,
}

/// Why a process stopped.
#[derive(Clone, Debug, PartialEq)]
pub enum HostExit {
    /// Drained on request (`SIGTERM`, `HostHandle::shutdown`), then stopped.
    Drained,
    /// Stopped without releasing (`HostHandle::kill`): to the cell, the process died.
    Killed,
    /// The process asked to exit: drained, its certificate expired, or every watchdog fired.
    Requested,
    /// It failed to start, or a component failed.
    Failed(Anomaly),
}

/// One process's lifecycle.
#[derive(Clone, Debug, PartialEq)]
pub enum HostStatus {
    Starting,
    /// Listeners are bound and, for a node, its member record is published.
    Serving(Addresses),
    Draining,
    Stopped(HostExit),
}

/// Monitor Object: the one watch over a process's [`HostStatus`], written only by its [`HostDriver`].
#[derive(Clone, Debug)]
pub struct HostLifecycle(watch::Receiver<HostStatus>);

impl HostLifecycle {
    pub fn current(&self) -> HostStatus {
        self.0.borrow().clone()
    }

    /// Waits until the process serves, answering its addresses; refuses once it has stopped without serving.
    pub async fn serving(&mut self) -> Result<Addresses> {
        let status = self.0.wait_for(|status| matches!(status, HostStatus::Serving(_) | HostStatus::Stopped(_))).await
            .map_err(|_| not_serving("The process's driver is gone"))?
            .clone();
        match status {
            HostStatus::Serving(addresses) => Ok(addresses),
            HostStatus::Stopped(HostExit::Failed(error)) => Err(error),
            _ => Err(not_serving("The process stopped before it served")),
        }
    }

    /// Waits until the process has stopped.
    pub async fn stopped(&mut self) -> HostExit {
        match self.0.wait_for(|status| matches!(status, HostStatus::Stopped(_))).await.map(|status| status.clone()) {
            Ok(HostStatus::Stopped(exit)) => exit,
            _ => HostExit::Failed(not_serving("The process's driver is gone")),
        }
    }
}

fn not_serving(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::NOT_SERVING, message)
}

/// A request from the process's handle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Command {
    Shutdown,
    Kill,
}

/// Active Object: one process's supervisor. Run once; it writes [`HostLifecycle`] and nothing else does.
pub struct HostDriver {
    pub(crate) probe: Option<(crate::health::HealthHandle, crate::health::HealthDriver)>,
    status: watch::Sender<HostStatus>,
    commands: mpsc::UnboundedReceiver<Command>,
    components: JoinSet<Result<()>>,
    cancellation: CancellationToken,
    exit: CancellationToken,
    /// Cancelled once the components may work: when the process entered its pool, or at the start where it enters none.
    entered: CancellationToken,
    enters: bool,
    ready: BoxFuture<'static, Result<Addresses>>,
    drain: Option<BoxFuture<'static, ()>>,
    drain_within: Duration,
    stop: Option<Box<dyn FnOnce() + Send>>,
    /// Async cleanup run after all components have joined (for example closing a worker's disk cache).
    after_stop: Option<BoxFuture<'static, ()>>,
    /// Values the process holds for its life, such as its certificate's renewal.
    held: Vec<Box<dyn Any + Send>>,
}

/// The assembly-side constructor of a [`HostDriver`] and its handle's channel ends.
pub(crate) struct Supervision {
    pub(crate) driver: HostDriver,
    pub(crate) commands: mpsc::UnboundedSender<Command>,
    pub(crate) lifecycle: HostLifecycle,
}

impl HostDriver {
    /// A driver whose process serves once the future given to [`ready_with`](Self::ready_with) answers its addresses.
    pub(crate) fn supervise() -> Supervision {
        let (status, lifecycle) = watch::channel(HostStatus::Starting);
        let (commands, receiver) = mpsc::unbounded_channel();
        let driver = Self {
            probe: None, status, commands: receiver, components: JoinSet::new(), cancellation: CancellationToken::new(), exit: CancellationToken::new(), entered: CancellationToken::new(), enters: false, ready: Box::pin(std::future::pending()),
            drain: None, drain_within: Duration::ZERO, stop: None, after_stop: None, held: Vec::new(),
        };
        Supervision { driver, commands, lifecycle: HostLifecycle(lifecycle) }
    }

    /// What the process waits on before it serves: its listeners bound and, for a node, its member record published.
    pub(crate) fn ready_with(&mut self, ready: BoxFuture<'static, Result<Addresses>>) {
        self.ready = ready;
    }

    /// The serving roles publish probe accept totals through their process registry.
    pub(crate) fn register_probe(&mut self, server: &crate::ServerHandle) -> Result<()> {
        if let Some((_, probe)) = &self.probe {
            let registration = server.metric_registry().register_accept("probe", std::sync::Arc::clone(probe.accept_metrics()))?;
            self.hold(registration);
        }
        Ok(())
    }

    /// Stops the process when `exit` is cancelled: the process's own request to exit.
    pub(crate) fn exit_on(&mut self, exit: CancellationToken) {
        self.exit = exit;
    }

    /// The token every component stops on.
    pub(crate) fn cancellation(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    /// Adds a component future; it runs until the driver stops. It starts with the process, or once the process entered
    /// its pool ([`Self::enter_with`]), and never where the process stops before.
    pub(crate) fn spawn(&mut self, component: impl Future<Output = Result<()>> + Send + 'static) {
        let (entered, stopped) = (self.entered.clone(), self.cancellation.clone());
        self.components.spawn(async move {
            tokio::select! {
                biased;
                () = stopped.cancelled() => return Ok(()),
                () = entered.cancelled() => {}
            }
            component.await
        });
    }

    /// Adds a future that only watches: it tells an operator what happens, or ends a process that may not go on. It writes
    /// nothing that another process reads, so it runs before the process entered its pool too.
    pub(crate) fn watch(&mut self, watcher: impl Future<Output = ()> + Send + 'static) {
        self.components.spawn(async move { watcher.await; Ok(()) });
    }

    /// Holds every component but the [watchers](Self::watch), and the process from serving, until `entry` answers `true`. An error of `entry` ends the
    /// process. `entry` watches the driver's cancellation and answers `false` for it.
    pub(crate) fn enter_with(&mut self, entry: impl Future<Output = Result<bool>> + Send + 'static) {
        self.enters = true;
        let entered = self.entered.clone();
        self.components.spawn(async move {
            if entry.await? { entered.cancel(); }
            Ok(())
        });
    }

    /// What a requested shutdown runs before the components stop, bounded by `within`.
    pub(crate) fn drain_with(&mut self, within: Duration, drain: BoxFuture<'static, ()>) {
        self.drain = Some(drain);
        self.drain_within = within;
    }

    /// What stops the components that do not watch the cancellation token.
    pub(crate) fn stop_with(&mut self, stop: impl FnOnce() + Send + 'static) {
        self.stop = Some(Box::new(stop));
    }

    /// Async cleanup run once every component has joined.
    pub(crate) fn after_stop_with(&mut self, cleanup: BoxFuture<'static, ()>) {
        self.after_stop = Some(cleanup);
    }

    /// Keeps `value` for the process's life.
    pub(crate) fn hold(&mut self, value: impl Any + Send) {
        self.held.push(Box::new(value));
    }

    /// Runs the process to its end. `Err` when it failed to start or a component failed.
    pub fn run(self) -> impl Future<Output = Result<()>> + Send {
        async move {
            if !self.enters { self.entered.cancel(); }
            let mut desk = HostDesk { host: self, probe: None, failure: None };
            let stopped = drive_exclusive(Supervising::Starting, &mut desk, &mut ()).await;
            let HostDesk { mut host, failure, .. } = desk;
            // A failure while the components stop makes any other exit a failed one.
            let exit = match (failure, stopped.cause()) {
                (Some(error), _) => HostExit::Failed(error),
                (None, Some(Cause::Drained)) => HostExit::Drained,
                (None, Some(Cause::Killed)) => HostExit::Killed,
                (None, Some(Cause::Requested)) => HostExit::Requested,
                (None, Some(Cause::Failed) | None) => HostExit::Failed(Anomaly::from_code(
                    crate::errors::COMPONENT, "The process stopped and did not record why",
                )),
            };
            host.held.clear();
            host.status.send_replace(HostStatus::Stopped(exit.clone()));
            match exit {
                HostExit::Failed(error) => Err(error),
                HostExit::Drained | HostExit::Killed | HostExit::Requested => Ok(()),
            }
        }
    }

    async fn stop_components(&mut self) -> Option<Anomaly> {
        self.cancellation.cancel();
        if let Some(stop) = self.stop.take() {
            stop();
        }
        let mut failure = None;
        while let Some(joined) = self.components.join_next().await {
            if let Ok(Err(error)) = joined && error.category() != AnomalyCategory::Interrupted {
                failure.get_or_insert(error);
            }
        }
        failure
    }
}

enum HostNews {
    Ready(Result<Addresses>),
    Command(Command),
    Exit,
    Joined(std::result::Result<Result<()>, tokio::task::JoinError>),
}

/// Holds what the process runs, and does what its [`Supervising`] decides.
struct HostDesk {
    host: HostDriver,
    /// The probe's handle, once the process serves.
    probe: Option<crate::health::HealthHandle>,
    /// The first failure.
    failure: Option<Anomaly>,
}

impl Sources<Supervising, HostNews> for HostDesk {
    fn sources(&mut self, _: &Supervising) -> Vec<(HostSource, BoxFuture<'_, HostNews>)> {
        let HostDriver { entered, ready, commands, exit, components, .. } = &mut self.host;
        vec![
            (HostSource::Ready, async move {
                entered.cancelled().await;
                HostNews::Ready(ready.await)
            }.boxed()),
            (HostSource::Commands, async move {
                match commands.recv().await {
                    Some(command) => HostNews::Command(command),
                    None => std::future::pending().await,
                }
            }.boxed()),
            (HostSource::Exit, exit.cancelled().map(|()| HostNews::Exit).boxed()),
            (HostSource::Components, async move {
                match components.join_next().await {
                    Some(joined) => HostNews::Joined(joined),
                    None => std::future::pending().await,
                }
            }.boxed()),
        ]
    }
}

impl Desk<Supervising, HostNews> for HostDesk {
    fn hear(&mut self, news: HostNews) -> HostEvent {
        match news {
            HostNews::Ready(Ok(mut addresses)) => {
                if let Some((handle, listener)) = self.host.probe.take() {
                    addresses.probe = Some(handle.address().clone());
                    self.host.spawn(listener.run());
                    self.probe = Some(handle);
                }
                self.host.status.send_replace(HostStatus::Serving(addresses));
                HostEvent::Ready
            }
            HostNews::Command(Command::Shutdown) => HostEvent::Shutdown,
            HostNews::Command(Command::Kill) => HostEvent::Stop(Cause::Killed),
            HostNews::Exit => HostEvent::Stop(Cause::Requested),
            HostNews::Joined(Ok(Ok(()))) => HostEvent::ComponentEnded,
            HostNews::Joined(Ok(Err(error))) if error.category() == AnomalyCategory::Interrupted => HostEvent::ComponentEnded,
            HostNews::Ready(Err(error)) | HostNews::Joined(Ok(Err(error))) => self.failed(error),
            HostNews::Joined(Err(panicked)) => {
                self.failed(Anomaly::from_code(crate::errors::COMPONENT, rtdb_effects::task_stopped(&panicked)))
            }
        }
    }

    async fn carry_out(&mut self, act: HostAct) -> HostEvent {
        match act {
            HostAct::Drain => {
                if let Some(listener) = &self.probe { listener.shutdown(); }
                self.host.status.send_replace(HostStatus::Draining);
                if self.host.entered.is_cancelled() && let Some(drain) = self.host.drain.take() {
                    let _ = tokio::time::timeout(self.host.drain_within, drain).await;
                }
                HostEvent::DrainEnded
            }
            HostAct::StopComponents => {
                if let Some(error) = self.host.stop_components().await {
                    self.failure.get_or_insert(error);
                }
                if let Some(cleanup) = self.host.after_stop.take() {
                    cleanup.await;
                }
                HostEvent::AllStopped
            }
        }
    }
}

impl HostDesk {
    fn failed(&mut self, error: Anomaly) -> HostEvent {
        self.failure.get_or_insert(error);
        HostEvent::Stop(Cause::Failed)
    }
}

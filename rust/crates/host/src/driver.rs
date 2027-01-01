//! One process's supervision (Pass O §2, §3.1): the [`HostDriver`] Active Object owns the process's one choice among its
//! component futures, its drain, its kill and the agent's exit request, and is the only writer of the
//! [`HostLifecycle`] Monitor Object that health, the ready file, embedding and tests wait on.
//! [`HostHandle`](crate::handle::HostHandle) is the passive side callers hold.

use std::any::Any;
use std::panic::Location;
use std::time::Duration;

use futures::{FutureExt, future::BoxFuture};
use rtdb_effects::actor::{Desk, Sources, drive_exclusive};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::sync::{mpsc, watch};
use tokio::task::{AbortHandle, JoinSet};
use tokio_util::sync::CancellationToken;

use ending_step::{ComponentEnd, Ending};
use supervision::{Cause, HostAct, HostEvent, HostSource, Supervising};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ending_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod supervision;
#[cfg(test)]
mod tests;

/// How long the components may take to stop once they are told to. A node's drain (`DRAIN_WITHIN`, 80 s), this and
/// [`CLEANUP_WITHIN`] fit its container's stop limit of 90 s, and a follower's (20 s) fit its 30 s.
const STOP_WITHIN: Duration = Duration::from_secs(8);
/// How long the cleanup may take beyond [`STOP_WITHIN`]. It also gets the time that the components left.
const CLEANUP_WITHIN: Duration = Duration::from_secs(1);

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

impl HostExit {
    fn of(ending: Ending<Anomaly, Cause>) -> Self {
        match ending {
            Ending::Failed(error) => Self::Failed(error),
            Ending::Recorded(Cause::Drained) => Self::Drained,
            Ending::Recorded(Cause::Killed) => Self::Killed,
            Ending::Recorded(Cause::Requested) => Self::Requested,
            Ending::Recorded(Cause::Failed) | Ending::Unexplained => Self::Failed(Anomaly::from_code(
                crate::errors::COMPONENT, "The process stopped and did not record why",
            )),
        }
    }

    fn answer(self) -> Result<()> {
        match self {
            Self::Failed(error) => Err(error),
            Self::Drained | Self::Killed | Self::Requested => Ok(()),
        }
    }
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
    #[cfg(feature = "servers")]
    pub(crate) probe: Option<(crate::health::HealthHandle, crate::health::HealthDriver)>,
    status: watch::Sender<HostStatus>,
    commands: mpsc::UnboundedReceiver<Command>,
    components: JoinSet<Result<()>>,
    /// Each component by the line that added it, which names the one that does not stop.
    added: Vec<(AbortHandle, &'static Location<'static>)>,
    cancellation: CancellationToken,
    exit: CancellationToken,
    /// Cancelled once the components may work: when the process entered its pool, or at the start where it enters none.
    entered: CancellationToken,
    enters: bool,
    ready: BoxFuture<'static, Result<Addresses>>,
    drain: Option<BoxFuture<'static, ()>>,
    drain_within: Duration,
    /// How long the components may take to stop: [`STOP_WITHIN`], and what [`Self::also_within`] adds.
    stop_within: Duration,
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
            #[cfg(feature = "servers")]
            probe: None,
            status, commands: receiver, components: JoinSet::new(), added: Vec::new(), cancellation: CancellationToken::new(), exit: CancellationToken::new(), entered: CancellationToken::new(), enters: false, ready: Box::pin(std::future::pending()),
            drain: None, drain_within: Duration::ZERO, stop_within: STOP_WITHIN, stop: None, after_stop: None, held: Vec::new(),
        };
        Supervision { driver, commands, lifecycle: HostLifecycle(lifecycle) }
    }

    /// What the process waits on before it serves: its listeners bound and, for a node, its member record published.
    pub(crate) fn ready_with(&mut self, ready: BoxFuture<'static, Result<Addresses>>) {
        self.ready = ready;
    }

    /// The serving roles publish probe accept totals through their process registry.
    pub(crate) fn register_probe(&mut self, server: &crate::ServerHandle) -> Result<()> {
        #[cfg(feature = "servers")]
        if let Some((_, probe)) = &self.probe {
            let registration = server.metric_registry().register_accept("probe", std::sync::Arc::clone(probe.accept_metrics()))?;
            self.hold(registration);
        }
        #[cfg(not(feature = "servers"))]
        let _ = server;
        Ok(())
    }

    /// The totals of `listener`, which the process registry of `server` publishes for the process's life.
    pub(crate) fn count_accepts(&mut self, server: &crate::ServerHandle, listener: &str) -> Result<std::sync::Arc<rtdb_net::listen::AcceptMetrics>> {
        let accepts = std::sync::Arc::default();
        let registration = server.metric_registry().register_accept(listener, std::sync::Arc::clone(&accepts))?;
        self.hold(registration);
        Ok(accepts)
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
    #[track_caller]
    pub(crate) fn spawn(&mut self, component: impl Future<Output = Result<()>> + Send + 'static) {
        let (entered, stopped) = (self.entered.clone(), self.cancellation.clone());
        self.add(async move {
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
    #[track_caller]
    pub(crate) fn watch(&mut self, watcher: impl Future<Output = ()> + Send + 'static) {
        self.add(async move { watcher.await; Ok(()) });
    }

    #[track_caller]
    fn add(&mut self, component: impl Future<Output = Result<()>> + Send + 'static) {
        self.added.push((self.components.spawn(component), Location::caller()));
    }

    /// Holds every component but the [watchers](Self::watch), and the process from serving, until `entry` answers `true`. An error of `entry` ends the
    /// process. `entry` watches the driver's cancellation and answers `false` for it.
    #[track_caller]
    pub(crate) fn enter_with(&mut self, entry: impl Future<Output = Result<bool>> + Send + 'static) {
        self.enters = true;
        let entered = self.entered.clone();
        self.add(async move {
            if entry.await? { entered.cancel(); }
            Ok(())
        });
    }

    /// What a requested shutdown runs before the components stop, bounded by `within`.
    pub(crate) fn drain_with(&mut self, within: Duration, drain: BoxFuture<'static, ()>) {
        self.drain = Some(drain);
        self.drain_within = within;
    }

    /// Gives the components `grace` beyond [`STOP_WITHIN`], for a listener that lets its clients finish.
    pub(crate) fn also_within(&mut self, grace: Duration) {
        self.stop_within = self.stop_within.saturating_add(grace);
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
            let mut desk = HostDesk {
                host: self,
                #[cfg(feature = "servers")]
                probe: None,
                failure: None,
            };
            let stopped = drive_exclusive(Supervising::Starting, &mut desk, &mut ()).await;
            let HostDesk { mut host, failure, .. } = desk;
            let exit = HostExit::of(ending_step::ending(failure, stopped.cause()));
            host.held.clear();
            host.status.send_replace(HostStatus::Stopped(exit.clone()));
            exit.answer()
        }
    }

    /// Stops every component and joins it, for as long as they may take. One that has not stopped by then is named and aborted, and
    /// the process ends without it. Then it runs the cleanup.
    async fn stop_components(&mut self) -> Option<Anomaly> {
        let told = tokio::time::Instant::from_std(rtdb_effects::system::monotonic().now().into_std());
        self.cancellation.cancel();
        if let Some(stop) = self.stop.take() {
            stop();
        }
        let mut failure = None;
        let joined = tokio::time::timeout_at(told + self.stop_within, async {
            while let Some(joined) = self.components.join_next().await {
                failure = ending_step::first_failure(failure.take(), ending_step::failure_of(ended(joined)));
            }
        }).await;
        if joined.is_err() {
            for (component, added_at) in &self.added {
                if component.is_finished() { continue; }
                tracing::error!(target: "rtdb::incident", %added_at,
                    "A component of the process did not stop within its time. The process ends without it");
                failure.get_or_insert_with(|| Anomaly::from_code(
                    crate::errors::COMPONENT, format!("The component added at {added_at} did not stop"),
                ));
            }
            self.components.abort_all();
        }
        if let Some(cleanup) = self.after_stop.take()
            && tokio::time::timeout_at(told + self.stop_within + CLEANUP_WITHIN, cleanup).await.is_err()
        {
            tracing::error!(target: "rtdb::incident", "The cleanup of the process did not end within its time. The process ends without it");
        }
        failure
    }
}

type Joined = std::result::Result<Result<()>, tokio::task::JoinError>;

/// How the component behind `joined` ended. The stop interrupts components, which is no failure of theirs.
fn ended(joined: Joined) -> ComponentEnd<Anomaly, tokio::task::JoinError> {
    let interrupted = matches!(&joined, Ok(Err(error)) if error.category() == AnomalyCategory::Interrupted);
    ending_step::component_end(joined, interrupted)
}

enum HostNews {
    Ready(Result<Addresses>),
    Command(Command),
    Exit,
    Joined(Joined),
}

/// Holds what the process runs, and does what its [`Supervising`] decides.
struct HostDesk {
    host: HostDriver,
    /// The probe's handle, once the process serves.
    #[cfg(feature = "servers")]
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
                #[cfg(feature = "servers")]
                if let Some((handle, listener)) = self.host.probe.take() {
                    addresses.probe = Some(handle.address().clone());
                    self.host.spawn(listener.run());
                    self.probe = Some(handle);
                }
                #[cfg(not(feature = "servers"))]
                let _ = &mut addresses;
                self.host.status.send_replace(HostStatus::Serving(addresses));
                HostEvent::Ready
            }
            HostNews::Command(Command::Shutdown) => HostEvent::Shutdown,
            HostNews::Command(Command::Kill) => HostEvent::Stop(Cause::Killed),
            HostNews::Exit => HostEvent::Stop(Cause::Requested),
            HostNews::Ready(Err(error)) => self.failed(error),
            HostNews::Joined(joined) => match ended(joined) {
                ComponentEnd::Ended => HostEvent::ComponentEnded,
                ComponentEnd::Failed(error) => self.failed(error),
                ComponentEnd::Lost(panicked) => {
                    self.failed(Anomaly::from_code(crate::errors::COMPONENT, rtdb_effects::task_stopped(&panicked)))
                }
            },
        }
    }

    async fn carry_out(&mut self, act: HostAct) -> HostEvent {
        match act {
            HostAct::Drain => {
                #[cfg(feature = "servers")]
                if let Some(listener) = &self.probe { listener.shutdown(); }
                self.host.status.send_replace(HostStatus::Draining);
                if self.host.entered.is_cancelled() && let Some(drain) = self.host.drain.take() {
                    let _ = tokio::time::timeout(self.host.drain_within, drain).await;
                }
                HostEvent::DrainEnded
            }
            HostAct::StopComponents => {
                let stopping = self.host.stop_components().await;
                self.failure = ending_step::first_failure(self.failure.take(), stopping);
                HostEvent::AllStopped
            }
        }
    }
}

impl HostDesk {
    fn failed(&mut self, error: Anomaly) -> HostEvent {
        self.failure = ending_step::first_failure(self.failure.take(), Some(error));
        HostEvent::Stop(Cause::Failed)
    }
}

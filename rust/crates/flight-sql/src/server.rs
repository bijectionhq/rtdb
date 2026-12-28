#[path = "server_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod server_step;

use std::sync::Arc;

use self::server_step::{Event, Shutdown, Turn};

use rtdb_auth::Authenticator;
use bijection_effects::WallClock;
use rtdb_grpc::{request_body::RequestMemory, router::GrpcPathRouter};
use rtdb_session::host::SessionHost;
use rtdb_value::error::Result;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::{FlightPorts, FlightTransport, messages::ChargedFlight, service::{ServerStatus, Service}};

/// Stops the Flight SQL service and observes its sessions and calls.
#[derive(Clone)]
pub struct ServerHandle {
    cancellation: CancellationToken,
    status: watch::Receiver<ServerStatus>,
}

impl ServerHandle {
    pub fn shutdown(&self) { self.cancellation.cancel(); }
    pub fn status(&self) -> ServerStatus { self.status.borrow().clone() }
    pub fn watch_status(&self) -> watch::Receiver<ServerStatus> { self.status.clone() }
}

/// The Flight SQL service mounted on a gRPC listener's router; its run sweeps idle sessions, transactions and prepared
/// statements until the service stops, then waits for its calls to finish.
pub struct ServerDriver {
    service: Service,
}

impl ServerDriver {
    pub fn new(transport: FlightTransport, ports: FlightPorts, sessions: SessionHost, authenticator: Arc<Authenticator>) -> Result<(ServerHandle, Self)> {
        let clock = sessions.wall().clone();
        Self::with_clock(transport, ports, sessions, authenticator, clock)
    }

    pub fn with_clock(transport: FlightTransport, ports: FlightPorts, sessions: SessionHost, authenticator: Arc<Authenticator>, clock: Arc<dyn WallClock>) -> Result<(ServerHandle, Self)> {
        transport.validate()?;
        let cancellation = sessions.node().cancellation().child_token();
        let (sender, receiver) = watch::channel(ServerStatus::default());
        let service = Service::new(sessions, authenticator, transport, ports, clock, cancellation.clone(), sender)?;
        Ok((ServerHandle { cancellation, status: receiver }, Self { service }))
    }

    /// Adds the Flight SQL service and its egress requirement to the listener's table.
    pub fn register_flight(&self, router: &mut GrpcPathRouter) {
        let unadmitted = RequestMemory::unadmitted(self.service.memory(), self.service.request_bytes());
        router.register_flight(ChargedFlight::new(&self.service, unadmitted.clone()), unadmitted, self.service.0.node.default_statement_timeout());
    }

    pub async fn run(self) -> Result<()> {
        let cancellation = self.service.0.cancellation.clone();
        let clock = self.service.0.node.monotonic();
        let mut sweep = clock.now();
        let service = self.service.clone();
        let mut judge = std::pin::pin!(rtdb_session::judge_in_rounds(self.service.0.node.monotonic(), move || service.held_reads()));
        loop {
            let event = tokio::select! {
                biased;
                () = cancellation.cancelled() => Event::Cancelled,
                _ = clock.sleep_until(sweep) => {
                    sweep = sweep.saturating_add(self.service.0.transport.sweep_interval);
                    Event::Tick
                }
                () = &mut judge => Event::Judged,
            };
            match server_step::turn(event) {
                Turn::Stop => break,
                Turn::Sweep => self.service.sweep(),
                Turn::Continue => {}
            }
        }
        self.finish().await;
        Ok(())
    }

    async fn finish(&self) {
        let mut pending = Some(server_step::begin_shutdown());
        while let Some(stage) = pending {
            match stage {
                // A call already inside at the first close can still open a session.
                Shutdown::Close | Shutdown::CloseAgain => self.service.close(),
                Shutdown::Drain => self.service.0.calls.drained().await,
                Shutdown::Report => self.service.0.calls.report_stopped(),
            }
            pending = server_step::next(stage);
        }
    }
}

impl Drop for ServerDriver {
    fn drop(&mut self) {
        self.service.0.cancellation.cancel();
        self.service.close();
    }
}

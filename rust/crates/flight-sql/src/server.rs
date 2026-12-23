use std::sync::Arc;

use arrow_flight::flight_service_server::FlightServiceServer;
use rtdb_auth::Authenticator;
use logkeeper_contract::effects::WallClock;
use rtdb_grpc::{request_body::RequestMemory, router::GrpcPathRouter};
use rtdb_session::host::SessionHost;
use rtdb_value::error::Result;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::{FlightPorts, FlightTransport, service::{ServerStatus, Service}};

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
        let flight = FlightServiceServer::new(self.service.clone())
            .max_decoding_message_size(self.service.request_bytes())
            .max_encoding_message_size(self.service.0.transport.maximum_message_bytes);
        let unadmitted = RequestMemory::unadmitted(self.service.memory(), self.service.request_bytes());
        router.register_flight(flight, unadmitted, self.service.0.node.default_statement_timeout());
    }

    pub async fn run(self) -> Result<()> {
        let cancellation = self.service.0.cancellation.clone();
        let mut sweep = tokio::time::interval(self.service.0.transport.sweep_interval);
        let service = self.service.clone();
        let mut judge = std::pin::pin!(async move {
            loop {
                tokio::time::sleep(rtdb_session::HeldJudgement::EVERY).await;
                service.judge_held_reads().await;
            }
        });
        loop {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => break,
                _ = sweep.tick() => self.service.sweep(),
                () = &mut judge => {}
            }
        }
        self.service.close();
        self.service.0.calls.drained().await;
        // A call that was inside at the first close can have opened a session after it.
        self.service.close();
        self.service.0.calls.report_stopped();
        Ok(())
    }
}

impl Drop for ServerDriver {
    fn drop(&mut self) {
        self.service.0.cancellation.cancel();
        self.service.close();
    }
}

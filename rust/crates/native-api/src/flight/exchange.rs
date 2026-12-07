use std::{pin::Pin, sync::Arc};

use arrow_flight::FlightData;
use futures::Stream;
use rtdb_budget::memory::MemoryBudget;
use rtdb_crypto::ConnectionProof;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming, metadata::MetadataMap};

pub const WATCH_SESSION_HEADER: &str = "x-rtdb-watch-session";

pub type ExchangeOutput<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

#[derive(Clone, Copy, Default)]
pub struct RequestOrigin {
    pub proof: ConnectionProof,
    pub remote: Option<std::net::SocketAddr>,
    pub relayed: bool,
}

/// An admitted exchange owns the transport's call lease through the last reply frame.
pub trait ExchangeCall<D, P, Grant, Cutoff>: Send + Sync {
    fn origin(&self) -> RequestOrigin;
    fn principal(&self) -> &Arc<P>;
    fn authenticate_subscription<'a>(
        &'a self,
        capability_chain: &'a [u8],
    ) -> Pin<Box<dyn std::future::Future<Output = rtdb_value::error::Result<Arc<P>>> + Send + 'a>>;
    fn database_name(&self) -> &str;
    fn cancellation(&self) -> &CancellationToken;
    fn memory(&self) -> &Arc<MemoryBudget>;
    fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic>;
    fn wall(&self) -> Arc<dyn rtdb_effects::WallClock>;
    fn attachment(&mut self) -> Result<Arc<D>, Status>;
    fn attachment_named(&mut self, name: &str) -> Result<Arc<D>, Status>;

    fn check_attachment(&self, database: &Arc<D>) -> Result<(), Status>;
    fn response_metadata(&self) -> Result<MetadataMap, Status>;
    fn error(&self, error: Status) -> Status;
    fn delivery_headers(&self, grant: &Grant, streaming: bool)
        -> Result<(MetadataMap, Option<Cutoff>), Status>;
    fn handoff(&self, grant: Grant, cutoff: Option<Cutoff>) -> Result<(), Status>;
}

#[async_trait::async_trait]
pub trait FlightExchange<D, P, Grant, Cutoff>: std::fmt::Debug + Send + Sync {
    fn enabled(&self) -> bool;
    fn authenticates_each_request(&self) -> bool { false }
    fn admission_status(&self, error: Status) -> Status { error }

    async fn exchange(
        &self, call: Box<dyn ExchangeCall<D, P, Grant, Cutoff>>, request: Request<Streaming<FlightData>>,
    ) -> Result<Response<ExchangeOutput<FlightData>>, Status>;
}

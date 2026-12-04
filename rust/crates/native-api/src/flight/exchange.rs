use std::{pin::Pin, sync::Arc};

use arrow_flight::FlightData;
use futures::Stream;
use rtdb_columnar::MemoryBudget;
use rtdb_keys::storage::sealing::{DeliveryDeadline, PlaintextDelivery};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming, metadata::MetadataMap};

pub type ExchangeOutput<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// An admitted exchange owns the transport's call lease through the last reply frame.
pub trait ExchangeCall<D, P>: Send + Sync {
    fn verified_credential(&self) -> bool;
    fn principal(&self) -> &Arc<P>;
    fn database_name(&self) -> &str;
    fn cancellation(&self) -> &CancellationToken;
    fn memory(&self) -> &Arc<MemoryBudget>;
    fn runtime_clock(&self) -> &'static dyn rtdb_types::HostClock;
    fn attachment(&mut self) -> Result<Arc<D>, Status>;
    fn check_attachment(&self, database: &Arc<D>) -> Result<(), Status>;
    fn response_metadata(&self) -> Result<MetadataMap, Status>;
    fn error(&self, error: Status) -> Status;
    fn delivery_headers(&self, grant: &PlaintextDelivery, streaming: bool)
        -> Result<(MetadataMap, Option<DeliveryDeadline>), Status>;
    fn handoff(&self, grant: PlaintextDelivery, cutoff: Option<DeliveryDeadline>) -> Result<(), Status>;
}

#[async_trait::async_trait]
pub trait FlightExchange<D, P>: std::fmt::Debug + Send + Sync {
    fn enabled(&self) -> bool;

    async fn exchange(
        &self, call: Box<dyn ExchangeCall<D, P>>, request: Request<Streaming<FlightData>>,
    ) -> Result<Response<ExchangeOutput<FlightData>>, Status>;
}

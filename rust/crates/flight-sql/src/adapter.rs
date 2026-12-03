use std::fmt::Debug;
use std::sync::{Arc, OnceLock};

use arrow_flight::FlightData;
use futures::StreamExt;
use prost::Message;
use rtdb_adapter::{
    Outcome, ReadStream, Rows, SubmitBackend, SubmitResult, Verb, WriterBinding,
    proto::{ReadRequest, SubmitRequest},
    read_exchange, submit_exchange,
};
use rtdb_auth::Principal;
use rtdb_columnar::MemoryBudget;
use rtdb_node::{Database, DatabaseAccess, SessionIdentity};
use rtdb_storage::sealing::{PlaintextDelivery, PlaintextView};
use rtdb_types::Anomaly;
use tokio_util::sync::CancellationToken;
use tonic::{Response, Status, Streaming};

use crate::{
    error::{cancelled, status, unsupported},
    service::{Call, Output, Service},
    wire,
};

#[async_trait::async_trait]
pub trait AdapterRoute: Debug + Send + Sync {
    async fn read(&self, call: AdapterCall, request: ReadRequest) -> Outcome<AdapterRead>;
}

#[async_trait::async_trait]
pub trait AdapterSubmitRoute: Debug + Send + Sync {
    async fn bind_writer(&self, call: &AdapterCall) -> Outcome<WriterBinding>;

    async fn submit(
        &self,
        call: &AdapterCall,
        writer: WriterBinding,
        request: SubmitRequest,
        rows: Rows,
    ) -> Outcome<SubmitResult>;
}

struct AdmittedSubmit {
    call: AdapterCall,
    route: Arc<dyn AdapterSubmitRoute>,
    binding: Outcome<WriterBinding>,
}

#[async_trait::async_trait]
impl SubmitBackend for AdmittedSubmit {
    fn bind_writer(&self) -> Outcome<WriterBinding> {
        self.binding.clone()
    }

    async fn submit(
        &self,
        writer: WriterBinding,
        request: SubmitRequest,
        rows: Rows,
    ) -> Outcome<SubmitResult> {
        self.route.submit(&self.call, writer, request, rows).await
    }
}

enum RegisteredRoute {
    Read(Arc<dyn AdapterRoute>),
    Submit(Arc<dyn AdapterSubmitRoute>),
}

impl RegisteredRoute {
    fn access(&self) -> DatabaseAccess {
        match self {
            Self::Read(_) => DatabaseAccess::Read,
            Self::Submit(_) => DatabaseAccess::Write,
        }
    }
}

pub struct AdapterCall {
    pub database: Arc<Database>,
    pub principal: Arc<Principal>,
    pub cancellation: CancellationToken,
}

pub struct AdapterRead {
    pub chunks: ReadStream,
    pub delivery: Arc<dyn AdapterReadDelivery>,
}

#[async_trait::async_trait]
pub trait AdapterReadDelivery: Send + Sync {
    async fn grant(
        &self,
        cancellation: &CancellationToken,
    ) -> rtdb_types::Result<PlaintextDelivery>;
}

#[async_trait::async_trait]
impl AdapterReadDelivery for PlaintextView {
    async fn grant(&self, _: &CancellationToken) -> rtdb_types::Result<PlaintextDelivery> {
        self.grant().await
    }
}

impl Service {
    fn adapter_attachment(&self, call: &mut Call) -> Result<Arc<Database>, Status> {
        let catalog = self.0.node.catalog();
        let database = match call.adapter_attachment.take() {
            Some(database) => database,
            // A name with no open database here was dropped or moved: the caller re-resolves it (SPEC §9.2).
            None if catalog.is_managed() => catalog.database(&call.database).map_err(|_| {
                call.error(status(Anomaly::gone(format!(
                    "No open database is named {} here",
                    call.database
                ))))
            })?,
            None => {
                return Err(call.error(Status::permission_denied(
                    "The adapter requires an admitted Multi database",
                )));
            }
        };
        call.hold_adapter_attachment(&database);
        self.check_attachment(call, &database)?;
        Ok(database)
    }

    pub(crate) async fn adapter_exchange(
        &self,
        mut call: Call,
        mut requests: Streaming<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        if !call.session.caller.verified_credential {
            return Err(call.error(Status::unauthenticated(
                "The adapter requires verified credentials",
            )));
        }
        let first = call
            .cancellation
            .run_until_cancelled(requests.message())
            .await
            .ok_or_else(cancelled)?
            .map_err(|error| call.error(error))?
            .ok_or_else(|| call.error(Status::invalid_argument("Missing adapter command frame")))?;
        let verb = first
            .flight_descriptor
            .as_ref()
            .and_then(Verb::from_descriptor);
        let route = match verb {
            Some(Verb::Read) => self
                .0
                .config
                .adapter_route
                .clone()
                .map(RegisteredRoute::Read),
            Some(Verb::Submit) => self
                .0
                .config
                .adapter_submit
                .clone()
                .map(RegisteredRoute::Submit),
            _ => None,
        }
        .ok_or_else(|| call.error(unsupported()))?;
        let principal = call.session.caller.principal.clone();
        principal
            .authorize_database(&call.database, route.access())
            .map_err(|error| call.error(status(error)))?;
        let database = self.adapter_attachment(&mut call)?;
        let first = retain_frame(first, call.memory(), 32).map_err(|error| call.error(error))?;

        let admitted = AdapterCall {
            database,
            principal,
            cancellation: call.cancellation.clone(),
        };
        let memory = call.memory().clone();
        let requests: Output<FlightData> =
            Box::pin(requests.map(move |frame| retain_frame(frame?, &memory, 32)));
        match route {
            RegisteredRoute::Read(route) => {
                self.adapter_read_exchange(call, route, admitted, first, requests)
                    .await
            }
            RegisteredRoute::Submit(route) => {
                self.adapter_submit_exchange(call, route, admitted, first, requests)
                    .await
            }
        }
    }

    async fn adapter_read_exchange(
        &self,
        call: Call,
        route: Arc<dyn AdapterRoute>,
        admitted: AdapterCall,
        first: FlightData,
        requests: Output<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let database = admitted.database.clone();
        let delivery = Arc::new(OnceLock::new());
        let published_delivery = delivery.clone();
        let mut frames = read_exchange(
            move |request| async move {
                let read = route.read(admitted, request).await?;
                let _ = published_delivery.set(read.delivery);
                Ok(read.chunks)
            },
            first,
            requests,
        )
        .map_err(|error| call.error(error))?;

        let schema = next_frame(&call, &mut frames)
            .await?
            .ok_or_else(|| call.error(Status::internal("Missing adapter reply schema")))?;
        let first = next_frame(&call, &mut frames)
            .await?
            .ok_or_else(|| call.error(Status::internal("Missing adapter read reply")))?;
        let delivery = delivery.get().cloned();
        let (headers, cutoff, first_grant) = match &delivery {
            Some(view) => {
                let grant = read_grant(&call, view.as_ref()).await?;
                let (headers, cutoff) = call
                    .delivery_headers(&grant, true)
                    .map_err(|error| call.error(error))?;
                (headers, cutoff, Some(grant))
            }
            None => (call.response(())?.metadata().clone(), None, None),
        };
        let service = self.clone();
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            yield retain_frame(schema, call.memory(), 1)?;
            service.check_attachment(&call, &database)?;
            if let Some(grant) = first_grant {
                call.handoff(grant, cutoff)?;
            }
            yield retain_frame(first, call.memory(), 1)?;
            while let Some(frame) = next_frame(&call, &mut frames).await? {
                let view = delivery.as_ref().ok_or_else(|| Status::internal("Adapter read continued after a refusal"))?;
                let grant = read_grant(&call, view.as_ref()).await?;
                service.check_attachment(&call, &database)?;
                call.handoff(grant, cutoff)?;
                yield retain_frame(frame, call.memory(), 1)?;
            }
        });
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }

    async fn adapter_submit_exchange(
        &self,
        call: Call,
        route: Arc<dyn AdapterSubmitRoute>,
        admitted: AdapterCall,
        first: FlightData,
        requests: Output<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        Verb::from_frame(&first).map_err(|error| call.error(error))?;
        let database = admitted.database.clone();
        let binding = call
            .cancellation
            .run_until_cancelled(route.bind_writer(&admitted))
            .await
            .ok_or_else(cancelled)?;
        let backend = AdmittedSubmit {
            call: admitted,
            route,
            binding,
        };
        let mut frames =
            submit_exchange(backend, first, requests).map_err(|error| call.error(error))?;
        let headers = call.response(())?.metadata().clone();
        let service = self.clone();
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            while let Some(frame) = next_frame(&call, &mut frames).await? {
                service.check_attachment(&call, &database)?;
                yield retain_frame(frame, call.memory(), 1)?;
            }
        });
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }
}

async fn next_frame(
    call: &Call,
    frames: &mut Output<FlightData>,
) -> Result<Option<FlightData>, Status> {
    call.cancellation
        .run_until_cancelled(frames.next())
        .await
        .ok_or_else(cancelled)
        .and_then(Option::transpose)
        .map_err(|error| call.error(error))
}

async fn read_grant(
    call: &Call,
    view: &dyn AdapterReadDelivery,
) -> Result<PlaintextDelivery, Status> {
    let grant = call
        .cancellation
        .run_until_cancelled(view.grant(&call.cancellation))
        .await
        .ok_or_else(cancelled)?
        .map_err(|error| call.error(status(error)))?;
    if !grant.is_bounded() {
        return Err(call.error(Status::unavailable(
            "The adapter read has no delivery fence",
        )));
    }
    Ok(grant)
}

fn retain_frame(
    mut frame: FlightData,
    memory: &Arc<MemoryBudget>,
    expansion: usize,
) -> Result<FlightData, Status> {
    let bytes = wire::add(512, wire::mul(frame.encoded_len(), expansion)?)?;
    let reservation = memory.reserve(bytes).map_err(status)?;
    frame.data_header = wire::retain(frame.data_header, reservation.clone());
    frame.data_body = wire::retain(frame.data_body, reservation.clone());
    frame.app_metadata = wire::retain(frame.app_metadata, reservation);
    Ok(frame)
}

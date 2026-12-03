use std::fmt::Debug;
use std::sync::{Arc, OnceLock};

use arrow_flight::FlightData;
use futures::StreamExt;
use prost::Message;
use rtdb_adapter::{
    DataSubmitError, DatabaseId, EraseBackend, FeedHoldRequest, HandoffBackend, HoldBackend, LifecycleBackend, Outcome, ReadStream, Rows,
    SubmitBackend, SubmitResult, Verb, WriterBinding, anomaly_refusal, erase_exchange, handoff_exchange, hold_exchange,
    lifecycle_exchange, lower_data_submit,
    proto::{self, EraseRecorded, EraseRequest, HandoffRequest, ReadRequest, SubmitRequest, refusal::Reason},
    read_exchange, receipt_submit, submit_exchange,
};
use rtdb_types::kernel::Epoch;
use sha2::{Digest, Sha256};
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

/// The database a call's attachment serves: the id requests must name.
fn attached_database(call: &AdapterCall) -> Option<DatabaseId> {
    call.database.database_id().map(DatabaseId)
}

#[async_trait::async_trait]
pub trait AdapterRoute: Debug + Send + Sync {
    /// The database the route binds the call to; a request naming another is refused `Gone{REBOUND}`.
    fn database_id(&self, call: &AdapterCall) -> Option<DatabaseId> {
        attached_database(call)
    }

    async fn read(&self, call: AdapterCall, request: ReadRequest) -> Outcome<AdapterRead>;
}

/// The adapter's erase action on an admitted database route.
#[async_trait::async_trait]
pub trait AdapterEraseRoute: Debug + Send + Sync {
    /// The database the route binds the call to; a request naming another is refused `Gone{REBOUND}`.
    fn database_id(&self, call: &AdapterCall) -> Option<DatabaseId> {
        attached_database(call)
    }

    async fn erase(&self, call: &AdapterCall, request: EraseRequest) -> Outcome<EraseRecorded>;
}

/// The erase route over the attachment's own database: one call into `rtdb_node::Database::erase_rows`.
/// The retry key is scoped to the authenticated principal before it becomes the erase's transaction key.
#[derive(Debug)]
pub struct NodeErase;

#[async_trait::async_trait]
impl AdapterEraseRoute for NodeErase {
    async fn erase(&self, call: &AdapterCall, request: EraseRequest) -> Outcome<EraseRecorded> {
        use proto::{EraseReach, erase_request::Selector};

        let table = request.table.as_ref().ok_or(Reason::UnknownTable(proto::Empty {}))?;
        let permit_digest = request.permit_digest.as_ref().try_into().map_err(|_| Reason::Unavailable(proto::Empty {}))?;
        let selector = match request.selector {
            Some(Selector::Keys(keys)) => rtdb_node::EraseSelector::Keys(keys.keys.iter().map(|key| key.to_vec()).collect()),
            Some(Selector::Predicate(predicate)) => rtdb_node::EraseSelector::Predicate(
                predicate.ranges.iter().map(|range| (range.start.to_vec(), range.end.as_ref().map(|end| end.to_vec()))).collect(),
            ),
            None => return Err(Reason::InvalidPredicate(proto::Empty {})),
        };
        let reach = match request.scope() {
            EraseReach::IssuerAndDescendants => rtdb_node::EraseReach::IssuerAndDescendants,
            EraseReach::Family => rtdb_node::EraseReach::Family,
        };
        let mut key = Sha256::new();
        key.update(b"rtdb.adapter.v1.erase\0");
        key.update(call.principal.user_id().unwrap_or_default().as_bytes());
        key.update(b"\0");
        key.update(&request.retry_key);
        let erase = rtdb_node::EraseRows {
            table: rtdb_types::TableRef::new(&table.schema, &table.name),
            key: key.finalize().to_vec(),
            permit_digest,
            selector,
            reach,
        };
        let erased = call.database.erase_rows(erase, &call.cancellation).await
            .map_err(|error| anomaly_refusal(&error).unwrap_or(Reason::Unavailable(proto::Empty {})))?;
        Ok(EraseRecorded {
            cut: Some(proto::Cut {
                database_id: request.database_id.clone(),
                position: erased.basis.position(),
                time_micros: Some(erased.system_time.0),
            }),
            erase_by_micros: erased.erase_by.0,
        })
    }
}

/// The adapter's lifecycle actions, which name no admitted database: the route hands each authenticated principal a
/// backend that forwards to the control plane, which authorizes and acts.
pub trait AdapterLifecycleRoute: Debug + Send + Sync {
    /// The backend for `principal`, or `None` when the principal names no one the control plane can vouch for.
    fn bind(&self, principal: &Principal) -> Option<Box<dyn LifecycleBackend>>;
}

/// The adapter's feed hold on an admitted database route.
#[async_trait::async_trait]
pub trait AdapterHoldRoute: Debug + Send + Sync {
    /// The database the route binds the call to; a request naming another is refused `Gone{REBOUND}`.
    fn database_id(&self, call: &AdapterCall) -> Option<DatabaseId> {
        attached_database(call)
    }

    async fn hold(&self, call: &AdapterCall, request: FeedHoldRequest) -> Outcome<proto::Cut>;
}

/// The feed hold over the attachment's own database: a history pin from the cursor's batch until the hold's `until`,
/// named by the authenticated principal and the client's hold id, so that a retry names the same pin.
#[derive(Debug)]
pub struct NodeHold;

#[async_trait::async_trait]
impl AdapterHoldRoute for NodeHold {
    async fn hold(&self, call: &AdapterCall, request: FeedHoldRequest) -> Outcome<proto::Cut> {
        let mut name = Sha256::new();
        name.update(b"rtdb.adapter.v1.hold\0");
        name.update(call.principal.user_id().unwrap_or_default().as_bytes());
        name.update(b"\0");
        name.update(request.client_id.to_be_bytes());
        let name = name.finalize().iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        let recorded = call.database.hold_feed(name, request.after.0, request.until, &call.cancellation).await
            .map_err(|error| anomaly_refusal(&error).unwrap_or(Reason::Unavailable(proto::Empty {})))?;
        Ok(proto::Cut {
            database_id: request.database.to_wire(),
            position: recorded.basis.position(),
            time_micros: Some(recorded.system_time.0),
        })
    }
}

struct AdmittedHold {
    call: AdapterCall,
    route: Arc<dyn AdapterHoldRoute>,
}

#[async_trait::async_trait]
impl HoldBackend for AdmittedHold {
    async fn hold(&self, request: FeedHoldRequest) -> Outcome<proto::Cut> {
        self.route.hold(&self.call, request).await
    }
}

struct AdmittedErase {
    call: AdapterCall,
    route: Arc<dyn AdapterEraseRoute>,
}

#[async_trait::async_trait]
impl EraseBackend for AdmittedErase {
    async fn erase(&self, request: EraseRequest) -> Outcome<EraseRecorded> {
        self.route.erase(&self.call, request).await
    }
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

/// The submit route over the attachment's own database: the writer binds the residence's journal and tenure epoch at
/// admission, and each submission resolves as one adapter operation in its ordered transaction pipeline, under the
/// authenticated principal, refusing `Fenced` once that epoch no longer holds the tenure.
#[derive(Debug)]
pub struct NodeSubmit;

fn refusal_of(error: &Anomaly) -> Reason {
    anomaly_refusal(error).unwrap_or(Reason::Unavailable(proto::Empty {}))
}

#[async_trait::async_trait]
impl AdapterSubmitRoute for NodeSubmit {
    async fn bind_writer(&self, call: &AdapterCall) -> Outcome<WriterBinding> {
        let database = attached_database(call).ok_or(Reason::Unavailable(proto::Empty {}))?;
        let writer = call.database.adapter_writer(&call.cancellation).await.map_err(|error| refusal_of(&error))?;
        Ok(WriterBinding { database, journal: writer.journal, epoch: Epoch(writer.epoch) })
    }

    async fn submit(&self, call: &AdapterCall, writer: WriterBinding, request: SubmitRequest, rows: Rows) -> Outcome<SubmitResult> {
        let submit = lower_data_submit(&writer, &request, &rows).map_err(|error| match error {
            DataSubmitError::RequiresOrderedControl => Reason::Unsupported(proto::refusal::Unsupported { feature: "ordered-control".into() }),
            DataSubmitError::Malformed(_) => Reason::IncompleteHistory(proto::Empty {}),
        })?;
        let principal = rtdb_tx::adapter::principal_digest(&call.principal.user_id().unwrap_or_default());
        let receipt = call.database.adapter_submit(writer.epoch.0, principal, submit, &call.cancellation).await
            .map_err(|error| refusal_of(&error))?;
        receipt_submit(writer.database, &receipt)
    }
}

/// The adapter's writer handoff on an admitted database route.
#[async_trait::async_trait]
pub trait AdapterHandoffRoute: Debug + Send + Sync {
    /// The database the route binds the call to; a request naming another is refused `Gone{REBOUND}`.
    fn database_id(&self, call: &AdapterCall) -> Option<DatabaseId> {
        attached_database(call)
    }

    async fn handoff(&self, call: &AdapterCall, request: HandoffRequest) -> Outcome<(Epoch, proto::Handoff)>;
}

/// The handoff route over the attachment's own database: the departing epoch flushes and announces its head and stops
/// appending, so a submission still bound to it refuses `Fenced`; the reply names the successor epoch for the control
/// plane to claim.
#[derive(Debug)]
pub struct NodeHandoff;

#[async_trait::async_trait]
impl AdapterHandoffRoute for NodeHandoff {
    async fn handoff(&self, call: &AdapterCall, request: HandoffRequest) -> Outcome<(Epoch, proto::Handoff)> {
        let handed = call.database.adapter_handoff(request.from_epoch, &call.cancellation).await
            .map_err(|error| refusal_of(&error))?;
        let successor = handed.epoch.checked_add(1).ok_or(Reason::EpochExhausted(proto::Empty {}))?;
        Ok((Epoch(handed.epoch), proto::Handoff {
            cut: Some(proto::Cut {
                database_id: request.database_id.clone(),
                position: handed.cut.basis.position(),
                time_micros: (handed.cut.basis.position() > 0).then_some(handed.cut.system_time.0),
            }),
            epoch: successor,
            last_writer: None,
        }))
    }
}

struct AdmittedHandoff {
    call: AdapterCall,
    route: Arc<dyn AdapterHandoffRoute>,
}

#[async_trait::async_trait]
impl HandoffBackend for AdmittedHandoff {
    async fn handoff(&self, request: HandoffRequest) -> Outcome<(Epoch, proto::Handoff)> {
        self.route.handoff(&self.call, request).await
    }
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
    Erase(Arc<dyn AdapterEraseRoute>),
    Hold(Arc<dyn AdapterHoldRoute>),
    Handoff(Arc<dyn AdapterHandoffRoute>),
}

impl RegisteredRoute {
    fn access(&self) -> DatabaseAccess {
        match self {
            Self::Read(_) => DatabaseAccess::Read,
            Self::Submit(_) | Self::Erase(_) | Self::Hold(_) | Self::Handoff(_) => DatabaseAccess::Write,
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
        if verb.is_some_and(Verb::is_lifecycle) {
            return self.adapter_lifecycle_exchange(call, first, requests).await;
        }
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
            Some(Verb::Erase) => self
                .0
                .config
                .adapter_erase
                .clone()
                .map(RegisteredRoute::Erase),
            Some(Verb::Hold) => self
                .0
                .config
                .adapter_hold
                .clone()
                .map(RegisteredRoute::Hold),
            Some(Verb::Handoff) => self
                .0
                .config
                .adapter_handoff
                .clone()
                .map(RegisteredRoute::Handoff),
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
            RegisteredRoute::Erase(route) => {
                self.adapter_erase_exchange(call, route, admitted, first, requests)
                    .await
            }
            RegisteredRoute::Hold(route) => {
                self.adapter_hold_exchange(call, route, admitted, first, requests)
                    .await
            }
            RegisteredRoute::Handoff(route) => {
                self.adapter_handoff_exchange(call, route, admitted, first, requests)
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
        let bound = route.database_id(&admitted).ok_or_else(|| {
            call.error(Status::unavailable("The adapter attachment names no database"))
        })?;
        let delivery = Arc::new(OnceLock::new());
        let published_delivery = delivery.clone();
        let mut frames = read_exchange(
            bound,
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

impl Service {
    async fn adapter_erase_exchange(
        &self,
        call: Call,
        route: Arc<dyn AdapterEraseRoute>,
        admitted: AdapterCall,
        first: FlightData,
        requests: Output<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let database = admitted.database.clone();
        let bound = route.database_id(&admitted).ok_or_else(|| {
            call.error(Status::unavailable("The adapter attachment names no database"))
        })?;
        let backend = AdmittedErase { call: admitted, route };
        let mut frames =
            erase_exchange(bound, backend, first, requests).map_err(|error| call.error(error))?;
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

impl Service {
    async fn adapter_lifecycle_exchange(
        &self,
        call: Call,
        first: FlightData,
        requests: Streaming<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let route = self.0.config.adapter_lifecycle.clone().ok_or_else(|| call.error(unsupported()))?;
        let backend = route.bind(&call.session.caller.principal).ok_or_else(|| {
            call.error(Status::unauthenticated("The adapter lifecycle requires a named principal"))
        })?;
        let first = retain_frame(first, call.memory(), 32).map_err(|error| call.error(error))?;
        let memory = call.memory().clone();
        let requests: Output<FlightData> =
            Box::pin(requests.map(move |frame| retain_frame(frame?, &memory, 32)));
        let mut frames =
            lifecycle_exchange(backend, first, requests).map_err(|error| call.error(error))?;
        let headers = call.response(())?.metadata().clone();
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            while let Some(frame) = next_frame(&call, &mut frames).await? {
                yield retain_frame(frame, call.memory(), 1)?;
            }
        });
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }

    async fn adapter_hold_exchange(
        &self,
        call: Call,
        route: Arc<dyn AdapterHoldRoute>,
        admitted: AdapterCall,
        first: FlightData,
        requests: Output<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let database = admitted.database.clone();
        let bound = route.database_id(&admitted).ok_or_else(|| {
            call.error(Status::unavailable("The adapter attachment names no database"))
        })?;
        let backend = AdmittedHold { call: admitted, route };
        let mut frames =
            hold_exchange(bound, backend, first, requests).map_err(|error| call.error(error))?;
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

impl Service {
    async fn adapter_handoff_exchange(
        &self,
        call: Call,
        route: Arc<dyn AdapterHandoffRoute>,
        admitted: AdapterCall,
        first: FlightData,
        requests: Output<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let database = admitted.database.clone();
        let bound = route.database_id(&admitted).ok_or_else(|| {
            call.error(Status::unavailable("The adapter attachment names no database"))
        })?;
        let backend = AdmittedHandoff { call: admitted, route };
        let mut frames =
            handoff_exchange(bound, backend, first, requests).map_err(|error| call.error(error))?;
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

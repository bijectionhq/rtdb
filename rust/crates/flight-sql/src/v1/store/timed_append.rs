use std::{sync::Arc, time::Duration};

use arrow_flight::FlightData;
use bytes::Bytes;
use prost::Message as _;
use rtdb_node::{
    CertifiedDecisionClock, Database, DatabaseAccess, SessionIdentity,
    serving::{LogId, TimedStoreAppend, TimedStoreAuthorizer, TimedStoreCommitment, TimedStoreReceipt},
};
use rtdb_log::SignedTime;
use rtdb_types::{Anomaly, AnomalyCategory, TimedLogCutoff, Timestamp};
use tokio::sync::oneshot;
use tonic::{Response, Status, Streaming, metadata::MetadataMap};

use super::{StoreAppendInput, TIMED_APPEND_CAPABILITY, append_reply, error, proto};
use crate::{
    TimedStoreWriter,
    service::{Call, Output, Service},
    state::{Caller, TimedStoreSession},
    wire,
};

pub(crate) const DATABASE_ID_HEADER: &str = "x-rtdb-store-timed-database-id-bin";
const MAX_BODY_BYTES: usize = (64 << 20) - 1024;
const BEGIN_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) fn requested_database_id(metadata: &MetadataMap) -> Result<Option<[u8; 16]>, Status> {
    let values = metadata.get_all(TIMED_APPEND_CAPABILITY);
    let mut values = values.iter();
    let pins = metadata.get_all_bin(DATABASE_ID_HEADER);
    let mut pins = pins.iter();
    match (values.next(), pins.next()) {
        (None, None) => Ok(None),
        (Some(version), Some(pin)) if version == "1" && values.next().is_none() && pins.next().is_none() => {
            let bytes = pin.to_bytes().map_err(|_| error::incorrect("Invalid timed Store database id header"))?;
            let database_id = super::database_id(&bytes)?;
            if database_id == [0; 16] {
                return Err(error::incorrect("Timed Store requires a nonzero database id"));
            }
            Ok(Some(database_id))
        },
        _ => Err(error::incorrect("A timed Store capability offer requires one version and one database id")),
    }
}

struct Input {
    stream: Streaming<FlightData>,
    remaining: usize,
}

impl Input {
    async fn message(
        &mut self, call: &Call,
    ) -> Result<(proto::timed_append_input::Message, Arc<rtdb_columnar::MemoryReservation>), Status> {
        let frame = self.stream.message().await?
            .ok_or_else(|| error::incorrect("The timed Store exchange ended before its next message"))?;
        if frame.flight_descriptor.is_some() || !frame.data_header.is_empty() || !frame.app_metadata.is_empty()
            || frame.data_body.is_empty()
        {
            return Err(error::incorrect("A timed Store frame contains only a protobuf body"));
        }
        let bytes = frame.data_body;
        self.remaining = self.remaining.checked_sub(bytes.len())
            .ok_or_else(|| Status::resource_exhausted("The timed Store exchange exceeds its byte limit"))?;
        let memory = call.reserve(wire::add(wire::mul(bytes.len(), 32)?, 4096)?)?;
        Ok((decode_input(bytes)?, memory))
    }

    async fn end(&mut self) -> Result<(), Status> {
        if self.stream.message().await?.is_some() {
            return Err(error::incorrect("The timed Store exchange has an extra message after confirmation"));
        }
        Ok(())
    }
}

fn decode_input(bytes: Bytes) -> Result<proto::timed_append_input::Message, Status> {
    let message = proto::TimedAppendInput::decode(bytes.clone())
        .map_err(|_| error::incorrect("Invalid timed Store protobuf"))?;
    if message.encode_to_vec().as_slice() != bytes.as_ref() {
        return Err(error::incorrect("The timed Store protobuf is not canonical"));
    }
    message.message.ok_or_else(|| error::incorrect("Missing timed Store message"))
}

impl Service {
    fn timed_store_writer(&self, caller: &Caller) -> Result<&TimedStoreWriter, Status> {
        let writer = self.0.config.timed_store_writer.as_ref().ok_or_else(unavailable)?;
        if self.follower_only() || self.0.config.playground || !caller.verified_credential || caller.mac.is_none()
            || caller.principal.label_scope().is_some() || caller.principal.workload_grant().is_some()
            || caller.principal.user_id() != Some(writer.principal.as_str())
        {
            return Err(Status::permission_denied("Timed Store requires the installed Kernel writer"));
        }
        Ok(writer)
    }

    async fn require_timed_store_attachment(
        &self,
        database: &Database,
        database_id: [u8; 16],
    ) -> Result<(), Status> {
        let driver = database.serving_driver().ok_or_else(unavailable)?;
        if driver.database_id() != database_id {
            return Err(Status::failed_precondition("The timed Store database id changed"));
        }
        if database.read_only() {
            return Err(unavailable());
        }
        let admits = match driver.timed_store() {
            Some(timed) => timed.admits_timed_append().await,
            None => false,
        };
        if !admits {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(crate) async fn admit_timed_store_handshake(
        &self, caller: &Caller, database: &str, database_id: [u8; 16],
    ) -> Result<(Arc<Database>, TimedStoreSession), Status> {
        let writer = self.timed_store_writer(caller)?;
        let catalog = self.0.node.catalog();
        if !catalog.is_managed() && !catalog.is_placed() {
            return Err(unavailable());
        }
        if database.contains('@') {
            return Err(error::incorrect("The timed Store handshake names its database and database id separately"));
        }
        caller.principal.authorize_database(database, DatabaseAccess::Write).map_err(error::anomaly)?;
        let database = catalog.database(database).map_err(error::anomaly)?;
        self.require_timed_store_attachment(&database, database_id).await?;
        let clock = writer.clocks.clock_for(database.application_placement(), database_id).await.map_err(error::anomaly)?
            .filter(|clock| clock.supports_timed_store(database_id)).ok_or_else(unavailable)?;
        Ok((database, TimedStoreSession { database_id, clock }))
    }

    async fn timed_store_target(
        &self, call: &Call,
    ) -> Result<(Arc<Database>, [u8; 16], Arc<CertifiedDecisionClock>), Status> {
        let session = call.session.timed_store.as_ref()
            .ok_or_else(|| Status::permission_denied("Timed Store requires its own writer handshake"))?;
        if call.session.fresh_replica || call.session.placed_database() != Some(call.database.as_str()) {
            return Err(Status::permission_denied("Timed Store requires the installed Kernel writer"));
        }
        self.timed_store_writer(&call.session.caller)?;
        let (database, database_id, scope) = self.store_database(call, DatabaseAccess::Write, Some(&session.database_id)).await?;
        if scope.is_some() {
            return Err(unavailable());
        }
        self.require_timed_store_attachment(&database, database_id).await?;
        self.check_attachment(call, &database)?;
        Ok((database, database_id, session.clock.clone()))
    }

    pub(crate) async fn timed_store_exchange(
        &self,
        call: Call,
        stream: Streaming<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        if call.minted {
            return Err(Status::permission_denied("Timed Store requires an authenticated Store session"));
        }
        let (database, database_id, clock) = self.timed_store_target(&call).await.map_err(|status| call.error(status))?;
        let mut input = Input { stream, remaining: self.0.config.maximum_message_bytes.min(MAX_BODY_BYTES) };
        let first = call.cancellation.run_until_cancelled(tokio::time::timeout(BEGIN_TIMEOUT, input.message(&call))).await
            .ok_or_else(crate::error::cancelled)?
            .map_err(|_| Status::deadline_exceeded("Timed Store did not send its initial message"))??;
        let (proto::timed_append_input::Message::Begin(begin), memory) = first else {
            return Err(error::incorrect("The timed Store exchange must begin with its two append plans"));
        };
        let preview = begin.preview.ok_or_else(|| error::incorrect("Missing Kernel authorization preview"))?;
        let effect = begin.effect.ok_or_else(|| error::incorrect("Missing timed Store effect"))?;
        let fence = append_fence(&preview, database_id)?;
        if append_fence(&effect, database_id)? != fence || preview.key == effect.key {
            return Err(error::incorrect("The timed Store pair needs matching writer fences and different keys"));
        }
        let shape = companion_shape(preview.clone());
        let (preview, validation) = StoreAppendInput::parse(preview)?.transaction(database_id, None, true, false, Arc::clone(&memory))?;
        let (effect, effect_validation) = StoreAppendInput::parse(effect)?.transaction(database_id, None, true, false, memory)?;
        if validation || effect_validation {
            return Err(error::incorrect("The timed Store pair requires two appends with effects"));
        }
        let application_log = LogId(u128::from_be_bytes(fixed_bytes(begin.application_log, "application log ID")?));
        if application_log.0 == 0 {
            return Err(error::incorrect("Missing pinned application log ID"));
        }
        let decision_before = Timestamp(begin.decision_before_micros);
        let log_cutoff = TimedLogCutoff::new(
            Timestamp(begin.log_before_micros),
            fixed_bytes(begin.receiver_certificate_sha256, "receiver certificate digest")?,
        ).map_err(error::anomaly)?;
        clock.admit_timed_store(database_id, decision_before, log_cutoff).await.map_err(error::anomaly)?;
        self.check_attachment(&call, &database)?;

        let call = Arc::new(call);
        let service = self.clone();
        let (send, mut prepared) = oneshot::channel();
        let authorize: TimedStoreAuthorizer = {
            let call = Arc::clone(&call);
            let database = Arc::clone(&database);
            let service = service.clone();
            Box::new(move |commitment| Box::pin(async move {
                call.cancellation.run_until_cancelled(async {
                    if commitment.database_id.as_bytes() != &database_id
                        || commitment.db_log != application_log
                        || commitment.effect == [0; 32]
                    {
                        return Err(Anomaly::fault("rtdb/timed-store-authorization", "The prepared effect differs from its Store and clock binding"));
                    }
                    service.check_attachment(&call, &database).map_err(protocol_error)?;
                    send.send(commitment).map_err(|_| disconnected())?;
                    let (message, memory) = input.message(&call).await.map_err(protocol_error)?;
                    let proto::timed_append_input::Message::Confirm(confirmed) = message else {
                        return Err(protocol_error(error::incorrect("Expected the Kernel authorization confirmation")));
                    };
                    if append_fence(&confirmed, database_id).map_err(protocol_error)? != fence
                        || companion_shape(confirmed.clone()) != shape
                    {
                        return Err(protocol_error(error::incorrect("The Kernel confirmation changed its prepared append shape")));
                    }
                    let (confirmed, _) = StoreAppendInput::parse(confirmed).map_err(protocol_error)?
                        .transaction(database_id, None, true, false, memory).map_err(protocol_error)?;
                    input.end().await.map_err(protocol_error)?;
                    call.session.caller.principal.revalidate(service.0.node.now()).await?;
                    service.check_attachment(&call, &database).map_err(protocol_error)?;
                    Ok(confirmed)
                }).await.ok_or_else(disconnected)?
            }))
        };
        let headers = call.response(())?.metadata().clone();
        let drop_guard = call.cancellation.clone().drop_guard();
        let output: Output<FlightData> = Box::pin(async_stream::try_stream! {
            let _cancel_on_drop = drop_guard;
            let timed = database.serving_driver().and_then(|driver| driver.timed_store()).ok_or_else(unavailable)?;
            let append = timed.append_timed_store(
                TimedStoreAppend { preview, effect, application_log, decision_before, log_cutoff, authorize },
                &call.cancellation,
            );
            tokio::pin!(append);
            let (commitment, completed) = tokio::select! {
                biased;
                first = &mut prepared => (first.ok(), None),
                receipt = &mut append => (None, Some(receipt)),
            };
            if let Some(commitment) = commitment {
                yield frame(proto::timed_append_output::Message::Prepared(wire_commitment(commitment)));
            }
            let committed = match completed {
                Some(result) => result,
                None => append.await,
            }.map_err(error::timed_append)?;
            let commitment = commitment.ok_or_else(|| Status::internal("The timed Store committed without its preparation"))?;
            service.check_attachment(&call, &database)?;
            let receipt = committed_reply(database_id, decision_before, commitment, committed)?;
            service.publish();
            yield frame(proto::timed_append_output::Message::Committed(receipt));
        });
        let mut response = Response::new(output);
        *response.metadata_mut() = headers;
        Ok(response)
    }
}

fn append_fence(request: &proto::AppendRequest, database_id: [u8; 16]) -> Result<Option<proto::WriterFence>, Status> {
    if request.database_id.as_slice() != database_id {
        return Err(Status::failed_precondition("The timed Store database id changed"));
    }
    Ok(request.writer_fence.clone())
}

fn companion_shape(mut request: proto::AppendRequest) -> proto::AppendRequest {
    for write in &mut request.writes {
        if let Some(value) = &mut write.value {
            value.clear();
        }
    }
    request
}

fn fixed_bytes<const N: usize>(bytes: Vec<u8>, field: &str) -> Result<[u8; N], Status> {
    bytes.try_into().map_err(|_| error::incorrect(&format!("A timed Store {field} has {N} bytes")))
}

fn wire_commitment(commitment: TimedStoreCommitment) -> proto::TimedAppendCommitment {
    proto::TimedAppendCommitment {
        db_log: commitment.db_log.0.to_be_bytes().to_vec(),
        database_id: commitment.database_id.as_bytes().to_vec(),
        position: commitment.position,
        effect_sha256: commitment.effect.to_vec(),
    }
}

fn wire_time(time: SignedTime) -> proto::SignedTimeInterval {
    proto::SignedTimeInterval { lower_micros: time.lower.0, upper_micros: time.upper.0 }
}

fn committed_reply(
    database_id: [u8; 16],
    decision_before: Timestamp,
    commitment: TimedStoreCommitment,
    committed: TimedStoreReceipt,
) -> Result<proto::TimedAppendReceipt, Status> {
    if committed.receipt.basis.database_id() != database_id
        || committed.admitted.upper >= decision_before
        || committed.durable_by.lower < committed.admitted.lower
    {
        return Err(Status::internal("The timed Store acknowledgement differs from its admission"));
    }
    let reply = append_reply(database_id, Ok(committed.receipt), false)?;
    if !matches!(reply.outcome, Some(proto::append_reply::Outcome::Committed(_))) {
        return Err(Status::internal("The timed Store did not commit its prepared effect"));
    }
    Ok(proto::TimedAppendReceipt {
        reply: Some(reply),
        commitment: Some(wire_commitment(commitment)),
        admitted: Some(wire_time(committed.admitted)),
        durable_by: Some(wire_time(committed.durable_by)),
    })
}

fn frame(message: proto::timed_append_output::Message) -> FlightData {
    let body = proto::TimedAppendOutput { message: Some(message) }.encode_to_vec();
    FlightData { data_body: body.into(), ..Default::default() }
}

fn unavailable() -> Status {
    error::anomaly(Anomaly::new(
        AnomalyCategory::Unavailable, "rtdb/timed-store-unavailable",
        "Timed Store requires a commissioned Kernel writer and a signed time source",
    ))
}

fn disconnected() -> Anomaly {
    Anomaly::new(AnomalyCategory::Interrupted, "rtdb.store/timed-append-disconnected",
        "The Kernel disconnected from the timed Store exchange")
}

fn protocol_error(status: Status) -> Anomaly {
    Anomaly::incorrect("rtdb.store/timed-append-protocol", status.message().to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn companion() -> proto::AppendRequest {
        proto::AppendRequest {
            claim_alternative: None,
            key: vec![1; 16],
            database_id: vec![2; 16],
            since: 7,
            writes: vec![proto::Write {
                key: b"authorization".to_vec(),
                value: Some(vec![0; 32]),
                ..Default::default()
            }],
            writer_fence: Some(proto::WriterFence { epoch: 5, writer: vec![3; 16], generation: 6, claim: vec![4; 16] }),
            ..Default::default()
        }
    }

    #[test]
    fn timed_append_capability_requires_one_known_version_and_exact_database_id() {
        let mut metadata = MetadataMap::new();
        assert_eq!(requested_database_id(&metadata).unwrap(), None);
        metadata.insert_bin(DATABASE_ID_HEADER, tonic::metadata::MetadataValue::from_bytes(&[4; 16]));
        assert!(requested_database_id(&metadata).is_err());
        metadata.insert(TIMED_APPEND_CAPABILITY, "0".parse().unwrap());
        assert!(requested_database_id(&metadata).is_err());
        metadata.insert(TIMED_APPEND_CAPABILITY, "1".parse().unwrap());
        assert_eq!(requested_database_id(&metadata).unwrap(), Some([4; 16]));
        metadata.append_bin(DATABASE_ID_HEADER, tonic::metadata::MetadataValue::from_bytes(&[4; 16]));
        assert!(requested_database_id(&metadata).is_err());
        metadata.remove_bin(DATABASE_ID_HEADER);
        assert!(requested_database_id(&metadata).is_err());
        metadata.insert_bin(DATABASE_ID_HEADER, tonic::metadata::MetadataValue::from_bytes(&[0; 16]));
        assert!(requested_database_id(&metadata).is_err());
        metadata.insert_bin(DATABASE_ID_HEADER, tonic::metadata::MetadataValue::from_bytes(&[4; 16]));
        metadata.append(TIMED_APPEND_CAPABILITY, "1".parse().unwrap());
        assert!(requested_database_id(&metadata).is_err());
    }

    #[test]
    fn timed_append_confirmation_preserves_fence_and_append_shape() {
        let tentative = companion();
        let fence = append_fence(&tentative, [2; 16]).unwrap();
        assert!(fence.is_some());
        let original = companion_shape(tentative.clone());
        let mut confirmed = tentative;
        confirmed.writes[0].value = Some(vec![4; 32]);
        assert_eq!(companion_shape(confirmed.clone()), original);
        assert_eq!(append_fence(&confirmed, [2; 16]).unwrap(), fence);
        assert!(append_fence(&confirmed, [3; 16]).is_err());
        confirmed.writer_fence.as_mut().unwrap().generation += 1;
        assert_ne!(append_fence(&confirmed, [2; 16]).unwrap(), fence);
        confirmed.writer_fence = fence.clone();
        confirmed.writer_fence.as_mut().unwrap().claim[0] ^= 1;
        assert_ne!(append_fence(&confirmed, [2; 16]).unwrap(), fence);
        confirmed.writer_fence = fence.clone();
        confirmed.since += 1;
        assert_ne!(companion_shape(confirmed.clone()), original);
        confirmed.writer_fence = None;
        assert_ne!(append_fence(&confirmed, [2; 16]).unwrap(), fence);
    }

    #[test]
    fn timed_append_without_transport_fence_still_requires_the_exact_database_id() {
        let mut preview = companion();
        preview.writer_fence = None;
        assert_eq!(append_fence(&preview, [2; 16]).unwrap(), None);
        assert!(append_fence(&preview, [3; 16]).is_err());
        preview.database_id.clear();
        assert!(append_fence(&preview, [2; 16]).is_err());
    }

    #[test]
    fn timed_append_refuses_unknown_or_duplicate_protobuf_fields() {
        let message = proto::TimedAppendInput {
            message: Some(proto::timed_append_input::Message::Confirm(companion())),
        };
        let canonical = message.encode_to_vec();
        assert!(decode_input(canonical.clone().into()).is_ok());
        let mut extra = canonical.clone();
        extra.extend([24, 1]);
        assert!(decode_input(extra.into()).is_err());
        let mut duplicate = canonical.clone();
        duplicate.extend(canonical);
        assert!(decode_input(duplicate.into()).is_err());
    }
}

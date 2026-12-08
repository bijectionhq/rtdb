//! Always-compiled in-memory source kind, reader, and credential store with no fault hooks
//! (Pass O §3.2, I14-01).

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_effects::Monotonic;
use rtdb_outbound::OutboundConnector;
use rtdb_record_decode::{
    DecodeError, DecodedRow, Decoder, RawRecord, json::decode_schemaless_json,
};
use rtdb_source_state::{
    CredentialRef, Cursor, Evidence, EvidenceDetail, FrontierFixed, KafkaSite, OwnedBinding,
    PgSite, RefusalCode, RtdbCheck, SourceKindId, UpstreamLease,
};
use rtdb_tx::ingest::CommittedThrough;
use rtdb_value::{ordered::StructFields, value::Value};

use crate::{
    LeaseReleaseOutcome, ProbeOutcome, SourceCredentials, SourceFault, SourceKind,
    TypedCredential, UpstreamEvent, UpstreamOutage, UpstreamReader,
};

/// Ordinary, always-compiled in-memory [`SourceCredentials`] store.
#[derive(Clone, Default)]
pub struct MemorySourceCredentials {
    entries: Arc<Mutex<BTreeMap<(SourceKindId, String), TypedCredential>>>,
}

impl MemorySourceCredentials {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn put(&self, kind: SourceKindId, name: impl Into<String>, credential: TypedCredential) {
        self.entries.lock().insert((kind, name.into()), credential);
    }
}

#[async_trait]
impl SourceCredentials for MemorySourceCredentials {
    async fn dereference(
        &self,
        kind: SourceKindId,
        reference: &CredentialRef,
    ) -> Result<TypedCredential, SourceFault> {
        self.entries
            .lock()
            .get(&(kind, reference.key_home_name().to_owned()))
            .cloned()
            .ok_or_else(|| {
                let ev = match kind {
                    SourceKindId::Postgres => {
                        Evidence::pg(PgSite::Session, EvidenceDetail::Check(RtdbCheck::MissingCredential))
                    }
                    SourceKindId::Kafka => {
                        Evidence::kafka(KafkaSite::Sasl, EvidenceDetail::Check(RtdbCheck::MissingCredential))
                    }
                };
                SourceFault::Misconfigured(ev)
            })
    }
}

/// Ordinary, always-compiled in-memory [`SourceKind`] feeding queued [`UpstreamEvent`]s.
#[derive(Clone)]
pub struct MemorySourceKind {
    id: SourceKindId,
    snapshot_resumable: bool,
    frontier: Arc<Mutex<Option<FrontierFixed>>>,
    events: Arc<Mutex<VecDeque<UpstreamEvent>>>,
    acknowledged: Arc<Mutex<Vec<Cursor>>>,
    released: Arc<Mutex<Vec<UpstreamLease>>>,
}

impl MemorySourceKind {
    pub fn new(id: SourceKindId, snapshot_resumable: bool) -> Self {
        Self {
            id,
            snapshot_resumable,
            frontier: Arc::new(Mutex::new(None)),
            events: Arc::new(Mutex::new(VecDeque::new())),
            acknowledged: Arc::new(Mutex::new(Vec::new())),
            released: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn set_frontier(&self, frontier: FrontierFixed) {
        *self.frontier.lock() = Some(frontier);
    }

    pub fn push_event(&self, event: UpstreamEvent) {
        self.events.lock().push_back(event);
    }

    pub fn acknowledged(&self) -> Vec<Cursor> {
        self.acknowledged.lock().clone()
    }

    pub fn released_leases(&self) -> Vec<UpstreamLease> {
        self.released.lock().clone()
    }
}

struct MemoryUpstreamReader {
    frontier: Option<FrontierFixed>,
    events: Arc<Mutex<VecDeque<UpstreamEvent>>>,
    acknowledged: Arc<Mutex<Vec<Cursor>>>,
}

#[async_trait]
impl UpstreamReader for MemoryUpstreamReader {
    fn frontier_fixed(&self) -> Option<FrontierFixed> {
        self.frontier.clone()
    }

    async fn next(&mut self) -> Result<UpstreamEvent, SourceFault> {
        if let Some(event) = self.events.lock().pop_front() {
            return Ok(event);
        }
        Ok(UpstreamEvent::Keepalive {
            upstream_time: None,
        })
    }

    async fn acknowledge(&mut self, through: &CommittedThrough) -> Result<(), SourceFault> {
        self.acknowledged.lock().push(through.cursor().clone());
        Ok(())
    }

    async fn close(self: Box<Self>) {}
}

#[async_trait]
impl SourceKind for MemorySourceKind {
    fn id(&self) -> SourceKindId {
        self.id
    }

    fn snapshot_resumable(&self) -> bool {
        self.snapshot_resumable
    }

    fn validate_settings(&self, _settings: &[u8]) -> Result<(), SourceFault> {
        Ok(())
    }

    fn build_decoder(&self, _binding: &OwnedBinding) -> Result<Box<dyn Decoder>, SourceFault> {
        Ok(Box::new(MemoryJsonDecoder))
    }

    async fn open(
        &self,
        _database_id: [u8; 16],
        _binding: &OwnedBinding,
        _cursor: Option<&Cursor>,
        _credential: &TypedCredential,
        _connector: &OutboundConnector,
        _clock: &Arc<dyn Monotonic>,
    ) -> Result<Box<dyn UpstreamReader>, SourceFault> {
        Ok(Box::new(MemoryUpstreamReader {
            frontier: self.frontier.lock().clone(),
            events: Arc::clone(&self.events),
            acknowledged: Arc::clone(&self.acknowledged),
        }))
    }

    async fn probe(
        &self,
        _binding: &OwnedBinding,
        _cursor: Option<&Cursor>,
        _credential: &TypedCredential,
        _connector: &OutboundConnector,
        _clock: &Arc<dyn Monotonic>,
    ) -> std::result::Result<ProbeOutcome, UpstreamOutage> {
        if self.events.lock().is_empty() {
            Ok(ProbeOutcome::Quiet)
        } else {
            Ok(ProbeOutcome::Pending)
        }
    }

    async fn release(
        &self,
        lease: &UpstreamLease,
        _credential: &TypedCredential,
        _connector: &OutboundConnector,
    ) -> std::result::Result<LeaseReleaseOutcome, UpstreamOutage> {
        self.released.lock().push(lease.clone());
        Ok(LeaseReleaseOutcome::Released)
    }
}

struct MemoryJsonDecoder;

impl Decoder for MemoryJsonDecoder {
    fn decode(&self, record: &RawRecord) -> Result<DecodedRow, DecodeError> {
        let key = match &record.key {
            Some(bytes) => Some(decode_schemaless_json(bytes).map_err(DecodeError::Refusal)?),
            None => None,
        };
        let fields = match &record.value {
            Some(bytes) => match decode_schemaless_json(bytes).map_err(DecodeError::Refusal)? {
                Value::Struct(fields) => fields,
                _ => {
                    return Err(DecodeError::Refusal(rtdb_record_decode::Refusal::new(
                        RefusalCode::SchemaMismatch,
                        "MemoryJsonDecoder expects a JSON object value",
                    )));
                }
            },
            None => StructFields::default(),
        };
        Ok(DecodedRow {
            position: record.position.clone(),
            origin: record.origin.clone(),
            timestamp: record.timestamp,
            key,
            fields,
            is_delete: record.is_delete,
        })
    }
}

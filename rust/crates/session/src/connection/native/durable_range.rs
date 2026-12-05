//! Portable range observations authenticated by the placed history's receipt owner.

use std::sync::Arc;

use super::{NativeSession, NativeSessionBackend};
use rtdb_tx::values::TxOp;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp, position::TransactionKey};
use rtdb_value::id::{EntityId, RangeRelation};
use rtdb_format::PlacedAttemptScope;
use rtdb_fold_persisted::range_evidence::{EntityRegion, FixedRangeEvidence, RangeEvidence};
use serde::{Deserialize, Serialize};

pub const MAX_DURABLE_RANGE_BYTES: usize = 64 << 10;
const DOMAIN: &[u8] = b"rtdb.owned/durable-range/v1\0";

#[derive(Serialize, Deserialize)]
struct Evidence {
    owner: String,
    scope: Vec<u8>,
    relation: String,
    basis: TransactionKey,
    frontier: i64,
    until: Timestamp,
    scoped: bool,
    region: Option<Region>,
}

#[derive(Serialize, Deserialize)]
enum Region {
    Fixed(rtdb_value::value::Value),
    Entity { anchor: i64, id: rtdb_value::value::Value, from: Timestamp, to: Timestamp },
}

pub struct DurableRange {
    owner: String,
    relation: RangeRelation,
    basis: TransactionKey,
    scope: PlacedAttemptScope,
    frontier: i64,
    until: Timestamp,
    region: Option<Arc<RangeEvidence>>,
    scoped: bool,
}

impl DurableRange {
    pub fn requires_live_root(&self) -> bool { self.scoped }

    pub fn operation(self) -> TxOp {
        TxOp::durable_range(self.relation, self.basis, self.scope, self.frontier, self.until, self.region)
    }
}

fn invalid() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/durable-range", "The original range evidence is unavailable")
}

impl<B: NativeSessionBackend> NativeSession<B> {
    pub fn seal_durable_range(&self, range: &DurableRange) -> Result<String> {
        self.service.with_receipt(|authority| {
            let codec = authority.codec().filter(|codec| codec.scope() == range.scope).ok_or_else(invalid)?;
            if self.state.user() != Some(range.owner.as_str()) { return Err(invalid()); }
            let region = range.region.as_deref().map(|region| match region {
                RangeEvidence::FixedPath(fixed) => Region::Fixed(fixed.to_value()),
                RangeEvidence::Entity { anchor, region } => Region::Entity {
                    anchor: *anchor, id: region.id.as_value(), from: region.valid.lower(), to: region.valid.upper(),
                },
            });
            let evidence = Evidence {
                owner: range.owner.clone(), scope: range.scope.encode().to_vec(), relation: range.relation.name().into(),
                basis: range.basis, frontier: range.frontier, until: range.until, scoped: range.scoped, region,
            };
            let mut bytes = DOMAIN.to_vec();
            bytes.extend(serde_json::to_vec(&evidence).map_err(|_| invalid())?);
            if bytes.len() > MAX_DURABLE_RANGE_BYTES { return Err(invalid()); }
            codec.seal_range(&bytes)
        })
    }

    pub fn open_durable_range(&self, token: &str) -> Result<DurableRange> {
        self.service.with_receipt(|authority| {
            let codec = authority.codec().ok_or_else(invalid)?;
            let bytes = codec.open_range(token)?;
            let body = bytes.strip_prefix(DOMAIN).ok_or_else(invalid)?;
            let evidence: Evidence = serde_json::from_slice(body).map_err(|_| invalid())?;
            let source = PlacedAttemptScope::decode(&evidence.scope)?;
            let scope = codec.scope();
            if self.state.user() != Some(evidence.owner.as_str())
                || !scope.same_history(source) || source.writer_epoch() > scope.writer_epoch()
                || evidence.frontier < 0 || evidence.basis.tx_id.0 < 0
            {
                return Err(invalid());
            }
            let relation = RangeRelation::new(&evidence.relation)?;
            let region = match evidence.region {
                None => None,
                Some(Region::Fixed(fixed)) => Some(Arc::new(RangeEvidence::FixedPath(FixedRangeEvidence::from_value(&fixed)?))),
                Some(Region::Entity { anchor, id, from, to }) => {
                    let id = match id {
                        rtdb_value::value::Value::Utf8(id) => EntityId::String(id),
                        rtdb_value::value::Value::Keyword(id) => EntityId::Keyword(id),
                        rtdb_value::value::Value::I64(id) => EntityId::Integer(id),
                        rtdb_value::value::Value::Uuid(id) => EntityId::Uuid(id),
                        rtdb_value::value::Value::Binary(id) => EntityId::Binary(id),
                        _ => return Err(invalid()),
                    };
                    Some(Arc::new(RangeEvidence::Entity {
                        anchor, region: EntityRegion { id, valid: rtdb_value::time::Interval::new(from, to)? },
                    }))
                }
            };
            Ok(DurableRange {
                owner: evidence.owner, scoped: evidence.scoped, relation, scope, basis: evidence.basis,
                frontier: evidence.frontier, until: evidence.until, region,
            })
        })
    }
}

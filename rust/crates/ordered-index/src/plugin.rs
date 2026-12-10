use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use async_trait::async_trait;
use rtdb_fold_persisted::{
    index::sql::captured_sections,
    derived::{BuiltDerived, CancelCheck, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy},
};
use rtdb_format::{
    SystemColumn,
    derived::{FormatGeneration, IndexDeclaration, IndexSpec, KindId, ReadPattern},
    ordered_index_key::{Atom, KeyCodec, ORDERED_KIND},
};
use rtdb_plan::{AccessClaim, BinaryOp, ClaimContext, ClaimProvider, ClaimShape, Expr, ParameterIndex};
use rtdb_query_scan::side_index::{
    Decline, IndexAnswer, IndexReader, OrderedEntry, PartitionReadContext, ReadOutcome, SideIndexPlugin,
};
use rtdb_query_scan::CandidateIids;
use rtdb_typed::{derive::sliced_entry_key, index::section::{ScanDirection, SignedEntry}};
use rtdb_value::{
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    index_key::{KeyRange, ordered_place, prefix_range, split_ordered_place},
    order::{Direction, OrderBound},
    value::Value,
};

use crate::section::build_packed_ordered_section;

pub const ORDERED_FORMAT: FormatGeneration = FormatGeneration::new(16).unwrap();
const MAX_CANDIDATES: usize = 100_000;

pub const DESCRIPTOR: KindDescriptor = KindDescriptor {
    id: ORDERED_KIND,
    format: ORDERED_FORMAT,
    owner: OwnerPolicy::Trie,
};

pub struct OrderedSpecCodec;

impl IndexSpec for OrderedSpecCodec {
    fn kind(&self) -> KindId {
        ORDERED_KIND
    }

    fn validate(
        &self,
        _table: &TableRef,
        name: &str,
        columns: &[String],
        partition_columns: &[String],
        options: &BTreeMap<String, Value>,
    ) -> Result<Vec<u8>> {
        IndexDeclaration::validate_name(name)?;
        if !(1..=16).contains(&columns.len())
            || columns.iter().collect::<BTreeSet<_>>().len() != columns.len()
            || columns
                .iter()
                .any(|col| SystemColumn::is_reserved_name(col) && col != "_id")
        {
            return Err(Anomaly::from_code(crate::errors::INVALID_COLUMNS, "An ordered index requires 1 to 16 distinct stored columns"));
        }
        if !partition_columns.is_empty() {
            return Err(Anomaly::from_code(crate::errors::INVALID_PARTITION, "An ordered index does not support partition columns"));
        }
        if let Some((unknown, _)) = options.iter().next() {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_OPTION, format!("Unknown ordered index option: {unknown}")));
        }
        Ok(vec![1])
    }

    fn render(&self, spec: &[u8]) -> Result<BTreeMap<String, String>> {
        if spec != [1] {
            return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Malformed ordered index specification"));
        }
        Ok(BTreeMap::new())
    }
}

/// One bound endpoint carried in an ordered-index [`AccessClaim`] payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClaimBoundValue {
    Literal(Atom),
    Parameter(ParameterIndex),
}

/// One single-column range predicate carried on an ordered-index [`AccessClaim`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OrderedClaimPayload {
    FullOrder,
    Predicate {
        op: ClaimOp,
        bound: ClaimBoundValue,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimOp {
    Eq = 0,
    Lt = 1,
    LtEq = 2,
    Gt = 3,
    GtEq = 4,
}

impl OrderedClaimPayload {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::FullOrder => out.push(0),
            Self::Predicate { op, bound } => {
                out.push(1);
                out.push(*op as u8);
                match bound {
                    ClaimBoundValue::Literal(atom) => {
                        out.push(0);
                        KeyCodec::encode_atom(atom.borrowed(), &mut out);
                    }
                    ClaimBoundValue::Parameter(idx) => {
                        out.push(1);
                        out.extend_from_slice(&(idx.0 as u64).to_be_bytes());
                    }
                }
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let invalid = || {
            Anomaly::from_code(crate::errors::INVALID_CLAIM, "Malformed ordered-index claim payload")
        };
        let (&tag, rest) = bytes.split_first().ok_or_else(invalid)?;
        match tag {
            0 if rest.is_empty() => Ok(Self::FullOrder),
            1 => {
                if rest.len() < 2 {
                    return Err(invalid());
                }
                let op = match rest[0] {
                    0 => ClaimOp::Eq,
                    1 => ClaimOp::Lt,
                    2 => ClaimOp::LtEq,
                    3 => ClaimOp::Gt,
                    4 => ClaimOp::GtEq,
                    _ => return Err(invalid()),
                };
                let mut tail = &rest[2..];
                let bound = match rest[1] {
                    0 => {
                        let atom = KeyCodec::decode_atom(&mut tail)?;
                        if !tail.is_empty() {
                            return Err(invalid());
                        }
                        ClaimBoundValue::Literal(atom)
                    }
                    1 => {
                        if tail.len() != 8 {
                            return Err(invalid());
                        }
                        ClaimBoundValue::Parameter(ParameterIndex(
                            u64::from_be_bytes(tail.try_into().unwrap()) as usize,
                        ))
                    }
                    _ => return Err(invalid()),
                };
                Ok(Self::Predicate { op, bound })
            }
            _ => Err(invalid()),
        }
    }
}

pub struct OrderedClaimProvider;

impl ClaimProvider for OrderedClaimProvider {
    fn kind(&self) -> KindId {
        ORDERED_KIND
    }

    fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim> {
        let mut claims = Vec::new();
        for declaration in context.declarations {
            if declaration.kind != ORDERED_KIND || declaration.table != context.table.name.table {
                continue;
            }
            let Some(lead) = declaration.columns.first() else {
                continue;
            };
            if let Some([first, ..]) = context.order_by
                && let Expr::Column { id, .. } = &first.expr
                && context.column_name(*id) == Some(lead.as_str())
            {
                claims.push(AccessClaim {
                    kind: ORDERED_KIND,
                    declaration_name: declaration.name.clone(),
                    declaration_generation: declaration.generation,
                    shape: ClaimShape::Ordered {
                        order_key: first.expr.clone(),
                        descending: first.descending,
                        nulls_first: first.nulls_first,
                    },
                    cost: 12,
                    payload: OrderedClaimPayload::FullOrder.encode(),
                });
            }
            if let Some(predicate_payload) = context
                .predicates
                .iter()
                .find_map(|predicate| extract_ordered_predicate(predicate, lead, context))
            {
                claims.push(AccessClaim {
                    kind: ORDERED_KIND,
                    declaration_name: declaration.name.clone(),
                    declaration_generation: declaration.generation,
                    shape: ClaimShape::Narrow,
                    cost: 30,
                    payload: predicate_payload.encode(),
                });
            }
        }
        claims
    }
}

fn extract_ordered_predicate(
    expr: &Expr,
    column: &str,
    context: &ClaimContext<'_>,
) -> Option<OrderedClaimPayload> {
    match expr {
        Expr::Binary {
            op: BinaryOp::And,
            left,
            right,
        } => extract_ordered_predicate(left, column, context)
            .or_else(|| extract_ordered_predicate(right, column, context)),
        Expr::Binary { op, left, right } => {
            let (claim_op, rhs) = match (left.as_ref(), right.as_ref()) {
                (Expr::Column { id, .. }, other) if context.column_name(*id) == Some(column) => {
                    let mapped = match op {
                        BinaryOp::Eq => ClaimOp::Eq,
                        BinaryOp::Lt => ClaimOp::Lt,
                        BinaryOp::LtEq => ClaimOp::LtEq,
                        BinaryOp::Gt => ClaimOp::Gt,
                        BinaryOp::GtEq => ClaimOp::GtEq,
                        _ => return None,
                    };
                    (mapped, other)
                }
                (other, Expr::Column { id, .. }) if context.column_name(*id) == Some(column) => {
                    let mapped = match op {
                        BinaryOp::Eq => ClaimOp::Eq,
                        BinaryOp::Lt => ClaimOp::Gt,
                        BinaryOp::LtEq => ClaimOp::GtEq,
                        BinaryOp::Gt => ClaimOp::Lt,
                        BinaryOp::GtEq => ClaimOp::LtEq,
                        _ => return None,
                    };
                    (mapped, other)
                }
                _ => return None,
            };
            let bound = match rhs {
                Expr::Literal(val) => {
                    let atom = Atom::of(val)?;
                    if !atom.borrowed().is_bound() {
                        return None;
                    }
                    ClaimBoundValue::Literal(atom)
                }
                Expr::Parameter { index, .. } => {
                    ClaimBoundValue::Parameter(ParameterIndex(*index))
                }
                _ => return None,
            };
            Some(OrderedClaimPayload::Predicate { op: claim_op, bound })
        }
        _ => None,
    }
}

fn key_range_for_predicate(op: ClaimOp, atom: &Atom) -> std::ops::Range<Vec<u8>> {
    let encoded = KeyCodec::prefix_bound(&[atom.borrowed()]);
    let succ = KeyCodec::prefix_successor(&encoded);
    let min_key = Vec::new();
    let max_key = vec![u8::MAX; encoded.len().max(1) + 1];
    match op {
        ClaimOp::Eq => encoded..succ,
        ClaimOp::Lt => min_key..encoded,
        ClaimOp::LtEq => min_key..succ,
        ClaimOp::Gt => succ..max_key,
        ClaimOp::GtEq => encoded..max_key,
    }
}

fn section_range(predicate: Option<&(ClaimOp, Atom)>) -> KeyRange {
    let place = ordered_place(b"");
    let Some((op, atom)) = predicate else { return prefix_range(place); };
    let range = key_range_for_predicate(*op, atom);
    ([place.as_slice(), &range.start].concat(), [place.as_slice(), &range.end].concat())
}

fn section_lead(entry: &SignedEntry) -> Result<Atom> {
    let (_, mut rest) = sliced_entry_key(&entry.key).and_then(split_ordered_place)
        .ok_or_else(|| Anomaly::from_code(rtdb_typed::errors::CORRUPT_SECTION, "Invalid SQL ordered section key"))?;
    KeyCodec::decode_atom(&mut rest)
}

pub struct OrderedReader;

#[async_trait]
impl IndexReader for OrderedReader {
    fn kind(&self) -> KindId {
        ORDERED_KIND
    }

    async fn read(
        &self,
        claim: &AccessClaim,
        declaration: &IndexDeclaration,
        partition: &PartitionReadContext<'_>,
    ) -> Result<ReadOutcome> {
        let _ = OrderedSpecCodec.render(&declaration.spec)?;
        let payload = OrderedClaimPayload::decode(&claim.payload)?;
        let resolved_predicate = match &payload {
            OrderedClaimPayload::FullOrder => None,
            OrderedClaimPayload::Predicate { op, bound } => {
                let atom = match bound {
                    ClaimBoundValue::Literal(atom) => atom.clone(),
                    ClaimBoundValue::Parameter(idx) => {
                        let Some(atom) = Atom::of(partition.parameters.get(*idx)?) else {
                            return Ok(ReadOutcome::Decline(Decline::NotCovered));
                        };
                        if !atom.borrowed().is_bound() {
                            return Ok(ReadOutcome::Decline(Decline::NotCovered));
                        }
                        atom
                    }
                };
                Some((*op, atom))
            }
        };

        if partition.cancellation.is_cancelled() {
            return Err(Anomaly::from_code(crate::errors::CANCELLED, "Ordered index read cancelled"));
        }
        let range = section_range(resolved_predicate.as_ref());
        let held = captured_sections(
            partition.partition.read(), partition.storage, partition.memory, declaration, 0, &range,
        ).await?;
        let read = held.read();
        let now = partition.partition.read().cut().system_time.0;
        let mut narrow_iids = BTreeSet::new();
        let mut ordered_rows = Vec::new();
        let mut order_memory = partition.memory.reserve(0)?;

        for entry in read.entries_bitemporal(&range, ScanDirection::Forward, partition.bounds, now) {
            if partition.cancellation.is_cancelled() {
                return Err(Anomaly::from_code(crate::errors::CANCELLED, "Ordered index read cancelled"));
            }
            let iid = Iid(entry.version.iid);
            match &claim.shape {
                ClaimShape::Narrow => {
                    narrow_iids.insert(iid);
                    if narrow_iids.len() > MAX_CANDIDATES {
                        return Ok(ReadOutcome::Decline(Decline::OverBudget));
                    }
                }
                ClaimShape::Ordered { .. } => {
                    if ordered_rows.len() >= MAX_CANDIDATES {
                        return Ok(ReadOutcome::Decline(Decline::OverBudget));
                    }
                    let lead = section_lead(entry)?;
                    let charge = Arc::get_mut(&mut order_memory).expect("the order stream owns the reservation");
                    charge.grow_to(charge.bytes().saturating_add(128).saturating_add(entry.key.len()))?;
                    ordered_rows.push((lead.to_order_key(), iid));
                }
            }
        }

        match &claim.shape {
            ClaimShape::Narrow => Ok(ReadOutcome::Answer(IndexAnswer::Candidates(
                CandidateIids::from_set(narrow_iids, partition.memory)?,
            ))),
            ClaimShape::Ordered {
                descending,
                nulls_first,
                ..
            } => {
                let direction = Direction::new(*descending, *nulls_first);
                ordered_rows.sort_by(|(a_key, a_iid), (b_key, b_iid)| {
                    direction.compare_row(a_key, *a_iid, b_key, *b_iid)
                });
                let stream = futures::stream::iter(ordered_rows.into_iter().map(move |(key, iid)| {
                    let _held = &order_memory;
                    Ok(OrderedEntry {
                        iid,
                        bound: OrderBound::new(key, Some(iid), direction),
                    })
                }));
                Ok(ReadOutcome::Answer(IndexAnswer::Ordered(Box::pin(stream))))
            }
        }
    }
}

pub struct OrderedDerivedBuilder;

#[async_trait]
impl DerivedBuilder for OrderedDerivedBuilder {
    fn descriptor(&self) -> KindDescriptor {
        DESCRIPTOR
    }

    async fn build(
        &self,
        declaration: Option<&IndexDeclaration>,
        owner: &OwnerEvents,
        stager: &dyn DerivedStager,
        cancellation: &dyn CancelCheck,
    ) -> Result<BuiltDerived> {
        let declaration = declaration.ok_or_else(|| {
            Anomaly::from_code(crate::errors::MISSING_DECLARATION, "Ordered index builder requires an index declaration")
        })?;
        let _ = OrderedSpecCodec.render(&declaration.spec)?;
        let (bytes, receipt) = build_packed_ordered_section(
            &declaration.table,
            &declaration.columns,
            &declaration.spec,
            &owner.pages,
            &owner.memory,
            cancellation,
        )
        .await?;
        let object = stager.stage_bytes(&bytes)?;
        Ok(BuiltDerived {
            object,
            read: ReadPattern::Ranged,
            receipt: receipt.encode(),
        })
    }
}

pub fn ordered_index_plugin() -> SideIndexPlugin {
    SideIndexPlugin {
        descriptor: DESCRIPTOR,
        spec: Arc::new(OrderedSpecCodec),
        claims: Arc::new(OrderedClaimProvider),
        reader: Arc::new(OrderedReader),
        builder: Arc::new(OrderedDerivedBuilder),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_ordered_ranges_bound_the_leading_atom_and_keep_all_matching_iids() {
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_typed::index::section::{EraseMask, IndexRead, Section};
        use rtdb_value::{
            ordered::StructFields,
            position::TxId,
            time::{EventPosition, Interval, TemporalBounds},
            timestamp::Timestamp,
        };

        let declaration = IndexDeclaration {
            table: TableRef::new("public", "scores"),
            name: "by_score".into(),
            kind: ORDERED_KIND,
            columns: vec!["score".into(), "extra".into()],
            partition_columns: Vec::new(),
            generation: 1,
            spec: vec![1],
        };
        let targets = rtdb_fold_persisted::index::sql::targets(&declaration, 0).unwrap();
        let put = |iid, score| StoredEvent {
            position: Some(EventPosition { transaction: TxId(1), ordinal: u64::from(iid) }),
            origin: None,
            entity_key: None,
            iid: Iid([iid; 16]),
            system_from: Timestamp(10),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([
                ("score".into(), Value::U64(score)), ("extra".into(), Value::I64(i64::from(iid))),
            ])),
            recency: None,
        };
        let events = [put(1, 21), put(2, 22), put(3, 21), put(4, u64::MAX)];
        let mut delta = rtdb_fold_persisted::index::sql::write_entries(&targets, &events, &[], 0).unwrap();
        let sections = [Section::new(delta.remove(&targets[0].key).unwrap())];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 1, &mask);
        let scan = |op| {
            let range = section_range(Some(&(op, Atom::Integer(21))));
            read.entries_bitemporal(&range, ScanDirection::Forward, TemporalBounds::default(), 10)
                .map(|entry| (entry.version.iid[0], section_lead(entry).unwrap())).collect::<Vec<_>>()
        };
        assert_eq!(scan(ClaimOp::Eq), [(1, Atom::Integer(21)), (3, Atom::Integer(21))]);
        assert_eq!(scan(ClaimOp::Gt), [(2, Atom::Integer(22)), (4, Atom::Integer(i128::from(u64::MAX)))]);
    }

    #[test]
    fn ordered_spec_codec_validates_distinct_stored_columns() {
        let codec = OrderedSpecCodec;
        let table = TableRef::new("public", "events");
        let spec = codec
            .validate(
                &table,
                "events_ts",
                &["ts".into(), "_id".into()],
                &[],
                &BTreeMap::new(),
            )
            .unwrap();
        assert!(codec.render(&spec).unwrap().is_empty());
        assert!(
            codec
                .validate(
                    &table,
                    "dup",
                    &["ts".into(), "ts".into()],
                    &[],
                    &BTreeMap::new()
                )
                .is_err()
        );
        assert!(
            codec
                .validate(&table, "sys", &["_valid_from".into()], &[], &BTreeMap::new())
                .is_err()
        );
    }

    #[test]
    fn ordered_claim_payload_round_trips_literal_and_parameter() {
        let lit = OrderedClaimPayload::Predicate {
            op: ClaimOp::GtEq,
            bound: ClaimBoundValue::Literal(Atom::Integer(42)),
        };
        assert_eq!(OrderedClaimPayload::decode(&lit.encode()).unwrap(), lit);

        let param = OrderedClaimPayload::Predicate {
            op: ClaimOp::Eq,
            bound: ClaimBoundValue::Parameter(ParameterIndex(2)),
        };
        assert_eq!(OrderedClaimPayload::decode(&param.encode()).unwrap(), param);
        assert_eq!(
            OrderedClaimPayload::decode(&OrderedClaimPayload::FullOrder.encode()).unwrap(),
            OrderedClaimPayload::FullOrder
        );
    }
}

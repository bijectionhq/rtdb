use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use async_trait::async_trait;
use rtdb_format_keys::ordered_index_key::{Atom, Family, KeyCodec, ORDERED_KIND, family};
use rtdb_schema_vocab::{SystemColumn, index_declaration::{IndexDeclaration, IndexSpec, KindId}};
use rtdb_plan::{AccessClaim, BoundParameters, ClaimContext, ClaimProvider, ClaimShape, Expr, Fixed};
use rtdb_plan::index_read::{
    IndexAnswer, IndexReader, PartitionReadContext, ReadCharge, SideIndexPlugin,
};
use rtdb_index::section::SignedEntry;
use rtdb_storage_encoding::{
    id::Iid,
    index_key::{Comparison, KeyRange, compared_range, intersection, ordered_component, prefix_range},
};
use {
    rtdb_value::error::{Anomaly, Result},
    rtdb_scalar::truth::Relation,
    rtdb_storage_encoding::{
        id::TableRef,
        order::{Direction, OrderKey},
        value::Value,
    },
};

use crate::common::{
    Candidates, OrderedCandidates, capture, check_cancellation, claim, conjuncts, declarations, decode_fixed,
    encode_fixed, fixed_operand, invalid_claim, ordered_shape, place_entries, posting_key,
    read_array,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ordered_step;

use ordered_step::{Side, Undeclared};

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
        let distinct = columns.iter().collect::<BTreeSet<_>>().len();
        match ordered_step::undeclared(columns.len(), distinct, columns.iter().any(|name| is_not_stored(name)), partition_columns.len(), options.len()) {
            None => Ok(ordered_step::current_spec()),
            Some(refused) => Err(declaration_error(refused, options)),
        }
    }

    fn render(&self, spec: &[u8]) -> Result<BTreeMap<String, String>> {
        if !ordered_step::is_current(spec) {
            return Err(Anomaly::from_code(crate::errors::ordered::INVALID_SPEC, "Malformed ordered index specification"));
        }
        Ok(BTreeMap::new())
    }
}

fn is_not_stored(name: &str) -> bool {
    ordered_step::is_not_stored(name.is_empty(), SystemColumn::is_reserved_name(name), name == "_id")
}

fn declaration_error(refused: Undeclared, options: &BTreeMap<String, Value>) -> Anomaly {
    match refused {
        Undeclared::Columns => Anomaly::from_code(crate::errors::ordered::INVALID_COLUMNS, "An ordered index requires 1 to 16 distinct stored columns"),
        Undeclared::Partition => Anomaly::from_code(crate::errors::ordered::INVALID_PARTITION, "An ordered index does not support partition columns"),
        Undeclared::Option => {
            let unknown = options.keys().next().map_or("", String::as_str);
            Anomaly::from_code(crate::errors::ordered::UNKNOWN_OPTION, format!("Unknown ordered index option: {unknown}"))
        }
    }
}

/// The comparisons with the leading column that an ordered-index [`AccessClaim`] carries. Every row of the answer meets each of
/// them, so the reader reads the keys that all of their ranges hold. Without a comparison it reads the whole index.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OrderedClaimPayload(Vec<OrderedBound>);

/// One comparison of the leading column with a bound.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderedBound {
    op: Comparison,
    /// The family of every value in the column, and of the bound as planned.
    family: Family,
    bound: Fixed<Atom>,
}

impl OrderedBound {
    fn decode(bytes: &mut &[u8]) -> Result<Self> {
        let op = comparison_of(read_array(bytes)?)?;
        let family = Family::of_code(read_array(bytes)?).ok_or_else(invalid_claim)?;
        let bound = decode_fixed(bytes, KeyCodec::decode_atom)?;
        Ok(Self { op, family, bound })
    }
}

fn comparison_of(code: [u8; 1]) -> Result<Comparison> {
    match code {
        [0] => Ok(Comparison::Eq),
        [1] => Ok(Comparison::Lt),
        [2] => Ok(Comparison::LtEq),
        [3] => Ok(Comparison::Gt),
        [4] => Ok(Comparison::GtEq),
        _ => Err(invalid_claim()),
    }
}

impl OrderedClaimPayload {
    /// The number of comparisons takes one byte. A comparison left out narrows less, and the query checks it on every row.
    const MOST_BOUNDS: usize = u8::MAX as usize;

    fn of(bounds: impl Iterator<Item = OrderedBound>) -> Self { Self(bounds.take(Self::MOST_BOUNDS).collect()) }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![ordered_step::count_byte(self.0.len())];
        for OrderedBound { op, family, bound } in &self.0 {
            out.push(*op as u8);
            out.extend(family.code());
            encode_fixed(bound, &mut out, |atom, out| KeyCodec::encode_atom(atom.borrowed(), out));
        }
        out
    }

    pub fn decode(mut bytes: &[u8]) -> Result<Self> {
        let [count] = read_array::<1>(&mut bytes)?;
        let bounds = (0..count).map(|_| OrderedBound::decode(&mut bytes)).collect::<Result<_>>()?;
        if ordered_step::ends_there(bytes.len()) { Ok(Self(bounds)) } else { Err(invalid_claim()) }
    }

    /// The comparisons whose ranges hold every row of the answer.
    ///
    /// A parameter is bound after planning and may hold a value of another type, which SQL still compares with the
    /// column. Its keys would lie elsewhere, so such a value narrows nothing, and the other comparisons still do.
    fn narrowed(&self, parameters: &BoundParameters) -> Result<Vec<(Comparison, Atom)>> {
        let mut narrowed = Vec::with_capacity(self.0.len());
        for OrderedBound { op, family, bound } in &self.0 {
            let atom = match bound {
                Fixed::Literal(atom) => Some(atom.clone()),
                Fixed::Parameter(index) => Atom::of(parameters.get(*index)?),
            };
            narrowed.extend(atom.filter(|atom| atom.family() == Some(*family) && atom.borrowed().is_bound()).map(|atom| (*op, atom)));
        }
        Ok(narrowed)
    }
}

pub struct OrderedClaimProvider;

impl ClaimProvider for OrderedClaimProvider {
    fn kind(&self) -> KindId {
        ORDERED_KIND
    }

    fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim> {
        let mut claims = Vec::new();
        for declaration in declarations(context, ORDERED_KIND) {
            let Some(lead) = declaration.columns.first() else {
                continue;
            };
            let bounds = OrderedClaimPayload::of(
                conjuncts(context.predicates).filter_map(|expr| extract_ordered_predicate(expr, lead, context)),
            );
            let payload = bounds.encode();
            let first = context.order_by.and_then(|order| order.first());
            let (in_order, narrow) = ordered_step::claims(first.map(|first| is_column(&first.expr, lead, context)), bounds.0.len());
            if in_order && let Some(first) = first {
                claims.push(claim(declaration, ordered_shape(first), 12, payload.clone()));
            }
            if narrow {
                claims.push(claim(declaration, ClaimShape::Narrow, 30, payload));
            }
        }
        claims
    }
}

fn is_column(expr: &Expr, column: &str, context: &ClaimContext<'_>) -> bool {
    matches!(expr, Expr::Column { id, .. } if context.column_name(*id) == Some(column))
}

/// The comparison that one range of keys answers. No one range holds the values that differ from another.
fn ranged(relation: Relation) -> Option<Comparison> {
    match relation {
        Relation::Eq => Some(Comparison::Eq),
        Relation::Lt => Some(Comparison::Lt),
        Relation::LtEq => Some(Comparison::LtEq),
        Relation::Gt => Some(Comparison::Gt),
        Relation::GtEq => Some(Comparison::GtEq),
        Relation::NotEq => None,
    }
}

fn extract_ordered_predicate(
    expr: &Expr,
    column: &str,
    context: &ClaimContext<'_>,
) -> Option<OrderedBound> {
    let Expr::Binary { op, left, right } = expr else { return None; };
    let compared = ranged(op.relation()?)?;
    match ordered_step::side(is_column(left, column, context), is_column(right, column, context)) {
        Side::Left => ordered_bound(compared, left, right),
        Side::Right => ordered_bound(compared.mirrored(), right, left),
        Side::Neither => None,
    }
}

/// The bound that `other` puts on `column`, if both are of one family.
fn ordered_bound(op: Comparison, column: &Expr, other: &Expr) -> Option<OrderedBound> {
    let bound = fixed_operand(other, |value| Atom::of(value).filter(|atom| atom.borrowed().is_bound()))?;
    // The codec orders families by tag, while SQL compares mixed numeric values.
    let bound_family = match &bound {
        Fixed::Literal(atom) => atom.family()?,
        Fixed::Parameter(_) => family(&other.data_type())?,
    };
    (family(&column.data_type())? == bound_family).then_some(OrderedBound { op, family: bound_family, bound })
}

/// The stored keys at one place whose leading value answers every comparison.
fn section_range(place: &[u8], comparisons: &[(Comparison, Atom)]) -> KeyRange {
    let place = ordered_component(place);
    comparisons.iter().map(|(op, atom)| compared_range(&place, *op, atom.borrowed().scalar()))
        .reduce(intersection).unwrap_or_else(|| prefix_range(place.clone()))
}

fn section_lead(entry: &SignedEntry) -> Result<Atom> {
    KeyCodec::decode_atom(&mut posting_key(entry)?)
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
    ) -> Result<IndexAnswer> {
        let _ = OrderedSpecCodec.render(&declaration.spec)?;
        let payload = OrderedClaimPayload::decode(&claim.payload)?;
        let comparisons = payload.narrowed(partition.parameters)?;

        let range = |place: &[u8]| section_range(place, &comparisons);
        let held = capture(partition, declaration, 0, &range(b"")).await?;
        let read = held.read();
        let entries = place_entries(&read, held.places(), partition.bounds, partition.index_clock(), |place| [range(place)]);
        match &claim.shape {
            ClaimShape::Narrow => Candidates::from_entries(entries, partition.partition.admission()?, || check_cancellation(partition)),
            ClaimShape::Ordered { descending, nulls_first, .. } => {
                let direction = Direction::new(*descending, *nulls_first);
                ordered_answer(entries, direction, partition.partition.admission()?, || check_cancellation(partition))
            }
        }
    }
}

/// Streams each nominated row at its earliest bound.
/// A value without an order key may precede any bound, so one of them makes the answer an unordered nomination of every row.
fn ordered_answer<'a>(
    entries: impl Iterator<Item = &'a SignedEntry>,
    direction: Direction,
    admission: Box<dyn ReadCharge>,
    check_cancellation: impl Fn() -> Result<()>,
) -> Result<IndexAnswer> {
    let mut candidates = OrderedCandidates::new(direction, admission);
    let mut bounded = true;
    for entry in entries {
        check_cancellation()?;
        let key = section_lead(entry)?.to_order_key();
        bounded = ordered_step::stays_ordered(bounded, key.is_some());
        candidates.insert(Iid(entry.version.iid), key.unwrap_or(OrderKey::Null), entry.key.len() as u64)?;
    }
    if bounded { Ok(candidates.finish()) } else { candidates.nominate() }
}

pub fn ordered_index_plugin() -> SideIndexPlugin {
    SideIndexPlugin {
        spec: Arc::new(OrderedSpecCodec),
        claims: Arc::new(OrderedClaimProvider),
        reader: Arc::new(OrderedReader),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::section::ScanDirection;
    use rtdb_plan::ParameterIndex;

    fn wrote(events: &[rtdb_format::event::StoredEvent], before: &[rtdb_format::event::StoredEvent]) -> rtdb_fold_persisted::index::sql::WrittenRows {
        rtdb_fold_persisted::index::sql::WrittenRows::read(events.to_vec(), rtdb_value::timestamp::Timestamp::MIN, |iid, _, _| {
            Ok(before.iter().filter(|event| event.iid == iid).cloned().collect())
        }).unwrap()
    }

    #[test]
    fn signed_ordered_ranges_bound_the_leading_atom_and_keep_all_matching_iids() {
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_index::section::{EraseMask, IndexRead, Section};
        use rtdb_storage_encoding::{position::TxId, time::EventPosition};
        use {rtdb_storage_encoding::ordered::StructFields, rtdb_value::{time::{Interval, TemporalBounds}, timestamp::Timestamp}};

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
                ("_id".into(), Value::I64(i64::from(iid))),
                ("score".into(), Value::U64(score)), ("extra".into(), Value::I64(i64::from(iid))),
            ])),
            recency: None,
        };
        let events = [put(1, 21), put(2, 22), put(3, 21), put(4, i64::MAX as u64)];
        let mut delta = rtdb_fold_persisted::index::sql::write_entries(&targets, &wrote(&events, &[]), &rtdb_storage_encoding::id::PlacementClass::Home).unwrap();
        let sections = [Section::new(delta.remove(&targets[0].key).unwrap())];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 1, &mask);
        let scan = |op| {
            let range = section_range(b"", &[(op, Atom::Integer(21))]);
            read.entries_bitemporal(&range, ScanDirection::Forward, TemporalBounds::default(), 10)
                .map(|entry| (entry.version.iid[0], section_lead(entry).unwrap())).collect::<Vec<_>>()
        };
        assert_eq!(scan(Comparison::Eq), [(1, Atom::Integer(21)), (3, Atom::Integer(21))]);
        assert_eq!(scan(Comparison::Gt), [(2, Atom::Integer(22)), (4, Atom::Integer(i128::from(i64::MAX)))]);
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let all = section_range(b"", &[]);
        let equal = section_range(b"", &[(Comparison::Eq, Atom::Integer(21))]);
        let entries = |range| read.entries_bitemporal(range, ScanDirection::Forward, TemporalBounds::default(), 10);
        let union = entries(&equal).chain(entries(&all));
        let answer = Candidates::from_entries(union, rtdb_query_scan::side_index::read_charge(&memory).unwrap(), || Ok(())).unwrap();
        let IndexAnswer::Candidates(keys) = answer else { panic!("expected nominations") };
        assert_eq!(keys.iter().collect::<Vec<_>>(), [1, 2, 3, 4].map(|i| Iid([i; 16])));
        assert!(Candidates::from_entries(entries(&all), rtdb_query_scan::side_index::read_charge(&memory).unwrap(), || Err(invalid_claim())).is_err());

        use futures::{TryStreamExt, executor::block_on};
        let later = |iid, score| StoredEvent {
            position: Some(EventPosition { transaction: TxId(2), ordinal: u64::from(iid) }),
            system_from: Timestamp(20),
            ..put(iid, score)
        };
        let changes = [later(1, 23), later(5, 21)];
        let mut next = rtdb_fold_persisted::index::sql::write_entries(
            &targets, &wrote(&changes, &events[..1]), &rtdb_storage_encoding::id::PlacementClass::Home,
        ).unwrap();
        let [base] = sections;
        let history = [base, Section::new(next.remove(&targets[0].key).unwrap())];
        let ordered = |cut, clock| {
            let read = IndexRead::new(&history, cut, &mask);
            let bounds = TemporalBounds {
                valid_time: Interval::at(Timestamp(0)).unwrap(),
                system_time: Interval::at(Timestamp(clock)).unwrap(),
            };
            let hits = |range| read.entries_bitemporal(range, ScanDirection::Forward, bounds, clock);
            let answer = ordered_answer(
                hits(&equal).chain(hits(&all)), Direction::new(false, false), rtdb_query_scan::side_index::read_charge(&memory).unwrap(), || Ok(()),
            ).unwrap();
            let IndexAnswer::Ordered(stream) = answer else { panic!("expected ordered bounds") };
            block_on(stream.try_collect::<Vec<_>>()).unwrap()
        };
        let first = ordered(1, 10);
        assert_eq!(first[0].iid, Iid([1; 16]));
        let cursor = &first[0].bound;
        let resume = |cut, clock| ordered(cut, clock).into_iter()
            .filter(|row| cursor.compare_row(row.bound.key(), row.iid).is_gt())
            .map(|row| row.iid).collect::<Vec<_>>();
        assert_eq!(resume(1, 10), [3, 2, 4].map(|i| Iid([i; 16])));
        assert_eq!(resume(2, 20), [3, 5, 2, 1, 4].map(|i| Iid([i; 16])));
        let absent = section_range(b"", &[(Comparison::Eq, Atom::Integer(20))]);
        assert!(IndexRead::new(&history, 2, &mask)
            .entries_bitemporal(&absent, ScanDirection::Forward, TemporalBounds::default(), 20)
            .next().is_none());
    }

    #[test]
    fn ordered_bounds_emit_each_visible_iid_once_in_either_direction() {
        use futures::{TryStreamExt, executor::block_on};
        use rtdb_index::{projection::VersionId, section::{EraseMask, IndexRead, Section, Sign, Summary, ValidSlice}};
        use rtdb_value::time::TemporalBounds;

        let posting = |iid, system_from, score| {
            let version = VersionId { iid: [iid; 16], system_from, version: 0, ordinal: 1 };
            let mut key = ordered_component(b"");
            KeyCodec::encode_atom(Atom::Integer(score).borrowed(), &mut key);
            version.encode(&mut key);
            ValidSlice { from: 0, to: 50 }.append(&mut key);
            SignedEntry { key, version, at: 1, time: system_from, sign: Sign::Plus, payload: i64::MAX.to_be_bytes().to_vec(), summary: Summary::default() }
        };
        let sections = [Section::new(vec![posting(1, 10, 10), posting(1, 20, 30), posting(2, 20, 20)])];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 1, &mask);
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        for (descending, best) in [(false, 10), (true, 30)] {
            let range = section_range(b"", &[]);
            let entries = read.entries_bitemporal(&range, ScanDirection::Forward, TemporalBounds::default(), 20);
            let answer = ordered_answer(entries, Direction::new(descending, false), rtdb_query_scan::side_index::read_charge(&memory).unwrap(), || Ok(())).unwrap();
            let IndexAnswer::Ordered(stream) = answer else { panic!("expected ordered bounds") };
            let rows = block_on(stream.try_collect::<Vec<_>>()).unwrap();
            assert_eq!(rows.iter().map(|row| row.iid).collect::<Vec<_>>(), [Iid([1; 16]), Iid([2; 16])]);
            assert_eq!(Some(rows[0].bound.key()), Atom::Integer(best).to_order_key().as_ref());
        }
    }

    #[test]
    fn a_predicate_reads_exactly_the_values_that_answer_it() {
        let within = |range: &KeyRange, key: &[u8]| key >= range.0.as_slice() && key < range.1.as_slice();
        let stored = |atom: &Atom| {
            let mut key = ordered_component(b"");
            KeyCodec::encode_atom(atom.borrowed(), &mut key);
            [key.as_slice(), &[0xFF; 24]].concat()
        };
        let families: [Vec<Atom>; 3] = [
            ["", "\0", "a", "a\0", "a\0b", "a\u{1}", "ab"].map(|text| Atom::Text(text.into())).to_vec(),
            [i128::MIN, -1, 0, 1 << 64, i128::MAX].map(Atom::Integer).to_vec(),
            [&[][..], &[0], &[0, 0xFF], &[0xFF], &[0xFF, 0xFF]].map(|bytes| Atom::Binary(bytes.to_vec())).to_vec(),
        ];
        for (at, family) in families.iter().enumerate() {
            for bound in family {
                for op in [Comparison::Eq, Comparison::Lt, Comparison::LtEq, Comparison::Gt, Comparison::GtEq] {
                    let answers = |value: &Atom| match op {
                        Comparison::Eq => value == bound,
                        Comparison::Lt => value < bound,
                        Comparison::LtEq => value <= bound,
                        Comparison::Gt => value > bound,
                        Comparison::GtEq => value >= bound,
                    };
                    let range = section_range(b"", &[(op, bound.clone())]);
                    for value in family {
                        assert_eq!(within(&range, &stored(value)), answers(value), "{value:?} {op:?} {bound:?}");
                    }
                    let others = families.iter().enumerate().filter(|(other, _)| *other != at).flat_map(|(_, values)| values);
                    for value in others.chain([&Atom::Null, &Atom::Unordered]) {
                        assert!(!within(&range, &stored(value)), "{value:?} {op:?} {bound:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_value_without_an_order_key_declines_the_ordered_answer() {
        use rtdb_index::{projection::VersionId, section::{Sign, Summary, ValidSlice}};

        let posting = |iid, atom: Atom| {
            let version = VersionId { iid: [iid; 16], system_from: 10, version: 0, ordinal: 1 };
            let mut key = ordered_component(b"");
            KeyCodec::encode_atom(atom.borrowed(), &mut key);
            version.encode(&mut key);
            ValidSlice { from: 0, to: 50 }.append(&mut key);
            SignedEntry { key, version, at: 1, time: 10, sign: Sign::Plus, payload: i64::MAX.to_be_bytes().to_vec(), summary: Summary::default() }
        };
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let answer = |entries: &[SignedEntry]| ordered_answer(entries.iter(), Direction::new(false, false), rtdb_query_scan::side_index::read_charge(&memory).unwrap(), || Ok(())).unwrap();
        assert!(matches!(answer(&[posting(1, Atom::Integer(3)), posting(2, Atom::Null)]), IndexAnswer::Ordered(_)));
        let IndexAnswer::Candidates(rows) = answer(&[posting(1, Atom::Integer(3)), posting(2, Atom::Unordered), posting(3, Atom::Null)])
            else { panic!("expected an unordered nomination") };
        assert_eq!(rows.iter().collect::<Vec<_>>(), [1, 2, 3].map(|iid| Iid([iid; 16])));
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
    fn a_parameter_of_another_family_reads_the_whole_index() {
        let predicate = |family, bound| OrderedClaimPayload(vec![OrderedBound { op: Comparison::Eq, family, bound }]);
        let bound = |family, value| predicate(family, Fixed::Parameter(ParameterIndex(0)))
            .narrowed(&BoundParameters::bind(&[], vec![value]).unwrap()).unwrap();
        assert_eq!(bound(Family::Integer, Value::I64(5)), [(Comparison::Eq, Atom::Integer(5))]);
        // SQL finds 5 equal to 5.0, whose key is a float's.
        assert!(bound(Family::Integer, Value::F64(5.0)).is_empty());
        assert!(bound(Family::Day, Value::instant(0, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC")).is_empty());
        assert!(bound(Family::Float, Value::F64(0.0)).is_empty());
        assert!(bound(Family::Integer, Value::Null).is_empty());
        let empty = BoundParameters::empty();
        assert_eq!(predicate(Family::Integer, Fixed::Literal(Atom::Integer(5))).narrowed(&empty).unwrap(),
            [(Comparison::Eq, Atom::Integer(5))]);
        assert!(OrderedClaimPayload::default().narrowed(&empty).unwrap().is_empty());

        let side = |op, index| OrderedBound { op, family: Family::Integer, bound: Fixed::Parameter(ParameterIndex(index)) };
        let between = OrderedClaimPayload(vec![side(Comparison::Gt, 0), side(Comparison::Lt, 1)]);
        let with = |values| between.narrowed(&BoundParameters::bind(&[], values).unwrap()).unwrap();
        assert_eq!(with(vec![Value::I64(2), Value::I64(5)]), [(Comparison::Gt, Atom::Integer(2)), (Comparison::Lt, Atom::Integer(5))]);
        assert_eq!(with(vec![Value::F64(2.5), Value::I64(5)]), [(Comparison::Lt, Atom::Integer(5))], "the other side still narrows");
    }

    #[test]
    fn a_date_range_holds_exactly_the_dates_that_answer_in_every_session_zone() {
        use rtdb_storage_encoding::zone::ZoneId;

        let skipped = 15_338; // 2011-12-30, which Samoa skipped.
        let apia = ZoneId::parse("Pacific/Apia").unwrap();
        for zone in [apia, ZoneId::utc()] {
            for op in [Comparison::Eq, Comparison::Lt, Comparison::LtEq, Comparison::Gt, Comparison::GtEq] {
                for bound in skipped - 2..=skipped + 3 {
                    let range = section_range(b"", &[(op, Atom::Day(bound))]);
                    for day in skipped - 4..=skipped + 5 {
                        let order = OrderKey::from_day(day, zone).unwrap().sql_cmp(&OrderKey::from_day(bound, zone).unwrap()).unwrap();
                        let answers = match op {
                            Comparison::Eq => order.is_eq(), Comparison::Lt => order.is_lt(), Comparison::LtEq => order.is_le(),
                            Comparison::Gt => order.is_gt(), Comparison::GtEq => order.is_ge(),
                        };
                        let mut key = ordered_component(b"");
                        KeyCodec::encode_atom(Atom::Day(day).borrowed(), &mut key);
                        key.extend([0xFF; 24]);
                        let within = key >= range.0 && key < range.1;
                        assert_eq!(within, answers, "{day} {op:?} {bound} in {zone:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn an_order_with_a_range_on_its_leading_column_claims_only_the_range() {
        use rtdb_plan::{BinaryOp, ColumnId, Field, QualifiedTable, SortExpr, TableBinding};
        use rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, ordered::StructFields};

        let table = TableRef::new("public", "scores");
        let field = |id, name: &str, scalar| Field {
            id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(scalar),
        };
        let columns = vec![field(0, "score", ScalarType::I64), field(1, "extra", ScalarType::I64), field(2, "ratio", ScalarType::F64)];
        let binding = TableBinding::new(
            QualifiedTable { database: "rtdb".into(), table: table.clone() }, None,
            columns.iter().map(|field| (field.name.clone(), field.data_type.clone())).collect::<StructFields<_>>(),
        );
        let after = |column: usize, bound| Expr::Binary {
            op: BinaryOp::Gt, left: Box::new(columns[column].expression()), right: Box::new(Expr::Literal(bound)),
        };
        let claimed = |leading: usize, predicates: &[Expr]| {
            let declaration = IndexDeclaration {
                table: table.clone(), name: "by_leading".into(), kind: ORDERED_KIND,
                columns: vec![columns[leading].name.clone(), "_id".into()],
                partition_columns: Vec::new(), generation: 1, spec: vec![1],
            };
            let order = [SortExpr { expr: columns[leading].expression(), descending: false, nulls_first: false }];
            let claims = OrderedClaimProvider.propose(&ClaimContext {
                table: &binding, columns: &columns, predicates, order_by: Some(&order), bounded_sort: false, top_k: None,
                points: false, declarations: std::slice::from_ref(&declaration),
            });
            let ordered = claims.iter().find(|claim| matches!(claim.shape, ClaimShape::Ordered { .. })).unwrap();
            OrderedClaimPayload::decode(&ordered.payload).unwrap()
        };
        let bound = |op, atom| OrderedBound { op, family: Family::Integer, bound: Fixed::Literal(Atom::Integer(atom)) };
        let below = |value| Expr::Binary {
            op: BinaryOp::Gt, left: Box::new(Expr::Literal(Value::I64(value))), right: Box::new(columns[0].expression()),
        };
        let and = |left, right| Expr::Binary { op: BinaryOp::And, left: Box::new(left), right: Box::new(right) };
        assert_eq!(claimed(0, &[after(0, Value::I64(5))]), OrderedClaimPayload(vec![bound(Comparison::Gt, 5)]));
        let both = OrderedClaimPayload(vec![bound(Comparison::Gt, 5), bound(Comparison::Lt, 9)]);
        assert_eq!(claimed(0, &[after(0, Value::I64(5)), below(9)]), both);
        assert_eq!(claimed(0, &[after(1, Value::I64(1)), and(after(0, Value::I64(5)), below(9))]), both);
        assert_eq!(claimed(0, &[]), OrderedClaimPayload::default());
        assert_eq!(claimed(0, &[after(1, Value::I64(5))]), OrderedClaimPayload::default(), "a range on another column");
        assert_eq!(claimed(0, &[after(0, Value::F64(5.0))]), OrderedClaimPayload::default(), "another kind of number");
        assert_eq!(claimed(0, &[after(0, Value::Null)]), OrderedClaimPayload::default());
        for unbounded in [0.0, -0.0, f64::NAN] {
            assert_eq!(claimed(2, &[after(2, Value::F64(unbounded))]), OrderedClaimPayload::default(), "{unbounded}");
        }
    }

    #[test]
    fn ordered_claim_payload_round_trips_literal_and_parameter() {
        let literal = OrderedBound { op: Comparison::GtEq, family: Family::Integer, bound: Fixed::Literal(Atom::Integer(42)) };
        let parameter = OrderedBound { op: Comparison::Lt, family: Family::Decimal128(38, -2), bound: Fixed::Parameter(ParameterIndex(2)) };
        for bounds in [vec![literal.clone()], vec![parameter.clone()], vec![literal, parameter]] {
            let payload = OrderedClaimPayload(bounds);
            assert_eq!(OrderedClaimPayload::decode(&payload.encode()).unwrap(), payload);
        }
        assert_eq!(
            OrderedClaimPayload::decode(&OrderedClaimPayload::default().encode()).unwrap(),
            OrderedClaimPayload::default()
        );
    }
}

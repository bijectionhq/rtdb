use std::{collections::{BTreeMap, BTreeSet, btree_map::Entry}, sync::Arc};

use {
    rtdb_domain::claim::footprint::{ClaimFootprint, ClaimRegion},
    rtdb_storage_encoding::id::{Iid, Place, RowKeying},
    rtdb_value::error::Result,
    rtdb_storage_encoding::{id::EntityId, value::Value},
};

use crate::expr::boolean_terms;
use crate::access_step::{
    self, ClaimScope, Coverage, PointClause, PointRead, Restriction, ScanRoute,
};
use crate::{Expr, PlaceDemand, QualifiedTable, Relation, RelationNode, Scan, TableSource, TemporalFilter, SystemCatalog};

pub use crate::access_step::{IdentityRead, IdentityTag, ParameterArray, UuidCell, array_cell_step, identity_read, plain_run, uuid_cell};

pub type IdentityArray<'a, I> = ParameterArray<I, rtdb_storage_encoding::list_value::ListView<'a>>;

/// The bound parameter cells relevant to point access and routing.
pub trait IdentityParameters {
    fn id(&self, index: usize, cast_uuid: bool) -> Option<EntityId>;
    /// Decode elements lazily so the selection limit applies before any cell is read.
    fn array(&self, index: usize) -> Option<IdentityArray<'_, impl Iterator<Item = Option<Option<EntityId>>> + '_>>;
}

/// Places and, when bounded, the row keys a table access can read.
pub type TableKeys = Restriction<BTreeSet<Iid>, BTreeSet<Place>>;

impl TableKeys {
    pub fn places(&self) -> Option<&BTreeSet<Place>> {
        match self {
            Self::Unbounded => None,
            Self::Places(places) | Self::Rows { places, .. } => Some(places),
        }
    }

    pub fn into_iids(self) -> Option<BTreeSet<Iid>> {
        match self {
            Self::Rows { iids, .. } => Some(iids),
            Self::Unbounded | Self::Places(_) => None,
        }
    }

    pub fn for_scan(
        scan: &Scan,
        parameters: &(impl IdentityParameters + ?Sized),
        rows: &dyn RowKeying,
    ) -> Self {
        let selected = || selected_ids(scan, parameters, "_id");
        match access_step::scan_route(scan.access.points(), rows.class().column()) {
            ScanRoute::Points { keys, home } => Self::explicit_points(keys, home),
            ScanRoute::Home => Self::bounded(
                selected().map(|ids| ids.iter().map(|id| rows.iid(id)).collect()),
                BTreeSet::from([Place::Home]),
            ),
            ScanRoute::ById => Self::placed_ids(selected(), rows),
            ScanRoute::ByColumn(column) => {
                let ids = selected();
                let places = selected_ids(scan, parameters, column).map(|localities| {
                    let places: BTreeSet<_> = localities.iter().map(|locality| rows.place(locality)).collect();
                    (places.len(), places)
                });
                Self::by_locality(ids, places, rows)
            }
        }
    }

    fn bounded_rows(&self) -> Option<&BTreeSet<Iid>> {
        match self {
            Self::Rows { iids, .. } => Some(iids),
            Self::Places(_) | Self::Unbounded => None,
        }
    }

    fn placed_ids(ids: Option<Vec<EntityId>>, rows: &dyn RowKeying) -> Self {
        let Some(ids) = ids else { return Self::Unbounded; };
        let (iids, places) = ids.iter().map(|id| {
            let place = rows.place(id);
            (rows.iid_at(place, id), place)
        }).unzip();
        Self::bounded(Some(iids), places)
    }

    fn explicit_points(iids: &BTreeSet<Iid>, home: bool) -> Self {
        let places = if home {
            BTreeSet::from([Place::Home])
        } else {
            iids.iter()
                .map(|iid| {
                    let [a, b, c, d, ..] = iid.0;
                    Place::At([a, b, c, d])
                })
                .collect()
        };
        Self::bounded(access_step::selection_fits(0, iids.len()).then(|| iids.clone()), places)
    }

    fn by_locality(ids: Option<Vec<EntityId>>, places: Option<(usize, BTreeSet<Place>)>, rows: &dyn RowKeying) -> Self {
        match access_step::locality_product(ids.map(|ids| (ids.len(), ids)), places) {
            Restriction::Unbounded => Self::Unbounded,
            Restriction::Places(places) => Self::Places(places),
            Restriction::Rows { iids: ids, places } => {
                let iids = ids.iter()
                    .flat_map(|id| {
                        places
                            .iter()
                            .map(move |&place| rows.iid_at(place, id))
                    })
                    .collect();
                Self::bounded(Some(iids), places)
            }
        }
    }

    fn bounded(iids: Option<BTreeSet<Iid>>, places: BTreeSet<Place>) -> Self {
        match access_step::coverage(places.len(), iids.map(|keys| (keys.len(), keys))) {
            Coverage::Unbounded => Self::Unbounded,
            Coverage::Rows(iids) => Self::Rows { iids, places },
            Coverage::Places => Self::Places(places),
        }
    }

    fn union(self, other: Self) -> Self {
        match access_step::union_inputs(self, other) {
            Restriction::Unbounded => Self::Unbounded,
            Restriction::Rows { iids: (mut iids, more_iids), places: (mut places, more_places) } => {
                iids.extend(more_iids);
                places.extend(more_places);
                Self::bounded(Some(iids), places)
            }
            Restriction::Places((mut places, more)) => {
                places.extend(more);
                Self::bounded(None, places)
            }
        }
    }
}

/// Access requirements of a bound relation after predicate pushdown.
#[derive(Default)]
pub struct ScanKeys {
    stored: BTreeMap<QualifiedTable, TableKeys>,
    /// The tables of which a scan asks for ended versions.
    ended: BTreeSet<QualifiedTable>,
    system_places: Option<PlaceDemand>,
}

impl ScanKeys {
    pub fn of(
        relation: &Relation,
        parameters: &(impl IdentityParameters + ?Sized),
        keying: impl Fn(&QualifiedTable) -> Result<Arc<dyn RowKeying>>,
    ) -> Result<Self> {
        let mut keys = Self::default();
        let mut pending = vec![relation];
        while let Some(relation) = pending.pop() {
            if let RelationNode::Scan(scan) = relation.node() {
                keys.include_scan(scan, parameters, &keying)?;
            }
            pending.extend(relation.children().into_iter().map(|child| child.as_ref()));
        }
        Ok(keys)
    }

    fn include_scan(
        &mut self, scan: &Scan, parameters: &(impl IdentityParameters + ?Sized),
        keying: &impl Fn(&QualifiedTable) -> Result<Arc<dyn RowKeying>>,
    ) -> Result<()> {
        let name = &scan.table.name;
        match scan.table.source() {
            TableSource::Stored => {
                if access_step::reads_ended(scan.system_time == TemporalFilter::Default, scan.includes_expired) {
                    self.ended.insert(name.clone());
                }
                let found = TableKeys::for_scan(scan, parameters, keying(name)?.as_ref());
                self.include(name, found);
            }
            TableSource::System(id) => {
                let demand = SystemCatalog::rtdb().place_demand(id);
                self.system_places = Some(access_step::system_demand(self.system_places, demand));
            }
            // Another system owns the rows, so no claim of this database covers them.
            TableSource::External => {}
        }
        Ok(())
    }

    fn include(&mut self, name: &QualifiedTable, found: TableKeys) {
        match self.stored.entry(name.clone()) {
            Entry::Vacant(slot) => {
                slot.insert(found);
            }
            Entry::Occupied(mut slot) => {
                let prior = std::mem::replace(slot.get_mut(), TableKeys::Unbounded);
                slot.insert(prior.union(found));
            }
        }
    }

    /// The claim of a statement over these scans. `at_cut` says that it reads the state of its cut and not an earlier one.
    pub fn claim_footprint(&self, database: &str, at_cut: bool) -> ClaimFootprint {
        let mut regions = Vec::new();
        for (name, keys) in &self.stored {
            let rows = keys.bounded_rows();
            match access_step::claim_scope(name.database == database, rows, at_cut, self.ended.contains(name)) {
                ClaimScope::ForeignDatabase => return ClaimFootprint::default(),
                ClaimScope::Table => regions.push(ClaimRegion::Table(name.table.clone())),
                ClaimScope::Rows { keys, standing } => regions.extend(keys.iter().map(|&iid| ClaimRegion::Row {
                    table: name.table.clone(),
                    iid,
                    standing,
                })),
            }
        }
        ClaimFootprint::from_regions(regions)
    }

    pub fn places(&self) -> Option<BTreeSet<Place>> {
        let mut places = match self.system_places {
            None => BTreeSet::new(),
            Some(PlaceDemand::Home) => BTreeSet::from([Place::Home]),
            Some(PlaceDemand::EveryPlace) => return None,
        };
        for keys in self.stored.values() {
            places.extend(keys.places()?.iter().copied());
        }
        Some(places)
    }
}

/// Maximum discrete integer keys expanded from a closed range predicate on a strictly integer column.
const MAX_EXPANDED_INTEGER_RANGE: i128 = 128;

/// A scan can combine several tests on the same column into one conjunction.
/// Any one complete bound covers the answers. Keep all tests on the scan.
fn selected_ids(
    scan: &Scan,
    parameters: &(impl IdentityParameters + ?Sized),
    name: &str,
) -> Option<Vec<EntityId>> {
    use crate::BinaryOp::{And, Or};
    let column = scan.columns.iter().find(|field| field.name == name)?;
    let candidates = |test: &Expr| {
        let mut ids = Vec::new();
        for clause in boolean_terms(test, Or) {
            let read = access_step::point_read(column.id.0, ids.len(), point_clause(clause)?)?;
            append_points(read, parameters, &mut ids)?;
        }
        if ids.iter().all(|id| single_identity(id, &column.data_type)) { return Some(ids); }
        Some(ids.into_iter().flat_map(|id| equal_ids(id, &column.data_type)).collect())
    };
    let exact = scan.predicates.iter().find_map(|predicate| {
        if !matches!(predicate, Expr::Binary { op: And, .. }) { return candidates(predicate); }
        let mut bounds = boolean_terms(predicate, And).filter_map(&candidates);
        let mut best = bounds.next()?;
        if boolean_terms(predicate, And).any(|term| term.is_volatile() || !crate::decides(term)) {
            return None;
        }
        while best.len() > 1 {
            let Some(keys) = bounds.next() else { break };
            if keys.len() < best.len() { best = keys; }
        }
        Some(best)
    });
    let range = selected_integer_range(scan, column, parameters);
    match (exact, range) {
        (Some(a), Some(b)) => Some(if b.len() < a.len() { b } else { a }),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn integer_column_bounds(data_type: &rtdb_storage_encoding::logical::LogicalType) -> Option<(i128, i128)> {
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
    let inner = match data_type {
        LogicalType::Maybe(inner) => inner.as_ref(),
        ty => ty,
    };
    let LogicalType::Scalar(scalar) = inner else { return None; };
    Some(match scalar {
        ScalarType::I8 => (i128::from(i8::MIN), i128::from(i8::MAX)),
        ScalarType::I16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
        ScalarType::I32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
        ScalarType::I64 => (i128::from(i64::MIN), i128::from(i64::MAX)),
        _ => return None,
    })
}

fn integer_bound_value(expr: &Expr, parameters: &(impl IdentityParameters + ?Sized)) -> Option<i128> {
    match expr {
        Expr::Literal(Value::I8(v)) => Some(i128::from(*v)),
        Expr::Literal(Value::I16(v)) => Some(i128::from(*v)),
        Expr::Literal(Value::I32(v)) => Some(i128::from(*v)),
        Expr::Literal(Value::I64(v)) => Some(i128::from(*v)),
        Expr::Parameter { index, .. } => match parameters.id(*index, false)? {
            EntityId::Integer(v) => Some(i128::from(v)),
            _ => None,
        },
        _ => None,
    }
}

/// Expands a small closed integer range (`<= 128` discrete integers) on a strictly integer column
/// into explicit point keys so range predicates like `_id >= 4567 AND _id < 4667` route via PointRead.
fn selected_integer_range(
    scan: &Scan,
    column: &crate::Field,
    parameters: &(impl IdentityParameters + ?Sized),
) -> Option<Vec<EntityId>> {
    use crate::BinaryOp::{And, Eq, Gt, GtEq, Lt, LtEq};
    let (mut lo, mut hi) = integer_column_bounds(&column.data_type)?;
    let (mut has_lo, mut has_hi) = (false, false);
    for predicate in &scan.predicates {
        for term in boolean_terms(predicate, And) {
            if term.is_volatile() || !crate::decides(term) {
                return None;
            }
            match term {
                Expr::Binary { op, left, right } if matches!(op, Eq | Lt | LtEq | Gt | GtEq) => {
                    let (cmp, bound) = if left.direct_column_id() == Some(column.id) {
                        (*op, integer_bound_value(right, parameters))
                    } else if right.direct_column_id() == Some(column.id) {
                        let flipped = match op {
                            Lt => Gt,
                            LtEq => GtEq,
                            Gt => Lt,
                            GtEq => LtEq,
                            Eq => Eq,
                            _ => unreachable!(),
                        };
                        (flipped, integer_bound_value(left, parameters))
                    } else {
                        continue;
                    };
                    let Some(k) = bound else { continue; };
                    match cmp {
                        GtEq => { lo = lo.max(k); has_lo = true; }
                        Gt => { lo = lo.max(k.saturating_add(1)); has_lo = true; }
                        LtEq => { hi = hi.min(k); has_hi = true; }
                        Lt => { hi = hi.min(k.saturating_sub(1)); has_hi = true; }
                        Eq => { lo = lo.max(k); hi = hi.min(k); has_lo = true; has_hi = true; }
                        _ => {}
                    }
                }
                Expr::Between { operand, low, high, symmetric, .. }
                    if operand.direct_column_id() == Some(column.id) =>
                {
                    let (Some(a), Some(b)) = (
                        integer_bound_value(low, parameters),
                        integer_bound_value(high, parameters),
                    ) else { continue; };
                    let (low_val, high_val) = if *symmetric && a > b { (b, a) } else { (a, b) };
                    lo = lo.max(low_val);
                    hi = hi.min(high_val);
                    has_lo = true;
                    has_hi = true;
                }
                _ => {}
            }
        }
    }
    if !has_lo && !has_hi {
        return None;
    }
    if lo > hi {
        return Some(Vec::new());
    }
    let count = hi.checked_sub(lo)?.checked_add(1)?;
    if count > MAX_EXPANDED_INTEGER_RANGE {
        return None;
    }
    Some((lo..=hi).map(|value| EntityId::Integer(value as i64)).collect())
}

fn append_points(
    read: PointRead<'_, Expr>, parameters: &(impl IdentityParameters + ?Sized), ids: &mut Vec<EntityId>,
) -> Option<()> {
    match read {
        PointRead::One(value) => ids.push(point_id(value, parameters)?),
        PointRead::Many(values) => {
            ids.reserve(values.len());
            for value in values { ids.push(point_id(value, parameters)?); }
        }
        PointRead::Parameter(index) => collect_array_ids(parameters, index, ids)?,
    }
    Some(())
}

fn point_clause(clause: &Expr) -> Option<PointClause<'_, Expr>> {
    let direct = |expr: &Expr| expr.direct_column_id().map(|column| column.0);
    Some(match clause {
        Expr::Binary { op: crate::BinaryOp::Eq, left, right } => {
            PointClause::Equal((direct(left), left.as_ref()), (direct(right), right.as_ref()))
        }
        Expr::In { expr, values, negated } => {
            PointClause::List { column: direct(expr), negated: *negated, values }
        }
        _ => return array_clause(clause),
    })
}

fn point_id(expr: &Expr, parameters: &(impl IdentityParameters + ?Sized)) -> Option<EntityId> {
    let (operand, cast) = point_operand(expr);
    match operand {
        Expr::Literal(value) => value_id(value, cast),
        Expr::Parameter { index, .. } => parameters.id(*index, cast),
        _ => None,
    }
}

pub fn value_id(value: &Value, cast_uuid: bool) -> Option<EntityId> {
    use access_step::CastIdentity;
    match identity_operand(value, cast_uuid) {
        CastIdentity::Native => access_step::decoded_key(value.entity_id()),
        CastIdentity::Bytes(key) => Some(EntityId::Uuid(key)),
        CastIdentity::Text(key) => access_step::decoded_key(EntityId::uuid(key)),
        CastIdentity::Refuse => None,
    }
}

/// Whether the key already has the only possible representation in this column.
fn single_identity(id: &EntityId, data_type: &rtdb_storage_encoding::logical::LogicalType) -> bool {
    use crate::tests_beneath::{ByteKey, single_key};
    use rtdb_storage_encoding::logical::LogicalType;
    let key = match id {
        EntityId::Integer(_) => None,
        EntityId::String(_) => Some(ByteKey::String),
        EntityId::Keyword(_) => Some(ByteKey::Keyword),
        EntityId::Binary(_) => Some(ByteKey::Binary),
        EntityId::Uuid(_) => Some(ByteKey::Uuid),
    };
    let ty = match data_type { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    single_key(key, if let LogicalType::Scalar(leg) = ty { Some(leg) } else { None })
}

/// Byte-backed values compare by their bytes, while each type of id names its own row.
fn equal_ids(id: EntityId, data_type: &rtdb_storage_encoding::logical::LogicalType) -> Vec<EntityId> {
    use crate::tests_beneath::byte_key;
    let Some(bytes) = identity_bytes(&id) else { return vec![id] };
    let mut ids = Vec::new();
    data_type.any_scalar_leg(|leg| {
        ids.extend(byte_key(leg, bytes.len()).and_then(|kind| byte_identity(kind, bytes)));
        false
    });
    let represented = ids.contains(&id);
    access_step::retain_original_step(ids, id, represented)
}

fn identity_bytes(id: &EntityId) -> Option<&[u8]> {
    Some(match id {
        EntityId::Integer(_) => return None,
        EntityId::String(text) => text.as_bytes(),
        EntityId::Keyword(keyword) => keyword.as_str().as_bytes(),
        EntityId::Uuid(bytes) => bytes,
        EntityId::Binary(bytes) => bytes,
    })
}

fn byte_identity(kind: crate::tests_beneath::ByteKey, bytes: &[u8]) -> Option<EntityId> {
    use crate::tests_beneath::ByteKey;
    use rtdb_storage_encoding::id::Keyword;
    let text = || access_step::decoded_key(std::str::from_utf8(bytes)).map(str::to_owned);
    match kind {
        ByteKey::String => text().map(EntityId::String),
        ByteKey::Keyword => text().map(|name| EntityId::Keyword(Keyword::from_name(name))),
        ByteKey::Uuid => access_step::decoded_key(bytes.try_into()).map(EntityId::Uuid),
        ByteKey::Binary => Some(EntityId::Binary(bytes.to_vec())),
    }
}

fn collect_array_ids(
    parameters: &(impl IdentityParameters + ?Sized),
    index: usize,
    ids: &mut Vec<EntityId>,
) -> Option<()> {
    let input = parameters.array(index)?;
    match access_step::array_points(ids.len(), input)? {
        ParameterArray::Null => Some(()),
        ParameterArray::Cells(_, cells) => append_cells(ids, cells),
        ParameterArray::Values(_, values) => append_cells(ids, values.iter().map(|value| {
            let null = matches!(value.as_ref(), Value::Null | Value::Undefined);
            access_step::array_cell_step(null, || access_step::decoded_key(value.entity_id()))
        })),
    }
}

pub fn value_array<I>(parameter: &Value) -> Option<IdentityArray<'_, I>> {
    match parameter {
        Value::Null | Value::Undefined => Some(ParameterArray::Null),
        Value::List(_) => {
            let values = parameter.list_view()?;
            Some(ParameterArray::Values(values.len(), values))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::id::RowIids;
    use super::*;

    impl IdentityParameters for [Value] {
        fn id(&self, index: usize, cast: bool) -> Option<EntityId> { value_id(self.get(index)?, cast) }

        fn array(&self, index: usize) -> Option<IdentityArray<'_, impl Iterator<Item = Option<Option<EntityId>>> + '_>> {
            value_array::<std::iter::Empty<Option<Option<EntityId>>>>(self.get(index)?)
        }
    }
    use crate::{ColumnId, Field, QualifiedTable, TemporalFilter};
    use rtdb_storage_encoding::{
        id::TableRef,
        logical::{LogicalType, ScalarType},
    };

    #[test]
    fn boolean_terms_keep_written_order_and_stop_at_other_operators() {
        use crate::BinaryOp::{And, Or};
        let num = |n| Expr::Literal(Value::I64(n));
        let left = Expr::binary(Or, num(1), Expr::binary(And, num(2), num(3)));
        let tree = Expr::binary(Or, left, num(4));
        let mut terms = boolean_terms(&tree, Or);
        assert!(matches!(terms.next(), Some(Expr::Literal(Value::I64(1)))));
        assert!(matches!(terms.next(), Some(Expr::Binary { op: And, .. })));
        assert!(matches!(terms.next(), Some(Expr::Literal(Value::I64(4)))));
        assert!(terms.next().is_none());
    }

    #[test]
    fn byte_equal_ids_keep_the_original_and_only_add_representable_keys() {
        let uuid = LogicalType::Scalar(ScalarType::Uuid);
        let text = LogicalType::Scalar(ScalarType::Utf8);
        let narrow = EntityId::Binary(vec![1; 15]);
        let exact = EntityId::Binary(vec![2; 16]);
        assert!(single_identity(&exact, &LogicalType::Scalar(ScalarType::Binary)));
        assert!(!single_identity(&exact, &LogicalType::Null));
        assert!(single_identity(&EntityId::Uuid([2; 16]), &uuid));
        let keyword = EntityId::Keyword(rtdb_storage_encoding::id::Keyword::from_name("key"));
        assert!(!single_identity(&keyword, &text));
        assert!(single_identity(&keyword, &LogicalType::Scalar(ScalarType::Keyword)));
        let invalid = EntityId::Binary(vec![255]);
        assert_eq!(equal_ids(narrow.clone(), &uuid), [narrow]);
        assert!(!single_identity(&exact, &uuid));
        assert_eq!(equal_ids(exact.clone(), &uuid), [EntityId::Uuid([2; 16]), exact]);
        assert_eq!(equal_ids(invalid.clone(), &text), [invalid]);
        let name = EntityId::String("value".into());
        assert!(single_identity(&name, &text.clone().maybe()));
        assert!(!single_identity(&name, &LogicalType::Scalar(ScalarType::Keyword)));
        assert_eq!(equal_ids(name.clone(), &text), [name]);
        assert!(single_identity(&EntityId::Integer(3), &LogicalType::Scalar(ScalarType::I32)));
    }

    #[test]
    fn a_table_union_requires_both_scans_to_bound_each_dimension() {
        let rows = |byte| TableKeys::Rows {
            iids: BTreeSet::from([Iid([byte; 16])]),
            places: BTreeSet::from([Place::At([byte; 4])]),
        };
        let places = |byte| TableKeys::Places(BTreeSet::from([Place::At([byte; 4])]));
        let both = BTreeSet::from([Place::At([1; 4]), Place::At([2; 4])]);
        assert_eq!(rows(1).union(rows(2)), TableKeys::Rows {
            iids: BTreeSet::from([Iid([1; 16]), Iid([2; 16])]), places: both.clone(),
        });
        for pair in [rows(1).union(places(2)), places(1).union(rows(2)), places(1).union(places(2))] {
            assert_eq!(pair, TableKeys::Places(both.clone()));
        }
        assert_eq!(rows(1).union(TableKeys::Unbounded), TableKeys::Unbounded);
        assert_eq!(TableKeys::Unbounded.union(places(2)), TableKeys::Unbounded);
    }

    #[test]
    fn an_empty_id_list_does_not_remove_the_place_budget() {
        assert_eq!(access_step::locality_product(Some((0, 'a')), Some((4097, 'b'))), Restriction::Unbounded);
        assert_eq!(access_step::locality_product(Some((2048, 'a')), Some((2, 'b'))),
            Restriction::Rows { iids: 'a', places: 'b' });
        assert_eq!(access_step::locality_product(Some((2049, 'a')), Some((2, 'b'))), Restriction::Places('b'));
        assert_eq!(access_step::locality_product(Some((1, 'a')), None::<(usize, char)>), Restriction::Unbounded);
    }

    #[test]
    fn a_foreign_scan_invalidates_the_whole_footprint_even_after_local_rows() {
        let local = QualifiedTable { database: "a".into(), table: TableRef::new("public", "docs") };
        let foreign = QualifiedTable { database: "z".into(), table: local.table.clone() };
        let mut keys = ScanKeys::default();
        keys.stored.insert(local.clone(), TableKeys::Rows {
            iids: BTreeSet::from([Iid::MAX]), places: BTreeSet::from([Place::Home]),
        });
        assert_eq!(keys.claim_footprint("a", true), ClaimFootprint::from_regions([
            ClaimRegion::Row { table: local.table.clone(), iid: Iid::MAX, standing: true },
        ]));
        keys.stored.insert(foreign, TableKeys::Unbounded);
        assert_eq!(keys.claim_footprint("a", true), ClaimFootprint::default());
        keys.stored.insert(local, TableKeys::Places(BTreeSet::from([Place::Home])));
        assert_eq!(keys.claim_footprint("z", true), ClaimFootprint::default());
    }

    #[test]
    fn a_home_catalog_scan_cannot_narrow_an_inventory_scan() {
        use PlaceDemand::{EveryPlace, Home};
        let mut keys = ScanKeys::default();
        assert_eq!(keys.places(), Some(BTreeSet::new()));
        keys.system_places = Some(access_step::system_demand(None, Home));
        assert_eq!(keys.places(), Some(BTreeSet::from([Place::Home])));
        keys.system_places = Some(access_step::system_demand(keys.system_places, EveryPlace));
        assert_eq!(keys.places(), None);
        keys.system_places = Some(access_step::system_demand(keys.system_places, Home));
        assert_eq!(keys.places(), None);
    }

    #[test]
    fn an_id_equality_or_disjunction_narrows_the_scan_only_when_every_value_names_known_iids() {
        let id = Field {
            id: ColumnId(0),
            name: "_id".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let table = crate::TableBinding::new(
            QualifiedTable {
                database: "xtdb".into(),
                table: TableRef::new("public", "docs"),
            },
            None,
            Default::default(),
        );
        let iids = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32])
            .unwrap()
            .table(&table.name.table);
        let scan = |predicate: Expr| Scan {
            table: table.clone(),
            columns: vec![id.clone()],
            valid_time: TemporalFilter::Default,
            system_time: TemporalFilter::Default,
            clamp_valid_time: false,
            access: crate::ScanAccess::default(),
            predicates: vec![predicate],
            nullness: Default::default(),
            includes_expired: false,
        };
        let equals = |value: Expr| Expr::binary(crate::BinaryOp::Eq, id.expression(), value);
        let parameter = Expr::Parameter {
            index: 0,
            data_type: LogicalType::Scalar(ScalarType::Utf8),
        };
        let iid = |value: Value| iids.of(&value.entity_id().unwrap());
        let rows = RowIids::new(iids.clone(), Default::default());
        let select = |scan: &Scan, parameters: &[Value]| {
            TableKeys::for_scan(scan, parameters, &rows).into_iids()
        };
        assert_eq!(
            select(&scan(equals(Expr::Literal(Value::I64(7)))), &[]),
            Some([iid(Value::I64(7))].into())
        );
        let either = Expr::binary(
            crate::BinaryOp::Or,
            equals(Expr::Literal(Value::I64(7))),
            Expr::binary(crate::BinaryOp::Eq, parameter.clone(), id.expression()),
        );
        assert_eq!(
            select(&scan(either.clone()), &[Value::Utf8("seven".into())]),
            Some([iid(Value::I64(7)), iid(Value::Utf8("seven".into()))].into())
        );
        assert_eq!(
            select(&scan(equals(Expr::Literal(Value::F64(7.0)))), &[]),
            None,
            "7.0 still matches the integer ID 7"
        );
        assert_eq!(select(&scan(either), &[Value::Null]), None);
        let range = Expr::binary(
            crate::BinaryOp::Lt,
            id.expression(),
            Expr::Literal(Value::I64(7)),
        );
        assert_eq!(select(&scan(range), &[]), None);

        let member = |negated| Expr::In {
            expr: Box::new(id.expression()), values: vec![Expr::Literal(Value::I64(7))], negated,
        };
        assert_eq!(select(&scan(member(false)), &[]), Some([iid(Value::I64(7))].into()));
        assert_eq!(select(&scan(member(true)), &[]), None);
        assert_eq!(select(&scan(Expr::binary(crate::BinaryOp::Or, member(false), member(true))), &[]), None);
        let other = Expr::Column { id: ColumnId(1), data_type: id.data_type.clone() };
        assert_eq!(select(&scan(Expr::binary(crate::BinaryOp::Or, member(false), equals(other))), &[]), None);
        let repeated = |count| Expr::In {
            expr: Box::new(id.expression()), values: vec![Expr::Literal(Value::I64(7)); count], negated: false,
        };
        let many = |count| scan(Expr::binary(crate::BinaryOp::Or, repeated(count), member(false)));
        assert_eq!(select(&many(4095), &[]), Some([iid(Value::I64(7))].into()));
        assert_eq!(select(&many(4096), &[]), None);

        let both = |a, b| Expr::binary(crate::BinaryOp::And, a, b);
        let seven = equals(Expr::Literal(Value::I64(7)));
        let wide = Expr::binary(crate::BinaryOp::Or, member(false), equals(Expr::Literal(Value::I64(9))));
        for predicate in [
            both(seven.clone(), wide.clone()),
            both(wide.clone(), seven.clone()),
            both(repeated(4097), both(wide.clone(), seven.clone())),
        ] {
            assert_eq!(select(&scan(predicate), &[]), Some([iid(Value::I64(7))].into()));
        }
        let bound = scan(both(wide.clone(), equals(Expr::Parameter { index: 0, data_type: id.data_type.clone() })));
        for value in [7, 9] {
            assert_eq!(select(&bound, &[Value::I64(value)]), Some([iid(Value::I64(value))].into()));
        }
        assert_eq!(select(&scan(both(parameter.clone(), seven.clone())), &[Value::I64(0)]), None);
        let incomplete = Expr::binary(crate::BinaryOp::Or, both(wide.clone(), seven), member(true));
        assert_eq!(select(&scan(incomplete), &[]), None);

        let any = scan(Expr::call(crate::ScalarId::IdEqAny, vec![id.expression(), parameter]).unwrap());
        let select_any = |values| select(&any, &[Value::list(values)]);
        assert_eq!(
            select_any(vec![
                Value::I64(7),
                Value::Null,
                Value::I64(7),
                Value::I64(9)
            ]),
            Some([iid(Value::I64(7)), iid(Value::I64(9))].into())
        );
        assert_eq!(select_any(vec![Value::Null]), Some(BTreeSet::new()));
        assert_eq!(select_any(vec![Value::F64(7.0)]), None);

        let current = scan(equals(Expr::Literal(Value::I64(7))));
        let joined = scan(both(wide, equals(Expr::Literal(Value::I64(7)))));
        let ended = Scan { system_time: TemporalFilter::All, ..current.clone() };
        let erased = Scan { includes_expired: true, ..current.clone() };
        for (scan, at_cut, standing) in [
            (current.clone(), true, true), (joined, true, true), (current, false, false),
            (ended, true, false), (erased, true, false),
        ] {
            let relation = Relation::scan(scan).unwrap();
            let keys = ScanKeys::of(&relation, &[] as &[Value], |_| Ok(Arc::new(rows.clone()))).unwrap();
            assert_eq!(keys.claim_footprint("xtdb", at_cut), ClaimFootprint::from_regions([ClaimRegion::Row {
                table: table.name.table.clone(), iid: iid(Value::I64(7)), standing,
            }]));
        }
    }

    #[test]
    fn a_placed_scan_touches_the_places_of_the_locality_values_its_predicates_select() {
        let tenant = Field {
            id: ColumnId(1),
            name: "tenant".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::Utf8),
        };
        let table = crate::TableBinding::new(
            QualifiedTable {
                database: "xtdb".into(),
                table: TableRef::new("public", "docs"),
            },
            None,
            Default::default(),
        );
        let iids = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32])
            .unwrap()
            .table(&table.name.table);
        let placed = RowIids::new(
            iids.clone(),
            rtdb_storage_encoding::id::PlacementClass::PartitionBy {
                column: "tenant".into(),
            },
        );
        let home = RowIids::new(iids, rtdb_storage_encoding::id::PlacementClass::Home);
        let scan = |predicates: Vec<Expr>| Scan {
            table: table.clone(),
            columns: vec![tenant.clone()],
            valid_time: TemporalFilter::Default,
            system_time: TemporalFilter::Default,
            clamp_valid_time: false,
            access: crate::ScanAccess::default(),
            predicates,
            nullness: Default::default(),
            includes_expired: false,
        };
        let equals = |value: &str| {
            Expr::binary(
                crate::BinaryOp::Eq,
                tenant.expression(),
                Expr::Literal(Value::Utf8(value.into())),
            )
        };
        let place = |value: &str| placed.place(&Value::Utf8(value.into()).entity_id().unwrap());
        let either = Expr::binary(crate::BinaryOp::Or, equals("a"), equals("b"));
        let narrowed = scan(vec![Expr::binary(crate::BinaryOp::And, either.clone(), equals("a"))]);
        assert_eq!(
            TableKeys::for_scan(&narrowed, &[] as &[Value], &placed).places(),
            Some(&BTreeSet::from([place("a")]))
        );
        assert_eq!(
            TableKeys::for_scan(&scan(vec![either]), &[] as &[Value], &placed)
                .places()
                .cloned(),
            Some(BTreeSet::from([place("a"), place("b")]))
        );
        assert_eq!(
            TableKeys::for_scan(&scan(Vec::new()), &[] as &[Value], &placed)
                .places()
                .cloned(),
            None,
            "an unbounded scan touches every place"
        );
        assert_eq!(
            TableKeys::for_scan(&scan(Vec::new()), &[] as &[Value], &home)
                .places()
                .cloned(),
            Some(BTreeSet::from([Place::Home]))
        );
    }

    #[test]
    fn keyword_and_uuid_id_equalities_select_the_one_keyed_iid_their_table_writes() {
        let table = crate::TableBinding::new(
            QualifiedTable {
                database: "xtdb".into(),
                table: TableRef::new("public", "docs"),
            },
            None,
            Default::default(),
        );
        let iids = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32])
            .unwrap()
            .table(&table.name.table);
        let scan = |data_type: ScalarType, value: Expr| {
            let id = Field {
                id: ColumnId(0),
                name: "_id".into(),
                qualifier: None,
                qualified_only: false,
                unnamed: false,
                data_type: LogicalType::Scalar(data_type),
            };
            Scan {
                table: table.clone(),
                columns: vec![id.clone()],
                valid_time: TemporalFilter::Default,
                system_time: TemporalFilter::Default,
                clamp_valid_time: false,
                access: crate::ScanAccess::default(),
                predicates: vec![Expr::binary(crate::BinaryOp::Eq, id.expression(), value)],
                nullness: Default::default(),
                includes_expired: false,
            }
        };
        let solo = iids.of(&EntityId::Keyword(rtdb_storage_encoding::id::Keyword::from_name(
            "solo",
        )));
        let keyword = scan(
            ScalarType::Keyword,
            Expr::Literal(Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name("solo"))),
        );
        let rows = RowIids::new(iids.clone(), Default::default());
        assert_eq!(
            TableKeys::for_scan(&keyword, &[] as &[Value], &rows).into_iids(),
            Some([solo].into())
        );

        // SQL finds a keyword equal to its text, so a text literal must reach the keyword's row.
        let text = scan(ScalarType::Keyword, Expr::Literal(Value::Utf8("solo".into())));
        let found = TableKeys::for_scan(&text, &[] as &[Value], &rows).into_iids().unwrap();
        assert!(found.contains(&solo), "{found:?}");
        let bytes = *b"sixteen byte key";
        let binary = scan(ScalarType::Binary, Expr::Literal(Value::Uuid(bytes)));
        let found = TableKeys::for_scan(&binary, &[] as &[Value], &rows).into_iids().unwrap();
        assert!(found.contains(&iids.of(&EntityId::Binary(bytes.to_vec()))), "{found:?}");
        let number = scan(ScalarType::I64, Expr::Literal(Value::I32(7)));
        assert_eq!(TableKeys::for_scan(&number, &[] as &[Value], &rows).into_iids(), Some([iids.of(&EntityId::Integer(7))].into()));

        let uuid = LogicalType::Scalar(ScalarType::Uuid);
        let typed = Expr::cast_target(
            Expr::Literal(Value::Utf8("00000000-0000-0000-0000-00000000000a".into())),
            crate::CastTarget::fixed(uuid),
        );
        let selected = iids.of(&EntityId::Uuid(10u128.to_be_bytes()));
        assert_eq!(
            TableKeys::for_scan(&scan(ScalarType::Uuid, typed), &[] as &[Value], &rows).into_iids(),
            Some([selected].into())
        );
        assert_ne!(
            selected,
            Iid(10u128.to_be_bytes()),
            "a UUID is hashed like every other ID"
        );
    }

    #[test]
    fn plan_access_iids_match_row_iids() {
        use rtdb_storage_encoding::id::PlacementClass;
        let keys = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap();
        let table = crate::TableBinding::new(
            QualifiedTable {
                database: "xtdb".into(),
                table: TableRef::new("public", "orders"),
            },
            None,
            Default::default(),
        );
        let iids = keys.table(&table.name.table);
        let field = |id: u32, name: &str, scalar: ScalarType| Field {
            id: ColumnId(id),
            name: name.into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(scalar),
        };
        let (id, customer) = (
            field(0, "_id", ScalarType::I64),
            field(1, "customer", ScalarType::Utf8),
        );
        let scan = |predicates: Vec<Expr>| Scan {
            table: table.clone(),
            columns: vec![id.clone(), customer.clone()],
            valid_time: TemporalFilter::Default,
            system_time: TemporalFilter::Default,
            clamp_valid_time: false,
            access: crate::ScanAccess::default(),
            predicates,
            nullness: Default::default(),
            includes_expired: false,
        };
        let equals = |column: &Field, value: Value| {
            Expr::binary(
                crate::BinaryOp::Eq,
                column.expression(),
                Expr::Literal(value),
            )
        };
        let by_id_and_customer = scan(vec![
            equals(&id, Value::I64(7)),
            equals(&customer, Value::Utf8("acme".into())),
        ]);
        let by_id = scan(vec![equals(&id, Value::I64(7))]);

        let home = RowIids::new(iids.clone(), PlacementClass::Home);
        assert_eq!(
            TableKeys::for_scan(&by_id, &[] as &[Value], &home),
            TableKeys::Rows {
                iids: BTreeSet::from([iids.of(&EntityId::Integer(7))]),
                places: BTreeSet::from([Place::Home]),
            }
        );

        let class = PlacementClass::PartitionBy {
            column: "customer".into(),
        };
        let placed = RowIids::new(iids.clone(), class.clone());
        let acme = keys.place_of(&class, &EntityId::String("acme".into()));
        assert_eq!(
            TableKeys::for_scan(&by_id_and_customer, &[] as &[Value], &placed).into_iids(),
            Some([placed.of(&EntityId::Integer(7), Some(&EntityId::String("acme".into()))).unwrap()].into())
        );
        assert_eq!(
            TableKeys::for_scan(&by_id, &[] as &[Value], &placed).into_iids(),
            None,
            "an _id alone does not name a placed row, so the scan reads every iid"
        );
        assert_eq!(
            TableKeys::for_scan(
                &scan(vec![equals(&customer, Value::Utf8("acme".into()))]),
                &[] as &[Value],
                &placed
            )
            .into_iids(),
            None
        );
        let either = Expr::binary(
            crate::BinaryOp::Or,
            equals(&customer, Value::Utf8("acme".into())),
            equals(&customer, Value::Utf8("zeta".into())),
        );
        let zeta = keys.place_of(&class, &EntityId::String("zeta".into()));
        assert_eq!(
            TableKeys::for_scan(
                &scan(vec![equals(&id, Value::I64(7)), either]),
                &[] as &[Value],
                &placed
            )
            .into_iids(),
            Some(
                [
                    iids.at(acme, &EntityId::Integer(7)),
                    iids.at(zeta, &EntityId::Integer(7))
                ]
                .into()
            )
        );

        let by_id_class = PlacementClass::PartitionBy {
            column: "_id".into(),
        };
        let placed_by_id = RowIids::new(iids.clone(), by_id_class.clone());
        let seven = EntityId::Integer(7);
        assert_eq!(
            TableKeys::for_scan(&by_id, &[] as &[Value], &placed_by_id).into_iids(),
            Some([iids.at(keys.place_of(&by_id_class, &seven), &seven)].into())
        );
    }

    #[test]
    fn an_oversized_id_locality_product_preserves_the_locality_places() {
        let id = Field {
            id: ColumnId(0),
            name: "_id".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let tenant = Field {
            id: ColumnId(1),
            name: "tenant".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::Utf8),
        };
        let table = crate::TableBinding::new(
            QualifiedTable {
                database: "xtdb".into(),
                table: TableRef::new("public", "docs"),
            },
            None,
            Default::default(),
        );
        let keys = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap();
        let rows = RowIids::new(
            keys.table(&table.name.table),
            rtdb_storage_encoding::id::PlacementClass::PartitionBy {
                column: "tenant".into(),
            },
        );
        let ids = Expr::call(
            crate::ScalarId::IdEqAny,
            vec![
                id.expression(),
                Expr::Parameter {
                    index: 0,
                    data_type: LogicalType::list(id.data_type.clone()),
                },
            ],
        ).unwrap();
        let localities = Expr::binary(
            crate::BinaryOp::Or,
            Expr::binary(
                crate::BinaryOp::Eq,
                tenant.expression(),
                Expr::Literal(Value::Utf8("north".into())),
            ),
            Expr::binary(
                crate::BinaryOp::Eq,
                tenant.expression(),
                Expr::Literal(Value::Utf8("south".into())),
            ),
        );
        let scan = Scan {
            table,
            columns: vec![id, tenant],
            valid_time: TemporalFilter::Default,
            system_time: TemporalFilter::Default,
            clamp_valid_time: false,
            access: crate::ScanAccess::default(),
            predicates: vec![ids, localities],
            nullness: Default::default(),
            includes_expired: false,
        };
        let places = BTreeSet::from([
            rows.place(&EntityId::String("north".into())),
            rows.place(&EntityId::String("south".into())),
        ]);
        let ids = Value::list((0..=crate::access_step::SELECTION_LIMIT as i64 / 2).map(Value::I64).collect());
        assert_eq!(
            TableKeys::for_scan(&scan, &[ids][..], &rows),
            TableKeys::Places(places)
        );
    }

    #[test]
    fn small_closed_integer_id_ranges_expand_to_point_keys_only_for_strictly_integer_columns() {
        use crate::BinaryOp::{And, Gt, GtEq, Lt, LtEq};

        let table_ref = TableRef::new("public", "accounts");
        let keys = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap();
        let rows = RowIids::new(
            keys.table(&table_ref),
            rtdb_storage_encoding::id::PlacementClass::Home,
        );
        let table = crate::TableBinding::new(
            QualifiedTable { database: "db".into(), table: table_ref },
            None,
            Default::default(),
        );
        let mk_field = |data_type: LogicalType| Field {
            id: ColumnId(0),
            name: "_id".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type,
        };
        let mk_scan = |data_type: LogicalType, predicates: Vec<Expr>| Scan {
            table: table.clone(),
            columns: vec![mk_field(data_type)],
            valid_time: TemporalFilter::Default,
            system_time: TemporalFilter::Default,
            clamp_valid_time: false,
            access: crate::ScanAccess::default(),
            predicates,
            nullness: Default::default(),
            includes_expired: false,
        };
        let i64_ty = LogicalType::Scalar(ScalarType::I64);
        let col = mk_field(i64_ty.clone()).expression();
        let expected_100: BTreeSet<Iid> = (4567..4667).map(|v| rows.iid(&EntityId::Integer(v))).collect();

        // Single AND conjunction: _id >= 4567 AND _id < 4667
        let single_and = Expr::binary(
            And,
            Expr::binary(GtEq, col.clone(), Expr::Literal(Value::I64(4567))),
            Expr::binary(Lt, col.clone(), Expr::Literal(Value::I64(4667))),
        );
        assert_eq!(
            TableKeys::for_scan(&mk_scan(i64_ty.clone(), vec![single_and]), &[] as &[Value], &rows).into_iids(),
            Some(expected_100.clone()),
        );

        // Split across multiple scan predicates with flipped operands: 4567 <= _id, 4667 > _id
        let split_flipped = vec![
            Expr::binary(LtEq, Expr::Literal(Value::I64(4567)), col.clone()),
            Expr::binary(Gt, Expr::Literal(Value::I64(4667)), col.clone()),
        ];
        assert_eq!(
            TableKeys::for_scan(&mk_scan(i64_ty.clone().maybe(), split_flipped), &[] as &[Value], &rows).into_iids(),
            Some(expected_100),
        );

        // BETWEEN and BETWEEN SYMMETRIC
        let between = Expr::Between {
            operand: Box::new(col.clone()),
            low: Box::new(Expr::Literal(Value::I64(10))),
            high: Box::new(Expr::Literal(Value::I64(12))),
            symmetric: false,
            order: rtdb_storage_encoding::order::PredicateOrder::Shared,
        };
        let expected_3: BTreeSet<Iid> = (10..=12).map(|v| rows.iid(&EntityId::Integer(v))).collect();
        assert_eq!(
            TableKeys::for_scan(&mk_scan(i64_ty.clone(), vec![between]), &[] as &[Value], &rows).into_iids(),
            Some(expected_3.clone()),
        );
        let between_sym = Expr::Between {
            operand: Box::new(col.clone()),
            low: Box::new(Expr::Literal(Value::I64(12))),
            high: Box::new(Expr::Literal(Value::I64(10))),
            symmetric: true,
            order: rtdb_storage_encoding::order::PredicateOrder::Shared,
        };
        assert_eq!(
            TableKeys::for_scan(&mk_scan(i64_ty.clone(), vec![between_sym]), &[] as &[Value], &rows).into_iids(),
            Some(expected_3),
        );

        // Empty range (_id >= 500 AND _id < 500) -> empty IID set
        let empty = vec![
            Expr::binary(GtEq, col.clone(), Expr::Literal(Value::I64(500))),
            Expr::binary(Lt, col.clone(), Expr::Literal(Value::I64(500))),
        ];
        assert_eq!(
            TableKeys::for_scan(&mk_scan(i64_ty.clone(), empty), &[] as &[Value], &rows).into_iids(),
            Some(BTreeSet::new()),
        );

        // Range wider than MAX_EXPANDED_INTEGER_RANGE (129 values) stays unbounded
        let wide = vec![
            Expr::binary(GtEq, col.clone(), Expr::Literal(Value::I64(0))),
            Expr::binary(LtEq, col.clone(), Expr::Literal(Value::I64(128))),
        ];
        assert_eq!(
            TableKeys::for_scan(&mk_scan(i64_ty.clone(), wide), &[] as &[Value], &rows).into_iids(),
            None,
        );

        // Mixed-type Union(I64, F64) must NOT expand (would drop fractional keys)
        let mixed = LogicalType::from_legs([LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::F64)]);
        let small = vec![
            Expr::binary(GtEq, col.clone(), Expr::Literal(Value::I64(1))),
            Expr::binary(LtEq, col, Expr::Literal(Value::I64(3))),
        ];
        assert_eq!(
            TableKeys::for_scan(&mk_scan(mixed, small), &[] as &[Value], &rows).into_iids(),
            None,
        );
    }
}

fn array_clause(clause: &Expr) -> Option<PointClause<'_, Expr>> {
    let Expr::Call { dispatch, args, .. } = clause else { return None };
    if dispatch.scalar_id() != crate::ScalarId::IdEqAny { return None; }
    let [Expr::Column { id, .. }, Expr::Parameter { index, .. }] = args.as_slice() else { return None };
    Some(PointClause::Array { column: id.0, parameter: *index })
}

fn append_cells(ids: &mut Vec<EntityId>, mut cells: impl Iterator<Item = Option<Option<EntityId>>>) -> Option<()> {
    cells.all(|cell| access_step::append_array_key(ids, cell)).then_some(())
}

fn identity_operand(value: &Value, cast: bool) -> access_step::CastIdentity<[u8; 16], &str> {
    let (bytes, text) = match value {
        Value::Uuid(bytes) => (Some(*bytes), None),
        Value::Utf8(text) => (None, Some(text.as_str())),
        _ => (None, None),
    };
    access_step::cast_identity(cast, bytes, text)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_unreadable_array_cell_stops_before_later_keys() {
    let mut ids = Vec::new();
    let cells = [Some(None), Some(Some(EntityId::Integer(1))), None, Some(Some(EntityId::Integer(2)))];
    assert_eq!(append_cells(&mut ids, cells.into_iter()), None);
    assert_eq!(ids, [EntityId::Integer(1)]);
}

fn point_operand(expr: &Expr) -> (&Expr, bool) {
    let uuid = rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Uuid);
    match expr {
        Expr::Cast { expr, plan } if *plan.result_type() == uuid => (expr.as_ref(), true),
        _ => (expr, false),
    }
}

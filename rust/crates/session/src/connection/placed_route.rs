//! Where a session write on a database of several shards is anchored (SHARD-v1 §3, §4, §6, V3).
//!
//! A write resolves against every shard's part of its read at one version, each part serving the rows its shard owns,
//! never against a giver's stale copy of a place it gave away ([`super::placed_write`]). Its request is anchored by the
//! places its operations name, read from its statements against home's part of the write's read:
//!
//! - a scan of a placed table touches the places its `PLACE BY` predicates select (`scan_places`), and every place
//!   where none does;
//! - an insert, or a patch by records, writes the places of its rows' locality values, where they are constants or
//!   parameters; a document write the places of its documents';
//! - an update reads the places its scan selects and, where it assigns the locality column, writes the place of the
//!   value it assigns;
//! - a delete or an erase of documents by `_id` alone, of a table placed by a column other than `_id`, names no place:
//!   resolution keys a row only by its locality value, so it is refused wherever it runs, as at N = 1;
//! - a definition, and every other operation only home runs, is home's.
//!
//! A write naming the places of one shard is anchored at one of them, so that shard's writer decides it alone. A write
//! naming the places of several shards, or places it cannot bound while another shard owns some, is anchored at the
//! shard that coordinates it as one cross-shard transaction (§6.1): its first place's, or home where it names none it
//! can bound. The shard writer takes its participants from the rows the resolved write names.
//!
//! An update moving a row to a place on another shard than the one it reads the row on is refused [`SHARD_CROSS_SHARD`]
//! (`cross_move`). A row of a table placed by a column is keyed by its locality value and `_id` together (SHARD-v1 §7,
//! `place(4) ‖ HMAC(id)`), so the move is a different row: it needs the old row deleted at its old place and the new
//! one put at its new place, in one transaction. A transaction writes one `_id` of a placed table at one locality value
//! (`rtdb.place/locality`, `rtdb_tx` `Reads::note_placed`), and its vocabulary names no delete of a row of a table placed
//! by a column (`Op::Delete` keys by `_id` alone), so the writer cannot express it; resolution today writes only the
//! put, which across shards would leave the old row live on its old shard.
//!
//! At N = 1 nothing here runs: a read of one shard has no parts.

use std::collections::BTreeSet;
use std::sync::Arc;

use rtdb_cell::database_handle::read_capture::{CapturedHead, DatabaseRead};
use rtdb_cell::database_handle::sharded_read::SHARD_CROSS_SHARD;
use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::meta::ShardPlacement;
use rtdb_keys::lineage::RowIids;
use rtdb_plan::{Dml, Expr, Relation, RelationNode, Statement};
use rtdb_query_scan::{IdentityParameters, scan_places};
use rtdb_tx::values::TxOp;
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, Place, TableRef}, value::Value};

use crate::cut::{NoParameters, bound_statements};

/// The shard whose writer admits a write, and the place its request is anchored at, which that shard owns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WriteRoute {
    pub shard: ShardId,
    pub anchor: Place,
}

impl WriteRoute {
    /// A write of home's places, or of none.
    pub const HOME: Self = Self { shard: ShardId::HOME, anchor: Place::Home };

    /// A write anchored at `place`, on the shard owning it by `placement`.
    fn at(place: Place, placement: &ShardPlacement) -> Self {
        let shard = placement.owner(place).shard;
        Self { shard, anchor: if shard == ShardId::HOME { Place::Home } else { place } }
    }
}

/// The places `operation` names in a write whose read is `view`, read against home's part: none at one shard, and
/// `None` where it names places it cannot bound. Refuses [`SHARD_CROSS_SHARD`] an update moving a row across shards.
pub(crate) fn operation_places_in(database: &str, view: &DatabaseRead, operation: &TxOp) -> Result<Option<BTreeSet<Place>>> {
    let Some(parts) = view.shard_parts() else { return Ok(Some(BTreeSet::new())) };
    let home = view.shard_part(ShardId::HOME).ok_or_else(|| Anomaly::fault("rtdb.shard/no-part",
        "A write's read across shards holds no part of home's, whose catalog binds its statements"))?;
    let head = CapturedHead::from(home.engine_read().head().clone());
    operation_places(&head, database, operation, &parts.placement)
}

/// Where a write naming `places` by `placement` is anchored: `None` for no place; at one of them where one shard owns
/// them all (home's anchor is `Home`); and where they span shards, or are unbounded (`None`) while a shard other than
/// home owns a range, at the shard coordinating it as a cross-shard transaction (§6.1): its first place's, or home's.
pub(crate) fn route(places: Option<&BTreeSet<Place>>, placement: &ShardPlacement) -> Option<WriteRoute> {
    match one_shard(places, placement) {
        Ok(route) => route,
        Err(Spanning) => Some(places.and_then(|places| places.first()).map_or(WriteRoute::HOME, |place| WriteRoute::at(*place, placement))),
    }
}

/// Places spanning several shards.
struct Spanning;

/// The one shard owning every one of `places` by `placement`, anchored at a place of it: `None` for no place, and
/// [`Spanning`] for a set spanning several shards, or an unbounded one (`None`) while a shard other than home owns a
/// range.
fn one_shard(places: Option<&BTreeSet<Place>>, placement: &ShardPlacement) -> std::result::Result<Option<WriteRoute>, Spanning> {
    let Some(places) = places else {
        let only_home = placement.shards().all(|shard| shard == ShardId::HOME || placement.ranges_of(shard).is_empty());
        return if only_home { Ok(Some(WriteRoute::HOME)) } else { Err(Spanning) };
    };
    let mut route: Option<WriteRoute> = None;
    for place in places {
        let at = WriteRoute::at(*place, placement);
        match route {
            None => route = Some(at),
            Some(chosen) if chosen.shard == at.shard => {}
            Some(_) => return Err(Spanning),
        }
    }
    Ok(route)
}

/// The refusal of an update moving a row to a place on another shard (SHARD-v1 §6, §7): see the module comment.
pub(crate) fn cross_move() -> Anomaly {
    Anomaly::unsupported(SHARD_CROSS_SHARD,
        "The update moves a row of a placed table to a place another shard owns: one transaction writes one _id at one locality value, so the move's delete at its old place cannot be written")
}

/// The places `operation`'s resolution reads or writes, with `head` (home's part) keying each table's rows: `None`
/// where it reads every place of a placed table, or writes rows whose places it cannot name before resolving. Refuses
/// [`cross_move`] an update of a statement moving a row across shards by `placement`.
pub(crate) fn operation_places(
    head: &CapturedHead, database: &str, operation: &TxOp, placement: &ShardPlacement,
) -> Result<Option<BTreeSet<Place>>> {
    let rows = |table: &TableRef| head.row_iids(table);
    match operation {
        TxOp::Sql { sql, args } => {
            let statements = bound_statements(head, database, sql)?;
            let mut places = Some(BTreeSet::new());
            match args {
                None => for statement in &statements {
                    name_statement(&mut places, statement, &NoParameters, &rows, placement)?;
                },
                // Each argument row executes every statement once.
                Some(args) => for row in args.rows() {
                    let row = row?;
                    let parameters = Arguments(&row);
                    for statement in &statements {
                        name_statement(&mut places, statement, &parameters, &rows, placement)?;
                    }
                },
            }
            Ok(places)
        }
        TxOp::SqlBytes { sql, .. } => {
            let mut places = Some(BTreeSet::new());
            for statement in &bound_statements(head, database, sql)? {
                name_statement(&mut places, statement, &NoParameters, &rows, placement)?;
            }
            Ok(places)
        }
        TxOp::InsertDocs { table, documents, .. } | TxOp::PutDocs { table, documents, .. }
        | TxOp::PatchDocs { table, documents, .. } => {
            let rows = rows(table);
            let Some(column) = rows.class().column() else { return Ok(Some(BTreeSet::from([Place::Home]))) };
            Ok(documents.rows().iter()
                .map(|document| document.get(column).and_then(|value| value.entity_id().ok()).map(|locality| rows.place(&locality)))
                .collect())
        }
        TxOp::DeleteDocs { table, ids, .. } | TxOp::EraseDocs { table, ids } => Ok(Some(deleted_places(&rows(table), ids.ids()))),
        TxOp::PutArrowDocs { table, .. } | TxOp::WriteArrowDocs { table, .. } =>
            Ok(rows(table).class().column().is_none().then(|| BTreeSet::from([Place::Home]))),
        // Operations a session write does not resolve name no place; resolution refuses them.
        TxOp::FundedControl(_) | TxOp::FundedDeadline { .. } | TxOp::FundedClockSlot { .. } | TxOp::FootprintGrant(_)
        | TxOp::CheckDurableRange { .. } => Ok(Some(BTreeSet::new())),
    }
}

/// Adds the places `statement` names to `places`, `None` once some statement's cannot be bounded, after refusing a
/// move across shards: every statement is checked, an unbounded one before it or not.
fn name_statement(
    places: &mut Option<BTreeSet<Place>>, statement: &Statement, parameters: &dyn IdentityParameters,
    rows: &dyn Fn(&TableRef) -> RowIids, placement: &ShardPlacement,
) -> Result<()> {
    refuse_cross_move(statement, parameters, rows, placement)?;
    *places = match (places.take(), statement_places(statement, parameters, rows)) {
        (Some(mut named), Some(found)) => {
            named.extend(found);
            Some(named)
        }
        _ => None,
    };
    Ok(())
}

/// Refuses [`cross_move`] an update that assigns its table's locality column where the places it reads and the places
/// of the values it assigns span shards, or cannot be bounded while a shard other than home owns a range: a row it
/// reads may move to another shard. A move within one shard's places is left to resolution, as at N = 1.
fn refuse_cross_move(
    statement: &Statement, parameters: &dyn IdentityParameters, rows: &dyn Fn(&TableRef) -> RowIids, placement: &ShardPlacement,
) -> Result<()> {
    let Statement::Dml(Dml::Update { table, input, assignments, .. }) = statement else { return Ok(()) };
    let keyed = rows(&table.table);
    let Some(column) = keyed.class().column() else { return Ok(()) };
    if !assignments.iter().any(|(assigned, _)| assigned == column) {
        return Ok(());
    }
    let places = relation_places(input, parameters, rows).and_then(|mut places| {
        places.extend(assigned_places(&keyed, assignments, parameters)?);
        Some(places)
    });
    match one_shard(places.as_ref(), placement) {
        Ok(_) => Ok(()),
        Err(Spanning) => Err(cross_move()),
    }
}

/// The places a delete or an erase of the documents `ids` of a table keyed as `rows` keys it names: `Home` for a home
/// table, and each id's place for a table placed by `_id`. A row placed by another column is keyed by its locality
/// value, which a document named by `_id` alone does not give: resolution refuses it `rtdb.place/locality` wherever it
/// runs, as at N = 1, so it names no place.
fn deleted_places(rows: &RowIids, ids: &[EntityId]) -> BTreeSet<Place> {
    match rows.class().column() {
        None => BTreeSet::from([Place::Home]),
        Some("_id") => ids.iter().map(|id| rows.place(id)).collect(),
        Some(_) => BTreeSet::new(),
    }
}

/// One argument row as the parameters a statement's route reads.
struct Arguments<'a>(&'a [Value]);

impl IdentityParameters for Arguments<'_> {
    fn known(&self, index: usize) -> Option<&Value> { self.0.get(index) }
    fn arrow_cell(&self, _index: usize) -> Option<rtdb_columnar::ArrowCell<'_>> { None }
}

/// The places one bound statement reads or writes; `None` where it cannot be bounded.
fn statement_places(
    statement: &Statement, parameters: &dyn IdentityParameters, rows: &dyn Fn(&TableRef) -> RowIids,
) -> Option<BTreeSet<Place>> {
    match statement {
        Statement::Query(relation) | Statement::Explain { relation, .. } => relation_places(relation, parameters, rows),
        Statement::Dml(dml) => match dml {
            Dml::Insert { table, input } | Dml::Patch { table, input, .. } => {
                let mut places = relation_places(input, parameters, rows)?;
                places.extend(written_places(&rows(&table.table), input, parameters)?);
                Some(places)
            }
            Dml::Update { table, input, assignments, .. } => {
                let mut places = relation_places(input, parameters, rows)?;
                places.extend(assigned_places(&rows(&table.table), assignments, parameters)?);
                Some(places)
            }
            Dml::Delete { input, .. } | Dml::Erase { input, .. } | Dml::Assert { input, .. } =>
                relation_places(input, parameters, rows),
            // Definitions, grants and indexes are global records of home's (V6).
            Dml::CreateTable { .. } | Dml::GrantRole { .. } | Dml::CreateSearchIndex { .. } | Dml::DropSearchIndex { .. }
            | Dml::CreateOrderedIndex { .. } | Dml::DropOrderedIndex { .. } | Dml::CreateVectorIndex { .. }
            | Dml::DropVectorIndex { .. } => Some(BTreeSet::from([Place::Home])),
        },
        Statement::Control(_) => Some(BTreeSet::from([Place::Home])),
        Statement::Begin { .. } | Statement::Commit | Statement::Rollback | Statement::Set { .. } | Statement::Show { .. } =>
            Some(BTreeSet::new()),
    }
}

/// The places every scan of `relation` reads, once planning pushed its predicates into its scans; `None` where a scan
/// of a placed table is not bounded, or the relation does not plan here.
fn relation_places(
    relation: &Arc<Relation>, parameters: &dyn IdentityParameters, rows: &dyn Fn(&TableRef) -> RowIids,
) -> Option<BTreeSet<Place>> {
    let planned = rtdb_plan::prepare(Arc::clone(relation), false).ok()?;
    let mut places = BTreeSet::new();
    let mut pending = vec![planned.as_ref()];
    while let Some(relation) = pending.pop() {
        if let RelationNode::Scan(scan) = relation.node() {
            places.extend(scan_places(scan, parameters, &rows(&scan.table.name.table))?);
        }
        pending.extend(relation.children().into_iter().map(|child| child.as_ref()));
    }
    Some(places)
}

/// The places of the rows `input` writes into a table keyed as `rows` keys it: `Home` for a home table, and for a
/// placed table the place of each row's locality value, where `input` gives it as a constant or a parameter.
fn written_places(rows: &RowIids, input: &Relation, parameters: &dyn IdentityParameters) -> Option<BTreeSet<Place>> {
    let Some(column) = rows.class().column() else { return Some(BTreeSet::from([Place::Home])) };
    let index = input.schema().fields().iter().position(|field| field.name == column)?;
    Some(column_values(input, index, parameters)?.iter().map(|locality| rows.place(locality)).collect())
}

/// The places an update's `assignments` move its rows to in a table keyed as `rows` keys it: none where it assigns no
/// locality column, the place of the value it assigns where that is a constant or a parameter, and `None` where it
/// assigns one it cannot name before resolving. A row whose new place lies on another shard than its old one is a
/// cross-shard move, refused [`cross_move`].
fn assigned_places(rows: &RowIids, assignments: &[(String, Expr)], parameters: &dyn IdentityParameters) -> Option<BTreeSet<Place>> {
    let Some(column) = rows.class().column() else { return Some(BTreeSet::new()) };
    let mut places = BTreeSet::new();
    for (_, expr) in assignments.iter().filter(|(assigned, _)| assigned == column) {
        places.insert(rows.place(&constant(expr, parameters)?));
    }
    Some(places)
}

/// The values of `relation`'s column at `index`, row by row, where each is a constant or a parameter: through a
/// projection of a column, down to the rows of a `VALUES`.
fn column_values(relation: &Relation, index: usize, parameters: &dyn IdentityParameters) -> Option<Vec<EntityId>> {
    match relation.node() {
        RelationNode::Values { rows } => rows.iter().map(|row| constant(row.get(index)?, parameters)).collect(),
        RelationNode::Project { input, expressions } => {
            let Expr::Column { id, .. } = &expressions.get(index)?.expr else { return None };
            let inner = input.schema().fields().iter().position(|field| field.id == *id)?;
            column_values(input, inner, parameters)
        }
        _ => None,
    }
}

/// The entity id a literal or a bound parameter names.
fn constant(expr: &Expr, parameters: &dyn IdentityParameters) -> Option<EntityId> {
    match expr {
        Expr::Literal(value) => value.entity_id().ok(),
        Expr::Parameter { index, .. } => parameters.known(*index)?.entity_id().ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_fold_persisted::meta::{FoldMeta, place_effect};

    use super::*;

    /// Shard 1 owns prefixes `[0x40, 0x80)`, home the rest.
    fn placement() -> ShardPlacement {
        let meta = FoldMeta::new([1; 16]);
        let meta = meta.apply(place_effect(&[PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1, 1)).unwrap();
        meta.shard_placement().clone()
    }

    const ONE: Place = Place::At([0x50, 0, 0, 0]);
    const ALSO_ONE: Place = Place::At([0x60, 0, 0, 0]);
    const HOMED: Place = Place::At([0x10, 0, 0, 0]);

    #[test]
    fn a_write_of_one_shard_s_places_is_anchored_at_one_of_them() {
        let placement = placement();
        assert_eq!(route(Some(&BTreeSet::from([ONE, ALSO_ONE])), &placement), Some(WriteRoute { shard: ShardId(1), anchor: ONE }));
        assert_eq!(route(Some(&BTreeSet::from([HOMED, Place::Home])), &placement), Some(WriteRoute::HOME),
            "a prefix no range covers is home's, and home's anchor is Home");
        assert_eq!(route(Some(&BTreeSet::new()), &placement), None, "a write naming no place takes no route");
    }

    #[test]
    fn a_write_spanning_shards_is_anchored_at_its_coordinator_and_an_unbounded_one_at_home() {
        let placement = placement();
        assert_eq!(route(Some(&BTreeSet::from([ONE, HOMED])), &placement), Some(WriteRoute::HOME),
            "its first place, home's, coordinates it");
        assert_eq!(route(Some(&BTreeSet::from([ONE, Place::At([0x90, 0, 0, 0])])), &placement), Some(WriteRoute { shard: ShardId(1), anchor: ONE }),
            "its first place, shard 1's, coordinates it");
        assert!(one_shard(Some(&BTreeSet::from([ONE, HOMED])), &placement).is_err(), "it spans shards");
        assert_eq!(route(None, &placement), Some(WriteRoute::HOME), "an unbounded write is coordinated by home");
        assert!(one_shard(None, &placement).is_err(), "an unbounded scan of a placed table reads every shard");
        assert_eq!(route(None, &ShardPlacement::default()), Some(WriteRoute::HOME),
            "while only home owns places, an unbounded write is home's alone");
        assert!(one_shard(None, &ShardPlacement::default()).is_ok());
    }

    fn orders(class: rtdb_value::id::PlacementClass) -> RowIids {
        RowIids::new(rtdb_testkit::keys::lineage_keys().table(&TableRef::new("public", "orders")), class)
    }

    fn by_customer() -> RowIids { orders(rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() }) }

    fn customer(name: &str) -> EntityId { Value::Utf8(name.into()).entity_id().unwrap() }

    fn assign(column: &str, value: &str) -> Vec<(String, Expr)> { vec![(column.to_owned(), Expr::Literal(Value::Utf8(value.into())))] }

    #[test]
    fn an_update_that_assigns_the_locality_column_writes_the_new_value_s_place() {
        let rows = by_customer();
        assert_eq!(assigned_places(&rows, &assign("note", "x"), &NoParameters), Some(BTreeSet::new()),
            "an update leaving the locality column alone moves no row");
        assert_eq!(assigned_places(&rows, &assign("customer", "acme"), &NoParameters),
            Some(BTreeSet::from([rows.place(&customer("acme"))])));
        assert_eq!(assigned_places(&orders(Default::default()), &assign("customer", "acme"), &NoParameters), Some(BTreeSet::new()),
            "a home table's rows stay at Home whatever they are assigned");
    }

    #[test]
    fn an_update_moving_a_row_to_another_shard_s_place_spans_shards_and_within_one_shard_does_not() {
        let (rows, placement) = (by_customer(), placement());
        let owner = |name: &str| placement.owner(rows.place(&customer(name))).shard;
        let names: Vec<String> = (0..).map(|index| format!("customer-{index}")).take(4096).collect();
        let on_one: Vec<&String> = names.iter().filter(|name| owner(name) == ShardId(1)).take(2).collect();
        let at_home = names.iter().find(|name| owner(name) == ShardId::HOME).unwrap();
        let from = rows.place(&customer(on_one[0]));

        let moved: BTreeSet<Place> = assigned_places(&rows, &assign("customer", at_home), &NoParameters).unwrap().into_iter().chain([from]).collect();
        assert!(one_shard(Some(&moved), &placement).is_err(), "a row of shard 1 assigned a place of home's moves across shards");
        let kept: BTreeSet<Place> = assigned_places(&rows, &assign("customer", on_one[1]), &NoParameters).unwrap().into_iter().chain([from]).collect();
        assert_eq!(one_shard(Some(&kept), &placement).ok().flatten().map(|route| route.shard), Some(ShardId(1)),
            "a move within shard 1 stays there");
        assert_eq!(cross_move().code, SHARD_CROSS_SHARD);
    }

    #[test]
    fn a_delete_by_id_alone_of_a_table_placed_by_another_column_names_no_place() {
        let ids = [EntityId::Integer(1), EntityId::Integer(2)];
        assert_eq!(deleted_places(&by_customer(), &ids), BTreeSet::new(),
            "its resolution refuses it as at N = 1");
        let by_id = orders(rtdb_value::id::PlacementClass::PlaceBy { column: "_id".into() });
        assert_eq!(deleted_places(&by_id, &ids), ids.iter().map(|id| by_id.place(id)).collect());
        assert_eq!(deleted_places(&orders(Default::default()), &ids), BTreeSet::from([Place::Home]));
    }
}

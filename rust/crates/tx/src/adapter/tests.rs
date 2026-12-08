use rtdb_budget::kernel::{Cut, DatabaseId};

use crate::adapter_request::{Alternative, AssertionGroup, BoundedAddGroup, EraseUnits, Hold, TableChanges, UnitVersion, VersionAt};
use crate::typed::{filter::{Column, Compare, Filter, Predicate, ValidSelect}, model::{ColumnDef, Defined}};

use super::*;

const DATABASE_ID: DatabaseId = DatabaseId([3; 32]);
const PRINCIPAL: Digest = [8; 32];

#[derive(Default)]
struct View {
    definitions: BTreeMap<TableName, Defined>,
    rows: BTreeMap<(TableName, Vec<u8>), Vec<Row>>,
    changes: BTreeMap<TableName, TableChanges>,
    unit_versions: Vec<UnitVersion>,
    forked: bool,
}

fn head() -> Head {
    Head { cut: Cut { database_id: DATABASE_ID, through: Version(5) }, time: Some(Timestamp(100)) }
}

impl Predecessor for View {
    fn head(&self) -> Head { head() }

    fn receipt(&self, _: &Digest, _: &[u8]) -> Result<Option<RetainedReceipt>, Refusal> { Ok(None) }

    fn definition(&self, table: &TableName) -> Result<Option<&Defined>, Refusal> { Ok(self.definitions.get(table)) }

    fn row(&self, table: &TableName, id: &[u8]) -> Result<Option<&Row>, Refusal> { Ok(self.versions(table, id)?.first()) }

    fn versions(&self, table: &TableName, id: &[u8]) -> Result<&[Row], Refusal> {
        Ok(self.rows.get(&(table.clone(), id.to_vec())).map_or(&[], Vec::as_slice))
    }

    fn visible(&self, table: &TableName, _: &crate::typed::filter::Predicate) -> Result<Vec<&Row>, Refusal> {
        Ok(self.rows.iter().filter(|((name, _), _)| name == table).flat_map(|(_, rows)| rows).collect())
    }

    fn changes(&self, predicate: &Predicate, _: Version) -> Result<&TableChanges, ChangeError> {
        self.changes.get(&predicate.table).ok_or(ChangeError::Unavailable)
    }

    fn unit_versions(&self) -> Result<&[UnitVersion], Refusal> { Ok(&self.unit_versions) }

    fn family_root(&self) -> bool { !self.forked }
}

fn table() -> TableName { TableName::new("app", "accounts").unwrap() }

fn def() -> TableDef {
    TableDef {
        table: table(),
        columns: vec![
            ColumnDef { name: "owner".to_owned(), ty: ColumnType::Utf8, nullable: true, backfill: None },
            ColumnDef { name: "balance".to_owned(), ty: ColumnType::Int64, nullable: true, backfill: None },
        ],
        indexes: Vec::new(),
        valid_time: false,
        expires: false,
    }
}

fn row(id: &[u8], owner: &str, units: &[&[u8]]) -> Row {
    Row {
        id: id.to_vec(),
        place: b"home".to_vec(),
        units: units.iter().map(|unit| unit.to_vec()).collect(),
        valid: ValidTime::ALWAYS,
        expires: None,
        columns: [("owner".to_owned(), Value::Utf8(owner.to_owned()))].into(),
    }
}

fn defined() -> View {
    View { definitions: [(table(), Defined::fresh(def()))].into(), ..View::default() }
}

fn submit(ops: Vec<Mutation>) -> Submit {
    Submit { database_id: DATABASE_ID.0, retry_key: vec![9; 16], guards: Vec::new(), ops, alternative: None, within: None }
}

fn put(id: &[u8], owner: &str) -> Mutation {
    Mutation::Put {
        table: table(),
        row: PutRow {
            id: id.to_vec(),
            place: b"home".to_vec(),
            units: Default::default(),
            valid_from: None,
            valid_to: None,
            expires: None,
            columns: [("owner".to_owned(), Term::Value(Value::Utf8(owner.to_owned())))].into(),
        },
    }
}

fn owner_is(owner: &str) -> Predicate {
    Predicate {
        table: table(),
        places: [b"home".to_vec()].into(),
        families: Default::default(),
        valid: ValidSelect::All,
        filter: Some(Filter::Compare { column: Column::Field("owner".to_owned()), op: Compare::Eq, value: Value::Utf8(owner.to_owned()) }),
    }
}

fn decide(view: &View, submit: &Submit) -> Result<Resolution, Refusal> {
    SubmitJudge::judge_at(view, PRINCIPAL, submit, Timestamp(120), |_| Ok(Timestamp(120)))
}

fn outcome(view: &View, submit: &Submit) -> BatchOutcome {
    match decide(view, submit) {
        Ok(Resolution::Append(batch)) => batch.into_outcome(),
        other => panic!("an appended batch: {other:?}"),
    }
}

#[test]
fn a_put_into_an_undefined_table_refuses_and_a_defined_one_writes_the_row() {
    assert_eq!(decide(&View::default(), &submit(vec![put(b"a", "ada")])).unwrap_err(), Refusal::UnknownTable);
    let BatchOutcome::Writes { writes, .. } = outcome(&defined(), &submit(vec![put(b"a", "ada")])) else { panic!("writes") };
    assert_eq!(writes, vec![Write::Put { table: table(), row: row(b"a", "ada", &[]) }]);
}

#[test]
fn a_definition_in_the_batch_admits_puts_after_it() {
    let ops = vec![Mutation::Define(def()), put(b"a", "ada")];
    let BatchOutcome::Writes { writes, .. } = outcome(&View::default(), &submit(ops)) else { panic!("writes") };
    assert!(matches!(&writes[0], Write::Define { lineage: Lineage::Fresh, .. }));
    assert!(matches!(&writes[1], Write::Put { .. }));
}

#[test]
fn an_absent_guard_refuses_once_a_visible_row_satisfies_its_predicate() {
    let mut view = defined();
    view.rows.insert((table(), b"a".to_vec()), vec![row(b"a", "ada", &[])]);
    let mut batch = submit(vec![put(b"b", "bob")]);
    batch.guards = vec![Guard::Absent { predicate: owner_is("ada") }];
    assert_eq!(decide(&view, &batch).unwrap_err(), Refusal::AssertFailed { guard: 0 });
    batch.guards = vec![Guard::Absent { predicate: owner_is("bob") }];
    assert!(matches!(decide(&view, &batch), Ok(Resolution::Append(_))));
}

#[test]
fn an_unchanged_guard_conflicts_with_a_later_image_its_predicate_matches() {
    let mut view = defined();
    view.changes.insert(table(), TableChanges { images: vec![(Version(4), row(b"a", "ada", &[]))], wholesale: None });
    let mut batch = submit(vec![put(b"b", "bob")]);
    batch.guards = vec![Guard::Unchanged { predicate: owner_is("ada"), since: 3 }];
    assert_eq!(decide(&view, &batch).unwrap_err(), Refusal::AssertFailed { guard: 0 });
    batch.guards = vec![Guard::Unchanged { predicate: owner_is("bob"), since: 3 }];
    assert!(matches!(decide(&view, &batch), Ok(Resolution::Append(_))));
    view.changes.insert(table(), TableChanges { images: Vec::new(), wholesale: Some(Version(5)) });
    assert_eq!(decide(&view, &batch).unwrap_err(), Refusal::AssertFailed { guard: 0 }, "an erase changes the table whole");
}

#[test]
fn a_clamped_add_applies_what_fits_and_a_refusing_add_refuses_past_its_bound() {
    let add = |overflow| Mutation::Add(BoundedAdd {
        table: table(), place: b"home".to_vec(), id: b"a".to_vec(), column: "balance".to_owned(), delta: 7, min: 0, max: 5, overflow,
    });
    let BatchOutcome::Writes { adds, writes, .. } = outcome(&defined(), &submit(vec![add(Overflow::Clamp)])) else { panic!("writes") };
    assert_eq!(adds, vec![AddResult { mutation_ordinal: 0, effective_delta: 5 }]);
    let Write::Put { row, .. } = &writes[0] else { panic!("a put") };
    assert_eq!(row.columns.get("balance"), Some(&Value::Int64(5)));
    assert_eq!(decide(&defined(), &submit(vec![add(Overflow::Refuse)])).unwrap_err(), Refusal::CounterBound { mutation: 0 });
}

#[test]
fn a_failed_condition_takes_the_alternative() {
    let add = BoundedAdd {
        table: table(), place: b"home".to_vec(), id: b"a".to_vec(), column: "balance".to_owned(), delta: -1, min: 0, max: 5,
        overflow: Overflow::Refuse,
    };
    let mut batch = submit(vec![put(b"a", "ada")]);
    batch.alternative = Some(Alternative {
        condition: Condition::Adds(BoundedAddGroup::new(vec![add]).unwrap()),
        on_false: vec![put(b"z", "zed")],
    });
    let BatchOutcome::Writes { branch, .. } = outcome(&defined(), &batch) else { panic!("writes") };
    assert_eq!(branch, Branch::Alternative);
    let mut guarded = submit(Vec::new());
    guarded.alternative = Some(Alternative {
        condition: Condition::Guards(AssertionGroup::new(vec![Guard::Absent { predicate: owner_is("ada") }]).unwrap()),
        on_false: Vec::new(),
    });
    assert!(matches!(decide(&defined(), &guarded), Ok(Resolution::Validated { branch: Branch::Primary, .. })));
}

#[test]
fn an_erase_by_unit_erases_exactly_the_versions_carrying_it_and_copies_held_versions() {
    let mut view = defined();
    let current = row(b"b", "bob", &[]);
    view.rows.insert((table(), current.key()), vec![current.clone()]);
    let erased_a = row(b"a", "ada", &[b"subject"]);
    view.rows.insert((table(), erased_a.key()), vec![erased_a.clone()]);
    let version = |row: Row, at: i64| UnitVersion {
        table: table(), version: VersionAt { system_from: Timestamp(at), ordinal: 0 }, row, origin: 2,
    };
    view.unit_versions = vec![version(erased_a, 50), version(row(b"b", "old", &[b"subject"]), 40)];
    let erase = Mutation::Erase(EraseUnits {
        units: [b"subject".to_vec()].into(), permit: [1; 32], hold: Some(Hold { id: b"hold".to_vec(), place: b"home".to_vec() }),
    });
    let BatchOutcome::Writes { writes, erasures, .. } = outcome(&view, &submit(vec![erase])) else { panic!("writes") };
    assert_eq!(erasures, vec![crate::adapter_request::erasure_id(Version(6), 0)]);
    let held = writes.iter().filter(|write| matches!(write, Write::Put { table, .. } if *table == held_table().table)).count();
    assert_eq!(held, 2, "each erased version is held");
    let erased = |id: &[u8], at: i64, ends_visible| Write::Erase {
        table: table(), key: row_key(b"home", id), permit: [1; 32], units: [b"subject".to_vec()].into(),
        versions: vec![VersionAt { system_from: Timestamp(at), ordinal: 0 }], ends_visible,
    };
    assert!(writes.contains(&erased(b"a", 50, true)), "the visible version carrying the unit is erased, and the row reads absent");
    assert!(writes.contains(&erased(b"b", 40, false)), "an older version carrying the unit is erased alone");
    assert!(!writes.iter().any(|write| matches!(write, Write::Put { table: written, .. } if *written == table())),
        "no surviving version is put back: it was never erased");
}

#[test]
fn a_put_carrying_more_than_sixty_four_units_refuses_and_sixty_four_write() {
    let units = |count: usize| (0..count).map(|unit| format!("unit-{unit}").into_bytes()).collect();
    let carrying = |count| {
        let Mutation::Put { table, mut row } = put(b"a", "ada") else { unreachable!("a put") };
        row.units = units(count);
        Mutation::Put { table, row }
    };
    assert!(matches!(decide(&defined(), &submit(vec![carrying(64)])), Ok(Resolution::Append(_))));
    assert_eq!(decide(&defined(), &submit(vec![carrying(65)])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
}

#[test]
fn an_erase_at_a_fork_refuses_and_at_the_family_root_erases() {
    let erase = Mutation::Erase(EraseUnits { units: [b"subject".to_vec()].into(), permit: [1; 32], hold: None });
    let forked = View { forked: true, ..defined() };
    assert_eq!(decide(&forked, &submit(vec![erase.clone()])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    assert!(matches!(decide(&defined(), &submit(vec![erase])), Ok(Resolution::Append(_))));
}

#[test]
fn the_kernel_defines_a_sys_table_and_an_in_guard_over_its_binary_column_judges() {
    let parts = TableDef {
        table: TableName::new("sys", "unit_parts").unwrap(),
        columns: vec![
            ColumnDef { name: "derived".to_owned(), ty: ColumnType::Binary, nullable: false, backfill: None },
            ColumnDef { name: "part".to_owned(), ty: ColumnType::Binary, nullable: false, backfill: None },
        ],
        indexes: vec![crate::typed::model::IndexDef {
            name: "by_part".to_owned(), kind: crate::typed::model::IndexKind::Ordered { columns: vec!["part".to_owned()] },
        }],
        valid_time: false,
        expires: false,
    };
    let BatchOutcome::Writes { writes, .. } = outcome(&View::default(), &submit(vec![Mutation::Define(parts.clone())])) else { panic!("writes") };
    assert!(matches!(&writes[0], Write::Define { lineage: Lineage::Fresh, .. }));
    assert_eq!(decide(&View::default(), &submit(vec![Mutation::Define(crate::typed::model::held_table())])).unwrap_err(),
        Refusal::InvalidMutation { mutation: 0 }, "sys.held is built in");

    let row = Row {
        id: b"d1-p1".to_vec(), place: b"home".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
        columns: [("derived".to_owned(), Value::Binary(b"d1".to_vec())), ("part".to_owned(), Value::Binary(b"p1".to_vec()))].into(),
    };
    let mut view = View { definitions: [(parts.table.clone(), Defined::fresh(parts.clone()))].into(), ..View::default() };
    view.rows.insert((parts.table.clone(), row.key()), vec![row]);
    let part_in = |parts_named: &[&[u8]]| Predicate {
        table: parts.table.clone(), places: [b"home".to_vec()].into(), families: Default::default(), valid: ValidSelect::All,
        filter: Some(Filter::In { column: Column::Field("part".to_owned()), values: parts_named.iter().map(|part| Value::Binary(part.to_vec())).collect() }),
    };
    let mut batch = submit(Vec::new());
    batch.guards = vec![Guard::Absent { predicate: part_in(&[b"p0", b"p1"]) }];
    assert_eq!(decide(&view, &batch).unwrap_err(), Refusal::AssertFailed { guard: 0 });
    batch.guards = vec![Guard::Absent { predicate: part_in(&[b"p2"]) }];
    assert!(matches!(decide(&view, &batch), Ok(Resolution::Validated { .. })));
}

#[test]
fn a_put_writes_its_ordered_index_entries_an_erase_erases_those_of_its_versions_and_a_drop_drops_the_index() {
    let mut indexed = def();
    indexed.indexes = vec![crate::typed::model::IndexDef {
        name: "by_owner".to_owned(), kind: crate::typed::model::IndexKind::Ordered { columns: vec!["owner".to_owned()] },
    }];
    let mut view = View { definitions: [(table(), Defined::fresh(indexed.clone()))].into(), ..View::default() };
    let entry = |row: &Row| crate::typed::index::ordered_entry(&["owner".to_owned()], row).unwrap();
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![put(b"a", "ada")])) else { panic!("writes") };
    let ada = row(b"a", "ada", &[]);
    assert_eq!(writes, vec![
        Write::Put { table: table(), row: ada.clone() },
        Write::Index(IndexWrite::Put { table: table(), index: "by_owner".to_owned(), key: entry(&ada), row: ada.key() }),
    ]);

    let erased = row(b"b", "old", &[b"subject"]);
    let survivor = row(b"b", "old", &[]);
    view.rows.insert((table(), survivor.key()), vec![survivor.clone()]);
    view.unit_versions = vec![UnitVersion {
        table: table(), version: VersionAt { system_from: Timestamp(50), ordinal: 0 }, row: erased.clone(), origin: 2,
    }];
    let erase = Mutation::Erase(EraseUnits { units: [b"subject".to_vec()].into(), permit: [1; 32], hold: None });
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![erase])) else { panic!("writes") };
    let index_writes: Vec<&Write> = writes.iter().filter(|write| matches!(write, Write::Index(_))).collect();
    assert_eq!(index_writes, vec![&Write::Index(IndexWrite::Erase {
        table: table(), index: "by_owner".to_owned(), key: entry(&erased), permit: [1; 32],
    })], "only the erased version's entry is erased");
    assert_ne!(entry(&erased), entry(&survivor), "a version with the same values and no erased unit keeps its own entry");

    let drop = Mutation::DropTable { table: table(), permit: [4; 32] };
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![drop])) else { panic!("writes") };
    assert_eq!(writes, vec![Write::Index(IndexWrite::Drop { table: table(), index: "by_owner".to_owned() }), Write::Drop(table())]);

    let mut evolved = indexed.clone();
    evolved.indexes[0].kind = crate::typed::model::IndexKind::Ordered { columns: vec!["owner".to_owned(), "balance".to_owned()] };
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![Mutation::Define(evolved)])) else { panic!("writes") };
    assert!(matches!(writes.as_slice(), [Write::Index(IndexWrite::Drop { .. }), Write::Define { lineage: Lineage::Evolves { .. }, .. }]),
        "a changed index drops its entries and is declared anew");
}

fn with_count(backfill: Option<Value>) -> TableDef {
    let mut next = def();
    next.columns.push(ColumnDef { name: "count".to_owned(), ty: ColumnType::Int64, nullable: false, backfill });
    next
}

#[test]
fn an_evolving_definition_adds_its_columns_at_the_batchs_position_and_keeps_earlier_ones() {
    let view = View { definitions: [(table(), Defined { def: def(), added: [("balance".to_owned(), 2)].into() })].into(), ..View::default() };
    let next = with_count(Some(Value::Int64(0)));
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![Mutation::Define(next.clone())])) else { panic!("writes") };
    assert_eq!(writes, vec![Write::Define {
        def: next, lineage: Lineage::Evolves { added: [("balance".to_owned(), 2)].into(), adds: ["count".to_owned()].into() },
    }]);
}

#[test]
fn a_redefine_changing_a_backfill_is_refused_and_one_omitting_it_keeps_it() {
    let view = View { definitions: [(table(), Defined { def: with_count(Some(Value::Int64(0))), added: [("count".to_owned(), 2)].into() })].into(), ..View::default() };
    assert_eq!(decide(&view, &submit(vec![Mutation::Define(with_count(Some(Value::Int64(1))))])).unwrap_err(),
        Refusal::IncompatibleDefinition { mutation: 0 });
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![Mutation::Define(with_count(None))])) else { panic!("writes") };
    assert!(writes.is_empty(), "omitting the backfill keeps it, so the definition is unchanged");
}

#[test]
fn a_column_added_after_a_put_to_its_table_in_the_same_batch_is_refused() {
    let ops = vec![put(b"a", "ada"), Mutation::Define(with_count(Some(Value::Int64(0))))];
    assert_eq!(decide(&defined(), &submit(ops)).unwrap_err(), Refusal::IncompatibleDefinition { mutation: 1 });
}

#[test]
fn a_batch_s_definitions_take_effect_at_its_start_so_a_put_then_define_of_one_table_is_refused_and_other_orders_are_unchanged() {
    let mut noted = def();
    noted.columns.push(ColumnDef { name: "note".to_owned(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    let ops = vec![put(b"a", "ada"), Mutation::Define(noted.clone())];
    assert_eq!(decide(&defined(), &submit(ops)).unwrap_err(), Refusal::IncompatibleDefinition { mutation: 1 });

    let ops = vec![Mutation::Define(noted), put(b"a", "ada")];
    let BatchOutcome::Writes { writes, .. } = outcome(&defined(), &submit(ops)) else { panic!("writes") };
    assert!(matches!(writes.as_slice(), [Write::Define { lineage: Lineage::Evolves { .. }, .. }, Write::Put { .. }]), "{writes:?}");

    let other = TableDef { table: TableName::new("app", "ledger").unwrap(), ..def() };
    let ops = vec![put(b"a", "ada"), Mutation::Define(other.clone())];
    let BatchOutcome::Writes { writes, .. } = outcome(&defined(), &submit(ops)) else { panic!("writes") };
    assert_eq!(writes, vec![
        Write::Put { table: table(), row: row(b"a", "ada", &[]) },
        Write::Define { def: other, lineage: Lineage::Fresh },
    ]);
}

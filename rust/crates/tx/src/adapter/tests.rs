use rtdb_value::coord::LogCut;
use rtdb_value::coord::LogId;
use rtdb_typed::judge::{BatchOutcome, PreparedBatch, Resolution, SubmitJudge};

use rtdb_typed::submit::{AddResult, Alternative, AssertionGroup, BoundedAddGroup, EraseUnits, HeldUnit, Hold, TableChanges, UnitVersion, VersionAt};
use rtdb_index::lifecycle::{SectionCoverage, StageLease};
use rtdb_typed::{filter::{Column, Compare, Filter, Predicate, ValidSelect}, model::{ColumnDef, Defined, StagedIndex}};

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::hash::Digest;
use rtdb_typed::{model::{ColumnType, F64, Row, TableDef, TableName, ValidTime, Value, legal_hold_definition}, submit::{BoundedAdd, Branch, ChangeError, Condition, DeleteValidTime, ExpiryEntry, Guard, Head, Instant, Key, Lineage, Mutation, Predecessor, PutRow, Recorded, Refusal, RetainedReceipt, RowDeadlineAddress, RowDeadlineEdit, Submit, Term, WitnessError, Write, SWEEP_PRINCIPAL}};
use rtdb_index::total::Overflow;
use rtdb_value::{coord::Version, labels::DecisionVisibility, place::row_key, timestamp::Timestamp};
use super::SubmitFrame;



const DATABASE_ID: LogId = LogId::from_bytes([3; 32]);
const PRINCIPAL: Digest = [8; 32];

#[derive(Default)]
struct View {
    row_reads: std::cell::Cell<usize>,
    generation_floors: rtdb_typed::generation_floor::GenerationFloors,
    definitions: BTreeMap<TableName, Defined>,
    reaction_keys: BTreeMap<TableName, Vec<rtdb_typed::changes::DeclaredReactionKey>>,
    rows: BTreeMap<(TableName, Vec<u8>), Vec<Row>>,
    /// The columns that a row of `rows` does not tell.
    unread_cells: BTreeMap<(TableName, Vec<u8>), BTreeSet<String>>,
    changes: BTreeMap<TableName, TableChanges>,
    unit_versions: Vec<UnitVersion>,
    family_cut_unavailable: bool,
    family_versions: Vec<rtdb_typed::submit::FamilyHoldVersion>,
    forked: bool,
    label_columns: BTreeMap<TableName, String>,
    erased: BTreeSet<Vec<u8>>,
    /// The projections of staged indexes whose backfill has not covered their table.
    building: BTreeSet<[u8; 32]>,
    deadlines: Vec<(TableName, rtdb_typed::submit::HeldDeadline)>,
    /// The roles of those of `deadlines` that ended by the clock alone.
    ended: BTreeSet<&'static str>,
    /// Bound rows (by storage key) this view has not read: the judge asks for them (SHARD-v2 R59).
    bounds_unread: BTreeSet<Vec<u8>>,
    expiry_versions: BTreeMap<(TableName, Vec<u8>), rtdb_index::projection::VersionId>,
    bindings: BTreeMap<Vec<u8>, rtdb_typed::erase::binding::BindingEvidence>,
    binding_time: rtdb_typed::erase::binding::BindingTime,
    binding_adoption: Option<rtdb_typed::erase::binding::AdoptionEvidence>,
    witness_conflicts: BTreeMap<Vec<u8>, Option<Version>>,
}

impl rtdb_typed::erase::ErasedUnits for View {
    fn is_erased(&self, unit: &[u8]) -> rtdb_value::error::Result<bool> { Ok(self.erased.contains(unit)) }
}

fn head() -> Head {
    Head { cut: LogCut { log: DATABASE_ID, through: Version(5) }, time: Some(Timestamp(100)) }
}

/// The judge, each of whose decisions the check before an append also takes.
struct Judge;

impl Judge {
    fn judge_at(
        view: &impl Predecessor, visibility: &DecisionVisibility, principal: Digest, submit: &Submit, observed: Timestamp,
        fingerprint: impl Fn(&Submit) -> Result<Digest, Refusal>, assign: impl FnOnce(Option<i64>) -> Result<Timestamp, Refusal>,
    ) -> Result<Resolution, Refusal> {
        Self::judge_at_reporting(view, visibility, principal, submit, observed, fingerprint, assign, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn judge_at_reporting(
        view: &impl Predecessor, visibility: &DecisionVisibility, principal: Digest, submit: &Submit, observed: Timestamp,
        fingerprint: impl Fn(&Submit) -> Result<Digest, Refusal>, assign: impl FnOnce(Option<i64>) -> Result<Timestamp, Refusal>,
        work: Option<&rtdb_typed::submit::SubmitWork>,
    ) -> Result<Resolution, Refusal> {
        Self::admitted(submit, SubmitJudge::judge_at_reporting(view, visibility, principal, submit, observed, fingerprint, assign, work))
    }

    /// `decided`, whose writes the check admits where the batch appends.
    fn admitted(submit: &Submit, decided: Result<Resolution, Refusal>) -> Result<Resolution, Refusal> {
        if let Ok(Resolution::Append(batch)) = &decided {
            crate::transact::check_decision(submit, batch).expect("the check admits what the judge writes");
        }
        decided
    }
}

impl Predecessor for View {
    fn binding_time(&self) -> rtdb_typed::erase::binding::BindingTime { self.binding_time }
    fn binding_adoption(&self) -> Option<&rtdb_typed::erase::binding::AdoptionEvidence> { self.binding_adoption.as_ref() }

    fn unit_binding(&self, binding: &rtdb_typed::erase::binding::BindingRef, _: &rtdb_typed::submit::Key)
        -> Result<rtdb_typed::erase::binding::BindingEvidence, Refusal>
    {
        self.bindings.get(&binding.key()).copied().ok_or(Refusal::EvidenceUnavailable)
    }


    fn generation_floor(&self, protection: &[u8; 32]) -> rtdb_typed::generation_floor::GenerationFloor { self.generation_floors.get(protection) }
    fn head(&self) -> Head { head() }

    fn label_column(&self, table: &TableName) -> Option<&str> { self.label_columns.get(table).map(String::as_str) }

    fn receipt(&self, _: &Digest, _: &rtdb_value::retry_identity::RetryIdentity) -> Result<Option<RetainedReceipt<Recorded>>, Refusal> { Ok(None) }

    fn definition(&self, table: &TableName) -> Result<Option<&Defined>, Refusal> { Ok(self.definitions.get(table)) }

    fn declared_reaction_keys(&self, table: &TableName) -> &[rtdb_typed::changes::DeclaredReactionKey] {
        self.reaction_keys.get(table).map_or(&[], Vec::as_slice)
    }

    fn row(&self, table: &TableName, id: &[u8]) -> Result<Option<Row>, Refusal> {
        self.row_reads.set(self.row_reads.get() + 1);
        Ok(self.versions(table, id)?.first().cloned())
    }

    fn versions(&self, table: &TableName, id: &[u8]) -> Result<Cow<'_, [Row]>, Refusal> {
        if rtdb_typed::bound::is_bound_table(table) && self.bounds_unread.contains(id) {
            return Err(Refusal::EvidenceUnavailable);
        }
        Ok(Cow::Borrowed(self.rows.get(&(table.clone(), id.to_vec())).map_or(&[], Vec::as_slice)))
    }

    fn unread_cells(&self, table: &TableName, key: &[u8]) -> Option<&BTreeSet<String>> { self.unread_cells.get(&(table.clone(), key.to_vec())) }

    fn expiry_version(&self, table: &TableName, key: &[u8], _: i64) -> Result<rtdb_index::projection::VersionId, Refusal> {
        self.expiry_versions.get(&(table.clone(), key.to_vec())).copied().ok_or(Refusal::EvidenceUnavailable)
    }
    fn unique_holders(&self, _: &rtdb_typed::submit::UniqueRead) -> Result<u64, Refusal> { Err(Refusal::EvidenceUnavailable) }

    fn scoped_holder(&self, _: &rtdb_typed::submit::ScopedHolderRead)
        -> Result<Option<(rtdb_typed::submit::ScopedHolder, Row)>, Refusal>
    {
        Err(Refusal::EvidenceUnavailable)
    }
    fn visible(&self, table: &TableName, _: &rtdb_typed::filter::Predicate) -> Result<Vec<Cow<'_, Row>>, Refusal> {
        Ok(self.rows.iter().filter(|((name, _), _)| name == table).flat_map(|(_, rows)| rows).map(Cow::Borrowed).collect())
    }

    fn indexed_guard_selection(&self, _: &Predicate, _: Option<Version>) -> Result<&rtdb_typed::submit::IndexedGuardSelection, rtdb_typed::submit::IndexedGuardError> {
        Err(rtdb_typed::submit::IndexedGuardError::History(ChangeError::Unavailable))
    }

    fn changes(&self, predicate: &Predicate, _: Version) -> Result<&TableChanges, ChangeError> {
        self.changes.get(&predicate.table).ok_or(ChangeError::Unavailable)
    }

    fn witness_conflict(&self, sealed: &[u8], _: Timestamp) -> Result<Option<Version>, WitnessError> {
        self.witness_conflicts.get(sealed).copied().ok_or(WitnessError::Invalid)
    }
    fn answer_conflict(&self, _: &[u8], _: &[u8], _: Timestamp) -> Result<Option<Version>, WitnessError> { Err(WitnessError::Invalid) }

    fn unit_versions(&self) -> Result<&[UnitVersion], Refusal> { Ok(&self.unit_versions) }
    fn family_hold_versions(&self, _: &BTreeSet<Vec<u8>>) -> Result<Vec<rtdb_typed::submit::FamilyHoldVersion>, Refusal> {
        if self.family_cut_unavailable { return Err(Refusal::EvidenceUnavailable); }
        Ok(self.family_versions.clone())
    }

    fn has_open_ancestor(&self) -> bool { self.forked }

    fn coverage(&self, _: &TableName, identity: &[u8; 32]) -> Result<SectionCoverage, Refusal> {
        Ok(SectionCoverage { held: 2, missing: u64::from(self.building.contains(identity)), owners: 1 })
    }
    fn row_deadlines(&self, table: &TableName, key: Option<&[u8]>) -> Result<Vec<rtdb_typed::submit::HeldDeadline>, Refusal> {
        Ok(self.deadlines.iter()
            .filter(|(legal_hold_definition, held)| legal_hold_definition == table && key.is_none_or(|key| held.row_key == key))
            .map(|(_, held)| held.clone())
            .collect())
    }
    fn ended_deadlines(&self, table: &TableName, key: &[u8], _: &[VersionAt]) -> Result<Vec<rtdb_typed::submit::HeldDeadline>, Refusal> {
        Ok(self.row_deadlines(table, Some(key))?.into_iter().filter(|held| self.ended.contains(held.role.as_str())).collect())
    }
    fn arm_observations_loaded(&self, _: rtdb_typed::submit::Branch) -> bool { true }
    fn global_generation(&self, _: &rtdb_typed::submit::GlobalRef) -> Option<Version> { None }
    fn erases_in_parts(&self) -> bool { false }
    fn row_ends(&self, table: &TableName, key: &[u8]) -> Result<rtdb_typed::submit::RowEnds, Refusal> {
        let held = self.unit_versions.iter().filter(|version| version.table == *table && version.key == key).filter_map(|version| {
            Some(rtdb_typed::erase::row_ends::Ending { name: version.version.into(), at: version.row.as_ref()?.expires? })
        }).collect();
        Ok(rtdb_typed::submit::RowEnds { held, kept: BTreeSet::new() })
    }
    fn require_hold_destinations(&self, _: BTreeSet<Vec<u8>>) -> Result<(), Refusal> { Ok(()) }
}

mod bounds;

fn table() -> TableName { TableName::new("app", "accounts").unwrap() }

fn def() -> TableDef {
    TableDef {
        table: table(),
        columns: vec![
            ColumnDef { name: "owner".to_owned(), ty: ColumnType::Utf8, nullable: true, backfill: None },
            ColumnDef { name: "balance".to_owned(), ty: ColumnType::Int64, nullable: true, backfill: None },
        ],
        indexes: Vec::new(),
        valid_mode: false.into(),
        expires: false,
        place_by: None,
        domain: None,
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

fn binding_view() -> View {
    use rtdb_typed::erase::binding::{self, BindingTime};

    let mut view = defined();
    view.definitions.insert(binding::table(), Defined::fresh(binding::definition()));
    view.label_columns.insert(binding::table(), "_place".into());
    view.binding_time = BindingTime::new(Some(Timestamp(120)), None);
    view
}

fn submit(ops: Vec<Mutation>) -> Submit {
    Submit { fence_lineage: None, blinding: None, database_id: DATABASE_ID.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([9; 16]).unwrap(), guards: Vec::new(), ops, alternative: None, within: None }
}

fn put(id: &[u8], owner: &str) -> Mutation {
    Mutation::Put {
        table: table(),
        row: PutRow {
            bound_debits: Default::default(),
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
    Judge::judge_at(view, &DecisionVisibility::unrestricted(), PRINCIPAL, submit, Timestamp(120), super::fingerprint, |_| Ok(Timestamp(120)))
}

fn outcome(view: &View, submit: &Submit) -> BatchOutcome {
    match decide(view, submit) {
        Ok(Resolution::Append(batch)) => batch.into_outcome(),
        other => panic!("an appended batch: {other:?}"),
    }
}

#[test]
fn a_declared_reaction_key_refuses_a_put_even_after_an_earlier_delete_in_the_arm() {
    use rtdb_typed::changes::DeclaredReactionKey;
    use rtdb_value::error::{IncorrectKind, Kind};

    let mut view = defined();
    let old = row(b"a", "east", &[]);
    view.rows.insert((table(), old.key()), vec![old]);
    assert!(matches!(outcome(&view, &submit(vec![put(b"a", "west")])), BatchOutcome::Writes { .. }));

    view.reaction_keys.insert(table(), vec![DeclaredReactionKey::bind(&def(), "owner").unwrap()]);
    assert!(matches!(outcome(&view, &submit(vec![put(b"a", "east")])), BatchOutcome::Writes { .. }));
    let delete = |id: &[u8]| Mutation::Delete { table: table(), place: b"home".to_vec(), id: id.to_vec(), units: Default::default() };
    for arm in [vec![delete(b"a"), put(b"a", "west")], vec![put(b"b", "east"), delete(b"b"), put(b"b", "west")]] {
        let Err(Refusal::Reaction(error)) = decide(&view, &submit(arm)) else { panic!("the declared key changed"); };
        assert_eq!(error.kind, Kind::Incorrect(IncorrectKind::KeyColumnChanged));
    }
}

#[test]
fn a_put_into_an_undefined_table_refuses_and_a_defined_one_writes_the_row() {
    assert_eq!(decide(&View::default(), &submit(vec![put(b"a", "ada")])).unwrap_err(), Refusal::UnknownTable { table: table() });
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
    assert_eq!(decide(&view, &batch).unwrap_err(), Refusal::AssertFailed { guard: 0, competitor: Some(5) });
    batch.guards = vec![Guard::Absent { predicate: owner_is("bob") }];
    assert!(matches!(decide(&view, &batch), Ok(Resolution::Append(_))));
}

#[test]
fn typed_decisions_refuse_unreadable_guards_and_bounded_adds() {
    use rtdb_value::labels::{LabelScope, ReaderScope};

    let mut protected = counter_row(1, None);
    protected.columns.insert("label".into(), Value::Binary(b"private".to_vec()));
    let mut view = holding(protected.clone());
    view.label_columns.insert(table(), "label".to_owned());
    view.changes.insert(table(), TableChanges {
        images: vec![(Version(4), protected)],
        redacted: None, wholesale: None,
        expiring: Vec::new(),
    });

    let mut absent = submit(vec![put(b"b", "bob")]);
    absent.guards = vec![Guard::Absent { predicate: owner_is("ada") }];
    let mut unchanged = absent.clone();
    unchanged.guards = vec![Guard::Unchanged { predicate: owner_is("ada"), since: 3 }];
    let mut conditional = submit(vec![]);
    conditional.alternative = Some(Alternative {
        condition: Condition::Adds(BoundedAddGroup::new(vec![counter(1, None)]).unwrap()),
        on_false: vec![put(b"b", "bob")],
    });
    let add = submit(vec![Mutation::Add(counter(1, None))]);
    for scope in [ReaderScope::PublicOnly, ReaderScope::scoped(LabelScope {
        read: BTreeSet::from([b"other".to_vec()]),
        write: BTreeSet::from([b"private".to_vec()]),
    })] {
        let visibility = scope.for_decision();
        for batch in [&absent, &unchanged, &conditional, &add] {
            let result = Judge::judge_at(&view, &visibility, PRINCIPAL, batch, Timestamp(120), super::fingerprint, |_| Ok(Timestamp(120)));
            assert_eq!(result.unwrap_err(), Refusal::ProtectedRowUnreadable);
        }
    }

    assert_eq!(decide(&view, &absent).unwrap_err(), Refusal::AssertFailed { guard: 0, competitor: Some(5) });
    assert_eq!(decide(&view, &unchanged).unwrap_err(), Refusal::AssertFailed { guard: 0, competitor: Some(4) });
    for batch in [&conditional, &add] {
        assert!(matches!(decide(&view, batch), Ok(Resolution::Append(_))));
    }

    view.changes.insert(table(), TableChanges { redacted: Some(Version(4)), ..TableChanges::default() });
    let visibility = ReaderScope::PublicOnly.for_decision();
    let result = Judge::judge_at(&view, &visibility, PRINCIPAL, &unchanged, Timestamp(120), super::fingerprint, |_| Ok(Timestamp(120)));
    assert_eq!(result.unwrap_err(), Refusal::ProtectedRowUnreadable);
    assert_eq!(decide(&view, &unchanged).unwrap_err(), Refusal::AssertFailed { guard: 0, competitor: Some(4) });
}

#[test]
fn unindexed_escrow_storage_cannot_certify_a_predicate() {
    let mut view = defined();
    for def in rtdb_typed::bound::ledger_tables() {
        let predicate = Predicate { table: def.table.clone(), filter: None, ..owner_is("ada") };
        view.definitions.insert(def.table.clone(), Defined::fresh(def));
        for guard in [Guard::Absent { predicate: predicate.clone() }, Guard::Unchanged { predicate, since: 3 }] {
            let mut batch = submit(vec![put(b"b", "bob")]);
            batch.guards = vec![guard];
            assert_eq!(decide(&view, &batch).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
        }
    }
}

#[test]
fn removal_reuses_a_put_only_inside_the_same_guard_window() {
    let mut view = defined();
    let mut batch = submit(vec![put(b"b", "bob")]);
    let guard = |since| Guard::Unchanged { predicate: owner_is("ada"), since };
    let mut judge = |since, positions: &[u64]| {
        batch.guards = vec![guard(since)];
        view.changes.insert(table(), TableChanges {
            images: positions.iter().map(|at| (Version(*at), row(b"a", "ada", &[]))).collect(),
            ..Default::default()
        });
        decide(&view, &batch).err()
    };
    let refusal = |at| Some(Refusal::AssertFailed { guard: 0, competitor: Some(at) });
    assert_eq!(judge(3, &[4, 5]), refusal(4));
    assert_eq!(judge(3, &[4]), refusal(4));
    assert_eq!(judge(4, &[5]), refusal(5));
    assert_eq!(judge(4, &[4]), None);
}

#[test]
fn an_unchanged_guard_conflicts_with_a_later_image_its_predicate_matches() {
    let mut view = defined();
    view.changes.insert(table(), TableChanges { images: vec![(Version(4), row(b"a", "ada", &[]))], redacted: None, wholesale: None, expiring: Vec::new() });
    let mut batch = submit(vec![put(b"b", "bob")]);
    batch.guards = vec![Guard::Unchanged { predicate: owner_is("ada"), since: 3 }];
    assert_eq!(decide(&view, &batch).unwrap_err(), Refusal::AssertFailed { guard: 0, competitor: Some(4) });
    batch.guards = vec![Guard::Unchanged { predicate: owner_is("bob"), since: 3 }];
    assert!(matches!(decide(&view, &batch), Ok(Resolution::Append(_))));
    view.changes.insert(table(), TableChanges { images: Vec::new(), redacted: None, wholesale: Some(Version(5)), expiring: Vec::new() });
    assert_eq!(decide(&view, &batch).unwrap_err(), Refusal::AssertFailed { guard: 0, competitor: Some(5) }, "an erase changes the table whole");
}

#[test]
fn a_clamped_add_applies_what_fits_and_a_refusing_add_refuses_past_its_bound() {
    let add = |overflow| Mutation::Add(BoundedAdd {
        bound_debits: Default::default(),
        table: table(), place: b"home".to_vec(), id: b"a".to_vec(), column: "balance".to_owned(), delta: 7, min: 0, max: 5, overflow,
        expires: None,
        units_on_create: BTreeSet::new(),
        bindings: Vec::new(),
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
        bound_debits: Default::default(),
        table: table(), place: b"home".to_vec(), id: b"a".to_vec(), column: "balance".to_owned(), delta: -1, min: 0, max: 5,
        overflow: Overflow::Refuse, expires: None,
        units_on_create: BTreeSet::new(),
        bindings: Vec::new(),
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

fn with_lifetime() -> View {
    View { definitions: [(table(), Defined::fresh(TableDef { expires: true, ..def() }))].into(), ..View::default() }
}

fn counter(delta: i64, expires: Option<i64>) -> BoundedAdd {
    BoundedAdd {
        bound_debits: Default::default(),
        table: table(), place: b"home".to_vec(), id: b"c".to_vec(), column: "balance".to_owned(), delta, min: 0, max: 10,
        overflow: Overflow::Refuse, expires,
        units_on_create: BTreeSet::new(),
        bindings: Vec::new(),
    }
}

fn counter_row(balance: i64, expires: Option<i64>) -> Row {
    Row {
        id: b"c".to_vec(), place: b"home".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires,
        columns: [("owner".to_owned(), Value::Utf8("ada".to_owned())), ("balance".to_owned(), Value::Int64(balance))].into(),
    }
}

fn holding(row: Row) -> View {
    let mut view = with_lifetime();
    view.rows.insert((table(), row.key()), vec![row]);
    view
}

fn added(view: &View, add: BoundedAdd) -> Row {
    let BatchOutcome::Writes { writes, .. } = outcome(view, &submit(vec![Mutation::Add(add)])) else { panic!("writes") };
    let Write::Put { row, .. } = &writes[0] else { panic!("a put") };
    row.clone()
}

/// The slices of one counter in a table with valid time and a lifetime: `[from, to)`, the balance and the expiry.
fn counter_slices(slices: &[(i64, i64, i64, Option<i64>)]) -> View {
    let mut view = with_lifetime();
    view.definitions.get_mut(&table()).unwrap().def.valid_mode = true.into();
    let rows = slices.iter().map(|&(from, to, balance, expires)| Row {
        valid: ValidTime { from, to: Some(to) }, ..counter_row(balance, expires)
    }).collect::<Vec<_>>();
    view.rows.insert((table(), row_key(b"home", b"c")), rows);
    view
}

#[test]
fn an_add_that_creates_a_row_leaves_the_live_slices_beside_it() {
    for (slices, valid, balance) in [
        (&[][..], ValidTime::ALWAYS, 1),
        (&[(150, 200, 7, None), (100, 110, 5, None)][..], ValidTime { from: 110, to: Some(150) }, 1),
        (&[(150, 200, 7, None), (115, 130, 6, Some(119)), (100, 110, 5, None)][..], ValidTime { from: 110, to: Some(150) }, 1),
        (&[(150, 200, 7, Some(119)), (100, 110, 5, None)][..], ValidTime { from: 110, to: None }, 1),
        (&[(150, 200, 7, None), (115, 130, 6, None), (100, 110, 5, None)][..], ValidTime { from: 115, to: Some(130) }, 7),
    ] {
        let view = counter_slices(slices);
        let row = added(&view, counter(1, None));
        assert_eq!((row.valid, &row.columns["balance"]), (valid, &Value::Int64(balance)));
        let mut batch = submit(Vec::new());
        batch.alternative = Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![counter(1, None)]).unwrap()),
            on_false: Vec::new(),
        });
        let BatchOutcome::Writes { branch: Branch::Primary, writes, .. } = outcome(&view, &batch) else { panic!("writes") };
        assert_eq!(writes, [Write::Put { table: table(), row }]);
    }
}

#[test]
fn an_add_creates_its_row_beside_the_slices_that_the_mutations_before_it_leave() {
    let mut view = counter_slices(&[(150, 200, 7, None), (121, 140, 6, None), (100, 110, 5, None)]);
    let erased = view.rows.get_mut(&(table(), row_key(b"home", b"c"))).unwrap().get_mut(1).unwrap();
    erased.units.insert(b"unit/subject".to_vec());
    view.unit_versions = vec![carrying(erased.clone(), 50)];
    let Mutation::Put { row: slice, .. } = put(b"c", "ada") else { unreachable!("a put") };
    let earlier = |from, to| Mutation::Put { table: table(), row: PutRow {
        valid_from: Some(Instant::At(from)), valid_to: Some(Instant::At(to)), ..slice.clone()
    } };
    let retract = Mutation::Retract {
        table: table(), place: b"home".to_vec(), id: b"c".to_vec(),
        from: Some(Instant::At(100)), to: Some(Instant::At(110)), units: Default::default(),
    };
    for (before, from, to) in [
        (Vec::new(), 110, 121),
        (vec![earlier(112, 115)], 115, 121),
        (vec![earlier(121, 125), earlier(145, 160)], 110, 121),
        (vec![erase_of(b"unit/subject")], 110, 150),
        (vec![retract, erase_of(b"unit/subject")], i64::MIN, 150),
    ] {
        let ops = before.into_iter().chain([Mutation::Add(counter(1, None))]).collect();
        let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(ops)) else { panic!("writes") };
        let Some(Write::Put { row, .. }) = writes.last() else { panic!("a put") };
        assert_eq!(row.valid, ValidTime { from, to: Some(to) });
        assert_eq!(row.columns["balance"], Value::Int64(1));
    }
}

#[test]
fn equal_counter_writes_preserve_the_selected_arm_and_result_site() {
    use rtdb_typed::procedure::{ExecProcedure, Limits, Registry, Refusal as Rejected};
    let sell = BoundedAdd { min: 1, ..counter(-1, None) };
    let mut registry = Registry::default();
    let digest = registry.register(vec![sell.clone()],
        Limits { reads: 1, writes: 1, fuel: 4, memory_bytes: 4096 }, None).unwrap();
    let call = || ExecProcedure {
        digest, canonical_args: 1_i64.to_be_bytes(), database_id: DATABASE_ID.bytes(),
        retry_key: submit(vec![]).retry_key, epoch: 1, within: None,
    };
    let registered = registry.bind(call()).unwrap();
    assert_eq!(Registry::default().bind(call()), Err(Rejected::UnknownProcedure));
    let fallback = Submit {
        alternative: Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![BoundedAdd { min: 2, ..sell.clone() }]).unwrap()),
            on_false: vec![Mutation::Add(sell.clone())],
        }),
        ..submit(vec![])
    };
    let field = |delta| submit(vec![Mutation::Delta(rtdb_typed::submit::FieldDelta {
        table: table(), place: sell.place.clone(), id: sell.id.clone(), column: sell.column.clone(),
        delta, min_bound: Some(1), max_bound: Some(10),
    })]);
    let two = holding(counter_row(2, None));
    let expected = vec![Write::Put { table: table(), row: counter_row(1, None) }];
    let result = [AddResult { mutation_ordinal: 0, effective_delta: -1 }];
    assert!(matches!(outcome(&two, &registered),
        BatchOutcome::Writes { branch: Branch::Primary, writes, condition_adds, adds, .. }
            if writes == expected && condition_adds == result && adds.is_empty()));
    assert!(matches!(outcome(&two, &fallback),
        BatchOutcome::Writes { branch: Branch::Alternative, writes, condition_adds, adds, .. }
            if writes == expected && condition_adds.is_empty() && adds == result));
    assert!(matches!(outcome(&two, &field(-1)),
        BatchOutcome::Writes { writes, adds, condition_adds, .. }
            if writes == expected && adds.is_empty() && condition_adds.is_empty()));
    assert!(matches!(outcome(&two, &field(0)),
        BatchOutcome::Writes { writes, adds, .. }
            if writes == [Write::Put { table: table(), row: counter_row(2, None) }] && adds.is_empty()));
    assert!(matches!(outcome(&two, &submit(vec![Mutation::Add(counter(0, None))])),
        BatchOutcome::Writes { writes, adds, .. }
            if writes.is_empty() && adds == [AddResult { mutation_ordinal: 0, effective_delta: 0 }]));
    let one = holding(counter_row(1, None));
    assert!(matches!(outcome(&one, &registered),
        BatchOutcome::Writes { branch: Branch::Alternative, writes, .. } if writes.is_empty()));
    assert_eq!(decide(&one, &field(-1)).unwrap_err(), Refusal::CounterBound { mutation: 0 });
    assert_eq!(decide(&defined(), &field(1)).unwrap_err(), Refusal::CounterBound { mutation: 0 });
    let mut missing = counter_row(0, None);
    missing.columns.remove("balance");
    let view = holding(missing);
    assert_eq!(decide(&view, &field(1)).unwrap_err(), Refusal::CounterType { mutation: 0 });
    for opening in [&defined(), &view] {
        assert_eq!(added(opening, counter(1, None)).columns["balance"], Value::Int64(1));
    }
}

#[test]
fn intake_counts_both_arms_but_work_follows_the_reached_checks() {
    use rtdb_typed::submit::{FieldDelta, SubmitWork};
    let view = holding(counter_row(8, None));
    let absent = |owner| Guard::Absent { predicate: owner_is(owner) };
    let delta = Mutation::Delta(FieldDelta {
        table: table(), place: b"home".to_vec(), id: b"c".to_vec(), column: "balance".into(),
        delta: -1, min_bound: Some(0), max_bound: None,
    });
    let mut request = Submit {
        alternative: Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![counter(3, None)]).unwrap()),
            on_false: vec![delta, Mutation::Observe(absent("bob"))],
        }),
        ..submit(vec![put(b"unused", "bob")])
    };
    let run = |request: &Submit| {
        let work = SubmitWork::default();
        let result = Judge::judge_at_reporting(&view, &DecisionVisibility::unrestricted(), PRINCIPAL,
            request, Timestamp(120), super::fingerprint, |_| Ok(Timestamp(120)), Some(&work));
        (result, work.report())
    };
    assert_eq!(request.decision_records(), 4);
    let (result, report) = run(&request);
    let Ok(Resolution::Append(prepared)) = result else { panic!("expected the field update") };
    assert!(matches!(prepared.outcome(), BatchOutcome::Writes { branch: Branch::Alternative, .. }));
    assert_eq!((report.receipt_checks, report.guard_checks, report.mutation_checks), (1, 1, 2));
    request.guards.push(absent("ada"));
    assert_eq!(request.decision_records(), 5);
    let (result, report) = run(&request);
    assert!(matches!(result, Err(Refusal::AssertFailed { guard: 0, .. })));
    assert_eq!((report.receipt_checks, report.guard_checks, report.mutation_checks), (1, 1, 0));
}

#[test]
fn counter_creation_carries_its_units_and_respects_unit_closure() {
    let subject = b"unit/subject".to_vec();
    let add = BoundedAdd { units_on_create: [subject.clone()].into(), ..counter(1, None) };
    assert_eq!(added(&defined(), add.clone()).units, BTreeSet::from([subject.clone()]));
    let live = counter_row(2, None);
    assert_eq!(added(&holding(live.clone()), add.clone()).units, live.units);
    let mut view = defined();
    view.erased.insert(subject.clone());
    assert_eq!(decide(&view, &submit(vec![Mutation::Add(add.clone())])).unwrap_err(),
        Refusal::Erased { mutation: 0, unit: subject.clone() });
    let alternative = Alternative {
        condition: Condition::Adds(BoundedAddGroup::new(vec![add]).unwrap()),
        on_false: Vec::new(),
    };
    assert_eq!(decide(&view, &Submit { alternative: Some(alternative), ..submit(Vec::new()) }).unwrap_err(),
        Refusal::Erased { mutation: 0, unit: subject }.at(rtdb_typed::submit::SubmitSite::Condition));
}

#[test]
fn a_counter_group_keeps_every_delta_on_the_same_row() {
    let add = BoundedAdd { units_on_create: [b"unit/subject".to_vec()].into(), ..counter(2, None) };
    let second = BoundedAdd { column: "other".into(), delta: 3, ..add.clone() };
    let mut view = defined();
    view.definitions.get_mut(&table()).unwrap().def.columns.push(ColumnDef {
        name: "other".into(), ty: ColumnType::Int64, nullable: true, backfill: None,
    });
    let guarded = |members| Submit {
        alternative: Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(members).unwrap()),
            on_false: Vec::new(),
        }),
        ..submit(Vec::new())
    };
    let BatchOutcome::Writes { branch: Branch::Primary, writes, .. } =
        outcome(&view, &guarded(vec![add.clone(), second.clone()])) else { panic!("primary writes") };
    let Some(Write::Put { row, .. }) = writes.last() else { panic!("a put") };
    assert_eq!(view.row_reads.get(), 1);
    assert_eq!(row.units, add.units_on_create);
    assert_eq!(row.columns["balance"], Value::Int64(2));
    assert_eq!(row.columns["other"], Value::Int64(3));
    let wrong = BoundedAdd { units_on_create: [b"unit/another".to_vec()].into(), ..second };
    assert_eq!(decide(&view, &guarded(vec![add, wrong])).unwrap_err(),
        Refusal::InvalidMutation { mutation: 1 }.at(rtdb_typed::submit::SubmitSite::Condition));
}

#[test]
fn shared_opening_keeps_interleaved_ordinals_and_checks_expiry_before_merging() {
    let mut view = holding(counter_row(4, Some(120)));
    view.definitions.get_mut(&table()).unwrap().def.columns.push(ColumnDef {
        name: "other".into(), ty: ColumnType::Int64, nullable: true, backfill: None,
    });
    let request = |expiry| Submit {
        alternative: Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![
                counter(2, Some(180)),
                BoundedAdd { id: b"d".to_vec(), ..counter(0, None) },
                BoundedAdd { column: "other".into(), ..counter(3, Some(expiry)) },
            ]).unwrap()),
            on_false: Vec::new(),
        }),
        ..submit(Vec::new())
    };
    assert!(matches!(decide(&view, &request(120)), Ok(Resolution::Validated { branch: Branch::Alternative, .. })));
    assert_eq!(view.row_reads.get(), 2);
    let Resolution::Append(batch) = decide(&view, &request(130)).unwrap() else { panic!("primary") };
    assert_eq!(view.row_reads.get(), 4);
    let frame = SubmitFrame::from_batch(batch).encode().unwrap();
    let decoded = SubmitFrame::decode(&frame).unwrap();
    let BatchOutcome::Writes { writes, .. } = decoded.outcome() else { panic!("writes") };
    let Write::Put { row, .. } = &writes[2] else { panic!("composed row") };
    assert_eq!(row.expires, Some(180));
    assert_eq!(row.columns["balance"], Value::Int64(2));
    assert_eq!(row.columns["other"], Value::Int64(3));
    let RetainedReceipt::Comparable { recorded: Recorded::Applied { condition_adds, .. }, .. } =
        decoded.retained_receipt(decoded.head(), rtdb_typed::submit::batch_digest(&frame)).unwrap()
        else { panic!("recorded condition") };
    assert_eq!(condition_adds, [
        AddResult { mutation_ordinal: 0, effective_delta: 2 },
        AddResult { mutation_ordinal: 1, effective_delta: 0 },
        AddResult { mutation_ordinal: 2, effective_delta: 3 },
    ]);
}

#[test]
fn conditional_add_receipts_keep_the_group_and_selected_arm_separate() {
    let subject = b"unit/subject".to_vec();
    let mint = BoundedAdd { units_on_create: [subject.clone()].into(), ..counter(1, Some(160)) };
    let other = BoundedAdd {
        id: b"other".to_vec(), units_on_create: [b"unit/another".to_vec()].into(), ..counter(0, Some(210))
    };
    let fallback = BoundedAdd { id: b"fallback".to_vec(), ..counter(3, None) };
    let request = Submit {
        alternative: Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![mint.clone(), other]).unwrap()),
            on_false: vec![Mutation::Add(fallback)],
        }),
        ..submit(vec![Mutation::Add(counter(2, None))])
    };
    let Resolution::Append(batch) = decide(&with_lifetime(), &request).unwrap() else { panic!("append") };
    let frame = SubmitFrame::from_batch(batch).encode().unwrap();
    let evidence = SubmitFrame::decode(&frame).unwrap();
    let BatchOutcome::Writes { writes, .. } = evidence.outcome() else { panic!("writes") };
    let Write::Put { row: created, .. } = &writes[0] else { panic!("the first condition add mints a row") };
    assert_eq!((created.units.clone(), created.expires), (BTreeSet::from([subject]), Some(160)));
    let Write::Put { row: created, .. } = &writes[1] else { panic!("the zero delta also mints its row") };
    assert_eq!((created.units.clone(), created.expires), (BTreeSet::from([b"unit/another".to_vec()]), Some(210)));
    let digest = rtdb_typed::submit::batch_digest(&frame);
    let receipt = evidence.retained_receipt(evidence.head(), digest).unwrap();
    let RetainedReceipt::Comparable { recorded: Recorded::Applied { branch, condition_adds, adds, .. }, .. } =
        receipt else { panic!("applied receipt") };
    assert_eq!(branch, Branch::Primary);
    assert_eq!(condition_adds, [
        AddResult { mutation_ordinal: 0, effective_delta: 1 },
        AddResult { mutation_ordinal: 1, effective_delta: 0 },
    ]);
    assert_eq!(adds, [AddResult { mutation_ordinal: 0, effective_delta: 2 }]);

    let BatchOutcome::Writes { branch, condition_adds, adds, .. } =
        outcome(&holding(counter_row(10, None)), &request) else { panic!("fallback writes") };
    assert_eq!(branch, Branch::Alternative);
    assert!(condition_adds.is_empty());
    assert_eq!(adds, [AddResult { mutation_ordinal: 0, effective_delta: 3 }]);
}

#[test]
fn conditional_add_refusals_name_the_condition_or_the_mutation_arm() {
    use rtdb_typed::submit::SubmitSite;

    let fails = || Mutation::Add(counter(11, None));
    let request = |condition| Submit {
        alternative: Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![condition]).unwrap()),
            on_false: vec![fails()],
        }),
        ..submit(vec![fails()])
    };
    let reason = Refusal::CounterBound { mutation: 0 };
    let view = defined();
    assert_eq!(decide(&view, &request(counter(1, None))).unwrap_err(), reason.clone().at(SubmitSite::Primary));
    assert_eq!(decide(&view, &request(counter(11, None))).unwrap_err(), reason.at(SubmitSite::Alternative));
    let malformed = BoundedAdd { column: "owner".into(), ..counter(1, None) };
    assert_eq!(decide(&view, &request(malformed)).unwrap_err(),
        Refusal::CounterType { mutation: 0 }.at(SubmitSite::Condition));
}

#[test]
fn an_add_onto_an_expired_unswept_row_starts_from_zero_on_a_fresh_row() {
    let row = added(&holding(counter_row(4, Some(110))), counter(1, Some(200)));
    assert_eq!(row.columns, BTreeMap::from([("balance".to_owned(), Value::Int64(1))]), "nothing of the expired row survives");
    assert_eq!(row.expires, Some(200));
    let live = added(&holding(counter_row(4, Some(130))), counter(1, Some(200)));
    assert_eq!(live.columns.get("balance"), Some(&Value::Int64(5)), "a row live at the commit continues its count");
}

#[test]
fn an_add_expiring_at_or_before_its_commit_on_an_expired_row_refuses_expired_and_bounds_from_zero() {
    let expired = holding(counter_row(9, Some(120)));
    assert_eq!(decide(&expired, &submit(vec![Mutation::Add(counter(1, Some(120)))])).unwrap_err(), Refusal::Expired { mutation: 0 });
    assert_eq!(added(&expired, counter(1, Some(121))).columns.get("balance"), Some(&Value::Int64(1)), "9 + 1 is within 10 only from zero");
}

#[test]
fn a_counter_created_by_an_add_takes_its_expiry_and_an_expiry_only_rises() {
    assert_eq!(added(&with_lifetime(), counter(1, Some(200))).expires, Some(200));
    assert_eq!(added(&with_lifetime(), counter(1, None)).expires, None);
    assert_eq!(added(&holding(counter_row(1, Some(300))), counter(1, Some(200))).expires, Some(300), "a lower expiry is ignored");
    assert_eq!(added(&holding(counter_row(1, Some(300))), counter(1, Some(400))).expires, Some(400));
    assert_eq!(added(&holding(counter_row(1, Some(300))), counter(1, None)).expires, Some(300));
    assert_eq!(added(&holding(counter_row(1, None)), counter(1, Some(400))).expires, None, "no expiry is later than every instant");
    let raised = added(&holding(counter_row(1, Some(300))), counter(0, Some(400)));
    assert_eq!((raised.expires, raised.columns.get("balance")), (Some(400), Some(&Value::Int64(1))), "a zero add still raises it");
}

#[test]
fn an_add_with_an_expiry_into_a_table_without_a_lifetime_is_invalid() {
    assert_eq!(decide(&defined(), &submit(vec![Mutation::Add(counter(1, Some(200)))])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
}

#[test]
fn a_write_already_expired_at_its_commit_refuses_expired() {
    assert_eq!(decide(&with_lifetime(), &submit(vec![Mutation::Add(counter(1, Some(120)))])).unwrap_err(), Refusal::Expired { mutation: 0 });
    let Mutation::Put { table, mut row } = put(b"a", "ada") else { unreachable!() };
    row.expires = Some(Instant::At(110));
    let late = Mutation::Put { table: table.clone(), row: row.clone() };
    assert_eq!(decide(&with_lifetime(), &submit(vec![put(b"b", "bob"), late])).unwrap_err(), Refusal::Expired { mutation: 1 });
    row.expires = Some(Instant::CommitTime { plus_micros: 0 });
    assert_eq!(decide(&with_lifetime(), &submit(vec![Mutation::Put { table: table.clone(), row: row.clone() }])).unwrap_err(), Refusal::Expired { mutation: 0 });
    row.expires = Some(Instant::CommitTime { plus_micros: 1 });
    assert!(matches!(decide(&with_lifetime(), &submit(vec![Mutation::Put { table, row }])), Ok(Resolution::Append(_))));
}

#[test]
fn a_condition_whose_add_would_write_an_expired_row_is_false() {
    let mut batch = submit(vec![put(b"a", "ada")]);
    batch.alternative = Some(Alternative {
        condition: Condition::Adds(BoundedAddGroup::new(vec![counter(1, Some(120))]).unwrap()),
        on_false: vec![put(b"z", "zed")],
    });
    let BatchOutcome::Writes { branch, .. } = outcome(&with_lifetime(), &batch) else { panic!("writes") };
    assert_eq!(branch, Branch::Alternative);
    for (opening, expected) in [(Some(120), Branch::Alternative), (Some(121), Branch::Primary), (None, Branch::Primary)] {
        let BatchOutcome::Writes { branch, writes, condition_adds, .. } =
            outcome(&holding(counter_row(3, opening)), &batch) else { panic!("writes") };
        assert_eq!(branch, expected);
        if expected == Branch::Primary {
            let Write::Put { row, .. } = &writes[0] else { panic!("condition write") };
            assert_eq!(row.expires, opening);
            assert_eq!(row.columns["balance"], Value::Int64(4));
            assert_eq!(condition_adds, [AddResult { mutation_ordinal: 0, effective_delta: 1 }]);
        } else {
            assert!(condition_adds.is_empty());
        }
    }
    batch.alternative = Some(Alternative {
        condition: Condition::Adds(BoundedAddGroup::new(vec![counter(-1, Some(200))]).unwrap()),
        on_false: vec![put(b"z", "zed")],
    });
    let BatchOutcome::Writes { branch, .. } = outcome(&holding(counter_row(3, Some(110))), &batch) else { panic!("writes") };
    assert_eq!(branch, Branch::Alternative, "an expired counter reads zero, so taking one leaves its bounds");
}

#[test]
fn an_absent_guard_sees_a_row_expired_at_its_commit_as_absent() {
    let mut batch = submit(vec![put(b"b", "bob")]);
    batch.guards = vec![Guard::Absent { predicate: owner_is("ada") }];
    assert!(matches!(decide(&holding(counter_row(1, Some(120))), &batch), Ok(Resolution::Append(_))));
    assert_eq!(decide(&holding(counter_row(1, Some(121))), &batch).unwrap_err(), Refusal::AssertFailed { guard: 0, competitor: Some(5) });
}

#[test]
fn an_unchanged_guard_conflicts_with_a_row_that_expired_since_its_basis() {
    let mut view = with_lifetime();
    let mut batch = submit(vec![put(b"b", "bob")]);
    batch.guards = vec![Guard::Unchanged { predicate: owner_is("ada"), since: 3 }];
    view.changes.insert(table(), TableChanges { images: Vec::new(), redacted: None, wholesale: None, expiring: vec![counter_row(1, Some(121))] });
    assert!(matches!(decide(&view, &batch), Ok(Resolution::Append(_))), "still live at the commit");
    view.changes.insert(table(), TableChanges { images: Vec::new(), redacted: None, wholesale: None, expiring: vec![counter_row(1, Some(120))] });
    assert_eq!(decide(&view, &batch).unwrap_err(), Refusal::AssertFailed { guard: 0, competitor: Some(5) });
    batch.guards = vec![Guard::Unchanged { predicate: owner_is("bob"), since: 3 }];
    assert!(matches!(decide(&view, &batch), Ok(Resolution::Append(_))), "a row the predicate does not match");
}

#[test]
fn a_delete_or_a_row_deadline_finds_no_expired_row() {
    let expired = holding(counter_row(1, Some(110)));
    let delete = Mutation::Delete { table: table(), place: b"home".to_vec(), id: b"c".to_vec(), units: Default::default() };
    let BatchOutcome::Writes { writes, .. } = outcome(&expired, &submit(vec![delete.clone(), put(b"b", "bob")])) else { panic!("writes") };
    assert!(writes.iter().all(|write| !matches!(write, Write::Delete { .. })));
    let BatchOutcome::Writes { writes, .. } = outcome(&holding(counter_row(1, Some(130))), &submit(vec![delete])) else { panic!("writes") };
    assert!(matches!(writes[0], Write::Delete { .. }));
}

/// The stored put of `row` at `at`, as the predecessor names it for an erase.
fn carrying(row: Row, at: i64) -> UnitVersion {
    UnitVersion {
        table: table(), key: row.key(), version: VersionAt { system_from: Timestamp(at), version: 0, ordinal: 0 },
        units: row.units.clone(), row: Some(row), origin: 2,
    }
}

#[test]
fn a_removal_carries_its_units_and_refuses_a_closed_one_whether_or_not_the_row_is_there() {
    let mut view = defined();
    let held = row(b"a", "ada", &[]);
    view.rows.insert((table(), held.key()), vec![held.clone()]);
    let units: BTreeSet<_> = [b"unit/read".to_vec()].into();
    let delete = |id: &[u8], units: &BTreeSet<Vec<u8>>| Mutation::Delete {
        table: table(), place: b"home".to_vec(), id: id.to_vec(), units: units.clone(),
    };
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![delete(b"a", &units)])) else { panic!("writes") };
    assert!(matches!(writes.as_slice(), [Write::Delete { key, units: carried, .. }] if *key == held.key() && *carried == units));
    assert!(matches!(decide(&view, &submit(vec![delete(b"gone", &units)])), Ok(Resolution::Validated { .. })),
        "an absent row still writes nothing");

    let erase = || Mutation::Erase(EraseUnits { units: units.clone(), permit: [1; 32], hold: None, requested_at: None });
    let invalid: BTreeSet<_> = [Vec::new()].into();
    for id in [b"a".as_slice(), b"gone"] {
        assert_eq!(decide(&view, &submit(vec![delete(id, &units), erase()])).unwrap_err(),
            Refusal::Erased { mutation: 0, unit: b"unit/read".to_vec() }, "a unit this batch closes");
        assert!(decide(&view, &submit(vec![delete(id, &invalid)])).is_err());
    }
}

#[test]
fn an_erase_masks_a_delete_beside_its_put_once_and_copies_no_image_of_the_delete() {
    let mut view = defined();
    let put = row(b"a", "ada", &[b"unit/subject"]);
    let tombstone = UnitVersion { row: None, ..carrying(put.clone(), 60) };
    view.unit_versions = vec![carrying(put.clone(), 50), tombstone];
    let erase = Mutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(), permit: [1; 32],
        hold: Some(Hold { id: b"hold".to_vec(), at: rtdb_typed::submit::HoldAt::Source, on: [(b"unit/subject".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    });
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![erase])) else { panic!("writes") };
    let held = writes.iter().filter(|write| matches!(write, Write::Put { .. })).count();
    assert_eq!(held, 1, "the delete has no image to hold");
    let erased: Vec<_> = writes.iter().filter_map(|write| match write {
        Write::Erase { key, versions, ends_visible, .. } => Some((key.clone(), versions.len(), *ends_visible)),
        _ => None,
    }).collect();
    assert_eq!(erased, [(put.key(), 2, false)], "one erase names both versions and ends nothing visible");
}

#[test]
fn an_erase_by_unit_erases_exactly_the_versions_carrying_it_and_copies_held_versions() {
    let mut view = defined();
    let current = row(b"b", "bob", &[]);
    view.rows.insert((table(), current.key()), vec![current.clone()]);
    let erased_a = row(b"a", "ada", &[b"unit/subject"]);
    view.rows.insert((table(), erased_a.key()), vec![erased_a.clone()]);
    let version = carrying;
    view.unit_versions = vec![version(erased_a, 50), version(row(b"b", "old", &[b"unit/subject"]), 40)];
    let erase = Mutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(), permit: [1; 32], hold: Some(Hold { id: b"hold".to_vec(), at: rtdb_typed::submit::HoldAt::Place(b"home".to_vec()), on: [(b"unit/subject".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    });
    let BatchOutcome::Writes { writes, erasures, .. } = outcome(&view, &submit(vec![erase])) else { panic!("writes") };
    assert_eq!(erasures, vec![rtdb_typed::submit::erasure_id(Version(6), 0)]);
    let held = writes.iter().filter(|write| matches!(write, Write::Put { table, .. } if *table == legal_hold_definition().table)).count();
    assert_eq!(held, 2, "each erased version is held");
    let erased = |id: &[u8], at: i64, ends_visible| Write::Erase {
        table: table(), key: row_key(b"home", id), permit: [1; 32], units: [b"unit/subject".to_vec()].into(),
        versions: vec![VersionAt { system_from: Timestamp(at), version: 0, ordinal: 0 }], ends_visible, expiries: BTreeSet::new(),
    };
    assert!(writes.contains(&erased(b"a", 50, true)), "the visible version carrying the unit is erased, and the row reads absent");
    assert!(writes.contains(&erased(b"b", 40, false)), "an older version carrying the unit is erased alone");
    assert!(!writes.iter().any(|write| matches!(write, Write::Put { table: written, .. } if *written == table())),
        "no surviving version is put back: it was never erased");
}

#[test]
fn an_add_cannot_create_a_held_copy_attached_to_a_subject() {
    use rtdb_typed::submit::SubmitSite;

    let held = legal_hold_definition();
    let table = held.table.clone();
    let mut view = defined();
    view.definitions.insert(table.clone(), Defined::fresh(held));
    let add = BoundedAdd {
        table,
        column: "origin".to_owned(),
        units_on_create: [b"unit/subject".to_vec()].into(),
        ..counter(1, None)
    };
    let invalid = Refusal::InvalidMutation { mutation: 0 };
    let ordinary = submit(vec![Mutation::Add(add.clone())]);
    assert_eq!(decide(&view, &ordinary).unwrap_err(), invalid);

    let mut conditional = submit(vec![]);
    conditional.alternative = Some(Alternative {
        condition: Condition::Adds(BoundedAddGroup::new(vec![add]).unwrap()),
        on_false: vec![],
    });
    assert_eq!(decide(&view, &conditional).unwrap_err(), invalid.at(SubmitSite::Condition));
}

#[test]
fn a_hold_refuses_when_the_family_cut_is_unavailable() {
    let view = View { family_cut_unavailable: true, ..defined() };
    let erase = Mutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(),
        permit: [1; 32],
        hold: Some(Hold { id: b"hold".to_vec(), at: rtdb_typed::submit::HoldAt::Source, on: [(b"unit/subject".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    });
    assert_eq!(decide(&view, &submit(vec![erase])).unwrap_err(), Refusal::EvidenceUnavailable);
}

/// Unrun. A copy that a record ahead of the erase wrote counts once and is not written again, also where two erases of the
/// batch reach its version under one hold. A version whose held unit is closed counts as lost, whatever stands of it.
#[test]
fn an_erase_counts_the_copies_ahead_of_it_and_writes_the_others() {
    use rtdb_typed::submit::{CopyPresence, FamilyHoldVersion};
    use rtdb_value::unit_digest::held_unit;

    let (ada, bob) = (b"unit/ada".to_vec(), b"unit/bob".to_vec());
    let held = |unit: &[u8]| Mutation::Erase(EraseUnits {
        units: [unit.to_vec()].into(), permit: [1; 32],
        hold: Some(Hold { id: b"hold".to_vec(), at: rtdb_typed::submit::HoldAt::Source, on: [(unit.to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }), requested_at: None,
    });
    let mut view = defined();
    for (id, units, presence) in [
        (b"a", &[ada.as_slice(), &bob][..], CopyPresence::Present),
        (b"b", &[ada.as_slice()][..], CopyPresence::Present),
        (b"c", &[ada.as_slice()][..], CopyPresence::Absent),
    ] {
        view.family_versions.push(FamilyHoldVersion {
            source: carrying(row(id, "a row", units), 50), database: rtdb_value::coord::DatabaseId([9; 16]), label_column: None, presence,
        });
    }
    let judged = |ops: Vec<Mutation>| {
        let BatchOutcome::Writes { writes, held_losses, copies_ahead, .. } = outcome(&view, &submit(ops)) else { panic!("writes") };
        let put = writes.iter().filter(|write| matches!(write, Write::Put { table, .. } if table.is_legal_hold())).count();
        let copies: Vec<_> = held_losses.values().map(|losses| losses.copies()).collect();
        let lost: u64 = held_losses.values().flat_map(|losses| losses.lines()).map(|line| line.versions).sum();
        (put, copies, copies_ahead, lost)
    };
    assert_eq!(judged(vec![held(&ada)]), (1, vec![3], 2, 0));
    assert_eq!(judged(vec![held(&ada), held(&bob)]), (1, vec![3, 0], 2, 0));
    let takes = Mutation::Erase(EraseUnits { units: [bob.clone(), held_unit(&bob)].into(), permit: [1; 32], hold: None, requested_at: None });
    assert_eq!(judged(vec![held(&ada), takes]), (1, vec![2, 0], 1, 1), "the register then sees one copy too many, and nothing closes");
}

/// Unrun. The copies under a hold are exactly the versions that carry one of its units. Two holds of one batch each get the
/// versions of their own, and one that both are on is filed under both.
#[test]
fn a_hold_copies_the_versions_that_carry_its_units_and_no_other() {
    use rtdb_typed::submit::CopyPresence;

    let (person, one, two) = (b"unit/person".to_vec(), b"unit/one".to_vec(), b"unit/two".to_vec());
    let rows = [(b"a", &[person.as_slice(), &one][..]), (b"b", &[person.as_slice(), &two][..]), (b"c", &[person.as_slice()][..]), (b"d", &[person.as_slice(), &one, &two][..])];
    let mut own = defined();
    let mut family = defined();
    let mut ahead = defined();
    for (id, units) in rows {
        let source = row(id, "a row", units);
        own.rows.insert((table(), source.key()), vec![source.clone()]);
        own.unit_versions.push(carrying(source.clone(), 50));
        // The record ahead of the erase has the copies of the versions that a hold covers, by the same rule.
        for (view, presence) in [(&mut family, CopyPresence::Absent), (&mut ahead, if units.len() > 1 { CopyPresence::Present } else { CopyPresence::Absent })] {
            view.family_versions.push(rtdb_typed::submit::FamilyHoldVersion {
                source: carrying(source.clone(), 50), database: rtdb_value::coord::DatabaseId([9; 16]), label_column: None, presence,
            });
        }
    }
    let held = |id: &[u8], on: &[(&[u8], HeldUnit)]| Mutation::Erase(EraseUnits {
        units: [person.clone()].into(), permit: [1; 32], requested_at: None,
        hold: Some(Hold { id: id.to_vec(), at: rtdb_typed::submit::HoldAt::Source, on: on.iter().map(|(unit, held)| (unit.to_vec(), *held)).collect(), rows: [].into() }),
    });
    let ops = || vec![
        held(b"first", &[(one.as_slice(), HeldUnit::Stands), (b"unit/gone".as_slice(), HeldUnit::MayBeGone)]), held(b"second", &[(two.as_slice(), HeldUnit::Stands)]),
    ];
    for (view, copies_written, standing) in [(&own, 4, 0), (&family, 4, 0), (&ahead, 0, 4)] {
        let BatchOutcome::Writes { writes, held_losses, copies_ahead, .. } = outcome(view, &submit(ops())) else { panic!("writes") };
        let copied: Vec<_> = writes.iter().filter_map(|write| match write {
            Write::Put { table, row } if table.is_legal_hold() => Some((row.columns["hold"].clone(), row.columns["source_id"].clone())),
            _ => None,
        }).collect();
        assert_eq!((copied.len(), copies_ahead), (copies_written, standing));
        if copies_written > 0 {
            let expected = [(b"first".to_vec(), b"a"), (b"first".to_vec(), b"d"), (b"second".to_vec(), b"b"), (b"second".to_vec(), b"d")]
                .map(|(hold, source)| (Value::Id(hold), Value::Id(source.to_vec())));
            assert_eq!(copied, expected, "exactly the versions that carry a unit of each hold");
        }
        let told: Vec<_> = held_losses.values().map(|losses| (losses.copies(), losses.outside(), losses.unfound().to_vec(), losses.lines().len())).collect();
        assert_eq!(told, [(2, 2, vec![0], 0), (2, 2, vec![], 0)], "the first hold's unit at place 0 is carried by nothing");
    }
    let erased = |view: &View| {
        let BatchOutcome::Writes { writes, .. } = outcome(view, &submit(ops())) else { panic!("writes") };
        writes.iter().filter(|write| matches!(write, Write::Erase { .. })).count()
    };
    assert_eq!(erased(&own), rows.len(), "a version without a copy goes in the same commit");
}

/// Unrun. A record that the hold names is copied without a unit of the hold, and only in the table that the hold names it in.
#[test]
fn a_hold_copies_every_version_of_a_record_that_it_names() {
    let mut view = defined();
    for id in [b"a", b"b"] {
        let source = row(id, "a row", &[b"unit/person"]);
        view.rows.insert((table(), source.key()), vec![source.clone()]);
        view.unit_versions.push(carrying(source, 50));
    }
    let erase = |rows: &[(TableName, &[u8])]| submit(vec![Mutation::Erase(EraseUnits {
        units: [b"unit/person".to_vec()].into(), permit: [1; 32], requested_at: None,
        hold: Some(Hold {
            id: b"hold".to_vec(), at: rtdb_typed::submit::HoldAt::Source, on: [(b"unit/row".to_vec(), HeldUnit::MayBeGone)].into(),
            rows: rows.iter().map(|(table, id)| (table.clone(), id.to_vec())).collect(),
        }),
    })]);
    let other = TableName::new("app", "another").unwrap();
    for (rows, copied) in [(vec![], vec![]), (vec![(table(), &b"a"[..])], vec![b"a".to_vec()]), (vec![(other, &b"a"[..])], vec![])] {
        let BatchOutcome::Writes { writes, held_losses, .. } = outcome(&view, &erase(&rows)) else { panic!("writes") };
        let sources: Vec<_> = writes.iter().filter_map(|write| match write {
            Write::Put { table, row } if table.is_legal_hold() => Some(row.columns["source_id"].clone()),
            _ => None,
        }).collect();
        assert_eq!(sources, copied.iter().cloned().map(Value::Id).collect::<Vec<_>>());
        assert_eq!(held_losses[&0].outside(), 2 - copied.len() as u64);
    }
    for named in [(table(), &b""[..]), (TableName::new("sys", "held").unwrap(), &b"a"[..])] {
        assert_eq!(decide(&view, &erase(&[named])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    }
}

/// Unrun. A unit that is told to stand and that no closed version carries refuses the erase, and an unmarked one does not.
#[test]
fn a_held_unit_that_stands_and_is_not_found_refuses_the_erase() {
    let mut view = defined();
    let source = row(b"a", "a row", &[b"unit/person", b"unit/row"]);
    view.rows.insert((table(), source.key()), vec![source.clone()]);
    view.unit_versions.push(carrying(source, 50));
    let erase = |on: &[(&[u8], HeldUnit)]| submit(vec![Mutation::Erase(EraseUnits {
        units: [b"unit/person".to_vec()].into(), permit: [1; 32], requested_at: None,
        hold: Some(Hold { id: b"hold".to_vec(), at: rtdb_typed::submit::HoldAt::Source, on: on.iter().map(|(unit, held)| (unit.to_vec(), *held)).collect(), rows: [].into() }),
    })]);
    let standing = [(b"unit/file".as_slice(), HeldUnit::MayBeGone), (b"unit/moved".as_slice(), HeldUnit::Stands), (b"unit/row".as_slice(), HeldUnit::Stands)];
    assert_eq!(decide(&view, &erase(&standing)).unwrap_err(), Refusal::HoldUnfound { mutation: 0, places: vec![1] });
    let gone = standing.map(|(unit, _)| (unit, HeldUnit::MayBeGone));
    let BatchOutcome::Writes { held_losses, .. } = outcome(&view, &erase(&gone)) else { panic!("writes") };
    assert_eq!((held_losses[&0].copies(), held_losses[&0].unfound()), (1, &[0, 1][..]));

    let (held, source_unit) = (rtdb_value::unit_digest::held_unit(b"unit/row"), rtdb_value::unit_digest::held_source(b"a"));
    let generation = rtdb_value::unit_digest::GenerationUnit { protection: [8; 32], generation: 1 }.to_unit();
    let hold = rtdb_typed::erase::hold_unit(b"hold");
    assert_eq!(decide(&view, &erase(&[])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 }, "a hold is on something");
    for unit in [held, source_unit, generation, hold] {
        assert_eq!(decide(&view, &erase(&[(b"unit/row".as_slice(), HeldUnit::Stands), (unit.as_slice(), HeldUnit::MayBeGone)])).unwrap_err(),
            Refusal::InvalidMutation { mutation: 0 });
    }
}

/// Two erases of one unit write its rows once. One that reaches the same version by another unit names it under that unit too.
#[test]
fn a_batch_names_an_erased_version_once_for_each_unit() {
    let (ada, bob) = (b"unit/ada".to_vec(), b"unit/bob".to_vec());
    let mut view = defined();
    let source = row(b"a", "a row", &[&ada, &bob]);
    view.rows.insert((table(), source.key()), vec![source.clone()]);
    view.unit_versions.push(carrying(source, 50));
    let erase = |unit: &[u8], permit| Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [permit; 32], hold: None, requested_at: None });
    let judged = |ops: Vec<Mutation>| {
        let BatchOutcome::Writes { writes, erasures, .. } = outcome(&view, &submit(ops)) else { panic!("writes") };
        let named: Vec<_> = writes.into_iter().filter_map(|write| match write {
            Write::Erase { permit, units, versions, ends_visible, .. } => Some((permit[0], units, versions.len(), ends_visible)),
            _ => None,
        }).collect();
        (named, erasures.len())
    };
    let first = (1, BTreeSet::from([ada.clone()]), 1, true);
    assert_eq!(judged(vec![erase(&ada, 1), erase(&ada, 2)]), (vec![first.clone()], 2));
    assert_eq!(judged(vec![erase(&ada, 1), erase(&bob, 2), erase(&ada, 3)]), (vec![first, (2, BTreeSet::from([bob]), 1, false)], 3));
}

#[test]
fn an_erase_counts_what_each_hold_loses_and_a_lift_counts_nothing() {
    use rtdb_typed::held_losses::{HeldLosses, LossKind};
    use rtdb_value::unit_digest::held_unit;

    let erase = |units: &[Vec<u8>], hold: Option<&[u8]>| Mutation::Erase(EraseUnits {
        units: units.iter().cloned().collect(), permit: [1; 32],
        hold: hold.map(|id| Hold { id: id.to_vec(), at: rtdb_typed::submit::HoldAt::Source, on: [(b"unit/ada".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    });
    let judged = |view: &View, ops: Vec<Mutation>| {
        let BatchOutcome::Writes { writes, held_losses, .. } = outcome(view, &submit(ops)) else { panic!("writes") };
        (writes, held_losses)
    };
    let lines = |losses: &HeldLosses| {
        assert_eq!((losses.counted().iter().copied().collect::<Vec<_>>(), losses.omitted()), (LossKind::ALL.to_vec(), 0));
        losses.lines().iter().map(|line| (line.kind, line.hold.as_bytes().to_vec(), line.versions)).collect::<Vec<_>>()
    };
    let (ada, bob) = (b"unit/ada".to_vec(), b"unit/bob".to_vec());
    let held = |hold: &[u8]| erase(std::slice::from_ref(&ada), Some(hold));
    let takes = erase(&[bob.clone(), held_unit(&bob)], None);
    let mut view = defined();
    for (id, units) in [(b"a", &[b"unit/ada".as_slice(), b"unit/bob"][..]), (b"b", &[b"unit/ada".as_slice()][..])] {
        let source = row(id, "a row", units);
        view.rows.insert((table(), source.key()), vec![source.clone()]);
        view.unit_versions.push(carrying(source, 50));
    }

    let missed = (LossKind::NotCopied, b"hold".to_vec(), 1);
    for (ops, holding) in [(vec![held(b"hold"), takes.clone()], 0), (vec![takes.clone(), held(b"hold")], 1)] {
        let (_, losses) = judged(&view, ops);
        assert_eq!(losses.keys().copied().collect::<Vec<_>>(), [0, 1], "every erase has its own counts");
        assert_eq!((lines(&losses[&holding]), lines(&losses[&(1 - holding)])), (vec![missed.clone()], Vec::new()));
    }

    let mut standing = view;
    let copies: Vec<_> = [b"first".as_slice(), b"second"].into_iter().flat_map(|hold| {
        let (writes, losses) = judged(&standing, vec![held(hold)]);
        assert!(lines(&losses[&0]).is_empty());
        writes.into_iter().filter_map(|write| match write {
            Write::Put { table, row } if table == legal_hold_definition().table => Some(row),
            _ => None,
        })
    }).collect();
    assert_eq!(copies.len(), 4);
    standing.unit_versions.clear();
    for copy in copies {
        standing.rows.insert((legal_hold_definition().table, copy.key()), vec![copy.clone()]);
        standing.unit_versions.push(UnitVersion { table: legal_hold_definition().table, ..carrying(copy, 60) });
    }
    let (_, losses) = judged(&standing, vec![takes.clone()]);
    assert_eq!(lines(&losses[&0]), [(LossKind::Removed, b"first".to_vec(), 1), (LossKind::Removed, b"second".to_vec(), 1)]);
    let lift = erase(&[rtdb_typed::erase::hold_unit(b"first")], None);
    let (_, losses) = judged(&standing, vec![lift.clone()]);
    assert!(lines(&losses[&0]).is_empty(), "a lift ends its own hold's copies");
    let (_, losses) = judged(&standing, vec![takes, lift]);
    assert_eq!(lines(&losses[&0]), [(LossKind::Removed, b"second".to_vec(), 1)]);
    assert!(lines(&losses[&1]).is_empty());
}

/// A copy that was written again stands under another unit. An older version of it can go without a loss of the hold.
#[test]
fn an_erase_counts_a_held_copy_as_removed_only_if_no_version_of_it_stands() {
    use rtdb_typed::held_losses::{HeldLosses, LossKind};

    let (old, new) = (b"unit/old".to_vec(), b"unit/new".to_vec());
    let erase = |unit: &[u8]| Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [1; 32], hold: None, requested_at: None });
    let held = legal_hold_definition().table;
    let copy = |id: &[u8], unit: &[u8]| Row {
        columns: [(rtdb_typed::erase::HOLD_ID.to_owned(), Value::Id(b"hold".to_vec()))].into(), ..row(id, "a copy", &[unit])
    };
    let mut view = defined();
    for (id, versions) in [(b"twice", &[old.as_slice(), &new][..]), (b"once.", &[old.as_slice()][..])] {
        for (at, unit) in versions.iter().enumerate() {
            let written = copy(id, unit);
            view.rows.insert((held.clone(), written.key()), vec![written.clone()]);
            view.unit_versions.push(UnitVersion { table: held.clone(), ..carrying(written, 50 + at as i64) });
        }
    }
    let removed = |ops: Vec<Mutation>| {
        let BatchOutcome::Writes { held_losses, .. } = outcome(&view, &submit(ops)) else { panic!("writes") };
        let of = |losses: &HeldLosses| losses.lines().iter().filter(|line| line.kind == LossKind::Removed).map(|line| line.versions).sum::<u64>();
        held_losses.values().map(of).collect::<Vec<_>>()
    };
    assert_eq!(removed(vec![erase(&old)]), [1], "the copy with a newer version stands, the other is gone");
    assert_eq!(removed(vec![erase(&new)]), [1], "an older version does not come back");
    assert_eq!(removed(vec![erase(&old), erase(&new)]), [1, 1]);
    assert_eq!(removed(vec![erase(&new), erase(&old), erase(&old)]), [1, 1, 0], "a copy is lost once");
}

#[test]
fn a_source_place_hold_copies_each_erased_version_at_its_own_place() {
    let mut view = defined();
    for place in [b"alpha".as_slice(), b"beta".as_slice()] {
        let mut source = row(b"a", "ada", &[b"unit/subject"]);
        source.place = place.to_vec();
        view.rows.insert((table(), source.key()), vec![source.clone()]);
        view.unit_versions.push(carrying(source, 50));
    }
    let erase = Mutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(),
        permit: [1; 32],
        hold: Some(Hold { id: b"hold".to_vec(), at: rtdb_typed::submit::HoldAt::Source, on: [(b"unit/subject".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    });
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![erase])) else { panic!("writes") };
    let copies = writes.iter().filter_map(|write| match write {
        Write::Put { table, row } if *table == legal_hold_definition().table => Some(row),
        _ => None,
    }).collect::<Vec<_>>();
    assert_eq!(copies.len(), 2);
    assert_eq!(copies.iter().map(|row| row.place.as_slice()).collect::<BTreeSet<_>>(),
        BTreeSet::from([b"alpha".as_slice(), b"beta".as_slice()]));
    let source_of = |copy: &Row| {
        let Value::Id(source) = &copy.columns["source_id"] else { panic!("a source id") };
        source.clone()
    };
    for row in copies {
        assert_eq!(row.columns["source_place"], Value::Binary(row.place.clone()));
        assert_eq!(row.units, BTreeSet::from([
            rtdb_typed::erase::hold_unit(b"hold"), rtdb_value::unit_digest::held_unit(b"unit/subject"),
            rtdb_value::unit_digest::held_source(&source_of(row)),
        ]));
        assert_eq!(row.expires, None);
    }
    assert_eq!(writes.iter().filter(|write| matches!(write, Write::Erase { .. })).count(), 2);
}

#[test]
fn an_erase_that_names_a_held_unit_leaves_no_copy_of_its_versions_in_either_order() {
    use rtdb_value::unit_digest::held_unit;

    let mut view = defined();
    let shared = row(b"a", "ada and bob", &[b"unit/ada", b"unit/bob"]);
    let own = row(b"b", "ada", &[b"unit/ada"]);
    for source in [&shared, &own] {
        view.rows.insert((table(), source.key()), vec![source.clone()]);
        view.unit_versions.push(carrying(source.clone(), 50));
    }
    let erase = |units: &[Vec<u8>], hold: Option<&[u8]>| Mutation::Erase(EraseUnits {
        units: units.iter().cloned().collect(), permit: [1; 32],
        hold: hold.map(|id| Hold { id: id.to_vec(), at: rtdb_typed::submit::HoldAt::Source, on: [(b"unit/ada".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    });
    let (ada, bob) = (b"unit/ada".to_vec(), b"unit/bob".to_vec());
    let copied = |view: &View, ops: Vec<Mutation>| {
        let BatchOutcome::Writes { writes, .. } = outcome(view, &submit(ops)) else { panic!("writes") };
        writes.into_iter().filter_map(|write| match write {
            Write::Put { table, row } if table == legal_hold_definition().table => Some(row.columns["source_id"].clone()),
            _ => None,
        }).collect::<Vec<_>>()
    };
    let (both, one) = (vec![Value::Id(b"a".to_vec()), Value::Id(b"b".to_vec())], vec![Value::Id(b"b".to_vec())]);

    // An erase of the other person that names the plain unit alone leaves the copy to the hold.
    let held = erase(std::slice::from_ref(&ada), Some(b"hold"));
    let leaves = erase(std::slice::from_ref(&bob), None);
    assert_eq!(copied(&view, vec![held.clone()]), both);
    assert_eq!(copied(&view, vec![held.clone(), leaves.clone()]), both);
    assert_eq!(copied(&view, vec![leaves, held.clone()]), both);

    // One that names the held unit too takes the shared version from the hold, and the held erase still goes on.
    let takes = erase(&[bob.clone(), held_unit(&bob)], None);
    assert_eq!(copied(&view, vec![held.clone(), takes.clone()]), one);
    assert_eq!(copied(&view, vec![takes, held.clone()]), one);
    view.erased.insert(held_unit(&bob));
    assert_eq!(copied(&view, vec![held]), one, "the erase that took it came first");

    let contradictory = erase(&[ada.clone(), held_unit(&ada)], Some(b"hold"));
    let alone = erase(&[ada, held_unit(&bob)], None);
    // The unit of a record finds its copies, and no erase takes them by it.
    let record = erase(&[rtdb_value::unit_digest::held_source(b"a")], None);
    for refused in [contradictory, alone, record] {
        assert_eq!(decide(&view, &submit(vec![refused])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    }
}

#[test]
fn a_table_of_series_declares_no_domain() {
    let samples = |domain| Mutation::Define(TableDef {
        table: TableName::new("app", "samples").unwrap(), valid_mode: rtdb_typed::model::ValidMode::Instant, expires: false,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(), indexes: vec![], place_by: None, domain,
    });
    let domain = rtdb_value::domain::DomainDecl { name: rtdb_value::domain::DomainName::new("samples").unwrap(), partition: None };
    assert_eq!(decide(&defined(), &submit(vec![samples(Some(domain))])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    assert!(decide(&defined(), &submit(vec![samples(None)])).is_ok());
}

#[test]
fn a_copy_of_a_row_at_the_unit_limit_is_admitted_and_an_ordinary_row_carries_no_held_unit() {
    use rtdb_typed::{judge::held_copy, model::MAX_ROW_UNITS};
    use rtdb_value::unit_digest::{held_source, held_unit};

    let units: Vec<Vec<u8>> = (0..MAX_ROW_UNITS).map(|id| (id as u64).to_be_bytes().to_vec()).collect();
    let source = row(b"a", "wide", &units.iter().map(Vec::as_slice).collect::<Vec<_>>());
    let hold = Hold { id: b"hold".to_vec(), at: rtdb_typed::submit::HoldAt::Source, on: [(b"unit/subject".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() };
    let copy = held_copy(&hold, &carrying(source.clone(), 50), &source, &BTreeSet::new(), None);
    assert_eq!(copy.units.len(), MAX_ROW_UNITS + 2, "beside them the units of its hold and of its record");
    copy.conforms(&legal_hold_definition()).unwrap();

    for reserved in [held_unit(b"unit/ada"), held_source(b"a")] {
        let put = put_in(b"b", &[reserved.as_slice()]);
        assert_eq!(decide(&defined(), &submit(vec![put])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    }
}

#[test]
fn a_put_of_a_copy_carries_the_unit_of_the_record_that_its_image_and_its_row_name() {
    use rtdb_value::unit_digest::held_source;

    let held = legal_hold_definition();
    let mut view = defined();
    view.definitions.insert(held.table.clone(), Defined::fresh(held.clone()));
    let source = row(b"a", "ada", &[b"unit/ada"]);
    let hold = Hold { id: b"hold".to_vec(), at: rtdb_typed::submit::HoldAt::Source, on: [(b"unit/ada".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() };
    let copy = rtdb_typed::judge::held_copy(&hold, &carrying(source.clone(), 50), &source, &BTreeSet::new(), None);
    assert_eq!(copy.units, rtdb_typed::erase::held_attachments(b"hold", &source));
    let put = |copy: Row| submit(vec![Mutation::Put { table: held.table.clone(), row: PutRow {
        bound_debits: Default::default(), id: copy.id, place: copy.place, units: copy.units, valid_from: None, valid_to: None, expires: None,
        columns: copy.columns.into_iter().map(|(name, value)| (name, Term::Value(value))).collect(),
    } }]);
    assert!(decide(&view, &put(copy.clone())).is_ok());

    let mut unnamed = copy.clone();
    unnamed.units.remove(&held_source(b"a"));
    let mut misnamed = unnamed.clone();
    misnamed.units.insert(held_source(b"b"));
    let mut other = copy;
    other.columns.insert("source_id".into(), Value::Id(b"b".to_vec()));
    for refused in [unnamed, misnamed, other] {
        assert_eq!(decide(&view, &put(refused)).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    }
}

#[test]
fn a_typed_visibility_declaration_requires_a_binary_column_or_the_intrinsic_place() {
    let define = |column: &str| Mutation::DefineGoverned {
        def: def(), visibility: rtdb_value::labels::Visibility { column: column.into() },
    };
    for column in ["owner", "missing"] {
        assert_eq!(decide(&View::default(), &submit(vec![define(column)])).unwrap_err(),
            Refusal::InvalidMutation { mutation: 0 });
    }
    let BatchOutcome::Writes { writes, .. } = outcome(&View::default(), &submit(vec![define("_place")]))
        else { panic!("writes") };
    assert!(matches!(&writes[..], [Write::Define { visibility: Some(visibility), .. }] if visibility.column == "_place"));
}

#[test]
fn a_put_carrying_more_than_sixty_four_units_refuses_and_sixty_four_write() {
    let units = |count: usize| (0..count).map(|unit| {
        let mut id = vec![0; 16];
        id[15] = u8::try_from(unit).unwrap();
        id
    }).collect();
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
    let erase = Mutation::Erase(EraseUnits { units: [b"unit/subject".to_vec()].into(), permit: [1; 32], hold: None, requested_at: None });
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
        indexes: vec![rtdb_typed::model::IndexDef {
            name: "by_part".to_owned(), kind: rtdb_typed::model::IndexKind::Ordered { columns: vec!["part".to_owned()] },
        }],
        valid_mode: false.into(),
        expires: false,
        place_by: None,
        domain: None,
    };
    let BatchOutcome::Writes { writes, .. } = outcome(&View::default(), &submit(vec![Mutation::Define(parts.clone())])) else { panic!("writes") };
    assert!(matches!(&writes[0], Write::Define { lineage: Lineage::Fresh, .. }));
    assert_eq!(decide(&View::default(), &submit(vec![Mutation::Define(rtdb_typed::model::legal_hold_definition())])).unwrap_err(),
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
    assert_eq!(decide(&view, &batch).unwrap_err(), Refusal::AssertFailed { guard: 0, competitor: Some(5) });
    batch.guards = vec![Guard::Absent { predicate: part_in(&[b"p2"]) }];
    assert!(matches!(decide(&view, &batch), Ok(Resolution::Validated { .. })));
}

#[test]
fn an_indexed_table_writes_only_rows_and_an_evolving_definition_drops_an_index_at_once() {
    let mut indexed = def();
    indexed.indexes = vec![rtdb_typed::model::IndexDef {
        name: "by_owner".to_owned(), kind: rtdb_typed::model::IndexKind::Ordered { columns: vec!["owner".to_owned()] },
    }];
    let mut view = View { definitions: [(table(), Defined::fresh(indexed.clone()))].into(), ..View::default() };
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![put(b"a", "ada")])) else { panic!("writes") };
    assert_eq!(writes, vec![Write::Put { table: table(), row: row(b"a", "ada", &[]) }], "an index entry is derived where the write is staged");

    let erased = row(b"b", "old", &[b"unit/subject"]);
    view.rows.insert((table(), erased.key()), vec![erased.clone()]);
    view.unit_versions = vec![carrying(erased, 50)];
    let erase = Mutation::Erase(EraseUnits { units: [b"unit/subject".to_vec()].into(), permit: [1; 32], hold: None, requested_at: None });
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![erase])) else { panic!("writes") };
    assert!(writes.iter().all(|write| matches!(write, Write::Erase { .. })), "an erase masks the entries of the versions it erases");

    let drop = Mutation::DropTable { table: table(), permit: [4; 32] };
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![drop])) else { panic!("writes") };
    assert_eq!(writes, vec![Write::Drop(table())]);

    let mut removed = indexed;
    removed.indexes.clear();
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![Mutation::Define(removed)])) else { panic!("writes") };
    assert!(matches!(writes.as_slice(), [Write::Define { lineage: Lineage::Evolves { .. }, .. }]), "a removed index's sections are no longer read");
}

fn by_owner(columns: &[&str]) -> rtdb_typed::model::IndexDef {
    rtdb_typed::model::IndexDef {
        name: "by_owner".to_owned(),
        kind: rtdb_typed::model::IndexKind::Ordered { columns: columns.iter().map(|column| (*column).to_owned()).collect() },
    }
}

fn staged_owner(columns: &[&str]) -> StagedIndex {
    StagedIndex {
        index: by_owner(columns), added_columns: Vec::new(), target_expires: false,
        owner: b"first".to_vec(), expires_at_micros: 200, seed: None,
    }
}

fn identity(index: &rtdb_typed::model::IndexDef) -> [u8; 32] {
    rtdb_typed::index_projection::projection(&def(), index, &[]).unwrap().identity()
}

#[test]
fn a_kept_total_define_admits_a_count_and_refuses_erasable_inputs() {
    use rtdb_typed::model::{IndexDef, IndexKind};
    let total = |group_by: Vec<String>, sums: Vec<String>, keeps_erased| IndexDef {
        name: "total".into(),
        kind: IndexKind::Total { group_by, sums, keeps_erased, overflow: Default::default(), on_expire: Default::default(), bound: None, },
    };
    for (group, sums) in [(vec!["owner".into()], Vec::new()), (Vec::new(), vec!["balance".into()])] {
        let mut table = def();
        table.indexes = vec![total(group, sums, true)];
        assert_eq!(decide(&View::default(), &submit(vec![Mutation::Define(table)])).unwrap_err(), Refusal::ErasedAggregateField);
    }
    let mut table = def();
    let kept = total(Vec::new(), Vec::new(), true);
    assert_ne!(identity(&kept), identity(&total(Vec::new(), Vec::new(), false)));
    table.indexes = vec![kept];
    assert!(matches!(outcome(&View::default(), &submit(vec![Mutation::Define(table)])), BatchOutcome::Writes { .. }));
}

#[test]
fn covered_totals_preserve_projection_and_validation_precedence() {
    use rtdb_typed::model::{IndexDef, IndexKind, OnExpire};
    let total = |name: &str, sum: &str, keeps_erased, on_expire| IndexDef {
        name: name.into(),
        kind: IndexKind::Total {
            group_by: vec!["owner".into()], sums: vec![sum.into()], keeps_erased,
            overflow: Default::default(), on_expire, bound: None,
        },
    };
    let declare = |indexes, uncovered: &[&str]| {
        let mut table = def();
        table.expires = true;
        table.indexes = indexes;
        Mutation::DefineWithCoverage {
            def: table, visibility: None,
            uncovered_fields: uncovered.iter().map(|name| (*name).to_owned()).collect(),
        }
    };
    let missing = total("invalid", "missing", true, OnExpire::Drop);
    let folded = total("folded", "balance", false, OnExpire::Fold);
    let refuse = |op| decide(&View::default(), &submit(vec![op])).unwrap_err();
    assert_eq!(refuse(declare(vec![missing.clone()], &[])), Refusal::InvalidMutation { mutation: 0 });
    for indexes in [
        vec![missing.clone(), folded.clone()],
        vec![folded.clone(), missing],
        vec![folded.clone()],
    ] {
        for names in [&["owner"][..], &["balance"][..]] {
            assert_eq!(refuse(declare(indexes.clone(), names)), Refusal::ErasedAggregateField);
        }
    }
    let complete = declare(vec![folded], &["owner", "balance"]);
    assert!(matches!(outcome(&View::default(), &submit(vec![complete])), BatchOutcome::Writes { .. }));
}

#[test]
fn a_decimal_total_define_admits_only_supported_measures_and_refuses_covered_carries() {
    use rtdb_typed::model::{IndexDef, IndexKind};
    let total = |ty, keeps_erased| {
        let mut def = def();
        def.columns.iter_mut().find(|column| column.name == "balance").unwrap().ty = ty;
        def.indexes = vec![IndexDef {
            name: "total".into(),
            kind: IndexKind::Total { group_by: Vec::new(), sums: vec!["balance".into()], keeps_erased, overflow: Overflow::Refuse, on_expire: Default::default(), bound: None, },
        }];
        Mutation::Define(def)
    };
    let decimal = ColumnType::Decimal { precision: 38, scale: 2 };
    assert!(matches!(outcome(&View::default(), &submit(vec![total(decimal.clone(), false)])), BatchOutcome::Writes { .. }));
    assert_eq!(decide(&View::default(), &submit(vec![total(decimal, true)])).unwrap_err(), Refusal::ErasedAggregateField);
    for unsupported in [ColumnType::Float64, ColumnType::Utf8, ColumnType::Decimal { precision: 39, scale: 2 }] {
        assert_eq!(decide(&View::default(), &submit(vec![total(unsupported, false)])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    }
}

fn stage_op(def: TableDef, owner: &[u8], expires_at_micros: i64) -> Mutation {
    Mutation::PrepareIndex { def, lease: StageLease { owner: owner.to_vec(), expires_at_micros } }
}

#[test]
fn an_unstaged_define_refuses_even_with_complete_sections() {
    let mut next = def();
    next.indexes = vec![by_owner(&["owner"])];
    assert_eq!(
        decide(&defined(), &submit(vec![Mutation::Define(next), put(b"a", "ada")])).unwrap_err(),
        Refusal::IndexBuilding { mutation: 0, coverage: SectionCoverage { held: 2, missing: 0, owners: 1 } },
    );
}

#[test]
fn stage_applies_with_its_batch_and_projects_added_columns_from_the_committed_schema() {
    let mut target = with_count(Some(Value::Int64(8)));
    target.indexes = vec![by_owner(&["count"])];
    let stage = stage_op(target.clone(), b"first", 200);
    let BatchOutcome::Writes { writes, .. } = outcome(&defined(), &submit(vec![stage, put(b"a", "ada")])) else { panic!("writes") };
    let mut expected = staged_owner(&["count"]);
    expected.added_columns = vec![target.column("count").unwrap().clone()];
    assert_eq!(writes, vec![
        Write::Define { def: def(), lineage: Lineage::Evolves { added: BTreeMap::new(), adds: BTreeSet::new(), staged: vec![expected], bounds: Default::default() }, visibility: None, uncovered_fields: Default::default() },
        Write::Put { table: table(), row: row(b"a", "ada", &[]) },
    ]);
}

#[test]
fn a_live_stage_is_renewed_by_its_owner_and_refuses_another_owner_until_expiry() {
    let mut target = def();
    target.indexes = vec![by_owner(&["owner"])];
    let mut held = staged_owner(&["owner"]);
    let mut view = defined();
    view.definitions.get_mut(&table()).unwrap().staged = vec![held.clone()];
    let other = stage_op(target.clone(), b"second", 220);
    assert_eq!(decide(&view, &submit(vec![other.clone()])).unwrap_err(), Refusal::StageHeld { mutation: 0, owner: b"first".to_vec() });
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![stage_op(target.clone(), b"first", 220)])) else { panic!("writes") };
    held.expires_at_micros = 220;
    assert!(matches!(writes.as_slice(), [Write::Define { lineage: Lineage::Evolves { staged, .. }, .. }] if staged.as_slice() == std::slice::from_ref(&held)));

    view.definitions.get_mut(&table()).unwrap().staged[0].expires_at_micros = 120;
    assert!(matches!(decide(&view, &submit(vec![Mutation::Define(target)])).unwrap_err(), Refusal::IndexBuilding { .. }));
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![other])) else { panic!("writes") };
    held.owner = b"second".to_vec();
    assert!(matches!(writes.as_slice(), [Write::Define { lineage: Lineage::Evolves { staged, .. }, .. }] if staged.as_slice() == std::slice::from_ref(&held)));
}

#[test]
fn an_expiry_nomination_ends_only_the_lease_it_names() {
    use rtdb_typed::submit::WindowSide;

    let mut held = staged_owner(&["owner"]);
    held.expires_at_micros = 120;
    let nomination = Submit::expire_index_stage(DATABASE_ID.bytes(), held.expiry(&table()).unwrap(), [0; 32]);
    let mut view = defined();
    view.definitions.get_mut(&table()).unwrap().staged = vec![held.clone()];

    assert_eq!(decide(&view, &nomination).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    let Resolution::Append(batch) = decide_with_principal(&view, SWEEP_PRINCIPAL, &nomination).unwrap() else {
        panic!("expired stage must be removed");
    };
    assert!(matches!(batch.outcome(), BatchOutcome::Writes { writes, .. }
        if matches!(writes.as_slice(), [Write::Define { lineage: Lineage::Evolves { staged, .. }, .. }] if staged.is_empty())));

    held.expires_at_micros = 200;
    view.definitions.get_mut(&table()).unwrap().staged = vec![held.clone()];
    assert!(matches!(decide_with_principal(&view, SWEEP_PRINCIPAL, &nomination).unwrap(), Resolution::Validated { .. }));
    let early = Submit::expire_index_stage(DATABASE_ID.bytes(), held.expiry(&table()).unwrap(), [0; 32]);
    assert_eq!(decide_with_principal(&view, SWEEP_PRINCIPAL, &early).unwrap_err(), Refusal::OutsideWindow(WindowSide::Early));
}

#[test]
fn a_second_schema_mutation_of_one_table_is_refused_at_its_ordinal() {
    let define = Mutation::Define(def());
    let stage = stage_op(def(), b"first", 200);
    for (first, second) in [(define.clone(), define.clone()), (define.clone(), stage.clone()), (stage.clone(), define), (stage.clone(), stage)] {
        assert_eq!(decide(&defined(), &submit(vec![first, put(b"a", "ada"), second])).unwrap_err(),
            Refusal::InvalidMutation { mutation: 2 });
    }
}

#[test]
fn the_conflicting_alternative_stage_names_its_own_mutation_site() {
    let mut batch = submit(vec![Mutation::Define(def())]);
    batch.alternative = Some(Alternative {
        condition: Condition::Guards(AssertionGroup::new(vec![Guard::Absent { predicate: owner_is("ada") }]).unwrap()),
        on_false: vec![stage_op(def(), b"first", 200)],
    });
    assert_eq!(decide(&defined(), &batch).unwrap_err(),
        Refusal::InvalidMutation { mutation: 0 }.at(rtdb_typed::submit::SubmitSite::Alternative));
}

#[test]
fn stage_requires_a_future_lease_with_an_owner_at_most_sixty_four_bytes() {
    for lease in [StageLease { owner: vec![1; 65], expires_at_micros: 200 }, StageLease { owner: Vec::new(), expires_at_micros: 120 }] {
        let stage = Mutation::PrepareIndex { def: def(), lease };
        assert_eq!(decide(&defined(), &submit(vec![stage])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    }
}

#[test]
fn preparing_the_active_definition_withdraws_only_the_named_owners_stages() {
    let mut view = defined();
    let ours = staged_owner(&["owner"]);
    let mut other = ours.clone();
    other.index.name = "another".into();
    other.owner = b"second".to_vec();
    view.definitions.get_mut(&table()).unwrap().staged = vec![ours, other.clone()];
    let cancel = submit(vec![stage_op(def(), b"first", 220), put(b"a", "ada")]);
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &cancel) else { panic!("writes") };
    assert!(matches!(writes.as_slice(), [
        Write::Define { def: active, lineage: Lineage::Evolves { staged, .. }, .. }, Write::Put { .. }
    ] if active == &def() && staged.as_slice() == std::slice::from_ref(&other)));

    other.index.name = "by_owner".into();
    view.definitions.get_mut(&table()).unwrap().staged = vec![other.clone()];
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &cancel) else { panic!("writes") };
    assert!(matches!(writes.first(), Some(Write::Define { lineage: Lineage::Evolves { staged, .. }, .. })
        if staged.as_slice() == std::slice::from_ref(&other)));
}

#[test]
fn an_identical_define_clears_omitted_stages() {
    let mut view = defined();
    view.definitions.get_mut(&table()).unwrap().staged = vec![staged_owner(&["owner"])];
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![Mutation::Define(def())])) else { panic!("writes") };
    assert!(matches!(writes.as_slice(), [Write::Define { lineage: Lineage::Evolves { staged, .. }, .. }] if staged.is_empty()));
}

#[test]
fn a_define_naming_a_staged_index_waits_for_its_backfill_then_commits_and_clears_the_stage() {
    let staged = Defined { def: def(), added: BTreeMap::new(), staged: vec![staged_owner(&["owner"])], bounds: Default::default(), uncovered_fields: Default::default() };
    let mut added = def();
    added.indexes = vec![by_owner(&["owner"])];
    let building = View {
        definitions: [(table(), staged.clone())].into(), building: [identity(&by_owner(&["owner"]))].into(), ..View::default()
    };
    assert_eq!(decide(&building, &submit(vec![Mutation::Define(added.clone())])).unwrap_err(), Refusal::IndexBuilding { mutation: 0, coverage: SectionCoverage { held: 2, missing: 1, owners: 1 } });
    let covered = View { definitions: [(table(), staged)].into(), ..View::default() };
    let BatchOutcome::Writes { writes, .. } = outcome(&covered, &submit(vec![Mutation::Define(added.clone()), put(b"a", "ada")])) else { panic!("writes") };
    assert_eq!(writes, vec![
        Write::Define { def: added, lineage: Lineage::Evolves { added: BTreeMap::new(), adds: BTreeSet::new(), staged: Vec::new(), bounds: Default::default() }, visibility: None, uncovered_fields: Default::default() },
        Write::Put { table: table(), row: row(b"a", "ada", &[]) },
    ]);
}

#[test]
fn a_staged_index_is_maintained_beside_the_declared_ones_once_per_projection() {
    let mut indexed = def();
    indexed.indexes = vec![by_owner(&["owner"])];
    let defined = Defined { def: indexed, added: BTreeMap::new(), staged: vec![staged_owner(&["owner"]), staged_owner(&["owner", "balance"])], bounds: Default::default(), uncovered_fields: Default::default() };
    let maintained: Vec<[u8; 32]> = rtdb_typed::index_projection::maintained_keys(&defined, 3, 120).map(|(.., key)| key.identity).collect();
    assert_eq!(maintained, vec![identity(&by_owner(&["owner"])), identity(&by_owner(&["owner", "balance"]))]);
    let expired: Vec<_> = rtdb_typed::index_projection::maintained_keys(&defined, 3, 200).map(|(.., key)| key.identity).collect();
    assert_eq!(expired, vec![identity(&by_owner(&["owner"]))]);
}

fn with_count(backfill: Option<Value>) -> TableDef {
    let mut next = def();
    next.columns.push(ColumnDef { name: "count".to_owned(), ty: ColumnType::Int64, nullable: false, backfill });
    next
}

#[test]
fn an_evolving_definition_adds_its_columns_at_the_batchs_position_and_keeps_earlier_ones() {
    let view = View { definitions: [(table(), Defined { def: def(), added: [("balance".to_owned(), 2)].into(), staged: Vec::new(), bounds: Default::default(), uncovered_fields: Default::default() })].into(), ..View::default() };
    let next = with_count(Some(Value::Int64(0)));
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![Mutation::Define(next.clone())])) else { panic!("writes") };
    assert_eq!(writes, vec![Write::Define {
        def: next, lineage: Lineage::Evolves { added: [("balance".to_owned(), 2)].into(), adds: ["count".to_owned()].into(), staged: Vec::new(), bounds: Default::default() },
        visibility: None,
        uncovered_fields: Default::default(),
    }]);
}

#[test]
fn a_redefine_changing_a_backfill_is_refused_and_one_omitting_it_keeps_it() {
    let view = View { definitions: [(table(), Defined { def: with_count(Some(Value::Int64(0))), added: [("count".to_owned(), 2)].into(), staged: Vec::new(), bounds: Default::default(), uncovered_fields: Default::default() })].into(), ..View::default() };
    assert_eq!(decide(&view, &submit(vec![Mutation::Define(with_count(Some(Value::Int64(1))))])).unwrap_err(),
        Refusal::IncompatibleDefinition { mutation: 0, table: table() });
    assert!(matches!(decide(&view, &submit(vec![Mutation::Define(with_count(None))])), Ok(Resolution::Validated { .. })));
}

fn placed_view() -> View {
    let placed = TableDef { place_by: Some(rtdb_typed::model::PlaceBy::place()), ..def() };
    View { definitions: [(table(), Defined::fresh(placed))].into(), ..View::default() }
}

#[test]
fn a_define_cannot_add_or_drop_a_tables_placement() {
    let placed = TableDef { place_by: Some(rtdb_typed::model::PlaceBy::place()), ..def() };
    assert_eq!(decide(&defined(), &submit(vec![Mutation::Define(placed.clone())])).unwrap_err(),
        Refusal::IncompatibleDefinition { mutation: 0, table: table() }, "an unplaced table cannot be placed later");
    assert_eq!(decide(&placed_view(), &submit(vec![Mutation::Define(def())])).unwrap_err(),
        Refusal::IncompatibleDefinition { mutation: 0, table: table() }, "a placed table cannot be unplaced");
    assert!(matches!(decide(&placed_view(), &submit(vec![Mutation::Define(placed)])), Ok(Resolution::Validated { .. })));
}

#[test]
fn a_fresh_define_may_place_its_table_by_its_keys_place() {
    let placed = TableDef { place_by: Some(rtdb_typed::model::PlaceBy::place()), ..def() };
    let BatchOutcome::Writes { writes, .. } = outcome(&View::default(), &submit(vec![Mutation::Define(placed.clone())])) else { panic!("writes") };
    assert!(matches!(writes.as_slice(), [Write::Define { def, lineage: Lineage::Fresh, .. }] if *def == placed));
}

#[test]
fn a_column_added_after_a_put_to_its_table_in_the_same_batch_is_refused() {
    let ops = vec![put(b"a", "ada"), Mutation::Define(with_count(Some(Value::Int64(0))))];
    assert_eq!(decide(&defined(), &submit(ops)).unwrap_err(), Refusal::IncompatibleDefinition { mutation: 1, table: table() });
}

#[test]
fn a_batch_s_definitions_take_effect_at_its_start_so_a_put_then_define_of_one_table_is_refused_and_other_orders_are_unchanged() {
    let mut noted = def();
    noted.columns.push(ColumnDef { name: "note".to_owned(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    let ops = vec![put(b"a", "ada"), Mutation::Define(noted.clone())];
    assert_eq!(decide(&defined(), &submit(ops)).unwrap_err(), Refusal::IncompatibleDefinition { mutation: 1, table: table() });

    let ops = vec![Mutation::Define(noted), put(b"a", "ada")];
    let BatchOutcome::Writes { writes, .. } = outcome(&defined(), &submit(ops)) else { panic!("writes") };
    assert!(matches!(writes.as_slice(), [Write::Define { lineage: Lineage::Evolves { .. }, .. }, Write::Put { .. }]), "{writes:?}");

    let other = TableDef { table: TableName::new("app", "ledger").unwrap(), ..def() };
    let ops = vec![put(b"a", "ada"), Mutation::Define(other.clone())];
    let BatchOutcome::Writes { writes, .. } = outcome(&defined(), &submit(ops)) else { panic!("writes") };
    assert_eq!(writes, vec![
        Write::Put { table: table(), row: row(b"a", "ada", &[]) },
        Write::Define { def: other, lineage: Lineage::Fresh, visibility: None, uncovered_fields: Default::default() },
    ]);
}

fn put_in(id: &[u8], units: &[&[u8]]) -> Mutation {
    let Mutation::Put { table, mut row } = put(id, "ada") else { unreachable!("a put") };
    row.units = units.iter().map(|unit| unit.to_vec()).collect();
    Mutation::Put { table, row }
}

fn erase_of(unit: &[u8]) -> Mutation {
    Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [1; 32], hold: None, requested_at: None })
}

#[test]
fn no_mutation_names_an_entry_of_a_receipt_as_a_unit() {
    let entry = rtdb_fold_core::erasure::dependency::withheld();
    let removal = Mutation::Delete { table: table(), place: b"home".to_vec(), id: b"a".to_vec(), units: [entry.clone()].into() };
    for op in [erase_of(&entry), put_in(b"a", &[&entry]), removal] {
        assert_eq!(decide_with(&defined(), &submit(vec![put(b"b", "ada"), op])).unwrap_err(),
            Refusal::InvalidMutation { mutation: 1 });
    }
}

#[test]
fn a_put_carrying_a_unit_an_earlier_erase_closed_is_refused_naming_its_mutation_and_unit() {
    let view = View { erased: [b"unit/subject".to_vec()].into(), ..defined() };
    assert_eq!(
        decide(&view, &submit(vec![put(b"a", "ada"), put_in(b"b", &[b"unit/kept", b"unit/subject"])])).unwrap_err(),
        Refusal::Erased { mutation: 1, unit: b"unit/subject".to_vec() },
    );
}

#[test]
fn a_put_carrying_only_units_no_erase_closed_writes() {
    let view = View { erased: [b"unit/subject".to_vec()].into(), ..defined() };
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![put_in(b"a", &[b"unit/kept"])])) else { panic!("writes") };
    assert_eq!(writes, vec![Write::Put { table: table(), row: row(b"a", "ada", &[b"unit/kept"]) }]);
}

#[test]
fn a_batch_never_puts_a_unit_its_own_erase_closes_in_either_order() {
    for ops in [vec![erase_of(b"unit/subject"), put_in(b"a", &[b"unit/subject"])], vec![put_in(b"a", &[b"unit/subject"]), erase_of(b"unit/subject")]] {
        let put_at = ops.iter().position(|op| matches!(op, Mutation::Put { .. })).unwrap();
        assert_eq!(decide(&defined(), &submit(ops)).unwrap_err(), Refusal::Erased { mutation: put_at, unit: b"unit/subject".to_vec() });
    }
    assert!(matches!(decide(&defined(), &submit(vec![erase_of(b"unit/subject"), put_in(b"a", &[b"unit/kept"])])), Ok(Resolution::Append(_))),
        "a unit the batch does not erase is unaffected");
}

#[test]
fn a_predecessor_that_cannot_answer_for_a_unit_leaves_the_evidence_unavailable() {
    struct Unread(View);
    impl rtdb_typed::erase::ErasedUnits for Unread {
        fn is_erased(&self, _: &[u8]) -> rtdb_value::error::Result<bool> {
            Err(rtdb_value::error::Anomaly::from_code(crate::errors::NEED_READS, "unread"))
        }
    }
    impl Predecessor for Unread {
        fn generation_floor(&self, protection: &[u8; 32]) -> rtdb_typed::generation_floor::GenerationFloor { self.0.generation_floor(protection) }
        fn head(&self) -> Head { self.0.head() }
        fn label_column(&self, table: &TableName) -> Option<&str> { self.0.label_column(table) }
        fn receipt(&self, principal: &Digest, key: &rtdb_value::retry_identity::RetryIdentity) -> Result<Option<RetainedReceipt<Recorded>>, Refusal> { self.0.receipt(principal, key) }
        fn definition(&self, table: &TableName) -> Result<Option<&Defined>, Refusal> { self.0.definition(table) }
        fn row(&self, table: &TableName, id: &[u8]) -> Result<Option<Row>, Refusal> { self.0.row(table, id) }
        fn versions(&self, table: &TableName, id: &[u8]) -> Result<Cow<'_, [Row]>, Refusal> { self.0.versions(table, id) }
        fn expiry_version(&self, table: &TableName, id: &[u8], time: i64) -> Result<rtdb_index::projection::VersionId, Refusal> {
            self.0.expiry_version(table, id, time)
        }
        fn unique_holders(&self, read: &rtdb_typed::submit::UniqueRead) -> Result<u64, Refusal> { self.0.unique_holders(read) }
        fn scoped_holder(&self, read: &rtdb_typed::submit::ScopedHolderRead)
            -> Result<Option<(rtdb_typed::submit::ScopedHolder, Row)>, Refusal>
        {
            self.0.scoped_holder(read)
        }
        fn visible(&self, table: &TableName, predicate: &Predicate) -> Result<Vec<Cow<'_, Row>>, Refusal> { self.0.visible(table, predicate) }
        fn indexed_guard_selection(&self, predicate: &Predicate, since: Option<Version>) -> Result<&rtdb_typed::submit::IndexedGuardSelection, rtdb_typed::submit::IndexedGuardError> {
            self.0.indexed_guard_selection(predicate, since)
        }
        fn changes(&self, predicate: &Predicate, after: Version) -> Result<&TableChanges, ChangeError> { self.0.changes(predicate, after) }
        fn witness_conflict(&self, sealed: &[u8], time: Timestamp) -> Result<Option<Version>, WitnessError> { self.0.witness_conflict(sealed, time) }
        fn answer_conflict(&self, sealed: &[u8], recipe: &[u8], time: Timestamp) -> Result<Option<Version>, WitnessError> { self.0.answer_conflict(sealed, recipe, time) }
        fn unit_versions(&self) -> Result<&[UnitVersion], Refusal> { self.0.unit_versions() }
        fn family_hold_versions(&self, units: &BTreeSet<Vec<u8>>) -> Result<Vec<rtdb_typed::submit::FamilyHoldVersion>, Refusal> {
            self.0.family_hold_versions(units)
        }
        fn has_open_ancestor(&self) -> bool { self.0.has_open_ancestor() }
        fn coverage(&self, table: &TableName, identity: &[u8; 32]) -> Result<SectionCoverage, Refusal> { self.0.coverage(table, identity) }
        fn row_deadlines(&self, table: &TableName, key: Option<&[u8]>) -> Result<Vec<rtdb_typed::submit::HeldDeadline>, Refusal> {
            self.0.row_deadlines(table, key)
        }
        fn ended_deadlines(&self, table: &TableName, key: &[u8], erased: &[VersionAt]) -> Result<Vec<rtdb_typed::submit::HeldDeadline>, Refusal> {
            self.0.ended_deadlines(table, key, erased)
        }
        fn arm_observations_loaded(&self, _: rtdb_typed::submit::Branch) -> bool { true }
        fn global_generation(&self, _: &rtdb_typed::submit::GlobalRef) -> Option<Version> { None }
        fn binding_time(&self) -> rtdb_typed::erase::binding::BindingTime { Default::default() }
        fn binding_adoption(&self) -> Option<&rtdb_typed::erase::binding::AdoptionEvidence> { None }
        fn declared_reaction_keys(&self, _: &TableName) -> &[rtdb_typed::changes::DeclaredReactionKey] { &[] }
        fn erases_in_parts(&self) -> bool { false }
        fn row_ends(&self, table: &TableName, key: &[u8]) -> Result<rtdb_typed::submit::RowEnds, Refusal> { self.0.row_ends(table, key) }
        fn require_hold_destinations(&self, _: BTreeSet<Vec<u8>>) -> Result<(), Refusal> { Ok(()) }
    }
    assert_eq!(decide_with(&Unread(defined()), &submit(vec![put_in(b"a", &[b"missing-unit-id"])])).unwrap_err(), Refusal::EvidenceUnavailable);
    assert!(matches!(decide_with(&Unread(defined()), &submit(vec![put(b"a", "ada")])), Ok(Resolution::Append(_))), "a row without units reads no unit");
}

fn decide_with(view: &impl Predecessor, submit: &Submit) -> Result<Resolution, Refusal> {
    Judge::judge_at(view, &DecisionVisibility::unrestricted(), PRINCIPAL, submit, Timestamp(120), super::fingerprint, |_| Ok(Timestamp(120)))
}

#[test]
fn ordered_binding_blindly_attaches_one_incarnation_and_preserves_generation_units() {
    use rtdb_typed::erase::binding::{self, BindingDecision, BindingEvidence, BindingIntent, BindingRef, BoundUnit};
    use rtdb_value::{labels::{ReaderScope, WriteLabels}, unit_digest::GenerationUnit};

    let binding = BindingRef { place: b"singleton".to_vec(), subject: [42; 32],
        intent: BindingIntent::Propose(BoundUnit::new_dated(54, 0, [19; 10]).unwrap()) };
    let mut view = binding_view();
    let point = binding.point(54);
    view.bindings.insert(binding.key(), BindingEvidence::Vacant { point });
    let scope = ReaderScope::PublicOnly.for_decision().with_write_labels(WriteLabels::Only([binding.place.clone()].into()));
    let generation = GenerationUnit { protection: [8; 32], generation: 7 }.to_unit();
    let bound_put = |id: &[u8], binding: BindingRef| {
        let Mutation::Put { table, mut row } = put(id, "writer") else { unreachable!() };
        row.units.insert(generation.clone());
        Mutation::PutBound { table, row, bindings: vec![binding] }
    };
    let request = submit(vec![bound_put(b"a", binding.clone()), bound_put(b"b", binding.clone())]);
    let lease = rtdb_typed::generation_floor::GenerationLease::new(
        [1; 16], 4, Timestamp(121), [GenerationUnit { protection: [8; 32], generation: 7 }],
    ).unwrap();
    let judge = |view: &View, request: &Submit| Judge::admitted(request, SubmitJudge::judge_at_with_fences(
        view, &scope, rtdb_typed::client_write::admit(PRINCIPAL, request)?, Timestamp(120), super::fingerprint, |_| Ok(Timestamp(120)),
        None, None, lease.at(Timestamp(120)), || Ok(()),
    ));
    let Resolution::Append(batch) = judge(&view, &request).unwrap() else { panic!("expected bound puts") };
    let BatchOutcome::Writes { writes, bindings, .. } = batch.outcome() else { panic!("expected writes") };
    let [Write::Put { table: live, row: binding_row }, Write::Put { row: first, .. }, Write::Put { row: second, .. }] = writes.as_slice()
        else { panic!("one create and two carriers") };
    assert_eq!(*live, binding::table());
    let bytes = binding_row.units.first().unwrap();
    assert_eq!(binding_row.columns[binding::ISSUED], Value::Int64(6));
    assert_eq!(binding_row.columns[binding::SUBJECT], Value::Binary(binding.subject.to_vec()));
    assert_eq!(first.units, BTreeSet::from([bytes.clone(), generation.clone()]));
    assert_eq!(second.units, first.units);

    let unit = BoundUnit::from_bytes(bytes).unwrap();
    assert_eq!(unit, binding.intent.unit());
    assert_eq!(bindings.len(), 2);
    assert_eq!(bindings[0].point, point);
    assert_eq!(bindings[0].carrier.bytes.as_ref(), first.key().as_slice());
    assert_eq!(bindings[0].verdict, binding::CarrierBindingVerdict::Binding {
        decision: BindingDecision::Create(unit), adopted_from: None,
    });
    assert_eq!(bindings[1].point, point);
    assert_eq!(bindings[1].carrier.bytes.as_ref(), second.key().as_slice());
    assert_eq!(bindings[1].verdict, binding::CarrierBindingVerdict::Binding {
        decision: BindingDecision::Existing(unit), adopted_from: None,
    });
    let reserved = batch.clone().at_log_position(Version(10)).unwrap();
    assert!(matches!(reserved.outcome(), BatchOutcome::Writes { writes, .. }
        if matches!(&writes[0], Write::Put { row, .. } if row.columns[binding::ISSUED] == Value::Int64(10))));
    let exact = BindingRef { intent: BindingIntent::Existing(unit), ..binding.clone() };
    let retry = submit(vec![bound_put(b"c", exact.clone())]);
    view.bindings.insert(binding.key(), BindingEvidence::Live { point, unit });
    let Resolution::Append(batch) = judge(&view, &retry).unwrap() else { panic!("expected attached incumbent") };
    let BatchOutcome::Writes { writes, .. } = batch.outcome() else { panic!("expected writes") };
    assert!(matches!(writes.as_slice(), [Write::Put { table: carrier, row }] if *carrier == table() && row.units.contains(bytes)));

    view.bindings.insert(binding.key(), BindingEvidence::Vacant { point });
    assert_eq!(judge(&view, &retry).unwrap_err(), Refusal::BindingClosed {
        mutation: 0, binding_ref_index: 0, binding_ref: exact,
    });
}

#[test]
fn ordered_binding_creates_a_bound_counter_and_keeps_a_live_one_inside_its_unit() {
    use rtdb_typed::erase::binding::{self, BindingDecision, BindingEvidence, BindingIntent, BindingRef, BoundUnit};

    let unit = BoundUnit::new_dated(54, 0, [23; 10]).unwrap();
    let binding = BindingRef { place: b"singleton".to_vec(), subject: [42; 32], intent: BindingIntent::Propose(unit) };
    let mut view = binding_view();
    let point = binding.point(54);
    view.bindings.insert(binding.key(), BindingEvidence::Vacant { point });
    let created = BoundedAdd { units_on_create: [b"unit/subject".to_vec()].into(), bindings: vec![binding.clone()], ..counter(1, None) };
    let Resolution::Append(batch) = decide_with(&view, &submit(vec![Mutation::Add(created.clone())])).unwrap()
        else { panic!("a bound counter") };
    let BatchOutcome::Writes { writes, bindings, adds, .. } = batch.outcome() else { panic!("writes") };
    let [Write::Put { table: live, .. }, Write::Put { table: carrier, row }] = writes.as_slice()
        else { panic!("one binding and its counter") };
    assert_eq!((live, carrier), (&binding::table(), &table()));
    assert_eq!(row.units, BTreeSet::from([b"unit/subject".to_vec(), unit.bytes()]));
    assert_eq!(row.columns["balance"], Value::Int64(1));
    assert_eq!(adds.len(), 1);
    assert_eq!(bindings[0].carrier.bytes.as_ref(), row.key().as_slice());
    assert_eq!(bindings[0].verdict, binding::CarrierBindingVerdict::Binding {
        decision: BindingDecision::Create(unit), adopted_from: None,
    });

    // The bound is checked first, and a refused add orders no binding.
    assert_eq!(decide_with(&view, &submit(vec![Mutation::Add(BoundedAdd { delta: 11, ..created.clone() })])).unwrap_err(),
        Refusal::CounterBound { mutation: 0 });
    // A bound unit is never accepted as a raw creation unit.
    let raw = BoundedAdd { units_on_create: [unit.bytes()].into(), ..counter(1, None) };
    assert_eq!(decide_with(&view, &submit(vec![Mutation::Add(raw)])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    // A condition's add binds nothing.
    assert!(BoundedAddGroup::new(vec![created]).is_none());

    // A live counter in the unit moves under the incumbent, and even a zero delta writes its carrier.
    view.bindings.insert(binding.key(), BindingEvidence::Live { point, unit });
    let mut counted = counter_row(2, None);
    counted.units = BTreeSet::from([unit.bytes()]);
    view.rows.insert((table(), counted.key()), vec![counted.clone()]);
    let exact = BoundedAdd {
        bindings: vec![BindingRef { intent: BindingIntent::Existing(unit), ..binding.clone() }], ..counter(1, None)
    };
    for (delta, balance) in [(1, 3), (0, 2)] {
        let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![Mutation::Add(BoundedAdd { delta, ..exact.clone() })]))
            else { panic!("writes") };
        let [Write::Put { row, .. }] = writes.as_slice() else { panic!("the counter alone") };
        assert_eq!(row.units, counted.units);
        assert_eq!(row.columns["balance"], Value::Int64(balance));
    }

    // A live counter outside the unit would survive its erasure.
    let bare = Row { units: Default::default(), ..counted.clone() };
    view.rows.insert((table(), bare.key()), vec![bare]);
    assert_eq!(decide_with(&view, &submit(vec![Mutation::Add(exact.clone())])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });

    // A closed binding refuses the add, as it refuses a bound put.
    view.rows.insert((table(), counted.key()), vec![counted]);
    view.bindings.insert(binding.key(), BindingEvidence::Vacant { point });
    assert_eq!(decide_with(&view, &submit(vec![Mutation::Add(exact.clone())])).unwrap_err(), Refusal::BindingClosed {
        mutation: 0, binding_ref_index: 0, binding_ref: exact.bindings[0].clone(),
    });
}

#[test]
fn ordered_binding_does_not_read_an_unused_arm() {
    use rtdb_typed::erase::binding::{BindingIntent, BindingRef, BoundUnit};
    use rtdb_value::labels::WriteLabels;
    let view = binding_view();
    let Mutation::Put { table, row } = put(b"a", "writer") else { unreachable!() };
    let mut request = submit(vec![put(b"b", "selected")]);
    request.alternative = Some(Alternative {
        condition: Condition::Guards(AssertionGroup::new(vec![Guard::Absent { predicate: owner_is("absent") }]).unwrap()),
        on_false: vec![Mutation::PutBound { table, row, bindings: vec![BindingRef {
            place: b"unread".to_vec(), subject: [42; 32], intent: BindingIntent::Propose(BoundUnit::new_dated(54, 0, [3; 10]).unwrap()),
        }] }],
    });
    let visibility = DecisionVisibility::unrestricted().with_write_labels(WriteLabels::Only([b"home".to_vec()].into()));
    let Resolution::Append(batch) = Judge::judge_at(&view, &visibility, PRINCIPAL, &request,
        Timestamp(120), super::fingerprint, |_| Ok(Timestamp(120))).unwrap() else { panic!("expected selected put") };
    assert!(matches!(batch.outcome(), BatchOutcome::Writes { branch: Branch::Primary, writes, .. } if writes.len() == 1));
}

#[test]
fn ordered_binding_refuses_a_stale_proposal_before_reading_and_checks_every_dated_create() {
    use std::time::Duration;
    use rtdb_typed::erase::binding::{BindingEvidence, BindingIntent, BindingRef, BindingTime, BoundUnit};

    let mut view = binding_view();
    let fresh = BoundUnit::new_dated(54, 35_000, [1; 10]).unwrap();
    let stale = BoundUnit::new_dated(54, 34_999, [1; 10]).unwrap();
    let binding = BindingRef { place: b"point".to_vec(), subject: [42; 32], intent: BindingIntent::Propose(fresh) };
    let propose = |unit| {
        let Mutation::Put { table, row } = put(b"a", "writer") else { unreachable!() };
        submit(vec![Mutation::PutBound {
            table, row, bindings: vec![BindingRef { intent: BindingIntent::Propose(unit), ..binding.clone() }],
        }])
    };
    view.binding_time = BindingTime::new(Some(Timestamp(39_000_000)),
        Some((Timestamp(40_000_000), Duration::from_secs(12), Duration::from_secs(2))));
    assert_eq!(decide_with(&view, &propose(stale)).unwrap_err(),
        Refusal::BindingProposalExpired { mutation: 0, binding_ref_index: 0 });
    let point = binding.point(54);
    view.bindings.insert(binding.key(), BindingEvidence::Vacant { point });
    assert!(matches!(decide_with(&view, &propose(fresh)), Ok(Resolution::Append(_))));

    view.binding_time = BindingTime::new(Some(Timestamp(1_000_000)), None);
    let future = BoundUnit::new_dated(54, 6_001, [0; 10]).unwrap();
    assert_eq!(decide_with(&view, &propose(future)).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    view.binding_time = BindingTime::default();
    assert_eq!(decide_with(&view, &propose(BoundUnit::new_dated(54, 0, [1; 10]).unwrap())).unwrap_err(),
        Refusal::InvalidMutation { mutation: 0 });
    assert_eq!(decide_with(&view, &submit(vec![put_in(b"a", &[&fresh.bytes()])])).unwrap_err(),
        Refusal::InvalidMutation { mutation: 0 });
}

fn scoped(read: &[u8], write: &[u8]) -> DecisionVisibility {
    use rtdb_value::labels::{LabelScope, ReaderScope};

    ReaderScope::scoped(LabelScope { read: [read.to_vec()].into(), write: [write.to_vec()].into() }).for_decision()
}

fn judge_scoped(view: &View, visibility: &DecisionVisibility, request: &Submit) -> Result<Resolution, Refusal> {
    Judge::judge_at(view, visibility, PRINCIPAL, request, Timestamp(120), super::fingerprint, |_| Ok(Timestamp(120)))
}

fn id_is(id: &[u8]) -> Predicate {
    Predicate { filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(id.to_vec()) }), ..owner_is("ada") }
}

/// Unrun. An erase takes the label of a row, but not its place. A caller who reads each place that the guard names hears a
/// conflict. One who only writes a named place, or whose label was a column, hears that something there is unreadable.
#[test]
fn a_restricted_guard_hears_an_erase_only_at_places_that_its_caller_reads() {
    use rtdb_value::labels::{LabelScope, ReaderScope};

    let mut away = put(b"k9", "bob");
    let Mutation::Put { row, .. } = &mut away else { panic!("a put") };
    row.place = b"away".to_vec();
    let mut batch = submit(vec![put(b"k9", "bob"), away]);
    let mut guard = |column: &str, places: &[&[u8]], read: &[u8]| {
        let mut view = defined();
        view.label_columns.insert(table(), column.to_owned());
        view.changes.insert(table(), TableChanges { redacted: Some(Version(4)), ..TableChanges::default() });
        let predicate = Predicate { places: places.iter().map(|place| place.to_vec()).collect(), ..id_is(b"k9") };
        batch.guards = vec![Guard::Unchanged { predicate, since: 3 }];
        let write = [b"home".to_vec(), b"away".to_vec()].into();
        let visibility = ReaderScope::scoped(LabelScope { read: [read.to_vec()].into(), write }).for_decision();
        judge_scoped(&view, &visibility, &batch).unwrap_err()
    };
    assert_eq!(guard("_place", &[b"home"], b"home"), Refusal::AssertFailed { guard: 0, competitor: Some(4) });
    assert_eq!(guard("_place", &[b"home"], b"team"), Refusal::ProtectedRowUnreadable, "it writes the place and does not read it");
    assert_eq!(guard("_place", &[b"home", b"away"], b"home"), Refusal::ProtectedRowUnreadable, "it reads only one of the places");
    assert_eq!(guard("label", &[b"home"], b"home"), Refusal::ProtectedRowUnreadable, "the label went with the row");
}

#[test]
fn a_restricted_guard_beyond_readable_or_written_support_refuses_whatever_the_table_holds() {
    // X12: the caller writes k9 only, so whether a hidden row matches its guard is never disclosed.
    let view = |hidden: bool| {
        let mut view = defined();
        view.label_columns.insert(table(), "label".to_owned());
        let mut row = row(b"a", "ada", &[]);
        row.columns.insert("label".into(), Value::Binary(b"private".to_vec()));
        if hidden { view.rows.insert((table(), row.key()), vec![row.clone()]); }
        view.changes.insert(table(), TableChanges {
            images: if hidden { vec![(Version(4), row)] } else { Vec::new() },
            ..TableChanges::default()
        });
        view
    };
    let mut absent = submit(vec![put(b"k9", "bob")]);
    absent.guards = vec![Guard::Absent { predicate: owner_is("ada") }];
    let mut unchanged = absent.clone();
    unchanged.guards = vec![Guard::Unchanged { predicate: owner_is("ada"), since: 3 }];
    let mut pinned_elsewhere = absent.clone();
    pinned_elsewhere.guards = vec![Guard::Unchanged { predicate: id_is(b"a"), since: 3 }];
    let visibility = scoped(b"team", b"team");
    for request in [&absent, &unchanged, &pinned_elsewhere] {
        for hidden in [false, true] {
            assert_eq!(judge_scoped(&view(hidden), &visibility, request).unwrap_err(), Refusal::ProtectedRowUnreadable);
        }
    }
}

#[test]
fn a_write_needs_a_label_that_the_caller_may_write() {
    let labelled = |id: &[u8], label: Option<&[u8]>| {
        let Mutation::Put { table, mut row } = put(id, "ada") else { unreachable!() };
        if let Some(label) = label { row.columns.insert("label".into(), Term::Value(Value::Binary(label.to_vec()))); }
        Mutation::Put { table, row }
    };
    let removed = |id: &[u8]| Mutation::Delete { table: table(), place: b"home".to_vec(), id: id.to_vec(), units: Default::default() };
    let judged = |view: &View, write: &[u8], op: Mutation| judge_scoped(view, &scoped(b"other", write), &submit(vec![op]));
    let view = |column: &str| {
        let mut held = counter_row(5, None);
        held.columns.insert("label".into(), Value::Binary(b"other".to_vec()));
        let mut view = holding(held);
        view.definitions.get_mut(&table()).unwrap().def.columns.push(rtdb_typed::model::ColumnDef {
            name: "label".into(), ty: rtdb_typed::model::ColumnType::Binary, nullable: true, backfill: None,
        });
        view.label_columns.insert(table(), column.to_owned());
        view
    };

    let by_column = view("label");
    assert!(matches!(judged(&by_column, b"team", labelled(b"new", Some(b"team"))), Ok(Resolution::Append(_))));
    for label in [None, Some(b"".as_slice()), Some(b"other".as_slice())] {
        assert_eq!(judged(&by_column, b"team", labelled(b"new", label)).unwrap_err(), Refusal::ProtectedRowUnreadable);
    }
    // The caller reads the held row, whose label is `other`.
    for op in [removed(b"c"), Mutation::Add(counter(1, None))] {
        assert_eq!(judged(&by_column, b"team", op.clone()).unwrap_err(), Refusal::ProtectedRowUnreadable);
        assert!(matches!(judged(&by_column, b"other", op), Ok(Resolution::Append(_))));
    }

    // A put over the held row needs the label that it replaces, and may then change it.
    let relabel = || labelled(b"c", Some(b"team"));
    assert_eq!(judged(&by_column, b"team", relabel()).unwrap_err(), Refusal::ProtectedRowUnreadable);
    let both = rtdb_value::labels::ReaderScope::PublicOnly.for_decision()
        .with_write_labels(rtdb_value::labels::WriteLabels::Only([b"team".to_vec(), b"other".to_vec()].into()));
    assert!(matches!(judge_scoped(&by_column, &both, &submit(vec![relabel()])), Ok(Resolution::Append(_))));
    assert!(matches!(decide_with(&by_column, &submit(vec![relabel()])), Ok(Resolution::Append(_))));
    let mut ended = view("label");
    ended.rows.values_mut().flatten().for_each(|row| row.expires = Some(110));
    assert!(matches!(judged(&ended, b"team", relabel()), Ok(Resolution::Append(_))));

    let mut versioned = view("label");
    versioned.definitions.get_mut(&table()).unwrap().def.valid_mode = true.into();
    let retract = Mutation::Retract { table: table(), place: b"home".to_vec(), id: b"c".to_vec(), from: None, to: None, units: Default::default() };
    assert_eq!(judged(&versioned, b"team", retract.clone()).unwrap_err(), Refusal::ProtectedRowUnreadable);
    assert!(matches!(judged(&versioned, b"other", retract), Ok(Resolution::Append(_))));

    let by_place = view("_place");
    for op in [put(b"new", "ada"), removed(b"absent"), Mutation::Add(BoundedAdd { id: b"absent".to_vec(), ..counter(1, None) })] {
        assert_eq!(judged(&by_place, b"team", op).unwrap_err(), Refusal::ProtectedRowUnreadable);
    }
    assert!(matches!(judged(&by_place, b"home", put(b"new", "ada")), Ok(Resolution::Append(_))));
    let grouped = |adds| Submit {
        alternative: Some(Alternative { condition: Condition::Adds(BoundedAddGroup::new(adds).unwrap()), on_false: vec![] }), ..submit(vec![])
    };
    assert_eq!(judge_scoped(&by_place, &scoped(b"home", b"team"), &grouped(vec![counter(1, None)])).unwrap_err(),
        Refusal::ProtectedRowUnreadable);

    // A deadline ends its row, so an edit of one is judged as a delete is.
    let cancel = |id: &[u8]| {
        let Mutation::RowDeadline(mut deadline) = arm(id, 0) else { unreachable!() };
        deadline.edit = rtdb_history::row_deadline::Edit::Cancel { event_id: uuid::Uuid::from_u128(7) };
        Mutation::RowDeadline(deadline)
    };
    for op in [arm(b"c", 500), cancel(b"c")] {
        assert_eq!(judged(&by_column, b"team", op.clone()).unwrap_err(), Refusal::ProtectedRowUnreadable);
        assert!(matches!(judged(&by_column, b"other", op), Ok(Resolution::Append(_))));
    }
    for op in [arm(b"absent", 500), cancel(b"absent")] {
        assert_eq!(judged(&by_place, b"team", op).unwrap_err(), Refusal::ProtectedRowUnreadable);
    }
}

#[test]
fn a_governed_row_needs_a_label_whoever_writes_it() {
    let mut view = with_lifetime();
    view.definitions.get_mut(&table()).unwrap().def.columns.push(rtdb_typed::model::ColumnDef {
        name: "label".into(), ty: rtdb_typed::model::ColumnType::Binary, nullable: true, backfill: None,
    });
    let labelled = |label: Option<Value>| {
        let Mutation::Put { table, mut row } = put(b"a", "ada") else { unreachable!() };
        if let Some(label) = label { row.columns.insert("label".into(), Term::Value(label)); }
        Mutation::Put { table, row }
    };
    let unlabelled = [None, Some(Value::Null), Some(Value::Binary(Vec::new()))].map(labelled);
    let second = |op: &Mutation| {
        let Mutation::Put { table, mut row } = labelled(Some(Value::Binary(b"team".to_vec()))) else { unreachable!() };
        row.id = b"first".to_vec();
        submit(vec![Mutation::Put { table, row }, op.clone()])
    };
    let created = Mutation::Add(counter(1, None));
    let grouped = Submit {
        alternative: Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![counter(1, None)]).unwrap()), on_false: vec![],
        }),
        ..submit(vec![])
    };
    for op in unlabelled.iter().chain([&created]) {
        assert!(matches!(decide(&view, &submit(vec![op.clone()])), Ok(Resolution::Append(_))), "no column governs the table");
    }
    view.label_columns.insert(table(), "label".to_owned());
    for op in unlabelled.iter().chain([&created]) {
        assert_eq!(decide(&view, &second(op)).unwrap_err(), Refusal::InvalidMutation { mutation: 1 });
    }
    assert_eq!(decide(&view, &grouped).unwrap_err(),
        Refusal::InvalidMutation { mutation: 0 }.at(rtdb_typed::submit::SubmitSite::Condition));

    // A row stored without a label can be deleted and replaced by a row with one. An edit that keeps it without is refused.
    let stored = counter_row(5, None);
    view.rows.insert((table(), stored.key()), vec![stored]);
    let removed = Mutation::Delete { table: table(), place: b"home".to_vec(), id: b"c".to_vec(), units: Default::default() };
    let Mutation::Put { table: named, mut row } = labelled(Some(Value::Binary(b"team".to_vec()))) else { unreachable!() };
    row.id = b"c".to_vec();
    for op in [removed, Mutation::Put { table: named, row }] {
        assert!(matches!(decide(&view, &submit(vec![op])), Ok(Resolution::Append(_))));
    }
    for op in [created, balance_delta(1)] {
        assert_eq!(decide(&view, &submit(vec![op])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    }
}

#[test]
fn a_change_to_a_definition_needs_a_caller_that_may_write_every_label() {
    let unlabelled = defined();
    let mut labelled = defined();
    labelled.label_columns.insert(table(), "_place".to_owned());
    let mut wider = def();
    wider.columns.push(ColumnDef { name: "note".into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    let governed = Mutation::DefineGoverned { def: def(), visibility: rtdb_value::labels::Visibility { column: "_place".into() } };
    let drop = Mutation::DropTable { table: table(), permit: [4; 32] };
    for (view, op) in [
        (&unlabelled, Mutation::Define(def())), (&unlabelled, Mutation::Define(wider.clone())), (&unlabelled, governed),
        (&unlabelled, drop.clone()), (&labelled, Mutation::Define(wider)), (&labelled, drop),
    ] {
        assert_eq!(judge_scoped(view, &scoped(b"home", b"home"), &submit(vec![op.clone()])).unwrap_err(), Refusal::ProtectedRowUnreadable);
        assert!(decide_with(view, &submit(vec![op])).is_ok());
    }
}

#[test]
fn a_guard_at_readable_places_is_judged_on_content() {
    let mut view = defined();
    view.label_columns.insert(table(), "_place".to_owned());
    view.rows.insert((table(), row(b"a", "ada", &[]).key()), vec![row(b"a", "ada", &[])]);
    let mut absent = submit(vec![put(b"b", "bob")]);
    absent.guards = vec![Guard::Absent { predicate: owner_is("ada") }];
    assert_eq!(judge_scoped(&view, &scoped(b"home", b"home"), &absent).unwrap_err(), Refusal::AssertFailed { guard: 0, competitor: Some(5) });
    assert_eq!(judge_scoped(&view, &scoped(b"elsewhere", b"home"), &absent).unwrap_err(), Refusal::ProtectedRowUnreadable);
    view.rows.clear();
    assert!(matches!(judge_scoped(&view, &scoped(b"home", b"home"), &absent), Ok(Resolution::Append(_))));
}

#[test]
fn a_guard_pinned_to_keys_the_request_writes_with_admitted_labels_may_disclose_them() {
    let view = |present: bool| {
        let mut view = defined();
        view.label_columns.insert(table(), "_place".to_owned());
        if present { view.rows.insert((table(), row(b"a", "ada", &[]).key()), vec![row(b"a", "ada", &[])]); }
        view
    };
    let mut written = submit(vec![put(b"a", "bob")]);
    written.guards = vec![Guard::Absent { predicate: id_is(b"a") }];
    let write_only = scoped(b"elsewhere", b"home");
    assert_eq!(judge_scoped(&view(true), &write_only, &written).unwrap_err(), Refusal::ProtectedRowUnreadable);
    assert!(matches!(judge_scoped(&view(false), &write_only, &written).unwrap(), Resolution::Append(_)));

    let mut other_arm = submit(vec![put(b"b", "bob")]);
    other_arm.guards = written.guards.clone();
    other_arm.alternative = Some(Alternative {
        condition: Condition::Adds(BoundedAddGroup::new(vec![counter(1, None)]).unwrap()),
        on_false: vec![put(b"a", "bob")],
    });
    assert_eq!(judge_scoped(&view(true), &write_only, &other_arm).unwrap_err(), Refusal::ProtectedRowUnreadable);

    let unauthorized = scoped(b"elsewhere", b"elsewhere");
    for present in [false, true] {
        assert_eq!(judge_scoped(&view(present), &unauthorized, &written).unwrap_err(), Refusal::ProtectedRowUnreadable);
    }
}

#[test]
fn a_written_key_guard_refuses_hidden_payloads_before_filtering() {
    let visibility = scoped(b"elsewhere", b"home");
    let predicate = id_is(b"a").and(owner_is("ada").filter.unwrap());
    for owner in ["ada", "bob"] {
        let hidden = row(b"a", owner, &[]);
        let mut view = defined();
        view.label_columns.insert(table(), "_place".to_owned());
        view.rows.insert((table(), hidden.key()), vec![hidden.clone()]);
        let mut written = submit(vec![put(b"a", "next")]);
        written.guards = vec![Guard::Absent { predicate: predicate.clone() }];
        assert_eq!(judge_scoped(&view, &visibility, &written).unwrap_err(), Refusal::ProtectedRowUnreadable);

        written.guards = vec![Guard::Unchanged { predicate: predicate.clone(), since: 3 }];
        view.changes.insert(table(), TableChanges { images: vec![(Version(4), hidden.clone())], ..Default::default() });
        assert_eq!(judge_scoped(&view, &visibility, &written).unwrap_err(), Refusal::ProtectedRowUnreadable);

        let expired = Row { expires: Some(110), ..hidden.clone() };
        view.changes.insert(table(), TableChanges { expiring: vec![expired], ..Default::default() });
        assert_eq!(judge_scoped(&view, &visibility, &written).unwrap_err(), Refusal::ProtectedRowUnreadable);

        view.definitions.get_mut(&table()).unwrap().def.valid_mode = (true).into();
        let present = Predicate { valid: ValidSelect::Present(100), ..predicate.clone() };
        written.guards = vec![Guard::Unchanged { predicate: present, since: 3 }];
        view.changes.insert(table(), TableChanges::default());
        let moved = Row { valid: ValidTime { from: 110, to: None }, ..hidden };
        view.rows.insert((table(), moved.key()), vec![moved]);
        assert_eq!(judge_scoped(&view, &visibility, &written).unwrap_err(), Refusal::ProtectedRowUnreadable);
    }
}

#[test]
fn a_written_key_guard_ignores_hidden_images_at_other_keys() {
    // X-B4: another row's hidden image at the guarded place neither conflicts with nor refuses the guard.
    let view = |other: bool| {
        let mut view = defined();
        view.label_columns.insert(table(), "_place".to_owned());
        view.changes.insert(table(), TableChanges {
            images: if other { vec![(Version(4), row(b"b", "bob", &[]))] } else { Vec::new() },
            ..TableChanges::default()
        });
        view
    };
    let mut written = submit(vec![put(b"a", "ada")]);
    written.guards = vec![Guard::Unchanged { predicate: id_is(b"a"), since: 3 }];
    for other in [false, true] {
        assert!(matches!(judge_scoped(&view(other), &scoped(b"elsewhere", b"home"), &written).unwrap(), Resolution::Append(_)));
    }
}

#[test]
fn ordered_binding_checks_all_selected_write_labels_before_disclosing_expiry() {
    use std::time::Duration;
    use rtdb_typed::erase::binding::{BindingIntent, BindingRef, BindingTime, BoundUnit};
    use rtdb_value::labels::WriteLabels;

    let mut view = binding_view();
    view.binding_time = BindingTime::new(Some(Timestamp(39_000_000)),
        Some((Timestamp(40_000_000), Duration::from_secs(12), Duration::from_secs(2))));
    let binding = |place: &[u8], mint, subject| BindingRef {
        place: place.to_vec(), subject: [subject; 32],
        intent: BindingIntent::Propose(BoundUnit::new_dated(54, mint, [subject; 10]).unwrap()),
    };
    let stale = binding(b"allowed", 34_999, 1);
    let restricted = binding(b"restricted", 35_000, 2);
    let bound_put = |id: &[u8], bindings| {
        let Mutation::Put { table, row } = put(id, "writer") else { unreachable!() };
        Mutation::PutBound { table, row, bindings }
    };
    let visibility = DecisionVisibility::unrestricted().with_write_labels(WriteLabels::Only(
        [b"home".to_vec(), b"allowed".to_vec()].into(),
    ));
    let judge = |request| Judge::judge_at(&view, &visibility, PRINCIPAL, request,
        Timestamp(120), super::fingerprint, |_| Ok(Timestamp(120)));

    let one_carrier = submit(vec![bound_put(b"a", vec![stale.clone(), restricted.clone()])]);
    let two_carriers = submit(vec![bound_put(b"a", vec![stale.clone()]), bound_put(b"b", vec![restricted])]);
    for request in [&one_carrier, &two_carriers] {
        assert_eq!(judge(request).unwrap_err(), Refusal::ProtectedRowUnreadable);
    }

    let authorized = submit(vec![bound_put(b"a", vec![stale])]);
    assert_eq!(judge(&authorized).unwrap_err(), Refusal::BindingProposalExpired { mutation: 0, binding_ref_index: 0 });
}

#[test]
fn ordered_adoption_requires_live_descendant_evidence_and_checks_parent_closure() {
    use rtdb_typed::erase::binding::{self, AdoptionBirth, AdoptionEvidence, BindingEvidence, BindingIntent, BindingRef, BoundUnit, DescendantBindingProbe};
    use rtdb_value::coord::DatabaseId;

    let mut view = binding_view();
    let descendant = DatabaseId([3; 16]);
    let unit = BoundUnit::new_dated(54, 0, [3; 10]).unwrap();
    let binding = BindingRef { place: b"point".to_vec(), subject: [42; 32], intent: BindingIntent::Adopt { unit, descendant } };
    let Mutation::Put { table, row } = put(b"a", "writer") else { unreachable!() };
    let request = submit(vec![Mutation::PutBound { table, row, bindings: vec![binding.clone()] }]);
    assert_eq!(decide_with(&view, &request).unwrap_err(), Refusal::EvidenceUnavailable);

    view.binding_adoption = Some(AdoptionEvidence {
        births: [(descendant, AdoptionBirth { through: Version(7), t_birth_hi: None, basis: BTreeMap::new() })].into(),
        ..Default::default()
    });
    assert_eq!(decide_with(&view, &request).unwrap_err(),
        Refusal::DescendantBindingUnread { bindings: vec![binding.clone()], branch: Branch::Primary });

    view.binding_adoption.as_mut().unwrap().probes.insert(binding.clone(),
        DescendantBindingProbe::Live { unit, issued: Version(8), basis: BTreeMap::new() });
    view.bindings.insert(binding.key(), BindingEvidence::Closed);
    assert_eq!(decide_with(&view, &request).unwrap_err(), Refusal::BindingClosed {
        mutation: 0, binding_ref_index: 0, binding_ref: binding.clone(),
    });
    view.bindings.insert(binding.key(), BindingEvidence::Vacant { point: binding.point(54) });
    let Resolution::Append(batch) = decide_with(&view, &request).unwrap() else { panic!("expected an adopted carrier") };
    let BatchOutcome::Writes { bindings, .. } = batch.outcome() else { panic!("expected writes") };
    assert_eq!(bindings[0].verdict, binding::CarrierBindingVerdict::Binding {
        decision: binding::BindingDecision::Create(unit), adopted_from: Some(descendant),
    });
}

#[test]
fn ordered_binding_parks_both_blind_intents_until_the_incumbent_settles() {
    use rtdb_typed::erase::binding::{BindingEvidence, BindingIntent, BindingRef, BoundUnit};
    use rtdb_value::labels::{ReaderScope, WriteLabels};

    let binding = BindingRef { place: b"singleton".to_vec(), subject: [42; 32],
        intent: BindingIntent::Propose(BoundUnit::new_dated(54, 0, [19; 10]).unwrap()) };
    let point = binding.point(54);
    let old = BoundUnit::new_dated(54, 0, [3; 10]).unwrap();
    let exact = BindingRef { intent: BindingIntent::Existing(old), ..binding.clone() };
    let scope = ReaderScope::PublicOnly.for_decision().with_write_labels(WriteLabels::Only([binding.place.clone()].into()));
    let mut view = binding_view();
    let request = |binding| {
        let Mutation::Put { table, row } = put(b"carrier", "writer") else { unreachable!() };
        submit(vec![Mutation::PutBound { table, row, bindings: vec![binding] }])
    };
    let judge = |view: &View, submit: &Submit| {
        Judge::judge_at(view, &scope, PRINCIPAL, submit, Timestamp(120), super::fingerprint, |_| Ok(Timestamp(120)))
    };
    let resolve = request(binding.clone());
    let existing = request(exact.clone());

    view.bindings.insert(binding.key(), BindingEvidence::Freezing);
    assert_eq!(judge(&view, &resolve).unwrap_err(), Refusal::BindingParked);
    assert_eq!(judge(&view, &existing).unwrap_err(), Refusal::BindingParked);
    let conditional = Submit {
        alternative: Some(Alternative {
            condition: Condition::Guards(AssertionGroup::new(vec![Guard::Absent { predicate: owner_is("absent") }]).unwrap()),
            on_false: vec![put(b"other", "alternative")],
        }),
        ..resolve.clone()
    };
    assert_eq!(judge(&view, &conditional).unwrap_err(), Refusal::BindingParked);

    view.bindings.insert(binding.key(), BindingEvidence::Live { point, unit: old });
    assert_eq!(judge(&view, &resolve).unwrap_err(), Refusal::BindingConflict {
        mutation: 0, current: old, binding_ref_index: 0, binding_ref: binding.clone(),
    });
    assert!(matches!(judge(&view, &existing), Ok(Resolution::Append(_))));

    view.bindings.insert(binding.key(), BindingEvidence::Vacant { point });
    assert_eq!(judge(&view, &existing).unwrap_err(), Refusal::BindingClosed {
        mutation: 0, binding_ref_index: 0, binding_ref: exact,
    });
    let Resolution::Append(batch) = judge(&view, &resolve).unwrap() else { panic!("settled vacancy creates"); };
    assert!(matches!(batch.outcome(), BatchOutcome::Writes { writes, .. }
        if matches!(writes.as_slice(), [Write::Put { row: created, .. }, Write::Put { row: carrier, .. }]
            if !created.units.contains(&old.bytes()) && created.units == carrier.units)));
}

#[test]
fn ordered_binding_conflict_names_the_reference_in_carrier_order() {
    use rtdb_typed::erase::binding::{BindingEvidence, BindingIntent, BindingRef, BoundUnit};

    let first = BindingRef {
        place: b"singleton".to_vec(),
        subject: [9; 32],
        intent: BindingIntent::Propose(BoundUnit::new_dated(54, 0, [1; 10]).unwrap()),
    };
    let conflicting = BindingRef {
        subject: [7; 32],
        intent: BindingIntent::Propose(BoundUnit::new_dated(55, 0, [2; 10]).unwrap()),
        ..first.clone()
    };
    let current = BoundUnit::new_dated(55, 0, [3; 10]).unwrap();
    let mut view = binding_view();
    view.bindings.insert(first.key(), BindingEvidence::Vacant { point: first.point(54) });
    view.bindings.insert(conflicting.key(), BindingEvidence::Live { point: conflicting.point(55), unit: current });

    let Mutation::Put { table, row } = put(b"carrier", "writer") else { unreachable!() };
    let request = submit(vec![put(b"first", "writer"), Mutation::PutBound {
        table, row, bindings: vec![first, conflicting.clone()],
    }]);
    assert_eq!(decide_with(&view, &request).unwrap_err(), Refusal::BindingConflict {
        mutation: 1, current, binding_ref_index: 1, binding_ref: conflicting,
    });
}

#[test]
fn ordered_binding_closed_names_the_reference_in_carrier_order() {
    use rtdb_typed::erase::binding::{BindingEvidence, BindingIntent, BindingRef, BoundUnit};

    let first = BindingRef {
        place: b"singleton".to_vec(),
        subject: [9; 32],
        intent: BindingIntent::Propose(BoundUnit::new_dated(54, 0, [1; 10]).unwrap()),
    };
    let unit = BoundUnit::new_dated(55, 0, [2; 10]).unwrap();
    let closed = BindingRef { subject: [7; 32], intent: BindingIntent::Propose(unit), ..first.clone() };
    let mut view = binding_view();
    view.bindings.insert(first.key(), BindingEvidence::Vacant { point: first.point(54) });
    view.bindings.insert(closed.key(), BindingEvidence::Closed);

    let Mutation::Put { table, row } = put(b"carrier", "writer") else { unreachable!() };
    let carrier = Mutation::PutBound { table, row, bindings: vec![first, closed.clone()] };
    let request = submit(vec![put(b"first", "writer"), carrier.clone()]);
    let refusal = Refusal::BindingClosed { mutation: 1, binding_ref_index: 1, binding_ref: closed.clone() };
    assert_eq!(decide_with(&view, &request).unwrap_err(), refusal);

    view.bindings.insert(closed.key(), BindingEvidence::Live { point: closed.point(55), unit });
    let request = submit(vec![erase_of(&unit.bytes()), carrier]);
    assert_eq!(decide_with(&view, &request).unwrap_err(), refusal);
}

fn arm(id: &[u8], at_micros: i64) -> Mutation {
    Mutation::RowDeadline(RowDeadlineEdit {
        address: rtdb_typed::submit::RowDeadlineAddress {
            key: rtdb_typed::submit::Key { table: table().table_ref(), bytes: row_key(b"home", id).into() },
            role: "expiry".to_owned(),
        },
        edit: rtdb_history::row_deadline::Edit::Set { at_micros },
    })
}

#[test]
fn commit_relative_deadlines_use_the_assigned_time_and_deadline_bounds() {
    use rtdb_history::row_deadline::Edit;

    let view = defined();
    let relative = |plus_micros| {
        let Mutation::RowDeadline(mut edit) = arm(b"a", 0) else { unreachable!() };
        edit.edit = Edit::SetAtCommit { plus_micros };
        submit(vec![put(b"a", "ada"), Mutation::RowDeadline(edit)])
    };
    let order = |request: &Submit| Judge::judge_at(
        &view, &DecisionVisibility::unrestricted(), PRINCIPAL, request,
        Timestamp(120), super::fingerprint, |_| Ok(Timestamp(200)),
    );
    for (offset, expected) in [(0, 200), (-200, 0), (i64::MAX, i64::MAX)] {
        let Resolution::Append(batch) = order(&relative(offset)).unwrap() else { panic!("expected an append") };
        let BatchOutcome::Writes { row_deadlines, .. } = batch.outcome() else { panic!("expected writes") };
        assert_eq!(row_deadlines[0].armed.unwrap().at_micros, expected);
    }
    assert_eq!(order(&relative(-201)).unwrap_err(), Refusal::RowDeadline { mutation: 1 });
}

#[test]
fn mixed_deadline_minimum_uses_the_assigned_time_and_reports_the_winning_arm() {
    use rtdb_history::row_deadline::Edit;
    use rtdb_typed::submit::DeadlineMinimumArm::{Absolute, CommitRelative};

    let view = defined();
    let order = |at_micros, plus_micros| {
        let Mutation::RowDeadline(mut edit) = arm(b"a", 0) else { unreachable!() };
        edit.edit = Edit::SetMinimum { at_micros, plus_micros };
        let request = submit(vec![put(b"a", "ada"), Mutation::RowDeadline(edit)]);
        Judge::judge_at(
            &view, &DecisionVisibility::unrestricted(), PRINCIPAL, &request,
            Timestamp(120), super::fingerprint, |_| Ok(Timestamp(200)),
        )
    };
    for (absolute, offset, expected, arm) in [
        (160, 0, 160, Absolute),
        (250, 0, 200, CommitRelative),
        (183, -17, 183, Absolute),
        (1, -200, 0, CommitRelative),
        (300, i64::MAX, 300, Absolute),
    ] {
        let Resolution::Append(batch) = order(absolute, offset).unwrap() else { panic!("expected an append") };
        let BatchOutcome::Writes { row_deadlines, .. } = batch.outcome() else { panic!("expected writes") };
        let [edited] = row_deadlines.as_slice() else { panic!("expected one deadline edit") };
        assert_eq!(edited.minimum_arm, Some(arm));
        assert_eq!(edited.armed.unwrap().at_micros, expected);
    }
    assert_eq!(order(100, -201).unwrap_err(), Refusal::RowDeadline { mutation: 1 });
    assert_eq!(order(-1, 0).unwrap_err(), Refusal::RowDeadline { mutation: 1 });
}

#[test]
fn arming_a_deadline_on_a_row_absent_at_the_commit_refuses_row_absent() {
    assert_eq!(decide(&defined(), &submit(vec![arm(b"a", 500)])).unwrap_err(), Refusal::RowAbsent { mutation: 0 });
    let mut view = defined();
    let current = row(b"a", "ada", &[]);
    view.rows.insert((table(), current.key()), vec![current]);
    let delete = Mutation::Delete { table: table(), place: b"home".to_vec(), id: b"a".to_vec(), units: Default::default() };
    assert_eq!(decide(&view, &submit(vec![delete.clone(), arm(b"a", 500)])).unwrap_err(), Refusal::RowAbsent { mutation: 1 });
    assert_eq!(decide(&view, &submit(vec![arm(b"a", 500), delete])).unwrap_err(), Refusal::RowAbsent { mutation: 0 },
        "a row the batch removes is absent at its commit, whatever the order");
    let BatchOutcome::Writes { row_deadlines, .. } = outcome(&view, &submit(vec![arm(b"a", 500)])) else { panic!("writes") };
    assert!(row_deadlines[0].armed.is_some(), "a row present at the commit takes a deadline");
}

#[test]
fn arming_a_deadline_on_a_row_the_same_submit_creates_is_accepted() {
    let BatchOutcome::Writes { row_deadlines, .. } = outcome(&defined(), &submit(vec![put(b"a", "ada"), arm(b"a", 500)])) else { panic!("writes") };
    assert_eq!(row_deadlines.len(), 1);
    let add = Mutation::Add(counter(1, Some(900)));
    let BatchOutcome::Writes { row_deadlines, .. } = outcome(&with_lifetime(), &submit(vec![add, arm(b"c", 500)])) else { panic!("writes") };
    assert!(row_deadlines[0].armed.is_some(), "a row an add creates is present");
}

#[test]
fn arming_a_deadline_on_a_row_expired_at_the_commit_refuses_row_absent() {
    assert_eq!(decide(&holding(counter_row(1, Some(120))), &submit(vec![arm(b"c", 500)])).unwrap_err(), Refusal::RowAbsent { mutation: 0 });
    assert!(matches!(decide(&holding(counter_row(1, Some(121))), &submit(vec![arm(b"c", 500)])), Ok(Resolution::Append(_))),
        "live strictly before its expiry");

}

fn expiring_row(id: &[u8], expires: Option<i64>) -> Row { Row { id: id.to_vec(), ..counter_row(1, expires) } }

fn expiring(rows: Vec<(Vec<Row>, &[i64])>) -> (View, Vec<ExpiryEntry>) {
    let mut view = with_lifetime();
    let mut page = Vec::new();
    for (versions, entries) in rows {
        let key = versions[0].key();
        page.extend(entries.iter().map(|&expires| ExpiryEntry { table: table(), key: key.clone(), expires }));
        view.rows.insert((table(), key), versions);
    }
    (view, page)
}

fn sweep(view: &View, page: Vec<ExpiryEntry>) -> Result<Resolution, Refusal> {
    decide_with_principal(view, SWEEP_PRINCIPAL, &Submit::sweep(DATABASE_ID.bytes(), page_key(), page))
}

fn page_key() -> rtdb_value::retry_identity::RetryIdentity {
    rtdb_value::retry_identity::RetryIdentity::bounded(Timestamp(1_000), [5; 16]).unwrap()
}

fn swept_writes(view: &View, page: Vec<ExpiryEntry>) -> Vec<Write> {
    match sweep(view, page) {
        Ok(Resolution::Append(batch)) => {
            let BatchOutcome::Writes { writes, adds, row_deadlines, erasures, .. } = batch.into_outcome() else { panic!("writes") };
            assert!(adds.is_empty() && row_deadlines.is_empty() && erasures.is_empty());
            writes
        }
        other => panic!("an appended sweep: {other:?}"),
    }
}

fn ends(id: &[u8], expiries: &[i64]) -> Write {
    Write::EndExpiries { table: table(), key: expiring_row(id, None).key(), expiries: expiries.iter().copied().collect() }
}

fn removes(id: &[u8]) -> Write { Write::Delete { table: table(), key: expiring_row(id, None).key(), valid: DeleteValidTime::All, units: Default::default() } }

#[test]
fn a_sweep_removes_expired_rows_and_leaves_live_rows() {
    let (view, page) = expiring(vec![
        (vec![expiring_row(b"gone", Some(110))], &[110]),
        (vec![expiring_row(b"edge", Some(120))], &[120]),
        (vec![expiring_row(b"live", Some(130))], &[]),
        (vec![expiring_row(b"kept", None)], &[]),
    ]);
    assert_eq!(swept_writes(&view, page), vec![removes(b"edge"), ends(b"edge", &[120]), removes(b"gone"), ends(b"gone", &[110])]);
}

#[test]
fn a_sweep_waits_for_the_assigned_clock_to_reach_the_entries() {
    let (view, page) = expiring(vec![(vec![expiring_row(b"live", Some(121))], &[121])]);
    assert_eq!(sweep(&view, page).unwrap_err(), Refusal::OutsideWindow(rtdb_typed::submit::WindowSide::Early));
}

#[test]
fn a_row_re_extended_before_the_sweep_commits_survives() {
    let (view, page) = expiring(vec![
        (vec![expiring_row(b"raised", Some(300))], &[110]),
        (vec![expiring_row(b"unlimited", None)], &[110]),
    ]);
    assert_eq!(swept_writes(&view, page), vec![ends(b"raised", &[110]), ends(b"unlimited", &[110])]);
}

#[test]
fn a_row_with_a_live_version_keeps_the_entry_of_its_expired_one() {
    let early = Row { valid: ValidTime { from: 0, to: Some(50) }, ..expiring_row(b"split", Some(110)) };
    let late = Row { valid: ValidTime { from: 50, to: None }, ..expiring_row(b"split", None) };
    let (view, page) = expiring(vec![(vec![early, late], &[110])]);
    assert!(matches!(sweep(&view, page), Ok(Resolution::Validated { .. })));
}

#[test]
fn a_deleted_row_s_entry_ends_without_another_delete() {
    let entry = ExpiryEntry { table: table(), key: expiring_row(b"deleted", None).key(), expires: 110 };
    assert_eq!(swept_writes(&with_lifetime(), vec![entry]), vec![ends(b"deleted", &[110])]);
}

#[test]
fn a_sweep_is_authorised_alone_and_bounded() {
    let (view, page) = expiring(vec![(vec![expiring_row(b"gone", Some(110))], &[110])]);
    let swept = Submit::sweep(DATABASE_ID.bytes(), page_key(), page.clone());
    assert_eq!(decide(&view, &swept).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    let mut mixed = swept.clone();
    mixed.ops.insert(0, put(b"b", "bob"));
    assert_eq!(decide_with_principal(&view, SWEEP_PRINCIPAL, &mixed).unwrap_err(), Refusal::InvalidMutation { mutation: 1 });
    let mut guarded = swept;
    guarded.guards = vec![Guard::Absent { predicate: owner_is("ada") }];
    assert_eq!(decide_with_principal(&view, SWEEP_PRINCIPAL, &guarded).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    let too_many = (0..=rtdb_typed::submit::SWEEP_PAGE_SIZE)
        .map(|index| ExpiryEntry { expires: index as i64, ..page[0].clone() }).collect();
    assert_eq!(sweep(&view, too_many).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
}

#[test]
fn a_guest_delete_of_an_expired_row_stays_a_no_op_beside_the_sweep_that_removes_it() {
    let (view, page) = expiring(vec![(vec![expiring_row(b"gone", Some(110))], &[110])]);
    let delete = Mutation::Delete { table: table(), place: b"home".to_vec(), id: b"gone".to_vec(), units: Default::default() };
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![delete, put(b"b", "bob")])) else { panic!("writes") };
    assert!(writes.iter().all(|write| !matches!(write, Write::Delete { .. })));
    assert_eq!(swept_writes(&view, page)[0], removes(b"gone"));
}

#[test]
fn a_sweep_decides_and_replays_alike() {
    let (view, page) = expiring(vec![
        (vec![expiring_row(b"gone", Some(110))], &[110]),
        (vec![expiring_row(b"raised", Some(300))], &[110]),
    ]);
    let decide = |page| match sweep(&view, page).unwrap() {
        Resolution::Append(batch) => batch,
        other => panic!("{other:?}"),
    };
    let first = decide(page.clone());
    let second = decide(page.iter().cloned().rev().collect());
    let frame = SubmitFrame::from_batch(first.clone()).encode().unwrap();
    assert_eq!(frame, SubmitFrame::from_batch(second.clone()).encode().unwrap());
    assert_eq!(SubmitFrame::decode(&frame).unwrap().outcome(), first.outcome());
}

fn decide_with_principal(view: &impl Predecessor, principal: Digest, submit: &Submit) -> Result<Resolution, Refusal> {
    Judge::judge_at(view, &DecisionVisibility::unrestricted(), principal, submit, Timestamp(120), super::fingerprint, |_| Ok(Timestamp(120)))
}

fn held(id: &[u8], role: &str, event: u128) -> (TableName, rtdb_typed::submit::HeldDeadline) {
    (table(), rtdb_typed::submit::HeldDeadline {
        row_key: row_key(b"home", id), role: role.to_owned(),
        armed: rtdb_history::row_deadline::Armed { at_micros: 900, event_id: uuid::Uuid::from_u128(event) },
    })
}

fn holding_deadlines(ids: &[&[u8]]) -> View {
    let mut view = defined();
    for (n, id) in ids.iter().enumerate() {
        let current = row(id, "ada", &[b"unit/subject"]);
        view.rows.insert((table(), current.key()), vec![current]);
        view.deadlines.push(held(id, "expiry", n as u128 + 1));
        view.deadlines.push(held(id, "owner", n as u128 + 10));
    }
    view
}

#[test]
fn a_retract_resolves_its_interval_at_ordering_and_uses_the_predecessors_deadline() {
    let mut view = holding_deadlines(&[b"a"]);
    view.definitions.get_mut(&table()).unwrap().def.valid_mode = (true).into();
    let retract = Mutation::Retract {
        table: table(), place: b"home".to_vec(), id: b"a".to_vec(),
        from: Some(Instant::CommitTime { plus_micros: -5 }), to: Some(Instant::At(150)), units: Default::default(),
    };
    view.deadlines[0].1.armed.event_id = uuid::Uuid::from_u128(42);
    let Resolution::Append(batch) = decide(&view, &submit(vec![retract.clone()])).unwrap() else { panic!("append") };
    let BatchOutcome::Writes { writes, cancelled, .. } = batch.outcome() else { panic!("writes") };
    assert_eq!(writes, &[Write::Delete {
        table: table(), key: row_key(b"home", b"a"),
        valid: DeleteValidTime::Interval(ValidTime { from: 115, to: Some(150) }), units: Default::default(),
    }]);
    assert_eq!(cancelled[0].armed.event_id.as_u128(), 42);
    assert_eq!(super::SubmitFrame::decode(&SubmitFrame::from_batch(batch.clone()).encode().unwrap()).unwrap().outcome(), batch.outcome());
    assert_eq!(decide(&view, &submit(vec![retract, arm(b"a", 500)])).unwrap_err(), Refusal::RowAbsent { mutation: 1 });
}

/// A put takes the evidence away that a deadline had ended, so its record names that deadline, once, and only that one. A
/// delete that follows in the batch names the other.
#[test]
fn a_put_reports_each_deadline_of_its_row_that_had_ended() {
    let mut view = holding_deadlines(&[b"a"]);
    assert!(cancelled(outcome(&view, &submit(vec![put(b"a", "ada")]))).is_empty());
    view.ended.insert("owner");
    let key = row_key(b"home", b"a");
    assert_eq!(cancelled(outcome(&view, &submit(vec![put(b"a", "ada"), put(b"a", "bob")]))), vec![(0, key.clone(), "owner".into(), 10)]);
    let delete = Mutation::Delete { table: table(), place: b"home".to_vec(), id: b"a".to_vec(), units: Default::default() };
    assert_eq!(cancelled(outcome(&view, &submit(vec![put(b"a", "ada"), delete]))),
        vec![(0, key.clone(), "owner".into(), 10), (1, key, "expiry".into(), 1)]);
}

#[test]
fn a_retract_outside_the_commit_instant_keeps_the_rows_deadlines() {
    let mut view = holding_deadlines(&[b"a"]);
    view.definitions.get_mut(&table()).unwrap().def.valid_mode = (true).into();
    let retract = Mutation::Retract {
        table: table(), place: b"home".to_vec(), id: b"a".to_vec(),
        from: Some(Instant::At(140)), to: Some(Instant::At(150)), units: Default::default(),
    };
    let BatchOutcome::Writes { writes, cancelled, .. } = outcome(&view, &submit(vec![retract.clone(), retract]))
        else { panic!("writes") };
    assert_eq!(writes.len(), 1);
    assert!(cancelled.is_empty());
}

#[test]
fn a_retract_tombstones_only_live_intersections_and_keeps_deadlines_outside_them() {
    let mut view = holding_deadlines(&[b"a"]);
    let def = &mut view.definitions.get_mut(&table()).unwrap().def;
    def.valid_mode = (true).into();
    def.expires = true;
    let key = row_key(b"home", b"a");
    let rows = view.rows.get_mut(&(table(), key.clone())).unwrap();
    let original = rows.pop().unwrap();
    rows.extend([
        Row { valid: ValidTime { from: 135, to: Some(170) }, ..original.clone() },
        Row { valid: ValidTime { from: 110, to: Some(130) }, expires: Some(120), ..original.clone() },
        Row { valid: ValidTime { from: 90, to: Some(110) }, ..original },
    ]);
    let request = submit(vec![Mutation::Retract {
        table: table(), place: b"home".to_vec(), id: b"a".to_vec(),
        from: Some(Instant::At(100)), to: Some(Instant::CommitTime { plus_micros: 30 }), units: Default::default(),
    }]);
    let Resolution::Append(batch) = decide(&view, &request).unwrap() else { panic!("append") };
    let BatchOutcome::Writes { writes, cancelled, .. } = batch.outcome() else { panic!("writes") };
    assert_eq!(writes, &[(100, 110), (135, 150)].map(|(from, to)| Write::Delete {
        table: table(), key: key.clone(), valid: DeleteValidTime::Interval(ValidTime { from, to: Some(to) }), units: Default::default(),
    }));
    assert!(cancelled.is_empty());
    assert_eq!(SubmitFrame::decode(&SubmitFrame::from_batch(batch.clone()).encode().unwrap()).unwrap().outcome(), batch.outcome());
    let only_gap = submit(vec![Mutation::Retract {
        table: table(), place: b"home".to_vec(), id: b"a".to_vec(),
        from: Some(Instant::At(110)), to: Some(Instant::At(135)), units: Default::default(),
    }]);
    assert!(matches!(decide(&view, &only_gap), Ok(Resolution::Validated { branch: Branch::Primary, .. })));
}

#[test]
fn a_program_generation_is_an_ordinary_row_scoped_unchanged_guard() {
    let predicate = Predicate {
        table: table(), places: [b"home".to_vec()].into(), families: BTreeSet::new(),
        valid: ValidSelect::All,
        filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(b"program".to_vec()) }),
    };
    let request = Submit {
        guards: vec![Guard::Unchanged { predicate, since: 3 }],
        ..submit(vec![put(b"result", "ada")])
    };
    let mut view = defined();
    view.changes.insert(table(), TableChanges {
        images: vec![(Version(5), row(b"another-program", "ada", &[]))], redacted: None, wholesale: None, expiring: Vec::new(),
    });
    assert!(matches!(decide(&view, &request), Ok(Resolution::Append(_))));
    view.changes.get_mut(&table()).unwrap().images.push((Version(5), row(b"program", "bob", &[])));
    assert_eq!(decide(&view, &request).unwrap_err(), Refusal::AssertFailed { guard: 0, competitor: Some(5) });
}

#[test]
fn a_publication_closes_units_over_all_of_its_parts() {
    use crate::publication::{self, Part};
    let subject = b"unit/subject".to_vec();
    let write = Part::new(Vec::new(), vec![put_in(b"a", &[&subject])], None).unwrap();
    let erase = Part::new(Vec::new(), vec![Mutation::Erase(EraseUnits {
        units: BTreeSet::from([subject.clone()]), permit: [1; 32], hold: None,
        requested_at: None,
    })], None).unwrap();
    for (mutation, parts) in [(0, [&write, &erase]), (1, [&erase, &write])] {
        let submit = publication::join(DATABASE_ID, rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), None, parts).unwrap();
        assert_eq!(decide(&defined(), &submit).unwrap_err(), Refusal::Erased { mutation, unit: subject.clone() });
    }
}

#[test]
fn a_publication_selects_one_arm_for_all_of_its_parts() {
    use crate::publication::{self, Part, PartError};
    let fragment = |counter: BoundedAdd, primary, fallback| Part::new(
        Vec::new(), vec![put(primary, "primary")], Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![counter]).unwrap()),
            on_false: vec![put(fallback, "fallback")],
        }),
    ).unwrap();
    let first = fragment(counter(1, None), b"a", b"x");
    let second = fragment(BoundedAdd { id: b"d".to_vec(), ..counter(-1, None) }, b"b", b"y");
    let request = publication::join(DATABASE_ID, rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), None, [&first, &second]).unwrap();
    let BatchOutcome::Writes { branch: Branch::Alternative, writes, .. } = outcome(&defined(), &request)
        else { panic!("fallback writes") };
    assert_eq!(writes.iter().filter_map(Write::row_key).map(|(_, key)| key).collect::<Vec<_>>(),
        [row_key(b"home", b"x"), row_key(b"home", b"y")]);
    assert_eq!(publication::join(DATABASE_ID, rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), None, [&first, &first]), Err(PartError::DuplicateAddCell));
}

#[test]
fn a_publication_combines_a_local_condition_add_with_false_arm_continuations() {
    use crate::publication::{self, Part, PartError};

    let add = counter(-1, None);
    let local_fallback = put(&add.id, "local");
    let local_key = row_key(&add.place, &add.id);
    let with_condition = Part::new(Vec::new(), Vec::new(), Some(Alternative {
        condition: Condition::Adds(BoundedAddGroup::new(vec![add]).unwrap()),
        on_false: vec![local_fallback],
    })).unwrap();
    let continuation = Part::fragment(Vec::new(), Vec::new(), None, vec![put(b"continuation", "remote")]).unwrap();
    let continuation = Part::decode(&continuation.encode()).unwrap();

    assert_eq!(publication::join(DATABASE_ID, rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), None, [&continuation]), Err(PartError::MissingCondition));
    let joined = publication::join(DATABASE_ID, rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), None, [&with_condition, &continuation]).unwrap();
    let BatchOutcome::Writes { branch: Branch::Alternative, writes, condition_adds, .. } = outcome(&defined(), &joined)
        else { panic!("false arm") };
    assert!(condition_adds.is_empty());
    assert_eq!(writes.iter().filter_map(Write::row_key).map(|(_, key)| key).collect::<Vec<_>>(),
        [local_key, row_key(b"home", b"continuation")]);
}

fn cancelled(outcome: BatchOutcome) -> Vec<(u32, Vec<u8>, String, u128)> {
    let BatchOutcome::Writes { cancelled, .. } = outcome else { panic!("writes") };
    cancelled.into_iter().map(|ended| (ended.mutation_ordinal, ended.address.key.bytes.to_vec(), ended.address.role, ended.armed.event_id.as_u128())).collect()
}

#[test]
fn a_typed_delete_cancels_every_deadline_on_its_row_and_its_receipt_lists_them() {
    let view = holding_deadlines(&[b"a", b"b"]);
    let delete = Mutation::Delete { table: table(), place: b"home".to_vec(), id: b"a".to_vec(), units: Default::default() };
    assert_eq!(cancelled(outcome(&view, &submit(vec![put(b"c", "cy"), delete.clone(), delete]))), vec![
        (1, row_key(b"home", b"a"), "expiry".to_owned(), 1),
        (1, row_key(b"home", b"a"), "owner".to_owned(), 10),
    ], "each deadline once, at its row's first removal, and none of a row the batch keeps");
}

#[test]
fn an_erase_by_unit_cancels_the_deadlines_of_a_row_whose_visible_version_it_erases_only() {
    let mut view = holding_deadlines(&[b"a", b"b"]);
    let version = |id: &[u8], at: i64| carrying(row(id, "old", &[b"unit/subject"]), at);
    view.unit_versions = vec![version(b"a", 50)];
    let current = row(b"b", "bob", &[]);
    view.rows.insert((table(), current.key()), vec![current]);
    view.unit_versions.push(version(b"b", 40));
    let erase = Mutation::Erase(EraseUnits { units: [b"unit/subject".to_vec()].into(), permit: [1; 32], hold: None, requested_at: None });
    assert_eq!(cancelled(outcome(&view, &submit(vec![erase]))), vec![
        (0, row_key(b"home", b"a"), "expiry".to_owned(), 1),
        (0, row_key(b"home", b"a"), "owner".to_owned(), 10),
    ], "the row whose visible version no longer carries the unit keeps its deadlines");
}

#[test]
fn a_drop_refuses_a_row_that_its_batch_put_first() {
    let drop = || Mutation::DropTable { table: table(), permit: [2; 32] };
    let delete = Mutation::Delete { table: table(), place: b"home".to_vec(), id: b"a".to_vec(), units: Default::default() };
    for ops in [vec![put(b"a", "ada"), drop()], vec![put(b"a", "ada"), drop(), Mutation::Define(def())]] {
        assert_eq!(decide(&defined(), &submit(ops)).unwrap_err(), Refusal::InvalidMutation { mutation: 1 });
    }
    assert_eq!(decide(&defined(), &submit(vec![put(b"a", "ada"), delete, drop()])).unwrap_err(), Refusal::InvalidMutation { mutation: 2 });
    let replaced = submit(vec![drop(), Mutation::Define(def()), put(b"a", "ada")]);
    assert!(matches!(decide(&defined(), &replaced), Ok(Resolution::Append(_))));
}

#[test]
fn a_table_drop_cancels_every_deadline_of_its_rows_once() {
    let view = holding_deadlines(&[b"a", b"b"]);
    let delete = Mutation::Delete { table: table(), place: b"home".to_vec(), id: b"b".to_vec(), units: Default::default() };
    let drop = Mutation::DropTable { table: table(), permit: [2; 32] };
    let ended = cancelled(outcome(&view, &submit(vec![delete, drop])));
    assert_eq!(ended.iter().filter(|(ordinal, ..)| *ordinal == 0).count(), 2, "the deleted row's deadlines at the delete");
    assert_eq!(ended.iter().filter(|(ordinal, ..)| *ordinal == 1).count(), 2, "the other row's at the drop");
    assert_eq!(ended.len(), 4);
}

#[test]
fn a_removal_cancels_the_predecessor_s_deadlines_and_a_deadline_the_batch_arms_on_a_recreated_row_stands() {
    let view = holding_deadlines(&[b"a"]);
    let delete = Mutation::Delete { table: table(), place: b"home".to_vec(), id: b"a".to_vec(), units: Default::default() };
    let BatchOutcome::Writes { cancelled, row_deadlines, .. } = outcome(&view, &submit(vec![delete, put(b"a", "ada"), arm(b"a", 500)])) else { panic!("writes") };
    assert_eq!(cancelled.len(), 2);
    assert!(row_deadlines[0].armed.is_some());
}

#[test]
fn a_decision_with_cancellations_is_deterministic_and_its_retry_replays_them() {
    let view = holding_deadlines(&[b"a"]);
    let delete = Mutation::Delete { table: table(), place: b"home".to_vec(), id: b"a".to_vec(), units: Default::default() };
    let batch = submit(vec![delete]);
    let (Ok(Resolution::Append(first)), Ok(Resolution::Append(second))) = (decide(&view, &batch), decide(&view, &batch)) else { panic!("appended") };
    assert_eq!(first, second);
    let frame = SubmitFrame::from_batch(first.at_log_position(Version(6)).unwrap()).encode().unwrap();
    let decoded = SubmitFrame::decode(&frame).unwrap();
    let rtdb_typed::submit::Evidence::Applied { cancelled, .. } = decoded.evidence(rtdb_typed::submit::batch_digest(&frame)) else { panic!("applied") };
    assert_eq!(cancelled.len(), 2, "the recorded receipt, which a retry replays, lists the cancellations");
}

#[test]
fn a_sweep_cancels_deadlines_of_removed_rows_and_keeps_re_extended_rows_deadlines() {
    let (mut view, page) = expiring(vec![
        (vec![expiring_row(b"gone", Some(110))], &[110]),
        (vec![expiring_row(b"raised", Some(300))], &[110]),
    ]);
    view.deadlines = vec![held(b"gone", "owner", 1), held(b"raised", "owner", 2)];
    let Resolution::Append(batch) = sweep(&view, page).unwrap() else { panic!("applied sweep") };
    assert_eq!(cancelled(batch.into_outcome()), vec![(0, row_key(b"home", b"gone"), "owner".to_owned(), 1)]);
}

#[test]
fn a_fence_refusal_records_before_either_arm_and_replays_its_current_value() {
    use rtdb_typed::fence::{FenceId, FenceKey, FenceLineage, FenceNamespace, FenceRefusal, FenceState, FenceValue};
    use rtdb_value::coord::DatabaseId;

    let fence = FenceId {
        namespace: FenceNamespace(PRINCIPAL),
        key: FenceKey { lineage: FenceLineage::first(DatabaseId([4; 16])), slot: 2 },
    };
    let cause = FenceRefusal::Fenced { fence, current: Some(FenceState {
        fence, value: FenceValue::Sealed, raised_at: Version(4),
    }) };
    let request = submit(Vec::new());
    let decide = |cause| SubmitJudge::judge_at_with_fences(
        &View::default(), &DecisionVisibility::unrestricted(), rtdb_typed::client_write::admit(PRINCIPAL, &request)?,
        Timestamp(105), super::fingerprint, |_| Ok(Timestamp(105)), None, None, None, || Err(cause),
    );
    let Resolution::Append(batch) = decide(cause).unwrap() else { panic!("a definite refusal must be recorded") };
    let frame = SubmitFrame::from_batch(batch).encode().unwrap();
    let opened = SubmitFrame::decode(&frame).unwrap();
    let expected = Refusal::Fence(cause);
    assert!(matches!(opened.outcome(), BatchOutcome::Refused(cause) if *cause == expected));
    assert_eq!(opened.evidence([9; 32]), rtdb_typed::submit::Evidence::Refused(expected));
    assert!(matches!(decide(FenceRefusal::FencesUnenrolled { fence }), Ok(Resolution::Append(_))));
}

#[test]
fn assert_failed_reports_the_earliest_competing_commit_version() {
    let mut view = defined();
    view.changes.insert(table(), TableChanges {
        images: vec![(Version(4), row(b"a", "ada", &[]))],
        redacted: None,
        wholesale: None,
        expiring: Vec::new(),
    });
    view.witness_conflicts.insert(b"w-late".to_vec(), Some(Version(5)));
    view.witness_conflicts.insert(b"w-early".to_vec(), Some(Version(2)));

    // Guard 0 conflicts at version 4 (Unchanged), Guard 1 conflicts at version 2 (Witnessed):
    // earliest conflict wins and reports both guard index 1 and competitor Some(2).
    let mut batch = submit(vec![put(b"b", "bob")]);
    batch.guards = vec![
        Guard::Unchanged { predicate: owner_is("ada"), since: 1 },
        Guard::Witnessed { sealed: b"w-early".to_vec() },
    ];
    assert_eq!(
        decide(&view, &batch).unwrap_err(),
        Refusal::AssertFailed { guard: 1, competitor: Some(2) },
    );

    // Guard 0 conflicts at version 5 (Witnessed), Guard 1 conflicts at version 3 (erasure redaction):
    // erasure-triggered conflict reports competitor Some(3).
    view.changes.insert(table(), TableChanges {
        images: Vec::new(),
        redacted: Some(Version(3)),
        wholesale: None,
        expiring: Vec::new(),
    });
    batch.guards = vec![
        Guard::Witnessed { sealed: b"w-late".to_vec() },
        Guard::Unchanged { predicate: owner_is("bob"), since: 1 },
    ];
    assert_eq!(
        decide(&view, &batch).unwrap_err(),
        Refusal::AssertFailed { guard: 1, competitor: Some(3) },
    );
}

#[test]
fn procedure_frame_replays_without_the_evaluator() {
    use rtdb_typed::procedure::{ExecProcedure, Limits, Registry, ShardProcedure};
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    #[derive(Debug)]
    struct Gate(AtomicUsize);
    impl ShardProcedure for Gate {
        fn artifact(&self) -> &[u8] { b"zero-only/v1" }
        fn accepts(&self, values: &[i64], amount: i64, remaining: Limits) -> bool {
            assert_eq!((remaining.reads, remaining.writes, remaining.fuel), (0, 0, 96));
            assert!(remaining.memory_bytes < 4096 - 16);
            self.0.fetch_add(1, Ordering::Relaxed);
            values == [0] && amount == 2
        }
    }
    let gate = Arc::new(Gate(AtomicUsize::new(0)));
    let mut registry = Registry::default();
    let digest = registry.register(vec![counter(1, Some(160))],
        Limits { fuel: 100, memory_bytes: 4096, reads: 1, writes: 1 }, Some(gate.clone())).unwrap();
    let request = registry.bind(ExecProcedure {
        digest, canonical_args: 2_i64.to_be_bytes(), database_id: DATABASE_ID.bytes(),
        retry_key: submit(vec![]).retry_key, epoch: 1, within: None,
    }).unwrap();
    let Resolution::Append(batch) = decide(&with_lifetime(), &request).unwrap() else { panic!("append") };
    let bytes = SubmitFrame::from_batch(batch.clone()).encode().unwrap();
    drop(request);
    drop(registry);
    assert_eq!(SubmitFrame::decode(&bytes).unwrap().outcome(), batch.outcome());
    assert_eq!(gate.0.load(Ordering::Relaxed), 1);
}

#[test]
fn transition_installation_requires_every_point_and_preserves_holes_and_identity() {
    use rtdb_typed::procedure::{ExecProcedure, Limits, Registry, Refusal as Rejected};
    let mut registry = Registry::default();
    let limits = Limits { fuel: 5, memory_bytes: 4096, reads: 1, writes: 1 };
    let call = |digest| ExecProcedure {
        digest, canonical_args: 1_i64.to_be_bytes(), database_id: DATABASE_ID.bytes(),
        retry_key: submit(vec![]).retry_key, epoch: 1, within: None,
    };
    let mut seen = Vec::new();
    let missing = registry.register_transition(counter(-1, None), limits, b"threshold/v1", |stock| {
        seen.push(stock);
        if stock == 10 { return Err(Rejected::Fuel); }
        Ok(matches!(stock, 2 | 4))
    });
    assert_eq!(missing, Err(Rejected::Fuel));
    assert_eq!(seen, (0..=10).collect::<Vec<_>>());

    let mut complete = Registry::default();
    let holes = |stock| Ok(matches!(stock, 2 | 4));
    let digest = complete.register_transition(counter(-1, None), limits, b"threshold/v1", holes).unwrap();
    assert_eq!(registry.bind(call(digest)), Err(Rejected::UnknownProcedure));
    let request = complete.bind(call(digest)).unwrap();
    let changed = complete.register_transition(counter(-1, None), limits, b"threshold/v1",
        |stock| Ok((2..=4).contains(&stock))).unwrap();
    let replaced = complete.register_transition(counter(-1, None), limits, b"threshold/v2", holes).unwrap();
    for other in [changed, replaced] {
        assert_ne!(super::fingerprint(&request).unwrap(), super::fingerprint(&complete.bind(call(other)).unwrap()).unwrap());
    }
    drop(complete);
    for stock in [2, 4] {
        assert!(matches!(outcome(&holding(counter_row(stock, None)), &request),
            BatchOutcome::Writes { branch: Branch::Primary, condition_adds, .. }
                if condition_adds.len() == 1 && condition_adds[0].effective_delta == -1));
    }
    let view = holding(counter_row(3, None));
    assert!(matches!(outcome(&view, &request),
        BatchOutcome::Writes { branch: Branch::Alternative, writes, condition_adds, .. }
            if writes.is_empty() && condition_adds.is_empty()));
    let mut interval = counter(-1, None);
    interval.min = 1;
    interval.max = 3;
    assert!(matches!(outcome(&view, &submit(vec![Mutation::Add(interval)])),
        BatchOutcome::Writes { branch: Branch::Primary, .. }));
}

#[test]
fn signed_transition_indexes_from_its_lower_bound_and_admits_positive_steps() {
    use rtdb_typed::procedure::{ExecProcedure, Limits, Registry, Refusal as Rejected};
    let mut registry = Registry::default();
    let limits = Limits { fuel: 5, memory_bytes: 4096, reads: 1, writes: 1 };
    let cell = BoundedAdd { min: -3, max: 1, ..counter(2, None) };
    let digest = registry.register_transition(cell.clone(), limits, b"step", |n| Ok(n == -3 || n == -1)).unwrap();
    let request = registry.bind(ExecProcedure {
        digest, canonical_args: 1_i64.to_be_bytes(), database_id: DATABASE_ID.bytes(),
        retry_key: submit(vec![]).retry_key, epoch: 1, within: None,
    }).unwrap();
    for state in [-3, -1] {
        assert!(matches!(outcome(&holding(counter_row(state, None)), &request),
            BatchOutcome::Writes { branch: Branch::Primary, writes, .. }
                if matches!(writes.first(), Some(Write::Put { row, .. }) if row.columns["balance"] == Value::Int64(state + 2))));
    }
    for state in [-2, 0, 1] {
        assert!(matches!(outcome(&holding(counter_row(state, None)), &request),
            BatchOutcome::Writes { branch: Branch::Alternative, writes, .. } if writes.is_empty()));
    }
    for state in [i64::MIN, -4, 2, i64::MAX] {
        assert_eq!(decide(&holding(counter_row(state, None)), &request).unwrap_err(),
            Refusal::CounterBound { mutation: 0 }.at(rtdb_typed::submit::SubmitSite::Condition));
    }
    assert_eq!(registry.register_transition(cell, limits, b"step", |n| Ok(n == 0)), Err(Rejected::InvalidPlan));
}

#[test]
fn transition_checks_width_and_overflow_before_publishing_a_plan() {
    use rtdb_typed::procedure::{Limits, MAX_TRANSITION_STATES, Registry, Refusal as Rejected};
    let mut registry = Registry::default();
    let limits = Limits { fuel: 5, memory_bytes: 8192, reads: 1, writes: 1 };
    let max = i64::from(MAX_TRANSITION_STATES);
    for (min, max) in [(0, max), (11, 10), (i64::MIN, i64::MAX)] {
        let cell = BoundedAdd { min, max, ..counter(1, None) };
        assert_eq!(registry.register_transition(cell, limits, b"step", |_| unreachable!()), Err(Rejected::InvalidPlan));
    }
    let cell = BoundedAdd { min: i64::MAX - max + 1, max: i64::MAX, ..counter(1, None) };
    assert_eq!(registry.register_transition(cell.clone(), limits, b"", |_| unreachable!()), Err(Rejected::InvalidPlan));
    assert_eq!(registry.register_transition(cell.clone(), limits, b"step", |_| Ok(true)), Err(Rejected::InvalidPlan));
    assert!(registry.register_transition(cell, limits, b"step", |n| Ok(n < i64::MAX)).is_ok());
}

#[test]
fn transition_reserves_the_complete_image_before_asking_for_an_answer() {
    use rtdb_typed::procedure::{Limits, Registry, Refusal as Rejected};
    let mut registry = Registry::default();
    let cell = counter(1, None);
    let artifact = [42; 1000];
    let mut limits = Limits { fuel: 5, memory_bytes: 4096, reads: 1, writes: 1 };
    // Both limits below have four decimal digits, keeping the encoded plan size fixed.
    let plan_bytes = serde_json::to_vec(&([&cell], limits)).unwrap().len() as u32;
    limits.memory_bytes = plan_bytes + 16 + 4 + artifact.len() as u32 + 11;
    let short = Limits { memory_bytes: limits.memory_bytes - 1, ..limits };
    assert_eq!(registry.register_transition(cell.clone(), short, &artifact, |_| unreachable!()), Err(Rejected::Memory));
    assert!(registry.register_transition(cell, limits, &artifact, |n| Ok(n < 10)).is_ok());
}

#[test]
fn finite_transition_reads_the_predecessor_and_keeps_erasure_checks() {
    use rtdb_typed::procedure::{ExecProcedure, Limits, Registry};
    let mut registry = Registry::default();
    let limits = Limits { fuel: 5, memory_bytes: 4096, reads: 1, writes: 1 };
    use rtdb_typed::procedure::Refusal as Rejected;
    let mut install = |budget, evaluate: fn(i64) -> Result<bool, Rejected>| {
        registry.register_transition(counter(-1, None), budget, b"threshold/v1", evaluate)
    };
    assert_eq!(install(limits, |_| Ok(true)), Err(Rejected::InvalidPlan));
    assert_eq!(install(Limits { fuel: 4, ..limits }, |_| unreachable!()), Err(Rejected::Fuel));
    assert_eq!(install(Limits { memory_bytes: 128, ..limits }, |_| unreachable!()), Err(Rejected::Memory));
    let digest = install(limits, |stock| Ok(stock > 1)).unwrap();
    assert_eq!(registry.bind(ExecProcedure {
        digest, canonical_args: 2_i64.to_be_bytes(), database_id: DATABASE_ID.bytes(),
        retry_key: submit(vec![]).retry_key, epoch: 1, within: None,
    }), Err(Rejected::InvalidArgs));
    let request = registry.bind(ExecProcedure {
        digest, canonical_args: 1_i64.to_be_bytes(), database_id: DATABASE_ID.bytes(),
        retry_key: submit(vec![]).retry_key, epoch: 1, within: None,
    }).unwrap();
    for view in [with_lifetime(), holding(counter_row(1, None)), holding(counter_row(2, Some(120)))] {
        assert!(matches!(outcome(&view, &request),
            BatchOutcome::Writes { branch: Branch::Alternative, writes, condition_adds, .. }
                if writes.is_empty() && condition_adds.is_empty()));
    }
    let mut before = counter_row(1, None);
    before.valid = ValidTime::new(0, Some(120)).unwrap();
    let mut at = counter_row(2, None);
    at.valid = ValidTime::new(120, None).unwrap();
    let mut temporal = with_lifetime();
    temporal.definitions.get_mut(&table()).unwrap().def.valid_mode = true.into();
    temporal.rows.insert((table(), before.key()), vec![before, at]);
    assert!(matches!(outcome(&temporal, &request),
        BatchOutcome::Writes { branch: Branch::Primary, writes, .. }
            if matches!(writes.first(), Some(Write::Put { row, .. }) if row.valid.from == 120)));
    for stock in [-1, 11] {
        assert_eq!(decide(&holding(counter_row(stock, None)), &request).unwrap_err(),
            Refusal::CounterBound { mutation: 0 }.at(rtdb_typed::submit::SubmitSite::Condition));
    }
    let decoded = crate::family::typed::submit_of(Some(crate::family::typed::submit(&request))).unwrap();
    for submit in [&request, &decoded] {
        assert_eq!(crate::publication::Part::new(vec![], vec![], submit.alternative.clone()),
            Err(crate::publication::PartError::MixedConditions));
    }
    assert_eq!(super::fingerprint(&decoded), super::fingerprint(&request));
    assert_eq!(decide(&holding(counter_row(2, None)), &decoded).unwrap_err(), Refusal::EvidenceUnavailable);
    let mut live = counter_row(2, None);
    let subject = b"unit/subject".to_vec();
    live.units.insert(subject.clone());
    let mut view = holding(live);
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &request) else { panic!("writes") };
    let Write::Put { row, .. } = &writes[0] else { panic!("counter") };
    assert_eq!(row.columns["balance"], Value::Int64(1));
    assert!(row.units.contains(&subject));
    view.erased.insert(subject.clone());
    assert_eq!(decide(&view, &request).unwrap_err(),
        Refusal::Erased { mutation: 0, unit: subject }.at(rtdb_typed::submit::SubmitSite::Condition));
    let mut private = counter_row(2, None);
    private.columns.insert("label".into(), Value::Binary(b"private".to_vec()));
    let mut protected = holding(private);
    protected.label_columns.insert(table(), "label".to_owned());
    let visibility = rtdb_value::labels::ReaderScope::PublicOnly.for_decision();
    assert_eq!(judge_scoped(&protected, &visibility, &request).unwrap_err(), Refusal::ProtectedRowUnreadable);
    let read_only = DecisionVisibility::unrestricted()
        .with_write_labels(rtdb_value::labels::WriteLabels::Only(BTreeSet::new()));
    assert_eq!(judge_scoped(&protected, &read_only, &request).unwrap_err(), Refusal::ProtectedRowUnreadable);
    protected.rows.clear();
    assert_eq!(judge_scoped(&protected, &visibility, &request).unwrap_err(), Refusal::ProtectedRowUnreadable);
}

#[test]
fn a_failed_procedure_bound_does_not_hide_later_erasure() {
    use rtdb_typed::procedure::{ExecProcedure, Limits, Registry};
    let mut registry = Registry::default();
    let mut missing = counter(-1, None);
    missing.id = b"absent".to_vec();
    let digest = registry.register(vec![missing, counter(1, None)],
        Limits { fuel: 7, memory_bytes: 4096, reads: 2, writes: 2 }, None).unwrap();
    let request = registry.bind(ExecProcedure {
        digest, canonical_args: 1_i64.to_be_bytes(), database_id: DATABASE_ID.bytes(),
        retry_key: submit(vec![]).retry_key, epoch: 1, within: None,
    }).unwrap();
    let mut row = counter_row(1, None);
    let unit = b"unit/closed".to_vec();
    row.units.insert(unit.clone());
    let mut view = holding(row);
    view.erased.insert(unit.clone());
    assert_eq!(decide(&view, &request).unwrap_err(),
        Refusal::Erased { mutation: 1, unit }.at(rtdb_typed::submit::SubmitSite::Condition));
}

#[test]
fn registered_delta_must_fit_before_an_opening_can_offset_it() {
    use rtdb_typed::procedure::{ExecProcedure, Limits, Registry, Refusal as Rejected};
    let mut registry = Registry::default();
    let delta = i64::MAX / 2 + 1;
    let digest = registry.register(vec![counter(delta, None)],
        Limits { fuel: 4, memory_bytes: 4096, reads: 1, writes: 1 }, None).unwrap();
    let bind = |amount: i64| registry.bind(ExecProcedure {
        digest, canonical_args: amount.to_be_bytes(), database_id: DATABASE_ID.bytes(),
        retry_key: submit(vec![]).retry_key, epoch: 1, within: None,
    });
    for amount in [-1, 0, 2] { assert_eq!(bind(amount), Err(Rejected::InvalidArgs)); }
    assert_eq!(bind(1).unwrap().selected_adds(Branch::Primary)[0].delta, delta);
}

#[test]
fn hot_delta_requires_read_clearance_before_testing_bounds_and_preserves_the_carrier() {
    let mut row = counter_row(8, Some(200));
    row.units.insert(b"unit/account".to_vec());
    let mut view = holding(row.clone());
    view.label_columns.insert(table(), "_place".into());
    let request = |delta| submit(vec![Mutation::Delta(rtdb_typed::submit::FieldDelta {
        table: table(), place: row.place.clone(), id: row.id.clone(), column: "balance".into(),
        delta, min_bound: Some(0), max_bound: None,
    })]);
    assert_eq!(judge_scoped(&view, &scoped(b"home", b"other"), &request(-1)).unwrap_err(),
        Refusal::ProtectedRowUnreadable);
    for delta in [-8, -9, i64::MAX] {
        assert_eq!(judge_scoped(&view, &scoped(b"other", b"home"), &request(delta)).unwrap_err(),
            Refusal::ProtectedRowUnreadable);
    }
    for delta in [-9, i64::MAX] {
        assert_eq!(decide(&view, &request(delta)).unwrap_err(), Refusal::CounterBound { mutation: 0 });
    }
    let mut absent = defined();
    absent.label_columns.insert(table(), "_place".into());
    assert_eq!(judge_scoped(&absent, &scoped(b"other", b"home"), &request(-1)).unwrap_err(),
        Refusal::ProtectedRowUnreadable);
    let mut erased = holding(row.clone());
    erased.erased.insert(b"unit/account".to_vec());
    assert_eq!(decide(&erased, &request(-9)).unwrap_err(),
        Refusal::Erased { mutation: 0, unit: b"unit/account".to_vec() });
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &request(-8)) else { panic!("writes") };
    row.columns.insert("balance".into(), Value::Int64(0));
    assert_eq!(writes, vec![Write::Put { table: table(), row }]);
}

fn balance_delta(delta: i64) -> Mutation {
    Mutation::Delta(rtdb_typed::submit::FieldDelta {
        table: table(), place: b"home".to_vec(), id: b"c".to_vec(), column: "balance".into(),
        delta, min_bound: None, max_bound: None,
    })
}

fn measured_balance(view: &View, request: &Submit) -> (Result<Resolution, Refusal>, u64) {
    let work = rtdb_typed::submit::SubmitWork::default();
    let result = Judge::judge_at_reporting(view, &DecisionVisibility::unrestricted(), PRINCIPAL, request,
        Timestamp(120), super::fingerprint, |_| Ok(Timestamp(120)), Some(&work));
    (result, work.report().mutation_checks)
}

#[test]
fn field_requires_an_integer_where_a_counter_can_start_at_zero() {
    let field = submit(vec![balance_delta(1)]);
    assert_eq!(decide(&defined(), &field).unwrap_err(), Refusal::CounterBound { mutation: 0 });
    for value in [None, Some(Value::Null)] {
        let mut row = counter_row(0, None);
        row.columns.remove("balance");
        if let Some(value) = value { row.columns.insert("balance".into(), value); }
        let view = holding(row);
        assert_eq!(decide(&view, &field).unwrap_err(), Refusal::CounterType { mutation: 0 });
        assert_eq!(added(&view, counter(1, None)).columns["balance"], Value::Int64(1));
    }
    let mut wrong = balance_delta(1);
    let Mutation::Delta(d) = &mut wrong else { unreachable!() };
    d.column = "owner".into();
    let wrong_add = Mutation::Add(BoundedAdd { column: "owner".into(), ..counter(1, None) });
    for op in [wrong, wrong_add] {
        assert_eq!(decide(&defined(), &submit(vec![op])).unwrap_err(), Refusal::CounterType { mutation: 0 });
    }
}

#[test]
fn an_overflowing_prefix_refuses_before_compensation_and_charges_only_reached_checks() {
    for (opening, step) in [(i64::MAX - 1, 1), (i64::MIN + 1, -1)] {
        let view = holding(counter_row(opening, None));
        let add = Mutation::Add(BoundedAdd { min: i64::MIN, max: i64::MAX, ..counter(step, None) });
        for (first, second) in [(balance_delta(step), add.clone()), (add, balance_delta(step))] {
            let request = submit(vec![first, second, balance_delta(-step)]);
            let (result, checks) = measured_balance(&view, &request);
            assert_eq!(result.unwrap_err(), Refusal::CounterBound { mutation: 1 });
            assert_eq!(checks, 2);
        }
    }
}

#[test]
fn alternative_charges_the_condition_and_selected_updates_even_when_only_the_field_writes() {
    let mut row = counter_row(2, Some(200));
    row.units.insert(b"unit/account".to_vec());
    let view = holding(row.clone());
    let request = Submit {
        alternative: Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![counter(-3, None)]).unwrap()),
            on_false: vec![balance_delta(-1), Mutation::Add(BoundedAdd {
                min: 1, overflow: Overflow::Clamp, ..counter(-1, Some(180))
            }), balance_delta(0)],
        }),
        ..submit(vec![balance_delta(i64::MAX)])
    };
    let (result, checks) = measured_balance(&view, &request);
    assert_eq!(checks, 4);
    let Resolution::Append(batch) = result.unwrap() else { panic!("append") };
    let BatchOutcome::Writes { branch, writes, adds, condition_adds, .. } = batch.into_outcome() else { panic!("writes") };
    assert_eq!(branch, Branch::Alternative);
    assert!(condition_adds.is_empty());
    assert_eq!(adds, vec![AddResult { mutation_ordinal: 1, effective_delta: 0 }]);
    row.columns.insert("balance".into(), Value::Int64(1));
    assert_eq!(writes, vec![Write::Put { table: table(), row: row.clone() }, Write::Put { table: table(), row }]);
}

#[test]
fn zero_add_writes_creation_and_expiry_extension() {
    let unit = b"unit/stock".to_vec();
    let create = BoundedAdd { units_on_create: [unit.clone()].into(), ..counter(0, Some(200)) };
    let row = added(&with_lifetime(), create);
    assert_eq!(row.units, BTreeSet::from([unit]));
    assert_eq!(row.columns["balance"], Value::Int64(0));
    let extended = added(&holding(row.clone()), counter(0, Some(210)));
    assert_eq!(extended, Row { expires: Some(210), ..row });
}

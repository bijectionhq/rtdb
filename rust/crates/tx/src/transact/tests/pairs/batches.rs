//! Batches of every kind over a typed table with any number of features, for each harness that runs the judge.
//!
//! Two harnesses mount this file: `transact/tests/pairs.rs`, where a follower replays each record from the head of its predecessor,
//! and `rust/crates/host/tests/sim_model.rs`, where the writer of a simulated cell decides and a restart replays its log. So the
//! file names no item of either crate, and each harness adds the evidence that it owns.

use std::collections::BTreeSet;

use rtdb_typed::{
    erase::{binding::{self, BindingIntent, BindingRef, BoundUnit}, hold_unit},
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, OnExpire, PlaceBy, TableDef, TableName, TextAnalyzer, TotalBound, Value},
    submit::{
        BoundDebit, BoundDebits, BoundDisposition, BoundGroup, BoundedAdd, EraseUnits, FieldDelta, Hold, HoldAt, Key, Mutation, PutRow,
        RowDeadlineAddress, RowDeadlineEdit, Term,
    },
};
use rtdb_value::{coord::DatabaseId, labels::Visibility, place::row_key};

pub(super) const PLACE: &[u8] = b"home";
/// The database that holds an attached unit, for the harness that has evidence of one.
const DESCENDANT: DatabaseId = DatabaseId([3; 16]);
const UNIT: &[u8] = b"unit/subject-of-the-pairs";
const HOLD: &[u8] = b"hold/pairs";
const SUBJECT: [u8; 32] = [42; 32];
const SUBJECTS: &[u8] = b"subjects";

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Feature {
    Lifetime,
    Bound,
    Period,
    Units,
    Folds,
    KeepsErased,
    Placed,
    Deadline,
    Text,
}

impl Feature {
    pub(super) const ALL: [Self; 9] = [
        Self::Lifetime, Self::Bound, Self::Period, Self::Units, Self::Folds, Self::KeepsErased, Self::Placed, Self::Deadline, Self::Text,
    ];
}

/// `on` without what one table cannot have: a folding total needs a lifetime and refuses valid time.
pub(super) fn possible(mut on: BTreeSet<Feature>) -> BTreeSet<Feature> {
    if on.contains(&Feature::Folds) { on.remove(&Feature::Period); }
    on
}

/// One batch over a table whose row 1 is past its lifetime and whose row 2 is live.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Batch {
    Put,
    PutTwice,
    Delete,
    DeleteThenPut,
    Retract,
    Add,
    Delta,
    Erase,
    EraseThenPut,
    Drop,
    DropThenDefine,
    EndBound,
    StageBound,
    /// The stage of a second text index over rows that nothing has counted for it.
    StageText,
    Arm,
    /// A put that binds a new unit to the subject.
    Bind,
    /// The same by a counter that the add creates.
    BindAdd,
    /// A put that carries the unit that is bound already.
    Rebind,
    /// The erase of the unit that is bound or attached.
    Unbind,
    /// A put whose unit a descendant holds, and one that takes that unit over from it.
    Attach,
    Adopt,
    /// An erase under a hold, which keeps a copy of what it erases, and the erase that lifts the hold.
    Hold,
    Lift,
}

impl Batch {
    pub(super) const ALL: [Self; 23] = [
        Self::Put, Self::PutTwice, Self::Delete, Self::DeleteThenPut, Self::Retract, Self::Add, Self::Delta, Self::Erase,
        Self::EraseThenPut, Self::Drop, Self::DropThenDefine, Self::EndBound, Self::StageBound, Self::StageText, Self::Arm, Self::Bind,
        Self::BindAdd, Self::Rebind, Self::Unbind, Self::Attach, Self::Adopt, Self::Hold, Self::Lift,
    ];

    /// Whether the decision needs the evidence of a descendant.
    pub(super) fn asks_a_descendant(self) -> bool { matches!(self, Self::Attach | Self::Adopt) }
}

/// What the records so far left of the subject's unit.
#[derive(Clone, Copy, Debug)]
enum Subject { Vacant, Attached(BoundUnit), Live(BoundUnit) }

/// The table, and what the next batch has to know of the records before it.
pub(super) struct Batches {
    /// The run, as a failure names it.
    run: String,
    on: BTreeSet<Feature>,
    /// About when the next batch commits, and a quarter of the time between two commits. Both are in microseconds.
    pub(super) now: i64,
    quarter: i64,
    /// Whether the table is defined.
    pub(super) defined: bool,
    /// Every deadline that a put or an add gave a row.
    pub(super) expiries: BTreeSet<(u8, i64)>,
    /// The cell of [`Self::subject_key`], which only the head of the database tells.
    pub(super) cell: u64,
    subject: Subject,
    minted: u8,
    /// Whether an erase closed the unit of the rows, so no row can carry it again.
    closed: bool,
    drawn: Vec<Batch>,
}

/// A failure anywhere in a run names the table and the batches that it took to get there.
impl Drop for Batches {
    fn drop(&mut self) {
        if std::thread::panicking() { eprintln!("{} failed over {:?} after {:?}", self.run, self.on, self.drawn); }
    }
}

impl Batches {
    pub(super) fn over(run: String, on: BTreeSet<Feature>, quarter: i64) -> Self {
        Self {
            run, on, now: 0, quarter, defined: false, expiries: BTreeSet::new(), cell: 0, subject: Subject::Vacant, minted: 0,
            closed: false, drawn: Vec::new(),
        }
    }

    pub(super) fn table() -> TableName { TableName::new("app", "pairs").unwrap() }

    pub(super) fn has(&self, feature: Feature) -> bool { self.on.contains(&feature) }

    fn expires(&self) -> bool { self.has(Feature::Lifetime) || self.has(Feature::Folds) }

    /// A text index of a table with [`Feature::Text`]: `simple` is defined with the table, and [`Batch::StageText`] stages `standard`.
    fn text_index(analyzer: &str) -> IndexDef {
        IndexDef { name: format!("words_{analyzer}"), kind: IndexKind::Text {
            column: "body".into(), analyzer: TextAnalyzer::try_from(analyzer.to_owned()).unwrap(), filter_fields: Vec::new(),
        } }
    }

    fn definition(&self, bounded: bool) -> TableDef {
        let column = |name: &str| ColumnDef { name: name.into(), ty: ColumnType::Int64, nullable: true, backfill: None };
        let total = |name: &str, sums: &[&str], keeps_erased, on_expire, bound| IndexDef {
            name: name.into(),
            kind: IndexKind::Total {
                group_by: Vec::new(), sums: sums.iter().map(|sum| (*sum).to_owned()).collect(), keeps_erased,
                overflow: Default::default(), on_expire, bound,
            },
        };
        let mut indexes = Vec::new();
        if bounded {
            indexes.push(total("charges", &["amount"], false, OnExpire::Drop, Some(TotalBound::new("amount".into(), 1_000, Vec::new()))));
        }
        if self.has(Feature::Folds) { indexes.push(total("folded", &[], false, OnExpire::Fold, None)); }
        if self.has(Feature::KeepsErased) { indexes.push(total("kept", &[], true, OnExpire::Drop, None)); }
        let mut columns = vec![column("amount"), column("note")];
        if self.has(Feature::Text) {
            columns.push(ColumnDef { ty: ColumnType::Utf8, ..column("body") });
            indexes.push(Self::text_index("simple"));
        }
        TableDef {
            table: Self::table(), columns, indexes,
            valid_mode: self.has(Feature::Period).into(), expires: self.expires(),
            place_by: self.has(Feature::Placed).then(PlaceBy::place), domain: None,
        }
    }

    /// The table with both text indexes, where it has text.
    pub(super) fn with_staged_text(&self) -> TableDef {
        let mut def = self.definition(self.has(Feature::Bound));
        if self.has(Feature::Text) { def.indexes.push(Self::text_index("standard")); }
        def
    }

    /// Defines the table.
    pub(super) fn define(&self) -> Vec<Mutation> { vec![Mutation::Define(self.definition(self.has(Feature::Bound)))] }

    /// Defines the tables of the bindings, once for a database.
    pub(super) fn define_bindings() -> Vec<Mutation> {
        [binding::definition(), binding::attachment_definition()].into_iter()
            .map(|def| Mutation::DefineGoverned { def, visibility: Visibility { column: rtdb_typed::model::PLACE.into() } }).collect()
    }

    /// The key of the subject in the table of the live bindings.
    pub(super) fn subject_key() -> Vec<u8> { row_key(SUBJECTS, &SUBJECT) }

    /// Row 1, which expires before the next batch where rows expire, and row 2, which outlives it. They have no text, so until a
    /// later put no statistics count their place.
    pub(super) fn refill(&mut self) -> Vec<Mutation> {
        let mut ops = vec![self.put(1, 1, 1, true), self.put(2, 5, 5, true)];
        if self.has(Feature::Deadline) { ops.extend([1, 2].map(|id| self.arm(id))); }
        ops
    }

    fn debits(&self) -> BoundDebits {
        let group = BoundGroup { table: Self::table(), index: "charges".into(), scope: Vec::new() };
        let debit = self.has(Feature::Bound).then_some(BoundDebit { group, disposition: BoundDisposition::Refuse });
        BoundDebits::new(debit.into_iter().collect()).unwrap()
    }

    /// When a row of `id` that lives for `quarters` expires, where the table has a lifetime.
    fn expiry(&mut self, id: u8, quarters: i64) -> Option<i64> {
        let expires = self.expires().then(|| self.now + quarters * self.quarter);
        self.expiries.extend(expires.map(|at| (id, at)));
        expires
    }

    fn put(&mut self, id: u8, amount: i64, quarters: i64, first: bool) -> Mutation {
        let expires = self.expiry(id, quarters);
        let mut columns: std::collections::BTreeMap<String, Term> =
            [("amount".into(), Term::Value(Value::Int64(amount))), ("note".into(), Term::Value(Value::Int64(1)))].into();
        if self.has(Feature::Text) && !first { columns.insert("body".into(), Term::Value(Value::Utf8(format!("row {id} holds {amount}")))); }
        Mutation::Put { table: Self::table(), row: PutRow {
            bound_debits: self.debits(), id: vec![id], place: PLACE.to_vec(),
            units: if first && !self.closed && self.has(Feature::Units) { [UNIT.to_vec()].into() } else { Default::default() },
            valid_from: None, valid_to: None, expires: expires.map(rtdb_typed::submit::Instant::At),
            columns,
        } }
    }

    fn put_bound(&mut self, intent: BindingIntent) -> Vec<Mutation> {
        let Mutation::Put { table, row } = self.put(2, 2, 3, false) else { unreachable!("a put") };
        vec![Mutation::PutBound { table, row, bindings: vec![Self::binding(intent)] }]
    }

    fn binding(intent: BindingIntent) -> BindingRef { BindingRef { place: SUBJECTS.to_vec(), subject: SUBJECT, intent } }

    fn arm(&self, id: u8) -> Mutation {
        Mutation::RowDeadline(RowDeadlineEdit {
            address: RowDeadlineAddress {
                key: Key { table: Self::table().table_ref(), bytes: row_key(PLACE, &[id]).into() }, role: "expiry".into(),
            },
            edit: rtdb_history::row_deadline::Edit::Set { at_micros: self.now + 200_000 * self.quarter },
        })
    }

    fn add(&mut self, id: u8, bindings: Vec<BindingRef>) -> Mutation {
        let expires = self.expiry(id, 3);
        Mutation::Add(BoundedAdd {
            table: Self::table(), place: PLACE.to_vec(), id: vec![id], column: "amount".into(), delta: 1, min: 0, max: 1_000,
            overflow: rtdb_index::total::Overflow::Refuse, expires, units_on_create: Default::default(),
            bound_debits: self.debits(), bindings,
        })
    }

    fn erase(unit: Vec<u8>, hold: Option<Hold>) -> Mutation {
        Mutation::Erase(EraseUnits { units: [unit].into(), permit: [7; 32], hold, requested_at: None })
    }

    /// The unit that the next batch offers. It has a new name once the one before is bound or attached.
    fn offered(&self) -> BoundUnit { BoundUnit::new_dated(self.cell, 0, [self.minted + 1; 10]).unwrap() }

    /// Whether the table and what is in it take `batch`.
    pub(super) fn applies(&self, batch: Batch) -> bool {
        match batch {
            Batch::Retract => self.has(Feature::Period),
            Batch::EndBound => self.has(Feature::Bound),
            Batch::StageBound => !self.has(Feature::Bound),
            Batch::StageText => self.has(Feature::Text),
            Batch::Bind | Batch::BindAdd | Batch::Attach => matches!(self.subject, Subject::Vacant),
            Batch::Rebind => matches!(self.subject, Subject::Live(_)),
            Batch::Unbind => !matches!(self.subject, Subject::Vacant),
            Batch::Adopt => matches!(self.subject, Subject::Attached(_)),
            Batch::Put | Batch::PutTwice | Batch::Delete | Batch::DeleteThenPut | Batch::Add | Batch::Delta | Batch::Erase
            | Batch::EraseThenPut | Batch::Drop | Batch::DropThenDefine | Batch::Arm | Batch::Hold | Batch::Lift => true,
        }
    }

    pub(super) fn ops(&mut self, batch: Batch) -> Vec<Mutation> {
        self.drawn.push(batch);
        let table = Self::table;
        let delete = || Mutation::Delete { table: table(), place: PLACE.to_vec(), id: vec![2], units: Default::default() };
        let erase = || Self::erase(UNIT.to_vec(), None);
        let drop = || Mutation::DropTable { table: table(), permit: [7; 32] };
        let bound = || match self.subject {
            Subject::Vacant => unreachable!("the batch applies where the subject has a unit"),
            Subject::Attached(unit) | Subject::Live(unit) => unit,
        };
        match batch {
            Batch::Put => vec![self.put(1, 2, 3, false), self.put(2, 3, 3, false)],
            Batch::PutTwice => vec![self.put(2, 4, 3, false), self.put(2, 1, 3, false)],
            Batch::Delete => vec![delete()],
            Batch::DeleteThenPut => vec![delete(), self.put(2, 2, 3, false)],
            Batch::Retract => vec![Mutation::Retract {
                table: table(), place: PLACE.to_vec(), id: vec![2], from: None, to: None, units: Default::default(),
            }],
            Batch::Add => vec![self.add(1, Vec::new()), self.add(2, Vec::new())],
            Batch::Delta => vec![Mutation::Delta(FieldDelta {
                table: table(), place: PLACE.to_vec(), id: vec![2], column: "amount".into(), delta: -1, min_bound: None, max_bound: None,
            })],
            Batch::Erase => vec![erase()],
            Batch::EraseThenPut => vec![erase(), self.put(2, 2, 3, false)],
            Batch::Drop => vec![drop()],
            Batch::DropThenDefine => vec![drop(), Mutation::Define(self.definition(self.has(Feature::Bound)))],
            Batch::EndBound => vec![Mutation::Define(self.definition(false))],
            Batch::StageBound => vec![Mutation::PrepareIndex {
                def: self.definition(true),
                lease: rtdb_index::lifecycle::StageLease { owner: b"pairs".to_vec(), expires_at_micros: self.now + 9 * self.quarter },
            }],
            Batch::StageText => vec![Mutation::PrepareIndex {
                def: self.with_staged_text(),
                lease: rtdb_index::lifecycle::StageLease { owner: b"pairs/text".to_vec(), expires_at_micros: self.now + 40 * self.quarter },
            }],
            Batch::Arm => vec![self.arm(2)],
            Batch::Bind => { let unit = self.offered(); self.put_bound(BindingIntent::Propose(unit)) }
            Batch::BindAdd => { let unit = self.offered(); vec![self.add(3, vec![Self::binding(BindingIntent::Propose(unit))])] }
            Batch::Rebind => { let unit = bound(); self.put_bound(BindingIntent::Existing(unit)) }
            Batch::Unbind => vec![Self::erase(bound().bytes(), None)],
            Batch::Attach => { let unit = self.offered(); self.put_bound(BindingIntent::Attach { unit, descendant: DESCENDANT }) }
            Batch::Adopt => { let unit = bound(); self.put_bound(BindingIntent::Adopt { unit, descendant: DESCENDANT }) }
            Batch::Hold => vec![Self::erase(UNIT.to_vec(), Some(Hold { id: HOLD.to_vec(), at: HoldAt::Source }))],
            Batch::Lift => vec![Self::erase(hold_unit(HOLD), None)],
        }
    }

    /// Takes in that a record applied `batch`.
    pub(super) fn applied(&mut self, batch: Batch) {
        match batch {
            Batch::Drop => self.defined = false,
            Batch::Erase | Batch::EraseThenPut | Batch::Hold => self.closed = true,
            Batch::Bind | Batch::BindAdd => { self.subject = Subject::Live(self.offered()); self.minted += 1; }
            Batch::Attach => { self.subject = Subject::Attached(self.offered()); self.minted += 1; }
            Batch::Adopt => if let Subject::Attached(unit) = self.subject { self.subject = Subject::Live(unit); },
            Batch::Unbind => self.subject = Subject::Vacant,
            Batch::Put | Batch::PutTwice | Batch::Delete | Batch::DeleteThenPut | Batch::Retract | Batch::Add | Batch::Delta
            | Batch::DropThenDefine | Batch::EndBound | Batch::StageBound | Batch::StageText | Batch::Arm | Batch::Rebind
            | Batch::Lift => {}
        }
    }
}

//! What the judge writes, the check of its record admits and a replay repeats, for each kind of batch over each pair of table
//! features. A rule that one of the two sides lacks shows only where two features meet, so each pair is a table here.
//!
//! [`BoundedSeats::adopt_and_replay_prepared`] compares the two sides: a decision reaches it only through the check before an
//! append, and the follower replays the entry from the predecessor's head and must reach the same rows and the same head.
//! A binding, a hold and a series need evidence that only the writer or a series table has, so their own tests cover them.

use super::*;
use rtdb_typed::{
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, OnExpire, PlaceBy, TableDef, TableName, TotalBound, Value as Cell},
    submit::{
        BoundDebit, BoundDebits, BoundDisposition, BoundGroup, BoundSeedPage, BoundedAdd, EraseUnits, ExpiryEntry, FieldDelta, Key,
        LedgerRow, Lineage, Mutation, PutRow, RowDeadlineAddress, RowDeadlineEdit, SWEEP_PRINCIPAL, Submit, Term, Write,
    },
};
use rtdb_value::place::row_key;

const UNIT: &[u8] = b"unit/subject-of-the-pairs";
const PLACE: &[u8] = b"home";

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Feature {
    Lifetime,
    Bound,
    Period,
    Units,
    Folds,
    KeepsErased,
    Placed,
    Deadline,
}

impl Feature {
    const ALL: [Self; 8] = [
        Self::Lifetime, Self::Bound, Self::Period, Self::Units, Self::Folds, Self::KeepsErased, Self::Placed, Self::Deadline,
    ];
}

/// One batch over a table whose row 1 is past its lifetime and whose row 2 is live.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Batch {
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
    Arm,
}

impl Batch {
    const ALL: [Self; 14] = [
        Self::Put, Self::PutTwice, Self::Delete, Self::DeleteThenPut, Self::Retract, Self::Add, Self::Delta, Self::Erase,
        Self::EraseThenPut, Self::Drop, Self::DropThenDefine, Self::EndBound, Self::StageBound, Self::Arm,
    ];

    /// Whether a table with these features takes the batch.
    fn applies(self, on: &BTreeSet<Feature>) -> bool {
        match self {
            Self::Retract => on.contains(&Feature::Period),
            Self::EndBound => on.contains(&Feature::Bound),
            Self::StageBound => !on.contains(&Feature::Bound),
            Self::Put | Self::PutTwice | Self::Delete | Self::DeleteThenPut | Self::Add | Self::Delta | Self::Erase
            | Self::EraseThenPut | Self::Drop | Self::DropThenDefine | Self::Arm => true,
        }
    }
}

/// Whether one table can have all of `on`: a folding total needs a lifetime and refuses valid time.
fn possible(on: &BTreeSet<Feature>) -> bool { !(on.contains(&Feature::Folds) && on.contains(&Feature::Period)) }

struct Pairs {
    seats: BoundedSeats,
    on: BTreeSet<Feature>,
    /// The log position of the last record, and how many requests were made.
    position: u64,
    requests: u8,
    /// Every ledger row that a record put, and every deadline that a row had.
    ledger: BTreeSet<LedgerRow>,
    expiries: BTreeSet<(u8, i64)>,
    defined: bool,
}

impl Pairs {
    fn time(position: u64) -> i64 { 20 * position as i64 }

    /// The time at which the next record is decided.
    fn next(&self) -> i64 { Self::time(self.position + 1) }

    fn has(&self, feature: Feature) -> bool { self.on.contains(&feature) }

    fn expires(&self) -> bool { self.has(Feature::Lifetime) || self.has(Feature::Folds) }

    fn table() -> TableName { TableName::new("app", "pairs").unwrap() }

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
        TableDef {
            table: Self::table(), columns: vec![column("amount"), column("note")], indexes,
            valid_mode: self.has(Feature::Period).into(), expires: self.expires(),
            place_by: self.has(Feature::Placed).then(PlaceBy::place), domain: None,
        }
    }

    fn debits(&self) -> BoundDebits {
        let group = BoundGroup { table: Self::table(), index: "charges".into(), scope: Vec::new() };
        let debit = self.has(Feature::Bound).then_some(BoundDebit { group, disposition: BoundDisposition::Refuse });
        BoundDebits::new(debit.into_iter().collect()).unwrap()
    }

    /// A put of row `id` that lives for `life` after the commit where the table has a lifetime.
    fn put(&mut self, id: u8, amount: i64, life: i64, units: bool) -> Mutation {
        let expires = self.expires().then(|| self.next() + life);
        self.expiries.extend(expires.map(|at| (id, at)));
        Mutation::Put { table: Self::table(), row: PutRow {
            bound_debits: self.debits(), id: vec![id], place: PLACE.to_vec(),
            units: if units && self.has(Feature::Units) { [UNIT.to_vec()].into() } else { Default::default() },
            valid_from: None, valid_to: None, expires: expires.map(rtdb_typed::submit::Instant::At),
            columns: [("amount".into(), Term::Value(Cell::Int64(amount))), ("note".into(), Term::Value(Cell::Int64(1)))].into(),
        } }
    }

    fn arm(id: u8) -> Mutation {
        Mutation::RowDeadline(RowDeadlineEdit {
            address: RowDeadlineAddress {
                key: Key { table: Self::table().table_ref(), bytes: row_key(PLACE, &[id]).into() }, role: "expiry".into(),
            },
            edit: rtdb_history::row_deadline::Edit::Set { at_micros: 1_000_000 },
        })
    }

    fn add(&mut self, id: u8) -> Mutation {
        let expires = self.expires().then(|| self.next() + 15);
        self.expiries.extend(expires.map(|at| (id, at)));
        Mutation::Add(BoundedAdd {
            table: Self::table(), place: PLACE.to_vec(), id: vec![id], column: "amount".into(), delta: 1, min: 0, max: 1_000,
            overflow: rtdb_index::total::Overflow::Refuse, expires, units_on_create: Default::default(),
            bound_debits: self.debits(), bindings: Vec::new(),
        })
    }

    fn batch(&mut self, batch: Batch) -> Vec<Mutation> {
        let table = Self::table;
        let delete = || Mutation::Delete { table: table(), place: PLACE.to_vec(), id: vec![2], units: Default::default() };
        let erase = || Mutation::Erase(EraseUnits { units: [UNIT.to_vec()].into(), permit: [7; 32], hold: None, requested_at: None });
        let drop = || Mutation::DropTable { table: table(), permit: [7; 32] };
        match batch {
            Batch::Put => vec![self.put(1, 2, 15, false), self.put(2, 3, 15, false)],
            Batch::PutTwice => vec![self.put(2, 4, 15, false), self.put(2, 1, 15, false)],
            Batch::Delete => vec![delete()],
            Batch::DeleteThenPut => vec![delete(), self.put(2, 2, 15, false)],
            Batch::Retract => vec![Mutation::Retract {
                table: table(), place: PLACE.to_vec(), id: vec![2], from: None, to: None, units: Default::default(),
            }],
            Batch::Add => vec![self.add(1), self.add(2)],
            Batch::Delta => vec![Mutation::Delta(FieldDelta {
                table: table(), place: PLACE.to_vec(), id: vec![2], column: "amount".into(), delta: -1, min_bound: None, max_bound: None,
            })],
            Batch::Erase => vec![erase()],
            Batch::EraseThenPut => vec![erase(), self.put(2, 2, 15, false)],
            Batch::Drop => vec![drop()],
            Batch::DropThenDefine => vec![drop(), Mutation::Define(self.definition(self.has(Feature::Bound)))],
            Batch::EndBound => vec![Mutation::Define(self.definition(false))],
            Batch::StageBound => vec![Mutation::PrepareIndex {
                def: self.definition(true),
                lease: rtdb_index::lifecycle::StageLease { owner: b"pairs".to_vec(), expires_at_micros: self.next() + 45 },
            }],
            Batch::Arm => vec![Self::arm(2)],
        }
    }

    fn submission(&mut self, ops: Vec<Mutation>) -> GuardedWrite {
        self.requests += 1;
        BoundedSeats::request(self.requests, ops, DecisionVisibility::unrestricted())
    }

    fn page(&mut self, page: impl FnOnce([u8; 32], RetryIdentity) -> Submit) -> GuardedWrite {
        self.requests += 1;
        let submit = page(rtdb_value::coord::LogId::of(BoundedSeats::DATABASE).bytes(), test_key(&[self.requests; 16]));
        GuardedWrite::adapter_admitted(SWEEP_PRINCIPAL, submit, DecisionVisibility::unrestricted())
    }

    /// Decides `request`, and answers the writes of its record where it applied.
    async fn decide(&mut self, request: &GuardedWrite) -> Result<Option<Vec<Write>>> {
        let at = self.position + 1;
        let append = match resolve_typed(&self.seats.author, &self.seats.buffers, request, at, None).await? {
            Resolved::Decided(append) => append,
            Resolved::Answered(_) => return Ok(None),
            Resolved::NeedReads(_) | Resolved::NotYet { .. } => panic!("the request has its reads and no lower time bound"),
        };
        let TransactionRecord::Tx(tx) = append.record();
        let frame = crate::adapter::SubmitFrame::decode(tx.adapter_frame().expect("a typed record has its frame"))?;
        let receipt = self.seats.adopt_and_replay_prepared(append, at).await?;
        self.position = at;
        let rtdb_typed::judge::BatchOutcome::Writes { writes, .. } = frame.outcome() else { return Ok(None) };
        assert_eq!(receipt.outcome, Outcome::Then);
        self.ledger.extend(writes.iter().filter_map(|write| match write {
            Write::Put { table, row } => rtdb_typed::bound::end_key(table, &row.key()).map(|_| LedgerRow { table: table.clone(), key: row.key() }),
            _ => None,
        }));
        Ok(Some(writes.clone()))
    }

    /// A defined table whose row 1 is past its lifetime at the next record, where it has one, and whose row 2 is live then.
    async fn opened(on: BTreeSet<Feature>) -> Result<Self> {
        let mut pairs = Self {
            seats: BoundedSeats::new().await?, on, position: 1, requests: 1, ledger: Default::default(), expiries: Default::default(),
            defined: true,
        };
        let define = vec![Mutation::Define(pairs.definition(pairs.has(Feature::Bound)))];
        let request = pairs.submission(define);
        assert!(pairs.decide(&request).await?.is_some(), "{:?} is a table", pairs.on);
        pairs.refill().await?;
        Ok(pairs)
    }

    async fn refill(&mut self) -> Result<()> {
        let mut rows = vec![self.put(1, 1, 5, true), self.put(2, 5, 25, true)];
        if self.has(Feature::Deadline) { rows.extend([1, 2].map(Self::arm)); }
        let request = self.submission(rows);
        self.decide(&request).await?;
        Ok(())
    }

    /// The writer's own pages, over what the batches before left: the sweep of what has expired, and the reclamation of what ended.
    async fn upkeep(&mut self) -> Result<()> {
        let due: Vec<_> = self.expiries.iter().filter(|(_, at)| *at <= self.next()).copied().collect();
        if !due.is_empty() {
            let entries = due.iter().map(|&(id, expires)| ExpiryEntry { table: Self::table(), key: row_key(PLACE, &[id]), expires }).collect();
            let request = self.page(|database, key| Submit::sweep(database, key, entries));
            self.decide(&request).await?;
            self.expiries.retain(|entry| !due.contains(entry));
        }
        if !self.ledger.is_empty() {
            let rows = self.ledger.iter().cloned().collect();
            let request = self.page(|database, key| Submit::reclaim_bounds(database, key, rows));
            self.decide(&request).await?;
        }
        Ok(())
    }

    /// Counts the stored rows into the bound that the last batch staged, puts a counted row again and lets the stage expire.
    async fn seed(&mut self, writes: &[Write]) -> Result<()> {
        let staged = writes.iter().find_map(|write| match write {
            Write::Define { lineage: Lineage::Evolves { staged, .. }, .. } => staged.iter().find(|stage| stage.seed.is_some()).cloned(),
            _ => None,
        });
        let Some(stage) = staged else { return Ok(()) };
        let page = BoundSeedPage {
            table: Self::table(), index: stage.index.name.clone(), generation: stage.seed.expect("the stage is seeded"),
            basis: self.position, after: None, through: None, keys: [1, 2].map(|id| row_key(PLACE, &[id])).into(),
        };
        let request = self.page(|database, key| Submit::seed_bound(database, key, page));
        self.decide(&request).await?;
        let put = vec![self.put(2, 6, 15, false)];
        let request = self.submission(put);
        self.decide(&request).await?;
        if self.next() < stage.expires_at_micros { return Ok(()); }
        let expiry = stage.expiry(&Self::table())?;
        let request = self.page(|database, _| Submit::expire_index_stage(database, expiry, [9; 32]));
        self.decide(&request).await?;
        Ok(())
    }

    /// One batch with all that follows from it. Answers whether it applied.
    async fn run(&mut self, batch: Batch) -> Result<bool> {
        let ops = self.batch(batch);
        let request = self.submission(ops);
        let Some(writes) = self.decide(&request).await? else { return Ok(false) };
        if batch == Batch::Drop { self.defined = false; }
        if batch == Batch::StageBound { self.seed(&writes).await?; }
        self.upkeep().await?;
        Ok(true)
    }
}

/// Every table that has one feature or two.
fn tables() -> Vec<BTreeSet<Feature>> {
    let pairs = Feature::ALL.iter().flat_map(|&one| Feature::ALL.iter().map(move |&other| BTreeSet::from([one, other])));
    pairs.collect::<BTreeSet<_>>().into_iter().filter(possible).collect()
}

#[tokio::test]
async fn what_the_judge_writes_over_two_features_the_check_admits_and_a_replay_repeats() -> Result<()> {
    for on in tables() {
        for batch in Batch::ALL.into_iter().filter(|batch| batch.applies(&on)) {
            let mut pairs = Pairs::opened(on.clone()).await?;
            assert!(pairs.run(batch).await?, "{batch:?} applies over {on:?}");
        }
    }
    Ok(())
}

/// Batches after batches over tables with any number of features. The seed names a run, so a failure repeats.
#[tokio::test]
async fn a_seeded_run_of_batches_keeps_the_judge_the_check_and_the_replay_together() -> Result<()> {
    for seed in 0..48u64 {
        let mut state = seed;
        let mut draw = |below: usize| {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mixed = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            ((mixed ^ (mixed >> 31)) % below as u64) as usize
        };
        let mut on: BTreeSet<_> = Feature::ALL.into_iter().filter(|_| draw(2) == 0).collect();
        if !possible(&on) { on.remove(&Feature::Period); }
        let mut pairs = Pairs::opened(on).await?;
        for _ in 0..6 {
            let batch = Batch::ALL[draw(Batch::ALL.len())];
            if !batch.applies(&pairs.on) { continue; }
            if let Err(error) = pairs.run(batch).await { panic!("seed {seed}, {batch:?} over {:?}: {error:?}", pairs.on); }
            if !pairs.defined { break; }
        }
    }
    Ok(())
}

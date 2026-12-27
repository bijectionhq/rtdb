//! A text index over rows that were there before it. The first write after its definition records the counts of every one of
//! them, so a definition whose counts fit no record is refused, and a table whose counts are gone can drop its index. Later
//! writes record only the rows that change.

use rtdb_fold_persisted::{persisted::{ReadSet, prefetch, read_admission}, sections::{SqlTextWriteEdit, TextEraseCorrections, TextWriteUpdates}};
use rtdb_history::admission::SchemaAdmitted;
use rtdb_index::lifecycle::StageLease;
use rtdb_typed::{
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TableName, Value as Typed},
    submit::{Mutation, PutRow, Term},
};
use rtdb_value::{error::OutcomeEffect, logical::ScalarType, schema::Schema};

use super::*;

/// Each row has this many terms of its own. Four rows of them take more than what a definition leaves for them, and a write
/// of one row takes far less.
const TERMS: usize = 30_000;
const ROWS: u8 = 4;

fn body(id: u8) -> String { (0..TERMS).map(|term| format!("t{:x}", usize::from(id) * TERMS + term)).collect::<Vec<_>>().join(" ") }

/// Whose writes the author decides and the follower replays, for either engine.
struct Docs {
    seats: BoundedSeats,
    position: u64,
    typed: bool,
}

impl Docs {
    async fn new(typed: bool) -> Result<Self> {
        let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
        let meta = DbHead::genesis(BoundedSeats::DATABASE.0)
            .admit_schemas(SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID), &inventory)?
            .admit_schemas(SchemaAdmitted::from_single(TextWriteUpdates::NAME, TextWriteUpdates::ID), &inventory)?;
        let mut seats = BoundedSeats::opened(meta, false).await?;
        let memory = || rtdb_budget::memory::MemoryBudget::new(256 << 20);
        seats.author = TransactState::new(seats.author.head().clone(), memory());
        seats.follower = TransactState::new(seats.follower.head().clone(), memory());
        Ok(Self { seats, position: 1, typed })
    }

    fn sql() -> TableRef { TableRef::new("public", "docs") }

    fn name() -> TableName { TableName::new("app", "docs").unwrap() }

    async fn decide(&mut self, typed: Vec<Mutation>, sql: Effects) -> Result<Option<TextWriteUpdates>> {
        let (outcome, counts) = self.answer(typed, sql).await?;
        assert_eq!(outcome, Outcome::Then);
        Ok(counts)
    }

    /// A refusal that the log records takes a position like any other decision.
    async fn answer(&mut self, typed: Vec<Mutation>, sql: Effects) -> Result<(Outcome, Option<TextWriteUpdates>)> {
        let at = self.position + 1;
        let key = u8::try_from(at).unwrap();
        let request = if self.typed {
            BoundedSeats::request(key, typed, DecisionScope::unrestricted())
        } else {
            GuardedWrite { then: sql, ..native_request(&[key; 16]) }
        };
        let state = &self.seats.author;
        let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
        let mut reads = ReadSet::empty(state.cut());
        let mut budget = read_admission(64 << 20)?;
        let append = loop {
            let now = Timestamp(20 * at as i64);
            match state.resolve(&request, &reads, at, now, &[crate::transaction_api::RANKED_INDEX_DECLARATIONS], &claims)? {
                Resolved::NeedReads(keys) => reads.merge(prefetch(state.head(), &self.seats.buffers, &keys, state.cut(), &mut budget).await?)?,
                Resolved::Decided(append) => break append,
                Resolved::Answered(_) | Resolved::NotYet { .. } => panic!("a new request with no lower time bound is decided"),
            }
        };
        let TransactionRecord::Tx(tx) = append.record();
        let counts = tx.text_writes().cloned();
        let outcome = self.seats.adopt_and_replay_prepared(append, at).await?.outcome;
        self.position = at;
        Ok((outcome, counts))
    }

    fn definition(indexed: bool) -> TableDef {
        let index = IndexDef { name: "by_body".into(), kind: IndexKind::Text {
            column: "body".into(), analyzer: "simple".to_owned().try_into().unwrap(), filter_fields: Vec::new(),
        } };
        TableDef {
            table: Self::name(), columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: indexed.then_some(index).into_iter().collect(), valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
        }
    }

    fn index(prepare: Option<StageLease>) -> Declaration {
        Declaration::SideIndex(SideIndexDeclaration {
            name: "by_body".into(), kind: rtdb_fold_persisted::index::sql::SEARCH_KIND, columns: vec!["body".into()],
            partition_columns: Vec::new(), spec: b"\x01\x01\x06simple".to_vec(), prepare,
        })
    }

    async fn declare(&mut self, typed: Mutation, sql: Vec<Declaration>) -> Result<()> {
        let sql = sql.into_iter().map(|change| CatalogEffect::Declare { table: Self::sql(), change }).collect();
        self.decide(vec![typed], Effects::catalog(sql)).await.map(drop)
    }

    async fn create(&mut self, indexed: bool) -> Result<()> {
        let schema = Declaration::Schema(StructFields::from([
            ("_id".to_owned(), LogicalType::Scalar(ScalarType::I64)), ("body".to_owned(), LogicalType::Scalar(ScalarType::Utf8)),
        ]));
        let index = indexed.then(|| Self::index(None));
        self.declare(Mutation::Define(Self::definition(indexed)), [schema].into_iter().chain(index).collect()).await
    }

    /// Declares the index over the rows that the table has: from then on each write maintains it.
    async fn stage(&mut self) -> Result<()> {
        let lease = StageLease { owner: b"builder".to_vec(), expires_at_micros: 1 << 40 };
        self.declare(Mutation::PrepareIndex { def: Self::definition(true), lease: lease.clone() }, vec![Self::index(Some(lease))]).await
    }

    async fn drop_index(&mut self) -> Result<()> {
        self.declare(Mutation::Define(Self::definition(false)), vec![Declaration::DropIndex("by_body".into())]).await
    }

    async fn put(&mut self, id: u8, valid: Interval) -> Result<Option<TextWriteUpdates>> {
        let typed = Mutation::Put { table: Self::name(), row: PutRow {
            bound_debits: Default::default(), id: vec![id], place: b"home".to_vec(), units: Default::default(),
            valid_from: None, valid_to: None, expires: None, columns: [("body".into(), Term::Value(Typed::Utf8(body(id))))].into(),
        } };
        let row = Row {
            id: EntityId::Integer(id.into()), valid: Some(valid.into()),
            cells: StructFields::from([("body".to_owned(), Cell::Value(Value::Utf8(body(id))))]),
        };
        self.decide(vec![typed], Effects::rows(vec![RowEffect::Put { table: Self::sql(), rows: vec![row], if_absent: false }])).await
    }

    async fn delete(&mut self, id: u8) -> Result<()> {
        let typed = Mutation::Delete { table: Self::name(), place: b"home".to_vec(), id: vec![id], units: Default::default() };
        self.decide(vec![typed], Effects::rows(vec![RowEffect::Delete {
            table: Self::sql(), ids: vec![EntityId::Integer(id.into())], valid: None,
        }])).await.map(drop)
    }

    fn row(id: u8, text: String, valid: Interval) -> Row {
        let cells = StructFields::from([("body".to_owned(), Cell::Value(Value::Utf8(text)))]);
        Row { id: EntityId::Integer(id.into()), valid: Some(valid.into()), cells }
    }

    fn rows(rows: Vec<Row>) -> RowEffect { RowEffect::Put { table: Self::sql(), rows, if_absent: false } }

    /// Decides `then` over the SQL table, and answers how many row versions its record counts at the one place.
    async fn moved(&mut self, then: Vec<RowEffect>) -> Result<usize> {
        let counts = self.decide(Vec::new(), Effects::rows(then)).await?.expect("the write has counts");
        let edits: Vec<_> = counts.sql_projections().values().flat_map(BTreeMap::values).collect();
        let [SqlTextWriteEdit::Advance(moved)] = edits[..] else { panic!("one place goes on from its counts: {edits:?}") };
        Ok(moved.len())
    }

    /// The rows and the terms that the SQL text index counts, and whether rows wait to be counted.
    fn held(&self) -> (i128, i128, bool) {
        let head = self.seats.author.head();
        let table = Self::sql();
        let checkpoints: Vec<_> = head.meta.text_checkpoints_at(&table, b"").collect();
        let [(_, epochs)] = checkpoints[..] else { panic!("one index") };
        let counted = epochs.counted();
        (counted.rows, counted.terms, !epochs.due_partitions(head.cut().system_time.0).is_empty())
    }

    /// An indexed SQL table whose rows 0 to 4 all begin before the next write. Their counts together fit no record.
    async fn waiting() -> Result<Self> {
        let mut docs = Self::new(false).await?;
        docs.create(true).await?;
        // The write at position `n` is at the time `20 * n`, and these are the writes 3 to 8.
        for id in 0..5 { docs.put(id, Interval::new(Timestamp(165), Timestamp::MAX)?).await?; }
        // This one also ends before the next write.
        docs.put(5, Interval::from_micros(165, 170)?).await?;
        assert_eq!(docs.held(), (0, 0, false), "no row has begun");
        Ok(docs)
    }

    /// What a restore and a fork leave: the rows and the definitions, and no counts.
    fn lose_counts(&mut self) {
        for state in [&mut self.seats.author, &mut self.seats.follower] {
            let head = state.head().clone();
            let meta = head.meta.record_lineage_masks(head.cut().basis.version(), &[]);
            *state = TransactState::new(head.with_meta(Arc::new(meta)), rtdb_budget::memory::MemoryBudget::new(256 << 20));
        }
    }
}

fn assert_too_large(refused: Result<impl Sized>) {
    let refused = refused.err().expect("the counts fit no record");
    assert_eq!(refused.code, rtdb_log::errors::RECORD_TOO_LARGE, "{refused}");
    assert_eq!(refused.effect(), OutcomeEffect::NotApplied);
    assert_eq!(refused.context.get("index").and_then(|index| index.as_str()), Some("by_body"));
}

/// Unrun.
#[tokio::test]
async fn a_text_index_over_more_rows_than_one_write_can_count_is_refused_at_its_definition() -> Result<()> {
    for typed in [true, false] {
        let mut docs = Docs::new(typed).await?;
        docs.create(false).await?;
        for id in 0..ROWS { docs.put(id, Interval::ALL).await?; }
        let before = docs.seats.author.cut();
        assert_too_large(docs.stage().await);
        assert_eq!(docs.seats.author.cut(), before);
        assert!(docs.put(0, Interval::ALL).await?.is_none(), "the refused index is not there, and the table takes writes");

        for id in 1..ROWS - 1 { docs.delete(id).await?; }
        docs.stage().await?;
        assert!(docs.put(ROWS, Interval::ALL).await?.is_some(), "the first write counts the rows that were there");
    }
    Ok(())
}

/// Unrun. Such a table can be far larger than what one record counts. Its index goes without any count, and comes back only
/// where the counts fit.
#[tokio::test]
async fn a_table_that_grew_with_its_index_and_lost_its_counts_drops_the_index_and_takes_writes_again() -> Result<()> {
    for typed in [true, false] {
        let mut docs = Docs::new(typed).await?;
        docs.create(true).await?;
        for id in 0..ROWS { assert!(docs.put(id, Interval::ALL).await?.is_some()); }
        docs.lose_counts();
        let refused = docs.put(ROWS, Interval::ALL).await.err().expect("the counts fit no record");
        let told = refused.to_string();
        // A typed record keeps the changes of its own write apart.
        for part in [
            "Nothing was written. The text index by_body of ", "A fork and a restored database begin without them",
            &format!("the counts of all {} row versions", ROWS + u8::from(!typed)), "Drop the index, and the table takes writes again.",
        ] {
            assert!(told.contains(part), "{part}: {told}");
        }
        assert_too_large(Err::<(), _>(refused));
        docs.drop_index().await?;
        assert!(docs.put(ROWS, Interval::ALL).await?.is_none());
        assert_too_large(docs.stage().await);
    }
    Ok(())
}

/// Unrun. The first write can come when the rows have begun.
#[tokio::test]
async fn a_definition_counts_the_rows_that_begin_later() -> Result<()> {
    let mut docs = Docs::new(false).await?;
    docs.create(false).await?;
    for id in 0..ROWS { docs.put(id, Interval::new(Timestamp(1 << 30), Timestamp::MAX)?).await?; }
    assert_too_large(docs.stage().await);
    Ok(())
}

/// The follower stages the same rows and reaches the author's head, or [`BoundedSeats::adopt_and_replay_prepared`] panics.
#[tokio::test]
async fn a_write_counts_the_row_whose_valid_time_ended_and_a_replay_agrees() -> Result<()> {
    let mut docs = Docs::new(false).await?;
    docs.create(true).await?;
    // The write at position `n` is at the time `20 * n`, and these are the writes 3 to 6.
    docs.put(1, Interval::from_micros(0, 100)?).await?;
    docs.put(2, Interval::ALL).await?;
    for (id, rows) in [(3, 2), (4, 1)] {
        let counts = docs.put(id, Interval::ALL).await?.expect("the write has counts");
        let edits: Vec<_> = counts.sql_projections().values().flat_map(BTreeMap::values).collect();
        let [SqlTextWriteEdit::Advance(changed)] = edits[..] else { panic!("one place goes on from its counts: {edits:?}") };
        assert_eq!(changed.len(), rows, "row {id}, and row 1 once when it ends");
    }
    Ok(())
}

const ROW_TERMS: i128 = TERMS as i128;

/// Each write takes one waiting row beside its own, and the end is what a count of all rows gives. The follower replays every
/// record to the same head.
#[tokio::test]
async fn rows_that_begin_together_are_counted_over_several_writes() -> Result<()> {
    let mut docs = Docs::waiting().await?;
    // Rows 0 and 1 wait, and neither was ever counted. The new version of row 1 is counted alone.
    let gone = RowEffect::Delete { table: Docs::sql(), ids: vec![EntityId::Integer(0)], valid: None };
    docs.moved(vec![gone, Docs::rows(vec![Docs::row(1, body(1), Interval::ALL)])]).await?;
    assert_eq!(docs.held(), (2, 2 * ROW_TERMS, true));
    for (id, rows, waits) in [(10, 4, true), (11, 6, false)] {
        docs.moved(vec![Docs::rows(vec![Docs::row(id, body(id), Interval::ALL)])]).await?;
        assert_eq!(docs.held(), (rows, rows * ROW_TERMS, waits), "after row {id}");
    }
    assert_eq!(docs.moved(vec![Docs::rows(vec![Docs::row(12, body(12), Interval::ALL)])]).await?, 1, "no row waits");
    Ok(())
}

#[tokio::test]
async fn a_full_write_and_another_definition_leave_waiting_rows_to_later_writes() -> Result<()> {
    let mut docs = Docs::waiting().await?;
    let three = [20, 21, 22].map(|id| Docs::row(id, body(id), Interval::ALL)).into();
    assert_eq!(docs.moved(vec![Docs::rows(three)]).await?, 3, "its own rows leave no room");
    assert_eq!(docs.held(), (3, 3 * ROW_TERMS, true));
    let ordered = rtdb_fold_persisted::meta::IndexDefinition { name: "ordered".into(), column: "body".into(), additional_columns: Vec::new() };
    docs.declare(Mutation::Define(Docs::definition(true)), vec![Declaration::Index(ordered)]).await?;
    let mut id = 30;
    while docs.held().2 {
        assert!(id < 35, "each small write leaves fewer rows waiting");
        docs.moved(vec![Docs::rows(vec![Docs::row(id, "short".into(), Interval::ALL)])]).await?;
        id += 1;
    }
    let short = i128::from(id - 30);
    assert_eq!(docs.held(), (8 + short, 8 * ROW_TERMS + short, false));
    Ok(())
}

/// The erased row waited, and it never enters the counts.
#[tokio::test]
async fn an_erase_counts_no_waiting_row() -> Result<()> {
    let mut docs = Docs::waiting().await?;
    let erase = RowEffect::Erase { table: Docs::sql(), ids: vec![EntityId::Integer(0)], permit_digest: None };
    assert!(docs.decide(Vec::new(), Effects::rows(vec![erase])).await?.is_none(), "the erase corrects the place alone");
    assert_eq!(docs.held(), (0, 0, true));
    for (id, rows) in [(10, 2), (11, 4), (12, 6), (13, 8)] {
        docs.moved(vec![Docs::rows(vec![Docs::row(id, body(id), Interval::ALL)])]).await?;
        assert_eq!(docs.held(), (rows, rows * ROW_TERMS, rows < 8), "after row {id}");
    }
    Ok(())
}

/// The write that counts the row can count it alone, but not in parts.
#[tokio::test]
async fn a_row_that_begins_later_and_that_no_record_could_count_is_refused() -> Result<()> {
    let mut docs = Docs::new(false).await?;
    docs.create(true).await?;
    let text = (0..100_000).map(|term| format!("t{term:x}")).collect::<Vec<_>>().join(" ");
    let later = Interval::new(Timestamp(1 << 30), Timestamp::MAX)?;
    assert_too_large(docs.decide(Vec::new(), Effects::rows(vec![Docs::rows(vec![Docs::row(1, text, later)])])).await);
    assert_eq!(docs.moved(vec![Docs::rows(vec![Docs::row(1, body(1), later)])]).await?, 1);
    Ok(())
}

/// Each version of a row that states no valid time holds from its commit on, so none of them settles the row over all of valid
/// time. Every write here is staged from the versions that it needs and from all of them, or
/// [`BoundedSeats::adopt_and_replay_prepared`] panics.
#[tokio::test]
async fn a_sql_row_with_a_history_takes_each_kind_of_write_from_the_versions_that_it_needs() -> Result<()> {
    let id = || EntityId::Integer(1);
    let put = |text: &str, valid: Option<Interval>, if_absent| Effects::rows(vec![RowEffect::Put {
        table: Docs::sql(), if_absent,
        rows: vec![Row {
            id: id(), valid: valid.map(Into::into),
            cells: StructFields::from([("body".to_owned(), Cell::Value(Value::Utf8(text.into())))]),
        }],
    }]);
    let delete = |valid: Option<Interval>| Effects::rows(vec![RowEffect::Delete {
        table: Docs::sql(), ids: vec![id()], valid: valid.map(Into::into),
    }]);
    let mut docs = Docs::new(false).await?;
    docs.create(true).await?;
    let ordered = rtdb_fold_persisted::meta::IndexDefinition { name: "ordered".into(), column: "body".into(), additional_columns: Vec::new() };
    docs.declare(Mutation::Define(Docs::definition(true)), vec![Declaration::Index(ordered)]).await?;
    // The write at position `n` is at the time `20 * n`, and the first of these is the write 4.
    for text in ["one", "two words", "one", "three more words", "two"] { docs.decide(Vec::new(), put(text, None, false)).await?; }
    docs.decide(Vec::new(), delete(None)).await?;
    docs.decide(Vec::new(), put("again", None, true)).await?;
    let (refused, _) = docs.answer(Vec::new(), put("twice", None, true)).await?;
    assert!(matches!(&refused, Outcome::Refused { error } if error.code == crate::errors::ALREADY_PRESENT), "the row is there: {refused:?}");
    docs.decide(Vec::new(), put("past", Some(Interval::from_micros(90, 130)?), false)).await?;
    docs.decide(Vec::new(), delete(Some(Interval::from_micros(100, 110)?))).await?;
    docs.decide(Vec::new(), put("later", Some(Interval::from_micros(10_000, i64::MAX)?), false)).await?;
    for text in ["words", "one"] { docs.decide(Vec::new(), put(text, None, false)).await?; }

    let state = &docs.seats.author;
    let (table, head) = (Docs::sql(), state.head());
    let iid = head.snapshot().row_iid(&table, &id(), None)?;
    let from = head.cut().system_time;
    let keys = [ReadKey::Believed { table: table.clone(), iid, from }, ReadKey::Point { table: table.clone(), iid }];
    let mut held = Vec::new();
    for key in keys {
        let reads = prefetch(head, &docs.seats.buffers, &[key].into(), head.cut(), &mut read_admission(64 << 20)?).await?;
        held.push(reads.believed(&table, iid, from)?.len());
        assert!(reads.believed(&table, iid, Timestamp::MIN).is_err() || reads.point(&table, iid)?.len() == 12);
    }
    assert_eq!(held, [1, 1], "the newest version settles all that a write from now on can change");
    Ok(())
}

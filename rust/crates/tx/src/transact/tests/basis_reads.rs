//! A batch that read a row, and writes it back on the condition that it is unchanged, asks for what changed since its read and
//! for what stands, and never for the whole history of the row.

use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};
use rtdb_typed::{
    filter::{Column, Compare, Filter, Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, TableDef, TableName, Value as Typed},
    submit::{BoundedAdd, Guard, Instant, Mutation, PutRow, Submit, Term},
};

use super::*;

const ID: &[u8] = &[1];

fn table() -> TableName { TableName::new("app", "hot").unwrap() }

fn put(note: i64, expires: Option<i64>) -> Mutation {
    Mutation::Put { table: table(), row: PutRow {
        id: ID.to_vec(), place: b"home".to_vec(), units: Default::default(), valid_from: None, valid_to: None,
        columns: [("note".into(), Term::Value(Typed::Int64(note)))].into(), expires: expires.map(Instant::At),
        bound_debits: Default::default(),
    } }
}

fn add() -> Mutation {
    Mutation::Add(BoundedAdd {
        table: table(), place: b"home".to_vec(), id: ID.to_vec(), column: "note".into(), delta: 1, min: 0, max: i64::MAX,
        overflow: rtdb_index::total::Overflow::Refuse, expires: None, units_on_create: Default::default(), bindings: Vec::new(),
        bound_debits: Default::default(),
    })
}

fn delete() -> Mutation {
    Mutation::Delete { table: table(), place: b"home".to_vec(), id: ID.to_vec(), units: Default::default() }
}

/// The condition that the row is as the read at the position `since` showed it.
fn unchanged(since: u64) -> Guard {
    Guard::Unchanged {
        predicate: Predicate {
            table: table(), places: [b"home".to_vec()].into(), families: Default::default(), valid: ValidSelect::All,
            filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Typed::Id(ID.to_vec()) }),
        },
        since,
    }
}

fn request(key: u8, guards: Vec<Guard>, ops: Vec<Mutation>) -> GuardedWrite {
    GuardedWrite::adapter_admitted([8; 32], Submit {
        fence_lineage: None, blinding: None, database_id: rtdb_value::coord::LogId::of(BoundedSeats::DATABASE).bytes(),
        retry_key: test_key(&[key; 16]), guards, ops, alternative: None, within: None,
    }, DecisionVisibility::unrestricted())
}

/// A table whose rows may end, and one row that each commit from the third to `last` writes again.
async fn hot_row(last: u8, expires: impl Fn(u8) -> Option<i64>) -> Result<BoundedSeats> {
    let mut seats = BoundedSeats::new().await?;
    let define = Mutation::Define(TableDef {
        table: table(), columns: vec![ColumnDef { name: "note".into(), ty: ColumnType::Int64, nullable: true, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: true, place_by: None, domain: None,
    });
    seats.adopt_and_replay(&request(2, vec![], vec![define]), 2).await?;
    for at in 3..=last {
        let written = request(at, vec![], vec![put(i64::from(at), expires(at))]);
        assert_eq!(seats.adopt_and_replay(&written, u64::from(at)).await?.outcome, Outcome::Then);
    }
    Ok(seats)
}

/// Decides `request` at `now` and answers whether it applies, with the reads of the decision, which never ask for every
/// version of the row.
async fn decide(seats: &BoundedSeats, request: &GuardedWrite, now: i64) -> Result<(bool, ReadSet)> {
    let state = &seats.author;
    let iid = state.head().snapshot().row_iid(&table().table_ref(), &EntityId::Binary(rtdb_value::place::row_key(b"home", ID)), None)?;
    let whole = ReadKey::Point { table: table().table_ref(), iid };
    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    let mut budget = read_admission(4 << 20)?;
    let mut keys = state.read_keys(request, None);
    let mut reads = ReadSet::empty(state.cut());
    loop {
        assert!(!keys.contains(&whole), "the decision asks for the whole history");
        reads.merge(prefetch(state.head(), &seats.buffers, &keys, state.cut(), &mut budget).await?)?;
        match state.resolve(request, &reads, state.cut().basis.position() + 1, Timestamp(now), &[], &claims)? {
            Resolved::NeedReads(more) => keys = more,
            Resolved::Decided(append) => {
                let TransactionRecord::Tx(tx) = append.record();
                assert_eq!(tx.receipt.outcome, Outcome::Then);
                return Ok((true, reads));
            }
            Resolved::Answered(receipt) => {
                assert!(receipt.reservation_guard.is_some(), "only the guard may refuse: {receipt:?}");
                return Ok((false, reads));
            }
            Resolved::NotYet { .. } => panic!("the request names no lower time"),
        }
    }
}

#[tokio::test]
async fn a_row_read_changed_and_written_back_costs_the_versions_since_the_read() -> Result<()> {
    let iid = |seats: &BoundedSeats| seats.author.head().snapshot()
        .row_iid(&table().table_ref(), &EntityId::Binary(rtdb_value::place::row_key(b"home", ID)), None);
    for expires in [None, Some(1 << 40)] {
        let seats = hot_row(60, |_| expires).await?;
        for write in [put(0, expires), add(), delete()] {
            let (applies, reads) = decide(&seats, &request(61, vec![unchanged(60)], vec![write.clone()]), 1_220).await?;
            assert!(applies, "no commit wrote the row since the read");
            assert_eq!(reads.believed(&table().table_ref(), iid(&seats)?, Timestamp::MIN)?.len(), 1);

            let (applies, reads) = decide(&seats, &request(61, vec![unchanged(58)], vec![write]), 1_220).await?;
            assert!(!applies, "two commits wrote the row since the read");
            let held: Vec<_> = reads.since(&table().table_ref(), iid(&seats)?, 58)?.iter().map(|event| event.system_from.0).collect();
            assert_eq!(held, [1_200, 1_180, 1_160], "both changes, and the version that was read");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_row_that_ends_by_the_commit_after_its_read_conflicts_though_no_commit_wrote_it() -> Result<()> {
    // The last put is the commit 9, at 180, and the row that it leaves ends at 200.
    let seats = hot_row(9, |_| Some(200)).await?;
    let guarded = request(10, vec![unchanged(9)], vec![Mutation::Put { table: table(), row: PutRow {
        id: vec![2], place: b"home".to_vec(), units: Default::default(), valid_from: None, valid_to: None,
        columns: Default::default(), expires: None, bound_debits: Default::default(),
    } }]);
    let (applies, reads) = decide(&seats, &guarded, 200).await?;
    assert!(!applies, "the row that was read has ended by the commit");
    let iid = seats.author.head().snapshot()
        .row_iid(&table().table_ref(), &EntityId::Binary(rtdb_value::place::row_key(b"home", ID)), None)?;
    assert_eq!(reads.believed(&table().table_ref(), iid, Timestamp::MIN)?.len(), 1, "its image comes from the version that stands");
    assert!(decide(&seats, &guarded, 199).await?.0, "the row ends one microsecond after the commit");
    Ok(())
}

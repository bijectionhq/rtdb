//! The instant series of a database at the most that they may take of its root: more samples are refused before anything is
//! recorded, what removes samples is not, and a replay takes every record.

use rtdb_typed::{instant::{Edit, Op, Sample}, model::{ColumnDef, ColumnType, TableDef, TableName, ValidMode}, submit::{EraseUnits, Mutation}};

use super::*;

fn series() -> TableName { TableName::new("app", "samples").unwrap() }

fn edit(op: Op) -> Mutation {
    Mutation::InstantSeries(Edit {
        table: series(), place: b"home".to_vec(), series_id: b"x".to_vec(), key_payload: Vec::new(), label: b"home".to_vec(), op,
    })
}

fn sample(at_micros: i64) -> Mutation {
    edit(Op::Put(Sample {
        at_micros, value: vec![1; 8], label: b"home".to_vec(), units: [vec![at_micros as u8; 8]].into(),
        expires_micros: None, expires_after_micros: None, accepted_micros: None,
    }))
}

fn request(key: u8, ops: Vec<Mutation>) -> GuardedWrite { BoundedSeats::request(key, ops, DecisionVisibility::unrestricted()) }

fn limited(state: &TransactState, instant_series_bytes: usize) -> Result<TransactState> {
    let limits = rtdb_fold_persisted::meta::HeadLimits { instant_series_bytes, ..state.head().meta.limits() };
    Ok(TransactState::new(state.head().with_limits(limits)?, Arc::clone(state.memory())))
}

fn held(seats: &BoundedSeats) -> usize { seats.author.head().meta.instant_series().root_bytes() }

/// (Unrun.)
#[tokio::test]
async fn at_the_limit_only_more_samples_are_refused() -> Result<()> {
    let mut seats = BoundedSeats::new().await?;
    let binary = |name: &str| ColumnDef { name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None };
    let define = Mutation::Define(TableDef {
        table: series(), columns: vec![binary("value"), binary("label")], indexes: Vec::new(), valid_mode: ValidMode::Instant,
        expires: true, place_by: None, domain: None,
    });
    let first = request(2, vec![define, sample(4), sample(5), sample(6)]);
    assert_eq!(seats.adopt_and_replay(&first, 2).await?.outcome, Outcome::Then);

    // The author stands at the limit. The follower's is far below what it already holds.
    seats.author = limited(&seats.author, held(&seats))?;
    seats.follower = limited(&seats.follower, 1)?;
    let before = seats.author.cut();
    let more = request(3, vec![sample(7), BoundedSeats::put(2, None, 10)]);
    let refused = prepare_typed(&seats.author, &seats.buffers, &more, 3, None).await.err().expect("no room for a sample");
    assert_eq!(refused.code, rtdb_fold_persisted::errors::INSTANT_SERIES_FULL);
    assert_eq!(seats.author.cut(), before);

    let erase = Mutation::Erase(EraseUnits { units: [vec![5; 8]].into(), permit: [7; 32], hold: None, requested_at: None });
    let passing = [vec![BoundedSeats::put(2, None, 10)], vec![edit(Op::Point(4))], vec![edit(Op::Span { from: 0, to: Some(5) })], vec![erase]];
    for (position, ops) in (3u64..).zip(passing) {
        let applied = seats.adopt_and_replay(&request(position as u8 + 1, ops), position).await?;
        assert_eq!(applied.outcome, Outcome::Then, "at {position}");
    }

    seats.author = limited(&seats.author, rtdb_typed::instant::MAX_INSTANT_SERIES_BYTES)?;
    let applied = seats.adopt_and_replay(&request(9, vec![sample(8)]), 7).await?;
    assert_eq!(applied.outcome, Outcome::Then, "the replay takes a sample above its own limit");
    assert!(held(&seats) > seats.follower.head().meta.limits().instant_series_bytes);
    Ok(())
}

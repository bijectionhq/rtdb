//! A batch that read a row, and writes it back on the condition that it is unchanged, asks for what changed since its read and
//! for what stands, and never for the whole history of the row.

use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};
use rtdb_read::{
    filter::{Column, Compare, Filter, Predicate, ValidSelect, WitnessSelection},
    query::{Answer, Query, Shape},
    read::TypedAnswer,
    summary_witness::SummaryWitness,
};
use rtdb_submit::submit::{AtomicAdd, EraseScope, Evidence, Guard, Instant, Mutation, PutRow, Refusal, Submit, Term};
use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, TableName, Value as Typed};
use rtdb_query::sections::query_witness::QueryReplay;
use rtdb_index_witness::witness::WitnessEvidence;

use super::*;

const ID: &[u8] = &[1];

fn table() -> TableName { TableName::new("app", "hot").unwrap() }

fn put(note: i64, expires: Option<i64>) -> Mutation {
    Mutation::Put { table: table(), row: PutRow {
        key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: ID.to_vec() }, units: Default::default(), valid_from: None, valid_to: None,
        columns: [("note".into(), Term::Value(Typed::Int64(note)))].into(), expires: expires.map(Instant::At),

    } }
}

fn add() -> Mutation {
    Mutation::AtomicAdd(AtomicAdd {
        table: table(), key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: ID.to_vec() }, column: "note".into(), delta: 1, min: Some(0), max: None,

    })
}

fn delete() -> Mutation {
    Mutation::Delete { table: table(), key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: ID.to_vec() }, units: Default::default() }
}

/// A put of another row, so that only the guard reads the first one.
fn put_beside() -> Mutation {
    Mutation::Put { table: table(), row: PutRow {
        key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: vec![2] }, units: Default::default(), valid_from: None, valid_to: None,
        columns: Default::default(), expires: None,
    } }
}

fn unit(at: u8) -> Vec<u8> { format!("unit/{at}").into_bytes() }

/// The row as the commit `at` writes it, with a unit of its own.
fn put_named(at: u8) -> Mutation {
    let Mutation::Put { table, mut row } = put(i64::from(at), None) else { unreachable!("a put") };
    row.units = [unit(at)].into();
    Mutation::Put { table, row }
}

/// The row after the commits from the third to `last`, each version with its own unit.
async fn named_row(last: u8) -> Result<BoundedSeats> {
    let mut seats = hot_row(2, |_| None).await?;
    for at in 3..=last {
        assert_eq!(seats.adopt_and_replay(&request(at, vec![], vec![put_named(at)]), u64::from(at)).await?.outcome, Outcome::Then);
    }
    Ok(seats)
}

/// What a count of the row's place saw at the cut of `owner`, as the witness that a guard names.
fn witness(owner: &TransactState) -> WitnessEvidence<WitnessSelection, SummaryWitness> {
    let count = Query {
        predicate: Predicate {
            table: table(), partition_in: [b"home".to_vec()].into(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
        },
        shape: Shape::Count, staged: Default::default(), section_after: None,
    };
    let one = TypedAnswer {
        def: Arc::new(definition()), visibility_column: None, uncovered_fields: Default::default(), answer: Answer::Count(1),
        section_footprint: None, series_digest: None, row_erasure: None, count_contributors: None, row_system_from: None,
    };
    let cut = owner.cut();
    QueryReplay::observed(
        cut, owner.head().meta.incarnation_at(cut.basis.position()), &rtdb_domain::scope::ScopeFilter::Database, &count, &one,
    ).unwrap().expect("a count is recorded").witness().clone()
}

/// A put beside the row on the condition that `witness` still holds.
fn witnessed(key: u8, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>) -> GuardedWrite {
    let sealed = vec![7; 24];
    let mut request = request(key, vec![Guard::Witnessed { sealed: sealed.clone() }], vec![put_beside()]);
    request.adapter.as_mut().unwrap().witnesses.insert(sealed, Ok(witness.clone()));
    request
}

/// The condition that the row is as the read at the position `since` showed it.
fn unchanged(since: u64) -> Guard {
    Guard::Unchanged {
        predicate: Predicate {
            table: table(), partition_in: [b"home".to_vec()].into(), partition_prefixes: Default::default(), valid: ValidSelect::All,
            filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Typed::Id(ID.to_vec()) }),
        },
        since,
    }
}

fn request(key: u8, guards: Vec<Guard>, ops: Vec<Mutation>) -> GuardedWrite {
    GuardedWrite::adapter_admitted([8; 32], Submit {
        blinding: None, database_id: rtdb_storage_encoding::coord::LogId::of(BoundedSeats::DATABASE).bytes(),
        retry_key: test_key(&[key; 16]), guards, ops, within: None,
    }, DecisionScope::unrestricted())
}

fn definition() -> TableDef {
    TableDef {
        table: table(), columns: vec![ColumnDef { name: "note".into(), ty: ColumnType::Int64, nullable: true, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: true, primary_key: vec!["_id".into()], partition_by: None,
    }
}

/// A table whose rows may end, and one row that each commit from the third to `last` writes again.
async fn hot_row(last: u8, expires: impl Fn(u8) -> Option<i64>) -> Result<BoundedSeats> {
    let mut seats = BoundedSeats::new().await?;
    seats.adopt_and_replay(&request(2, vec![], vec![Mutation::Define(definition())]), 2).await?;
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
    let iid = state.head().snapshot().row_iid(&table().table_ref(), &EntityId::Binary(rtdb_storage_encoding::row_key::row_key(b"home", ID)), None)?;
    let whole = ReadKey::Point { table: table().table_ref(), iid };
    let claims = rtdb_token_issuer::VerifiedClaims::default();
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
        .row_iid(&table().table_ref(), &EntityId::Binary(rtdb_storage_encoding::row_key::row_key(b"home", ID)), None);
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
    let guarded = request(10, vec![unchanged(9)], vec![put_beside()]);
    let (applies, reads) = decide(&seats, &guarded, 200).await?;
    assert!(!applies, "the row that was read has ended by the commit");
    let iid = seats.author.head().snapshot()
        .row_iid(&table().table_ref(), &EntityId::Binary(rtdb_storage_encoding::row_key::row_key(b"home", ID)), None)?;
    assert_eq!(reads.believed(&table().table_ref(), iid, Timestamp::MIN)?.len(), 1, "its image comes from the version that stands");
    assert!(decide(&seats, &guarded, 199).await?.0, "the row ends one microsecond after the commit");
    Ok(())
}

#[tokio::test]
async fn a_witness_of_a_changed_row_reads_the_versions_since_its_cut_and_the_one_that_stood_there() -> Result<()> {
    let mut seats = named_row(6).await?;
    let witness = witness(&seats.author);
    assert!(decide(&seats, &witnessed(7, &witness), 140).await?.0, "no commit wrote the row since the witness");
    for at in 7..=8 {
        seats.adopt_and_replay(&request(at, vec![], vec![put_named(at)]), u64::from(at)).await?;
    }
    let (applies, reads) = decide(&seats, &witnessed(9, &witness), 180).await?;
    assert!(!applies, "two commits wrote the row since the witness");
    let iid = seats.author.head().snapshot()
        .row_iid(&table().table_ref(), &EntityId::Binary(rtdb_storage_encoding::row_key::row_key(b"home", ID)), None)?;
    let held: Vec<_> = reads.since(&table().table_ref(), iid, 6)?.iter().map(|event| event.system_from.0).collect();
    assert_eq!(held, [160, 140, 120]);
    let dependencies = reads.dependencies();
    let named: Vec<u8> = (3..=8).filter(|at| dependencies.contains(&unit(*at))).collect();
    assert_eq!(named, [6, 7, 8], "the state at the cut and each change since, and no older version");
    Ok(())
}

#[tokio::test]
async fn a_witness_ends_with_its_row_at_the_instant_of_the_commit() -> Result<()> {
    let seats = hot_row(9, |_| Some(200)).await?;
    let guarded = witnessed(10, &witness(&seats.author));
    assert!(!decide(&seats, &guarded, 200).await?.0, "the row that was read has ended by the commit");
    assert!(decide(&seats, &guarded, 199).await?.0, "the row ends one microsecond after the commit");
    Ok(())
}

/// A receipt names the units of the versions that its decision judged. It also names each row, and an erase of an older version
/// names that row, so it redacts the receipt too.
#[tokio::test]
async fn a_receipt_names_the_unit_of_the_version_at_the_basis_and_of_no_older_one() -> Result<()> {
    for erased in [5, 3] {
        let mut seats = named_row(5).await?;
        let absent = Guard::Absent {
            predicate: Predicate {
                table: table(), partition_in: [b"home".to_vec()].into(), partition_prefixes: Default::default(),
                valid: ValidSelect::All,
                filter: Some(Filter::And(vec![
                    Filter::Compare { column: Column::Id, op: Compare::Eq, value: Typed::Id(ID.to_vec()) },
                    Filter::Compare { column: Column::Field("note".into()), op: Compare::Eq, value: Typed::Int64(999) },
                ])),
            },
        };
        let guarded = request(6, vec![absent], vec![put_beside()]);
        let append = prepare_typed(&seats.author, &seats.buffers, &guarded, 6, None).await?;
        let TransactionRecord::Tx(tx) = append.record();
        let named: Vec<u8> = (3..=5).filter(|at| tx.receipt_units().contains(&unit(*at))).collect();
        assert_eq!(named, [5]);
        assert_eq!(seats.adopt_and_replay_prepared(append, 6).await?.outcome, Outcome::Then);

        let erase = Mutation::Erase(EraseScope { scope_keys: [unit(erased)].into() });
        let append = prepare_typed(&seats.author, &seats.buffers, &request(7, vec![], vec![erase]), 7, None).await?;
        // Each head takes the masks of the ledger entry, as a writer does before it answers again.
        let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
        let TransactionRecord::Tx(tx) = append.record();
        let at = tx.receipt.system_time;
        masks.close_units(crate::record_effect::closed_by(tx.effects()).into_iter().map(|unit| unit.0), at);
        for effect in tx.effects() {
            let Effect::EraseVersions { table, iid, versions, .. } = effect else { continue };
            for version in versions { masks.erase_version(table, *iid, *version, (at, 7)); }
        }
        assert_eq!(seats.adopt_and_replay_prepared(append, 7).await?.outcome, Outcome::Then);
        let owner = TransactState::new(seats.author.head().with_lineage_erasures(Arc::new(masks)), Arc::clone(seats.author.memory()));

        let claims = rtdb_token_issuer::VerifiedClaims::default();
        let mut budget = read_admission(4 << 20)?;
        let reads = prefetch(owner.head(), &seats.buffers, &owner.read_keys(&guarded, None), owner.cut(), &mut budget).await?;
        let Resolved::Answered(retry) = owner.resolve(&guarded, &reads, 8, Timestamp(180), &[], &claims)?
            else { panic!("a retry decides nothing") };
        assert!(matches!(retry.adapter, Some(Evidence::Unrecorded(Refusal::RetryUnverifiable { position: rtdb_storage_encoding::coord::Version(6) }))),
            "after an erase of the unit of version {erased}");
    }
    Ok(())
}

/// An erase by unit writes no version of the row, so a SQL claim asks the masks of its head and the ledger for it.
#[tokio::test]
async fn a_sql_claim_from_before_an_erase_by_unit_fails_and_one_since_it_holds() -> Result<()> {
    use rtdb_fold_core::erasure::{ErasedSubjects, LineageErasures};
    use rtdb_domain::claim::evidence::ClaimEvidence;
    use rtdb_domain::claim::footprint::{ClaimFootprint, ClaimRegion};

    let mut seats = named_row(5).await?;
    let erase = Mutation::Erase(EraseScope { scope_keys: [unit(5)].into() });
    let append = prepare_typed(&seats.author, &seats.buffers, &request(6, vec![], vec![erase]), 6, None).await?;
    let TransactionRecord::Tx(tx) = append.record();
    let at = tx.receipt.system_time;
    let (mut in_flight, mut entered) = (LineageErasures::default(), LineageErasures::default());
    for effect in tx.effects() {
        let Effect::EraseVersions { table, iid, versions, .. } = effect else { continue };
        for version in versions { in_flight.erase_version(table, *iid, *version, (at, 6)); }
        entered.record_boundaries(BoundedSeats::DATABASE.0, &ErasedSubjects {
            t_e: at, version: 6, tables: Default::default(),
            versions: [(table.clone(), [(*iid, versions.iter().copied().collect())].into())].into(),
        });
    }
    assert_eq!(seats.adopt_and_replay_prepared(append, 6).await?.outcome, Outcome::Then);
    let mut retired = LineageErasures::default();
    retired.retire_through(BoundedSeats::DATABASE.0, 6);

    let stored = table().table_ref();
    for masks in [in_flight, entered, retired] {
        let head = seats.author.head().with_lineage_erasures(Arc::new(masks));
        let iid = head.snapshot().row_iid(&stored, &EntityId::Binary(rtdb_storage_encoding::row_key::row_key(b"home", ID)), None)?;
        let cut = seats.author.cut();
        let row = |standing| ClaimRegion::Row { table: stored.clone(), iid, standing };
        let keys = [
            db_writer::claim_read(&stored, iid, true, 5), db_writer::claim_read(&stored, iid, true, 6),
            db_writer::claim_read(&stored, iid, false, 5), ReadKey::BatchTime { pos: 5 },
            ReadKey::Range { table: stored.clone(), lo: Vec::new(), hi: Vec::new() },
        ].into();
        let mut budget = read_admission(4 << 20)?;
        let held = prefetch(&head, &seats.buffers, &keys, cut, &mut budget).await?;
        let reads = db_writer::Reads::new(&held, &head);
        let view = state::View { head: &head, cut, reads: &reads };
        for region in [row(true), row(false), ClaimRegion::Table(stored.clone())] {
            for (basis, holds) in [(5, false), (6, true)] {
                let claim = ClaimEvidence {
                    basis: Basis::new(cut.basis.database_id(), basis), footprint: ClaimFootprint::from_regions([region.clone()]),
                    binding: Default::default(), live_at: None, valid_at: None,
                };
                assert_eq!(decide::claim_unchanged(&view, &claim, cut.system_time, &DecisionScope::unrestricted(),
                    &decide::WrittenRows::default())?, holds, "{region:?} from the cut {basis}");
            }
        }
    }
    Ok(())
}

/// The index entries of a unit and of an expiry name the row for each version that ever carried one. The guard asks what stands.
#[tokio::test]
async fn a_guard_that_no_row_matches_reads_only_what_stands_of_the_rows_that_an_index_names() -> Result<()> {
    let absent = |filter: Option<Filter>| Guard::Absent { predicate: Predicate {
        table: table(), partition_in: [b"home".to_vec()].into(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter,
    } };
    let carries = |at| Some(Filter::Contains { column: Column::Units, value: Typed::Binary(unit(at)) });
    let ends_before = |end| Some(Filter::Compare { column: Column::Expires, op: Compare::Lt, value: Typed::Timestamp(end) });
    let noted = |note| Some(Filter::Compare { column: Column::Field("note".into()), op: Compare::Eq, value: Typed::Int64(note) });
    let (named, ending) = (named_row(6).await?, hot_row(6, |at| Some(10_000 + i64::from(at))).await?);
    let stored = table().table_ref();
    for (seats, passes, conflicts) in [
        (&named, carries(3), carries(6)), (&named, noted(3), noted(6)), (&ending, ends_before(10_005), ends_before(10_007)),
    ] {
        assert!(!decide(seats, &request(7, vec![absent(conflicts)], vec![put_beside()]), 140).await?.0, "the row matches as it stands");
        let (applies, reads) = decide(seats, &request(7, vec![absent(passes)], vec![put_beside()]), 140).await?;
        assert!(applies, "only older versions of the row matched");
        let iid = seats.author.head().snapshot()
            .row_iid(&stored, &EntityId::Binary(rtdb_storage_encoding::row_key::row_key(b"home", ID)), None)?;
        let (lo, hi) = rtdb_query::sections::index_seek::place_rows(b"home");
        let held = reads.believed(&stored, iid, Timestamp::MIN)
            .or_else(|_| reads.seek(&stored, &lo, &hi).map(|rows| rows[0].1.as_slice()))?;
        assert_eq!(held.iter().map(|event| event.system_from.0).collect::<Vec<_>>(), [120]);
        assert!((3..6).all(|at| !reads.dependencies().contains(&unit(at))));
    }
    Ok(())
}

use super::*;

/// A counter that every commit writes again has one version that stands. Neither the decision of the next add nor its replay
/// asks for the versions behind it.
#[tokio::test]
async fn an_add_to_a_counter_reads_the_version_that_stands_and_not_its_history() -> Result<()> {
    use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};
    use rtdb_submit::submit::{AtomicAdd, Mutation};

    let mut seats = BoundedSeats::new().await?;
    let unrestricted = DecisionScope::unrestricted;
    let add = |key| BoundedSeats::request(key, vec![Mutation::AtomicAdd(AtomicAdd {
        table: BoundedSeats::table(), key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: vec![1] }, column: "note".into(), delta: 1, min: Some(0), max: None,

    })], unrestricted());
    for key in 2..=60 {
        assert_eq!(seats.adopt_and_replay(&add(key), u64::from(key)).await?.outcome, Outcome::Then);
    }

    let table = BoundedSeats::table().table_ref();
    let iid = seats.author.head().snapshot().row_iid(&table, &EntityId::Binary(rtdb_storage_encoding::row_key::row_key(b"home", &[1])), None)?;
    let whole = ReadKey::Point { table: table.clone(), iid };
    let request = add(61);
    let claims = rtdb_token_issuer::VerifiedClaims::default();
    let mut budget = read_admission(4 << 20)?;
    let mut keys = seats.author.read_keys(&request, None);
    let mut reads = ReadSet::empty(seats.author.cut());
    let append = loop {
        assert!(!keys.contains(&whole), "the decision asks for the whole history");
        reads.merge(prefetch(seats.author.head(), &seats.buffers, &keys, seats.author.cut(), &mut budget).await?)?;
        match seats.author.resolve(&request, &reads, 61, Timestamp(1_220), &[], &claims)? {
            Resolved::NeedReads(more) => keys = more,
            Resolved::Decided(append) => break append,
            _ => panic!("a new request is decided"),
        }
    };
    assert_eq!(reads.believed(&table, iid, Timestamp::MIN)?.len(), 1);
    let replay = seats.follower.index_reads(append.record());
    assert!(replay.contains(&ReadKey::Believed { table, iid, from: Timestamp::MIN }) && !replay.contains(&whole));
    Ok(())
}

/// A node without a free byte refuses no ordered record. The replay waits until the turn beyond the node's memory is free.
#[tokio::test]
async fn a_replay_waits_for_its_turn_beyond_the_memory_of_the_node_and_gives_it_back() -> Result<()> {
    use std::{future::Future, task::{Context, Poll, Waker}};

    let seats = BoundedSeats::new().await?;
    let put = BoundedSeats::request(2, vec![BoundedSeats::put(1, Some(1), 0)], DecisionScope::unrestricted());
    let append = prepare_typed(&seats.author, &seats.buffers, &put, 2, None).await?;
    let node = rtdb_budget::memory::MemoryBudget::new(0);
    let replay = TransactState::new(seats.follower.head().clone(), Arc::clone(&node));

    let erase = node.overdraft();
    let held = erase.reserve(1)?;
    let mut reads = Box::pin(replay.derivation_reads(&seats.buffers, append.record()));
    for _ in 0..1_000 {
        assert!(matches!(reads.as_mut().poll(&mut Context::from_waker(Waker::noop())), Poll::Pending));
        tokio::task::yield_now().await;
    }
    drop(held);
    let read = reads.await?;
    assert!(read.is_some() && node.overdraft().reserve(1).is_err(), "the turn lasts until the record is applied");
    drop(read);
    assert!(node.overdraft().reserve(1).is_ok());
    Ok(())
}

/// The ledger names no row of a retired erase, so a guard from before it reads again, whatever rows it asks for. The decision is
/// in the record: a follower that knows of the retirement replays a write that the author accepted without it.
#[tokio::test]
async fn a_guard_from_before_a_retired_erase_reads_again_and_no_replay_asks() -> Result<()> {
    use rtdb_read::filter::{Predicate, ValidSelect};
    use rtdb_submit::submit::{Evidence, Guard, Refusal};

    let guarded = |key: u8, since| {
        let mut request = BoundedSeats::request(key, vec![BoundedSeats::put(key, None, 0)], DecisionScope::unrestricted());
        request.adapter.as_mut().unwrap().submit.guards = vec![Guard::Unchanged { since, predicate: Predicate {
            table: BoundedSeats::table(), partition_in: [b"elsewhere".to_vec()].into(), partition_prefixes: Default::default(),
            valid: ValidSelect::All, filter: None,
        } }];
        request
    };
    let mut seats = BoundedSeats::new().await?;
    for key in 2..=3 {
        let put = BoundedSeats::request(key, vec![BoundedSeats::put(key, None, 0)], DecisionScope::unrestricted());
        seats.adopt_and_replay(&put, u64::from(key)).await?;
    }
    seats.follower = BoundedSeats::retired(&seats.follower, 3);
    let first = seats.adopt_and_replay(&guarded(4, 2), 4).await?;
    assert_eq!(first.outcome, Outcome::Then);

    seats.author = BoundedSeats::retired(&seats.author, 3);
    let Resolved::Answered(retry) = resolve_typed(&seats.author, &seats.buffers, &guarded(4, 2), 5, None).await? else {
        panic!("a retry decides nothing")
    };
    assert_eq!(retry, Receipt { replayed: true, ..first });
    let Resolved::Answered(refused) = resolve_typed(&seats.author, &seats.buffers, &guarded(5, 2), 5, None).await? else {
        panic!("a retired basis records nothing")
    };
    assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::BasisRetired { guard: 0, floor: rtdb_storage_encoding::coord::Version(4) })));
    assert_eq!(seats.adopt_and_replay(&guarded(5, 3), 5).await?.outcome, Outcome::Then);
    Ok(())
}

/// A recorded answer from before a retired erase is no witness any more, also where nothing changed at its places. One recorded
/// since the erase stands.
#[tokio::test]
async fn an_answer_from_before_a_retired_erase_is_an_invalid_witness() -> Result<()> {
    use rtdb_read::{filter::{Predicate, ValidSelect}, query::{Answer, Query, Shape}, read::TypedAnswer};
    use rtdb_submit::submit::{Evidence, Guard, Refusal};
    use rtdb_schema::model::TableDef;
    use rtdb_query::sections::query_witness::QueryReplay;

    let count = Query {
        predicate: Predicate {
            table: BoundedSeats::table(), partition_in: [b"elsewhere".to_vec()].into(), partition_prefixes: Default::default(),
            valid: ValidSelect::All, filter: None,
        },
        shape: Shape::Count, staged: Default::default(), section_after: None,
    };
    let none = TypedAnswer {
        def: Arc::new(TableDef {
            table: BoundedSeats::table(), columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: false,
            primary_key: vec!["_id".into()], partition_by: None,
        }),
        visibility_column: None, uncovered_fields: Default::default(), answer: Answer::Count(0), section_footprint: None,
        series_digest: None, row_erasure: None, count_contributors: None, row_system_from: None,
    };
    let recorded = |owner: &TransactState| {
        let cut = owner.cut();
        QueryReplay::observed(
            cut, owner.head().meta.incarnation_at(cut.basis.position()), &rtdb_domain::scope::ScopeFilter::Database, &count, &none,
        ).unwrap().expect("a count is recorded")
    };
    let guarded = |key: u8, answer: &QueryReplay| {
        let (sealed, recipe) = (vec![7; 24], vec![2; 48]);
        let mut request = BoundedSeats::request(key, vec![BoundedSeats::put(key, None, 0)], DecisionScope::unrestricted());
        let adapter = request.adapter.as_mut().unwrap();
        let dependency = rtdb_read::query_witness::QueryWitness { sealed, recipe };
        adapter.answers.insert(dependency.cache_key(), Ok(answer.clone()));
        adapter.submit.guards = vec![Guard::Query(dependency)];
        request
    };
    let put = |key: u8| BoundedSeats::request(key, vec![BoundedSeats::put(key, None, 0)], DecisionScope::unrestricted());

    let mut seats = BoundedSeats::new().await?;
    seats.adopt_and_replay(&put(2), 2).await?;
    let before = recorded(&seats.author);
    seats.adopt_and_replay(&put(3), 3).await?;
    let since = recorded(&seats.author);
    assert_eq!(seats.adopt_and_replay(&guarded(4, &before), 4).await?.outcome, Outcome::Then, "nothing changed at its places");

    seats.author = BoundedSeats::retired(&seats.author, 3);
    let Resolved::Answered(refused) = resolve_typed(&seats.author, &seats.buffers, &guarded(5, &before), 5, None).await? else {
        panic!("an invalid witness records nothing")
    };
    assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::InvalidReadWitness { guard: 0, answer_floor: None })));
    assert_eq!(seats.adopt_and_replay(&guarded(5, &since), 5).await?.outcome, Outcome::Then);
    Ok(())
}

#[tokio::test]
async fn a_family_erase_resolution_refuses_a_grant_from_before_its_head() -> Result<()> {
    let mut seats = BoundedSeats::new().await?;
    let put = BoundedSeats::request(2, vec![BoundedSeats::put(1, Some(1), 0)], DecisionScope::unrestricted());
    seats.adopt_and_replay(&put, 2).await?;
    let erase = rtdb_fold_core::erasure::FamilyErase {
        issuer: [1; 16], position: 9, units: [rtdb_storage_encoding::key_id::KeyId::of(b"unit/subject").0].into(),
    };
    let last = seats.author.cut().predecessor_time().unwrap();

    assert_eq!(seats.resolve_after(Some(Timestamp(last.0 - 1)), &erase, 3).await.err(), Some(crate::errors::invalid_record()));
    assert!(seats.resolve_after(Some(last), &erase, 3).await.is_ok());
    Ok(())
}

/// A member's resolution ends the rows its own history holds, so the bound that charged them has their room again. A retry of
/// the same family erase answers the first receipt and refunds nothing more.
#[tokio::test]
async fn a_family_erase_resolution_refunds_the_bound_of_each_row_it_ends_once() -> Result<()> {
    use crate::decide::Dispatched;
    use rtdb_submit::submit::Mutation;

    let mut seats = BoundedSeats::new().await?;
    let unit = b"unit/subject".to_vec();
    let Mutation::Put { table, mut row } = BoundedSeats::put(1, Some(3), 0) else { unreachable!("a put") };
    row.units = [unit.clone()].into();
    let held = vec![Mutation::Put { table, row }, BoundedSeats::put(2, Some(2), 0)];
    let unrestricted = DecisionScope::unrestricted;
    assert_eq!(seats.adopt_and_replay(&BoundedSeats::request(2, held, unrestricted()), 2).await?.outcome, Outcome::Then);

    let erase = rtdb_fold_core::erasure::FamilyErase {
        issuer: [1; 16], position: 9, units: [rtdb_storage_encoding::key_id::KeyId::of(&unit).0].into(),
    };
    let Dispatched::Decided(append) = seats.resolve(&erase, 3).await? else { panic!("a first resolution appends") };
    seats.adopt_and_replay_prepared(append, 3).await?;
    let Dispatched::Answered(retry) = seats.resolve(&erase, 4).await? else { panic!("a resolution decides once") };
    assert!(retry.replayed && retry.basis.position() == 3);

    let fill = BoundedSeats::request(4, vec![BoundedSeats::put(3, Some(3), 0)], unrestricted());
    assert_eq!(seats.adopt_and_replay(&fill, 4).await?.outcome, Outcome::Then, "2 stay charged and 3 came back");
    let over = BoundedSeats::request(5, vec![BoundedSeats::put(4, Some(1), 0)], unrestricted());
    assert!(matches!(seats.adopt_and_replay(&over, 5).await?.outcome, Outcome::Refused { .. }), "exactly 3 came back");
    Ok(())
}

/// Once a member has resolved an erase, none of its later frames carries content of the closed unit: neither the request a
/// window refuses, nor the arm a condition did not select. A native write names no unit. Each keeps its position and
/// its answer, at the writer and at a follower that replayed the frame. This is the premise of
/// `RTDB.Erase.FrameBound.reflecting_root_bounds`.
#[tokio::test]
async fn a_frame_after_an_erase_carries_no_content_of_the_closed_unit() -> Result<()> {
    use rtdb_fold_persisted::{persisted::{prefetch, read_admission}, sections::TxBatch};
    use rtdb_read::filter::{Predicate, ValidSelect};
    use rtdb_submit::submit::{EraseScope, Evidence, Guard, HistoryWindow, Mutation, Refusal};

    const UNIT: &[u8] = b"unit/subject-of-the-erase";
    fn holds(append: &PreparedAppend, content: &[u8]) -> bool {
        let batch = append.entry().unwrap().decode_section::<TxBatch>().unwrap().unwrap();
        prost::Message::encode_to_vec(&batch.record).windows(content.len()).any(|window| window == content)
    }
    let unrestricted = DecisionScope::unrestricted;
    let mut seats = BoundedSeats::new().await?;
    let named = |id| {
        let Mutation::Put { table, mut row } = BoundedSeats::put(id, Some(1), 0) else { unreachable!("a put") };
        row.units = [UNIT.to_vec()].into();
        Mutation::Put { table, row }
    };
    let plain = |id| BoundedSeats::put(id, None, 0);

    // Before the erase the writer cannot know the unit closes, so a frame may carry it. The bound covers that frame.
    let first = prepare_typed(&seats.author, &seats.buffers, &BoundedSeats::request(2, vec![named(1), plain(2)], unrestricted()), 2, None).await?;
    assert!(holds(&first, UNIT));
    seats.adopt_and_replay_prepared(first, 2).await?;
    let erase = Mutation::Erase(EraseScope { scope_keys: [UNIT.to_vec()].into() });
    let erased = prepare_typed(&seats.author, &seats.buffers, &BoundedSeats::request(3, vec![erase], unrestricted()), 3, None).await?;
    // An erase by unit stages no event for the versions it ends: the ledger entry it owes hides them. Each head takes the
    // mask of that entry here, as the writer's head does before it decides again.
    let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
    let TransactionRecord::Tx(tx) = erased.record();
    let at = tx.receipt.system_time;
    masks.close_units(crate::record_effect::closed_by(tx.effects()).into_iter().map(|unit| unit.0), at);
    for effect in tx.effects() {
        let Effect::EraseVersions { table, iid, versions, .. } = effect else { continue };
        for version in versions { masks.erase_version(table, *iid, *version, (at, 3)); }
    }
    assert!(masks.closes_in_memory(&rtdb_storage_encoding::key_id::KeyId::of(UNIT).0));
    assert_eq!(seats.adopt_and_replay_prepared(erased, 3).await?.outcome, Outcome::Then);
    let masks = Arc::new(masks);
    for owner in [&mut seats.author, &mut seats.follower] {
        *owner = TransactState::new(owner.head().with_lineage_erasures(Arc::clone(&masks)), Arc::clone(owner.memory()));
    }

    let mut late = BoundedSeats::request(4, vec![named(3)], unrestricted());
    late.adapter.as_mut().unwrap().submit.within = Some(HistoryWindow::Before(Timestamp(1)));

    let mut answers = Vec::new();
    for (position, request) in [(4, &late)] {
        let canonical = request.canonical_request()?;
        assert!(canonical.as_bytes().windows(UNIT.len()).any(|window| window == UNIT), "the request itself has the content");
        let append = prepare_typed(&seats.author, &seats.buffers, request, position, None).await?;
        let TransactionRecord::Tx(tx) = append.record();
        let adapter = &tx.receipt.adapter;
        assert!(matches!(adapter, Some(Evidence::Refused(Refusal::OutsideWindow(_)))), "position {position} answers {adapter:?}");
        assert!(!tx.receipt_units().contains(UNIT), "the receipt at {position} depends on the closed unit");
        assert!(!holds(&append, UNIT), "the frame at {position} carries content of the closed unit");
        answers.push((request, seats.adopt_and_replay_prepared(append, position).await?));
    }

    let claims = rtdb_token_issuer::VerifiedClaims::default();
    for owner in [&seats.author, &seats.follower] {
        for (request, receipt) in &answers {
            let mut budget = read_admission(4 << 20)?;
            let reads = prefetch(owner.head(), &seats.buffers, &owner.read_keys(request, None), owner.cut(), &mut budget).await?;
            let Resolved::Answered(retry) = owner.resolve(request, &reads, 7, Timestamp(140), &[], &claims)?
                else { panic!("a retry decides nothing") };
            assert_eq!(retry, Receipt { replayed: true, ..receipt.clone() });
            // The withheld part still tells one request from another.
            let mut rival = (*request).clone();
            let Some(adapter) = rival.adapter.as_mut() else { continue };
            adapter.submit.ops = vec![named(9)];
            let Resolved::Answered(conflict) = owner.resolve(&rival, &reads, 7, Timestamp(140), &[], &claims)?
                else { panic!("a changed request must not append") };
            assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))));
        }
    }
    Ok(())
}

/// A bound's refusal keeps the arm it had no room for, which a follower checks the bound against. The judge read that arm's
/// closed units first, so the frame carries a unit only while it is open: a unit erased later lies above the frame, and a
/// unit erased before refuses the arm before any bound is asked, and records nothing.
#[tokio::test]
async fn a_capacity_refusal_keeps_only_an_arm_whose_units_were_open() -> Result<()> {
    use rtdb_submit::submit::{EraseScope, Evidence, Mutation, Refusal};

    let mut seats = BoundedSeats::new().await?;
    let over = |key| {
        let Mutation::Put { table, mut row } = BoundedSeats::put(1, Some(6), 0) else { unreachable!("a put") };
        row.units = [b"unit/over".to_vec()].into();
        BoundedSeats::request(key, vec![Mutation::Put { table, row }], DecisionScope::unrestricted())
    };
    let append = prepare_typed(&seats.author, &seats.buffers, &over(2), 2, None).await?;
    let TransactionRecord::Tx(tx) = append.record();
    let recorded = tx.recorded_request().unwrap().decode()?;
    let submission = recorded.submission().unwrap();
    assert!(matches!(submission.answered, Answered::Full));
    assert_eq!(submission.kept_ops().len(), 1);
    assert!(submission.applied_ops().is_none() && submission.sole().is_none());
    seats.adopt_and_replay_prepared(append, 2).await?;

    let erase = Mutation::Erase(EraseScope { scope_keys: [b"unit/over".to_vec()].into() });
    seats.adopt_and_replay(&BoundedSeats::request(3, vec![erase], DecisionScope::unrestricted()), 3).await?;
    let claims = rtdb_token_issuer::VerifiedClaims::default();
    let mut budget = rtdb_fold_persisted::persisted::read_admission(4 << 20)?;
    let mut reads = rtdb_fold_persisted::persisted::ReadSet::empty(seats.author.cut());
    let refused = loop {
        match seats.author.resolve(&over(4), &reads, 4, Timestamp(80), &[], &claims)? {
            Resolved::NeedReads(keys) => reads.merge(rtdb_fold_persisted::persisted::prefetch(
                seats.author.head(), &seats.buffers, &keys, seats.author.cut(), &mut budget).await?)?,
            Resolved::Answered(answer) => break answer,
            _ => panic!("a closed unit is refused before the bound, and records nothing"),
        }
    };
    assert!(matches!(refused.adapter, Some(Evidence::Unrecorded(Refusal::Erased { .. }))));
    Ok(())
}

/// The answer to an arm a bound denied names the scope of that arm, whose rows no effect carries. Its receipt depends on the
/// arm's units all the same, so an erase of a unit that only the denied arm named redacts it, at the author and at a follower that replayed the frame.
#[tokio::test]
async fn an_erase_redacts_the_receipt_of_an_arm_a_bound_denied() -> Result<()> {
    use rtdb_fold_persisted::persisted::{prefetch, read_admission};
    use rtdb_submit::submit::{EraseScope, Evidence, Mutation, Refusal};

    const UNIT: &[u8] = b"unit/of-the-denied-arm";
    let Mutation::Put { table, mut row } = BoundedSeats::put(1, Some(6), 0) else { unreachable!("a put") };
    row.units = [UNIT.to_vec()].into();
    let request = BoundedSeats::request(2, vec![Mutation::Put { table, row }], DecisionScope::unrestricted());
    let mut seats = BoundedSeats::new().await?;
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 2, None).await?;
    let TransactionRecord::Tx(tx) = append.record();
    assert!(tx.receipt_units().contains(UNIT));
    let first = seats.adopt_and_replay_prepared(append, 2).await?;
    assert!(matches!(&first.adapter, Some(Evidence::Refused(refusal))
        if matches!(refusal, Refusal::CapacityExceeded(_))));

    let claims = rtdb_token_issuer::VerifiedClaims::default();
    let retry = async |seats: &BoundedSeats, owner: &TransactState, position| -> Result<Receipt> {
        let mut budget = read_admission(4 << 20)?;
        let reads = prefetch(owner.head(), &seats.buffers, &owner.read_keys(&request, None), owner.cut(), &mut budget).await?;
        match owner.resolve(&request, &reads, position, Timestamp(80), &[], &claims)? {
            Resolved::Answered(answer) => Ok(answer),
            _ => panic!("a retry decides nothing"),
        }
    };
    assert_eq!(retry(&seats, &seats.author, 3).await?, Receipt { replayed: true, ..first });

    let erase = Mutation::Erase(EraseScope { scope_keys: [UNIT.to_vec()].into() });
    let erased = prepare_typed(&seats.author, &seats.buffers,
        &BoundedSeats::request(3, vec![erase], DecisionScope::unrestricted()), 3, None).await?;
    // The ledger entry of the erase hides the body, so each head takes its mask, as a writer does before it answers again.
    let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
    let TransactionRecord::Tx(tx) = erased.record();
    masks.close_units(crate::record_effect::closed_by(tx.effects()).into_iter().map(|unit| unit.0), tx.receipt.system_time);
    assert!(masks.closes_in_memory(&rtdb_storage_encoding::key_id::KeyId::of(UNIT).0));
    seats.adopt_and_replay_prepared(erased, 3).await?;
    let masks = Arc::new(masks);
    for owner in [&mut seats.author, &mut seats.follower] {
        *owner = TransactState::new(owner.head().with_lineage_erasures(Arc::clone(&masks)), Arc::clone(owner.memory()));
    }
    for owner in [&seats.author, &seats.follower] {
        assert!(matches!(retry(&seats, owner, 4).await?.adapter,
            Some(Evidence::Unrecorded(Refusal::RetryUnverifiable { position: rtdb_storage_encoding::coord::Version(2) }))));
    }
    Ok(())
}

#[tokio::test]
async fn a_bound_is_charged_any_number_of_times() -> Result<()> {
    for period in [false, true] {
        let mut seats = BoundedSeats::over(period).await?;
        let put = |id| if period { BoundedSeats::put_over(id, 1, 1_000..2_000, &[]) } else { BoundedSeats::put(id, Some(1), 0) };
        for key in 2..=6 {
            let charge = BoundedSeats::request(key, vec![put(key)], DecisionScope::unrestricted());
            assert_eq!(seats.adopt_and_replay(&charge, u64::from(key)).await?.outcome, Outcome::Then, "charge {key}");
        }
        let over = BoundedSeats::request(7, vec![put(7)], DecisionScope::unrestricted());
        assert!(matches!(seats.adopt_and_replay(&over, 7).await?.outcome, Outcome::Refused { .. }));
    }
    Ok(())
}

/// A resolution refunds a `Period` bound for every slice of the rows it erases, whatever instant the slice holds at: one already
/// past, and the parts of a future one that a later write left standing. It refunds the write between those parts nothing.
#[tokio::test]
async fn a_family_erase_resolution_refunds_a_period_bound_over_each_erased_slice_once() -> Result<()> {
    use crate::decide::Dispatched;

    let mut seats = BoundedSeats::over(true).await?;
    let unit = b"unit/subject".to_vec();
    let unrestricted = DecisionScope::unrestricted;
    let put = |id, amount, valid| BoundedSeats::put_over(id, amount, valid, &[]);
    let held = vec![
        BoundedSeats::put_over(1, 3, 1..5, &[&unit]), BoundedSeats::put_over(1, 3, 1_000..2_000, &[&unit]), put(2, 2, 1..9_000),
    ];
    assert_eq!(seats.adopt_and_replay(&BoundedSeats::request(2, held, unrestricted()), 2).await?.outcome, Outcome::Then);
    let cut = BoundedSeats::request(3, vec![put(1, 1, 1_200..1_400)], unrestricted());
    assert_eq!(seats.adopt_and_replay(&cut, 3).await?.outcome, Outcome::Then);

    let erase = rtdb_fold_core::erasure::FamilyErase {
        issuer: [1; 16], position: 9, units: [rtdb_storage_encoding::key_id::KeyId::of(&unit).0].into(),
    };
    let Dispatched::Decided(append) = seats.resolve(&erase, 4).await? else { panic!("a first resolution appends") };
    seats.adopt_and_replay_prepared(append, 4).await?;
    let Dispatched::Answered(retry) = seats.resolve(&erase, 5).await? else { panic!("a resolution decides once") };
    assert!(retry.replayed && retry.basis.position() == 4);

    // 2 stay charged everywhere, and 1 more over [1200, 1400).
    let fill = vec![put(3, 3, 1..1_200), put(4, 2, 1_200..1_400), put(5, 3, 1_400..2_000)];
    assert_eq!(seats.adopt_and_replay(&BoundedSeats::request(5, fill, unrestricted()), 5).await?.outcome, Outcome::Then);
    for (key, at) in [(6, 1), (7, 1_199), (8, 1_200), (9, 1_399), (10, 1_400), (11, 1_999)] {
        let over = BoundedSeats::request(key, vec![put(6, 1, at..at + 1)], unrestricted());
        assert!(matches!(seats.adopt_and_replay(&over, u64::from(key)).await?.outcome, Outcome::Refused { .. }), "exactly what was erased came back at {at}");
    }
    Ok(())
}

#[tokio::test]
async fn adoption_rejects_a_time_or_metadata_from_a_competing_grant() -> Result<()> {
    use crate::replay::StagedBatch;

    let mut seats = BoundedSeats::new().await?;
    let request = BoundedSeats::request(2, vec![BoundedSeats::put(1, Some(1), 7)], DecisionScope::unrestricted());
    let predecessor = seats.author.cut();
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 2, None).await?;
    let rival = prepare_typed(&seats.author, &seats.buffers, &request, 3, None).await?;
    let (cut, meta) = (append.cut(), Arc::clone(append.meta()));
    let TransactionRecord::Tx(tx) = append.record();
    let record = TransactionRecord::Tx(tx.clone());
    let wrong_time = Cut { system_time: Timestamp(cut.system_time.0 + 1), ..cut };
    let (batch, _) = StagedBatch::from_decision(append)?;
    assert!(seats.author.adopt_staged(&batch, Arc::clone(&meta), wrong_time).is_err());
    assert!(seats.author.adopt_staged(&batch, Arc::clone(rival.meta()), rival.cut()).is_err());
    assert!(seats.author.adopt_staged(&batch, Arc::clone(rival.meta()), cut).is_err());
    assert_eq!(seats.author.cut(), predecessor);
    let adopted = seats.author.adopt_staged(&batch, meta, cut)?;
    assert_eq!(adopted, seats.follower.apply_prefetched(&seats.buffers, 2, record).await?.unwrap());
    assert_eq!(seats.author.cut(), seats.follower.cut());
    Ok(())
}

#[tokio::test]
async fn one_selected_write_at_five_survives_replay_and_a_rival_at_seven() -> Result<()> {
    use rtdb_fold_persisted::persisted::{prefetch, read_admission};
    use rtdb_submit::submit::{Evidence, Refusal};

    let mut seats = BoundedSeats::new().await?;
    let put = |key, note| BoundedSeats::request(key, vec![BoundedSeats::put(key, None, note)], DecisionScope::unrestricted());
    for key in 2..=4 {
        seats.adopt_and_replay(&put(key, 0), u64::from(key)).await?;
    }
    let request = put(5, 42);
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 5, None).await?;
    let entry = append.entry()?;
    let Some(EntryBatch::Application(record)) = EntryBatch::read(&entry)?
        else { panic!("expected application at five") };
    let TransactionRecord::Tx(tx) = append.record();
    assert_eq!(record.admission(), tx.admission());
    let table = BoundedSeats::table().table_ref();
    let writes = append.write().tables()[&table].batch().unwrap();
    assert_eq!(writes.len(), 1);
    let expected = writes.view().read_event(0)?;
    let receipt = seats.author.adopt_prepared(&append)?;
    let replayed = seats.follower.apply_prefetched_staged(&seats.buffers, 5, TransactionRecord::Tx(record.clone())).await?;
    assert_eq!(replayed.receipt.as_ref(), Some(&receipt));
    let follower = replayed.staged.unwrap();
    let writes = follower.tables()[&table].batch().unwrap();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes.view().read_event(0)?, expected);
    assert_eq!(seats.follower.apply(5, TransactionRecord::Tx(record)).unwrap_err().code, invalid_record().code);

    seats.adopt_and_replay(&put(6, 0), 6).await?;
    let claims = rtdb_token_issuer::VerifiedClaims::default();
    let rival = put(5, 43);
    for owner in [&seats.author, &seats.follower] {
        let mut budget = read_admission(4 << 20)?;
        let keys = owner.read_keys(&request, None);
        let reads = prefetch(owner.head(), &seats.buffers, &keys, owner.cut(), &mut budget).await?;
        let Resolved::Answered(original) = owner.resolve(&request, &reads, 7, Timestamp(140), &[], &claims)?
            else { panic!("a lost reply must recover the original decision") };
        assert_eq!(original, Receipt { replayed: true, ..receipt.clone() });
        let Resolved::Answered(conflict) = owner.resolve(&rival, &reads, 7, Timestamp(140), &[], &claims)?
            else { panic!("a changed body must not append") };
        assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))));
        assert_eq!(owner.cut().basis.position(), 6);
    }
    Ok(())
}

#[tokio::test]
async fn lost_debit_and_refund_replies_cannot_move_the_replayed_balance_again() -> Result<()> {
    use rtdb_fold_persisted::persisted::{prefetch, read_admission};
    use rtdb_submit::submit::{Evidence, Refusal};

    let mut seats = BoundedSeats::new().await?;
    let put = |key, id, amount| BoundedSeats::request(key, vec![BoundedSeats::put(id, Some(amount), 0)], DecisionScope::unrestricted());
    let debit = put(2, 1, 5);
    let refund = put(3, 1, 0);
    let paid = seats.adopt_and_replay(&debit, 2).await?;
    let returned = seats.adopt_and_replay(&refund, 3).await?;
    assert_eq!(paid.outcome, Outcome::Then);
    assert_eq!(returned.outcome, Outcome::Then);
    let claims = rtdb_token_issuer::VerifiedClaims::default();
    for owner in [&seats.author, &seats.follower] {
        for (request, receipt) in [(&refund, &returned), (&debit, &paid), (&refund, &returned)] {
            let mut budget = read_admission(4 << 20)?;
            let keys = owner.read_keys(request, None);
            let reads = prefetch(owner.head(), &seats.buffers, &keys, owner.cut(), &mut budget).await?;
            let Resolved::Answered(replayed) = owner.resolve(request, &reads, 4, Timestamp(80), &[], &claims)?
                else { panic!("retry must recover its own receipt") };
            assert_eq!(replayed, Receipt { replayed: true, ..receipt.clone() });
            assert_eq!(owner.cut().basis.position(), 3);
        }
        let rival = put(3, 1, -5);
        let mut budget = read_admission(4 << 20)?;
        let reads = prefetch(owner.head(), &seats.buffers, &owner.read_keys(&rival, None), owner.cut(), &mut budget).await?;
        let Resolved::Answered(conflict) = owner.resolve(&rival, &reads, 4, Timestamp(80), &[], &claims)?
            else { panic!("a different refund must not append") };
        assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))));
    }
    assert_eq!(seats.adopt_and_replay(&put(4, 2, 5), 4).await?.outcome, Outcome::Then);
    Ok(())
}

/// The erase empties the account and deletes its rows. A replay follows it, and the next charge has the whole maximum.
#[tokio::test]
async fn an_account_that_an_erase_emptied_is_charged_afresh_by_author_and_replay() -> Result<()> {
    use rtdb_submit::submit::{EraseScope, Mutation};

    let mut seats = BoundedSeats::new().await?;
    let unrestricted = DecisionScope::unrestricted;
    let Mutation::Put { table, mut row } = BoundedSeats::put(1, Some(3), 0) else { unreachable!("a put") };
    row.units = [b"unit/subject".to_vec()].into();
    let named = BoundedSeats::request(2, vec![Mutation::Put { table, row }], unrestricted());
    assert_eq!(seats.adopt_and_replay(&named, 2).await?.outcome, Outcome::Then);
    let erase = Mutation::Erase(EraseScope { scope_keys: [b"unit/subject".to_vec()].into() });
    assert_eq!(seats.adopt_and_replay(&BoundedSeats::request(3, vec![erase], unrestricted()), 3).await?.outcome, Outcome::Then);
    let full = BoundedSeats::request(4, vec![BoundedSeats::put(2, Some(5), 0)], unrestricted());
    assert_eq!(seats.adopt_and_replay(&full, 4).await?.outcome, Outcome::Then);
    let over = BoundedSeats::request(5, vec![BoundedSeats::put(3, Some(1), 0)], unrestricted());
    assert!(matches!(seats.adopt_and_replay(&over, 5).await?.outcome, Outcome::Refused { .. }));
    Ok(())
}

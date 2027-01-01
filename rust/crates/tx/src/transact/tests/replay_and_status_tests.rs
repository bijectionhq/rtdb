use super::*;

#[tokio::test]
async fn refusal_time_exact_transition_is_adopted_and_replayed() -> Result<()> {
    use rtdb_bounds::bound::{self, ledger::Mode};
    use rtdb_submit::submit::Write;

    let mut seats = BoundedSeats::new().await?;
    let initial = BoundedSeats::request(2, vec![BoundedSeats::put(1, Some(2), 0)], DecisionScope::unrestricted());
    assert_eq!(seats.adopt_and_replay(&initial, 2).await?.outcome, Outcome::Then);

    let authority = WriteAuthority { receipt_namespace: [9; 32] };
    let denied = BoundedSeats::request(3, vec![BoundedSeats::put(2, Some(4), 0)], DecisionScope::unrestricted());
    let append = prepare_typed(&seats.author, &seats.buffers, &denied, 3, Some(authority)).await?;
    let TransactionRecord::Tx(tx) = append.record();
    let frame = crate::adapter::SubmitFrame::decode(tx.adapter_frame().unwrap())?;
    let exact = frame.reclaimed_bounds().iter().find_map(|write| match write {
        Write::Put { table, row } if *table == bound::bounds_table().table => bound::read_parent(row),
        _ => None,
    }).expect("the refused spend reclaims the lending bound");
    assert_eq!((exact.mode, exact.free, exact.granted(0)), (Mode::Exact, 3, 2));
    assert!(matches!(tx.receipt.outcome, Outcome::Refused { .. }));
    assert!(!tx.effects().is_empty());
    let mut unframed = tx.clone();
    unframed.adapter_frame = None;
    unframed.receipt.adapter = None;
    assert_eq!(seats.follower.clone().apply(3, TransactionRecord::Tx(unframed)).unwrap_err().code, invalid_record().code);
    let mut widened = tx.clone();
    widened.effects.extend(tx.effects.iter().cloned());
    assert_eq!(seats.follower.clone().apply(3, TransactionRecord::Tx(widened)).unwrap_err().code, invalid_record().code);

    let entry = append.entry()?;
    let adopted = seats.author.adopt_prepared(&append)?;
    let Some(EntryBatch::Application(record)) = EntryBatch::read(&entry)?
        else { panic!("a capacity refusal is an application receipt") };
    let replayed = seats.follower.apply_prefetched(&seats.buffers, 3, TransactionRecord::Tx(record)).await?.unwrap();
    assert_eq!(replayed, adopted);
    assert_eq!(seats.follower.cut(), seats.author.cut());
    Ok(())
}

#[tokio::test]
async fn a_scoped_typed_submit_replays_without_its_request_local_visibility() -> Result<()> {
    use rtdb_domain::scope::{ScopeFilter};

    let mut seats = BoundedSeats::new().await?;
    let scoped = ScopeFilter::Denied.for_decision();
    let request = BoundedSeats::request(2, vec![BoundedSeats::put(1, Some(2), 0)], scoped);
    assert_eq!(seats.adopt_and_replay(&request, 2).await?.outcome, Outcome::Then);
    Ok(())
}

/// No unit index holds the unit of a row in an untyped table, so an erase would hide the row and name it nowhere. No new record
/// has one. The log can hold one from an earlier build, and that record still replays.
#[tokio::test]
async fn a_unit_that_no_index_holds_is_refused_before_the_append_and_replays_from_the_log() -> Result<()> {
    let seats = BoundedSeats::new().await?;
    let mut native = BoundedSeats::request(2, vec![], DecisionScope::unrestricted());
    native.adapter = None;
    native.then = Effects::rows(vec![RowEffect::Put { table: TableRef::new("public", "docs"), if_absent: false, rows: vec![Row {
        id: EntityId::Integer(1), valid: None,
        cells: StructFields::from([("text".to_owned(), Cell::Value(Value::Utf8("words".into())))]),
    }] }]);
    let append = prepare_typed(&seats.author, &seats.buffers, &native, 2, None).await?;
    let TransactionRecord::Tx(plain) = append.record();
    super::super::checked::Appendable::after(seats.follower.head(), plain)?;

    let mut attached = plain.clone();
    let [Effect::Put { cells, .. }] = attached.effects.as_mut_slice() else { panic!("one put") };
    cells.insert(rtdb_schema::model::UNITS.into(), Value::list(vec![Value::Binary(b"unit/subject".to_vec())]));
    super::super::checked::Checked::after(seats.follower.head(), 2, &attached, &Default::default())?;
    let refused = super::super::checked::Appendable::after(seats.follower.head(), &attached).err().unwrap();
    assert_eq!(refused.code, rtdb_tx_contract::errors::UNRECORDABLE_DECISION);
    assert_eq!(refused.fate(), rtdb_value::outcome::Fate::Refused);
    Ok(())
}

#[tokio::test]
async fn a_stored_contradiction_names_its_table_and_no_retry_helps() -> Result<()> {
    let seats = BoundedSeats::new().await?;
    let table = rtdb_bounds::bound::bounds_table().table;
    let refused = super::super::checked::stored_contradiction(seats.author.cut().basis, &table);
    assert_eq!(refused.code, rtdb_tx_contract::errors::STORED_CONTRADICTION);
    assert_eq!(refused.fate(), rtdb_value::outcome::Fate::Refused);
    let message = refused.message.unwrap();
    assert!(message.contains("rtdb.bounds") && message.contains("does not help"));
    Ok(())
}

#[tokio::test]
async fn evidence_that_was_not_read_names_its_kind_and_a_table_of_the_request_alone() -> Result<()> {
    use super::super::adapter_resolve::Piece;

    let seats = BoundedSeats::new().await?;
    let named = rtdb_schema::model::TableName::new("app", "orders").unwrap();
    let request = BTreeSet::from([named.clone()]);
    let answer = |table: &rtdb_schema::model::TableName| super::super::checked::evidence_not_read(seats.author.cut().basis, Piece::Rows, table, &request);
    let told = answer(&named);
    assert_eq!((told.code.clone(), told.table(), told.missing_evidence()),
        (crate::errors::EVIDENCE_NOT_READ, Some("app.orders"), Some("rows")));
    let other = answer(&rtdb_bounds::bound::bounds_table().table);
    assert_eq!((other.table(), other.missing_evidence()), (None, Some("rows")));
    assert!(!other.message.unwrap().contains("sys."));
    Ok(())
}

/// A log can hold a batch that the judge refuses since: a row with an empty label, and a row put before the drop of its table.
/// It can also hold a change that no operation names, from a build that did not ask. Every path that opens, follows, restores
/// or forks a log checks a record by `Checked::after`, which does not judge. `Appendable::after` checks a new one.
#[tokio::test]
async fn a_recorded_batch_that_the_judge_refuses_since_still_replays() -> Result<()> {
    use rtdb_submit::submit::BatchOutcome;
    use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, TableName, Value as Cell};
    use rtdb_submit::submit::{Evidence, Mutation, Refusal, Term, Write, batch_digest};
    use rtdb_domain::scope::ScopeTagColumn;

    fn recorded(tx: &ResolvedTransact, writes: &[Write], effects: Vec<Effect>) -> ResolvedTransact {
        use rtdb_tx_contract::proto;
        use crate::family::typed;

        let mut frame = proto::SubmitFrame::decode(tx.adapter_frame().unwrap()).unwrap();
        let Some(proto::submit_frame::Outcome::Writes(applied)) = &mut frame.outcome else { panic!("an applied batch") };
        applied.writes = writes.iter().map(typed::write).collect();
        let bytes = frame.encode_to_vec();
        let mut tx = tx.clone();
        let Some(Evidence::Applied { batch_digest: digest, .. }) = &mut tx.receipt.adapter else { panic!("an applied batch") };
        *digest = batch_digest(&bytes);
        (tx.adapter_frame, tx.effects, tx.opened) = (Some(bytes), effects, Default::default());
        tx
    }
    fn writes(tx: &ResolvedTransact) -> Vec<Write> {
        let frame = crate::adapter::SubmitFrame::decode(tx.adapter_frame().unwrap()).unwrap();
        let BatchOutcome::Writes { writes, .. } = frame.outcome() else { panic!("an applied batch") };
        writes.clone()
    }

    let mut seats = BoundedSeats::new().await?;
    let table = TableName::new("app", "notes").unwrap();
    let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: true, backfill: None };
    let governed = Mutation::DefineGoverned {
        def: TableDef {
            table: table.clone(),
            columns: vec![column("label", ColumnType::Binary), column("note", ColumnType::Int64), column("amount", ColumnType::Int64)],
            indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        },
        visibility: ScopeTagColumn { column: "label".into() },
    };
    let typed = |key, ops| BoundedSeats::request(key, ops, DecisionScope::unrestricted());
    assert_eq!(seats.adopt_and_replay(&typed(2, vec![governed]), 2).await?.outcome, Outcome::Then);
    let put = |label: &[u8]| {
        let Mutation::Put { mut row, .. } = BoundedSeats::put(1, None, 1) else { unreachable!() };
        row.columns.insert("label".into(), Term::Value(Cell::Binary(label.to_vec())));
        Mutation::Put { table: table.clone(), row }
    };
    let dropped = || Mutation::DropTable { table: table.clone(), permit: [7; 32] };
    let put_record = prepare_typed(&seats.author, &seats.buffers, &typed(3, vec![put(b"team")]), 3, None).await?;
    let drop_record = prepare_typed(&seats.author, &seats.buffers, &typed(3, vec![dropped()]), 3, None).await?;
    let (TransactionRecord::Tx(put_tx), TransactionRecord::Tx(drop_tx)) = (put_record.record(), drop_record.record());

    let (mut emptied, mut effects) = (writes(put_tx), put_tx.effects.clone());
    let [Write::Put { row, .. }] = emptied.as_mut_slice() else { panic!("one put") };
    row.columns.insert("label".into(), Cell::Binary(Vec::new()));
    let mut labels = 0;
    for effect in &mut effects {
        if let Effect::Put { table: target, cells, .. } = effect && *target == table.table_ref() {
            cells.insert("label".into(), Value::Binary(Vec::new()));
            labels += 1;
        }
    }
    assert_eq!(labels, 1);
    let unlabelled = recorded(put_tx, &emptied, effects);

    let both = [writes(put_tx), writes(drop_tx)].concat();
    let rows = put_tx.effects.iter().filter(|effect| effect.written_table().is_some()).cloned();
    let put_then_dropped = recorded(drop_tx, &both, rows.chain(drop_tx.effects.iter().cloned()).collect());

    // The rows and index entries of two puts, under a request that names the first alone.
    let Mutation::Put { row: mut other, .. } = put(b"team") else { unreachable!("a put") };
    other.key.suffix = vec![9];
    let two_puts = typed(3, vec![put(b"team"), Mutation::Put { table: table.clone(), row: other }]);
    let two_record = prepare_typed(&seats.author, &seats.buffers, &two_puts, 3, None).await?;
    let TransactionRecord::Tx(two_tx) = two_record.record();
    let unnamed = recorded(put_tx, &writes(two_tx), two_tx.effects.clone());

    for tx in [put_tx, drop_tx, &unlabelled, &put_then_dropped, &unnamed] {
        super::super::checked::Checked::after(seats.follower.head(), 3, tx, &Default::default())?;
    }
    super::super::checked::Appendable::after(seats.follower.head(), put_tx)?;
    assert!(super::super::checked::Appendable::after(seats.follower.head(), &unnamed).is_err(), "a new record holds only what its batch names");
    let forged = recorded(put_tx, &emptied, put_tx.effects.clone());
    assert!(super::super::checked::Checked::after(seats.follower.head(), 3, &forged, &Default::default()).is_err(), "the check compares the rows with the batch");

    assert!(!super::super::checked::is_early(put_tx), "a grant starts at the census moment");
    let mut early = put_tx.clone();
    early.census_moment = Timestamp(early.receipt.system_time.0 + 1);
    assert!(super::super::checked::is_early(&early));
    super::super::checked::Checked::after(seats.follower.head(), 3, &early, &Default::default())?;

    for (ops, mutation) in [(vec![put(b"")], 0), (vec![put(b"team"), dropped()], 1)] {
        let Resolved::Answered(refused) = resolve_typed(&seats.author, &seats.buffers, &typed(3, ops), 3, None).await?
            else { panic!("the judge refuses it now") };
        assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::InvalidMutation { mutation })));
    }
    Ok(())
}

#[tokio::test]
async fn whole_typed_replay_consumes_the_inherited_ttl_tail_even_without_a_live_put() -> Result<()> {
    use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, TableName};
    use rtdb_submit::submit::{Instant, Mutation};

    let table = TableName::new("app", "periods").unwrap();
    let inherited = BranchTable { ttl_micros: Some(5), ..BranchTable::default() };
    let meta = DbHead::genesis(BoundedSeats::DATABASE.0).define(table.table_ref(), inherited, Timestamp::MIN)?;
    let mut seats = BoundedSeats::opened(meta, false).await?;
    let define = Mutation::Define(TableDef {
        table: table.clone(),
        columns: ["amount", "note"].into_iter().map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Int64, nullable: true, backfill: None,
        }).collect(),
        indexes: vec![], valid_mode: true.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
    });
    let typed = |key, ops| BoundedSeats::request(key, ops, DecisionScope::unrestricted());
    assert_eq!(seats.adopt_and_replay(&typed(2, vec![define]), 2).await?.outcome, Outcome::Then);
    let put = |id, start| {
        let Mutation::Put { mut row, .. } = BoundedSeats::put(id, None, 1) else { unreachable!() };
        row.valid_from = Some(Instant::CommitTime { plus_micros: start });
        row.valid_to = Some(Instant::CommitTime { plus_micros: 20 });
        Mutation::Put { table: table.clone(), row }
    };
    let request = typed(3, vec![put(1, 1), put(2, 10)]);
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 3, None).await?;
    let TransactionRecord::Tx(tx) = append.record();
    let at = append.cut().system_time.0;
    let spans = tx.effects.iter().enumerate().filter_map(|(i, effect)| match effect {
        Effect::Put { table: target, valid, .. } if *target == table.table_ref() => Some((i, true, *valid)),
        Effect::Delete { table: target, valid, .. } if *target == table.table_ref() => Some((i, false, *valid)),
        _ => None,
    }).collect::<Vec<_>>();
    let &[(live, true, first), (tail, false, second), (only, false, third)] = spans.as_slice() else {
        panic!("one clipped put and two deletions")
    };
    assert_eq!(first, Interval::from_micros(at + 1, at + 5)?);
    assert_eq!(second, Interval::from_micros(at + 5, at + 20)?);
    assert_eq!(third, Interval::from_micros(at + 10, at + 20)?);
    for index in [live, tail, only] {
        let mut changed = tx.clone();
        changed.effects.remove(index);
        assert_eq!(seats.follower.clone().apply(3, TransactionRecord::Tx(changed)).unwrap_err().code, invalid_record().code);
    }
    let mut changed = tx.clone();
    changed.effects.swap(live, tail);
    assert_eq!(seats.follower.clone().apply(3, TransactionRecord::Tx(changed)).unwrap_err().code, invalid_record().code);
    let mut changed = tx.clone();
    let Effect::Delete { table, id, valid, units } = tx.effects[tail].clone() else { unreachable!() };
    let Effect::Delete { id: sibling, .. } = &tx.effects[only] else { unreachable!() };
    let iid = seats.follower.head().snapshot().row_iid(&table, sibling, None)?;
    changed.effects[tail] = Effect::DeletePlaced { table, id, iid, valid, units };
    assert_eq!(seats.follower.clone().apply(3, TransactionRecord::Tx(changed)).unwrap_err().code, invalid_record().code);
    assert_eq!(seats.adopt_and_replay(&request, 3).await?.outcome, Outcome::Then);
    Ok(())
}

#[tokio::test]
async fn whole_typed_replay_requires_each_lowered_put_in_order_with_its_payload() -> Result<()> {
    let mut seats = BoundedSeats::new().await?;
    let request = BoundedSeats::request(2, vec![
        BoundedSeats::put(1, None, 1), BoundedSeats::put(2, None, 2),
    ], DecisionScope::unrestricted());
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 2, None).await?;
    let TransactionRecord::Tx(tx) = append.record();
    let rows = tx.effects.iter().enumerate().filter_map(|(i, effect)| match effect {
        Effect::Put { table, .. } if *table == BoundedSeats::table().table_ref() => Some(i),
        _ => None,
    }).collect::<Vec<_>>();
    let &[first, second] = rows.as_slice() else { panic!("two seat puts") };
    let reject = |record| {
        assert_eq!(seats.follower.clone().apply(2, TransactionRecord::Tx(record)).unwrap_err().code, invalid_record().code);
    };
    let mut changed = tx.clone();
    changed.effects.swap(first, second);
    reject(changed);
    let mut changed = tx.clone();
    changed.effects.insert(second, tx.effects[second].clone());
    reject(changed);
    let mut changed = tx.clone();
    changed.effects.remove(first);
    reject(changed);
    let mut changed = tx.clone();
    let Effect::Put { cells, .. } = &mut changed.effects[first] else { unreachable!() };
    cells.remove("note");
    reject(changed);
    let mut changed = tx.clone();
    let Effect::Put { cells, .. } = &mut changed.effects[first] else { unreachable!() };
    cells.remove(SystemColumn::WrittenBasis.name());
    reject(changed);
    assert_eq!(seats.adopt_and_replay(&request, 2).await?.outcome, Outcome::Then);
    Ok(())
}

#[tokio::test]
async fn an_ordinary_typed_record_whose_request_does_not_match_its_fingerprint_is_refused() -> Result<()> {
    let mut seats = BoundedSeats::new().await?;
    let request = BoundedSeats::request(2, vec![BoundedSeats::put(1, None, 1)], DecisionScope::unrestricted());
    let changed = BoundedSeats::request(2, vec![BoundedSeats::put(1, None, 2)], DecisionScope::unrestricted());
    assert_eq!(request.key, changed.key);
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 2, None).await?;
    let TransactionRecord::Tx(tx) = append.record();
    tx.check_opens()?;
    let mut unstated = tx.clone();
    unstated.receipt.adapter = None;
    assert_eq!(unstated.check_opens().unwrap_err().code, invalid_record().code);
    let mut nested = tx.clone();
    nested.effects.push(Effect::Put {
        table: TableRef::new("public", "items"), valid: Interval::ALL,
        cells: StructFields::from([("a".into(), (0..48).fold(Value::Null, |inner, _| Value::Set(vec![inner])))]),
    });
    assert_eq!(nested.check_opens().unwrap_err().code, invalid_record().code);
    let mut tampered = tx.clone();
    tampered.request = tx.recorded_form(&changed);
    tampered.opened = Default::default();
    assert_eq!(seats.follower.clone().apply(2, TransactionRecord::Tx(tampered)).unwrap_err().code, invalid_record().code);

    assert_eq!(seats.adopt_and_replay(&request, 2).await?.outcome, Outcome::Then);
    Ok(())
}

#[tokio::test]
async fn empty_selected_arm_records_a_receipt_while_guard_only_validation_does_not() -> Result<()> {
    use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};

    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head, memory);
    let table = TableRef::new("public", "docs");
    let id = EntityId::Integer(1);
    let mut write = native_request(&[7; 16]);
    write.guards.push(Guard::Version {
        table: table.clone(), id: id.clone(), valid_at: None, expect: super::super::Version::Present,
    });
    let claims = rtdb_token_issuer::VerifiedClaims::default();
    let predecessor = state.cut();
    let mut reads = ReadSet::empty(predecessor);
    let mut budget = read_admission(4 << 20)?;
    loop {
        match state.resolve(&write, &reads, 1, Timestamp(20), &[LINEARIZABLE], &claims)? {
            Resolved::NeedReads(keys) => reads.merge(prefetch(state.head(), &buffers, &keys, predecessor, &mut budget).await?)?,
            Resolved::Answered(receipt) => {
                assert_eq!(receipt.basis, predecessor.basis);
                assert!(matches!(receipt.outcome, Outcome::Otherwise { failed } if failed == [0]));
                break;
            }
            _ => panic!("a guard-only request must answer at the predecessor"),
        }
    }
    write.then = Effects::rows(vec![RowEffect::Delete { table: table.clone(), ids: vec![id], valid: None }]);
    let append = loop {
        match state.resolve(&write, &reads, 1, Timestamp(20), &[LINEARIZABLE], &claims)? {
            Resolved::NeedReads(keys) => reads.merge(prefetch(state.head(), &buffers, &keys, predecessor, &mut budget).await?)?,
            Resolved::Decided(append) => break append,
            _ => panic!("the selected empty fallback must decide the ticket"),
        }
    };
    let Some(EntryBatch::Application(record)) = EntryBatch::read(&append.entry()?)? else {
        panic!("missing keyed fallback record");
    };
    assert!(record.effects().is_empty());
    assert_eq!(append.position(), record.receipt.basis.position());
    assert_eq!(append.cut().basis, record.receipt.basis);
    assert_eq!(append.cut().system_time, record.receipt.system_time);
    assert_eq!(append.meta().head(), append.cut());
    let mut rival = record.clone();
    rival.receipt.basis = Basis::new(predecessor.basis.database_id(), 2);
    assert!(state.apply_staged(1, TransactionRecord::Tx(rival)).is_err());
    assert_eq!(state.cut(), predecessor);
    let applied = state.apply_staged(1, TransactionRecord::Tx(record.clone()))?;
    let installed = state.cut();
    assert!(state.apply_staged(1, TransactionRecord::Tx(record)).is_err());
    assert_eq!(state.cut(), installed);
    assert!(applied.effects.is_empty());
    let receipt = applied.receipt.unwrap();
    assert_eq!(receipt.basis.position(), 1);
    assert_eq!(receipt.timed_cut(), installed);
    assert_eq!(receipt.key, write.key);
    assert!(matches!(receipt.outcome, Outcome::Otherwise { failed } if failed == [0]));
    let staged = applied.staged.unwrap();
    assert!(staged.tables().contains_key(&receipts_table()));
    assert!(!staged.tables().contains_key(&table));
    Ok(())
}

#[tokio::test]
async fn an_unknown_session_claim_basis_misses_without_deciding_the_retry_key() -> Result<()> {
    use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};

    struct Verified(Basis);
    impl ClaimVerifier for Verified {
        fn verify(&self, _: &Claim) -> Result<ClaimEvidence> {
            Ok(ClaimEvidence { basis: self.0, footprint: Default::default(), binding: Default::default(), live_at: None, valid_at: None })
        }
    }

    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let state = TransactState::new(head, memory);
    let mut write = native_request(&[7; 16]);
    write.guards.push(Guard::Unchanged(Claim::from_bytes(vec![1])));
    write.then = Effects::rows(vec![RowEffect::Delete {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(1)], valid: None,
    }]);
    write.request_digest = Some([9; 32]);
    let predecessor = state.cut();
    let mut reads = ReadSet::empty(predecessor);
    let mut budget = read_admission(4 << 20)?;
    let unknown = Verified(Basis::new([1; 16], 2));
    loop {
        match state.resolve(&write, &reads, 1, Timestamp(20), &[], &unknown)? {
            Resolved::NeedReads(keys) => reads.merge(prefetch(state.head(), &buffers, &keys, predecessor, &mut budget).await?)?,
            Resolved::Answered(receipt) => {
                assert_eq!(receipt.basis, predecessor.basis);
                assert!(matches!(receipt.outcome, Outcome::Otherwise { failed } if failed == [0]));
                break;
            }
            _ => panic!("a missed resolution must answer at the predecessor"),
        }
    }
    let foreign = Verified(Basis::new([2; 16], 0));
    assert!(matches!(state.resolve(&write, &reads, 1, Timestamp(20), &[], &foreign),
        Err(error) if error.code == rtdb_fold_persisted::errors::UNKNOWN_BASIS));
    write.request_digest = None;
    assert!(matches!(state.resolve(&write, &reads, 1, Timestamp(20), &[], &unknown),
        Err(error) if error.code == rtdb_fold_persisted::errors::UNKNOWN_BASIS));
    Ok(())
}

#[tokio::test]
async fn placed_receipts_are_staged_and_fetched_at_the_same_anchor_only() -> Result<()> {
    use rtdb_fold_core::temporal::time_map::receipts_table_ref;
    use rtdb_fold_persisted::persisted::{prefetch, read_admission};
    let store = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let database = [7; 16];
    let head = HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis(database), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), Default::default(), rtdb_keys::memory::lineage_keys(),
    );
    let mut placed = stored(&[4; 16]);
    placed.anchor = Place::At([1, 2, 3, 4]);
    placed.receipt.basis = Basis::new(database, 1);
    let cut = placed.receipt.timed_cut();
    let mut buffer = rtdb_fold_persisted::live::TransactionBuffer::new_borrowed(
        head.snapshot().clone(), db_writer::tx_key(cut)?, Arc::clone(&budget),
    )?;
    let units = BTreeSet::new();
    let row = placed.row(&units)?;
    let table = receipts_table_ref();
    let expected = head.snapshot().iids(table).at(placed.anchor, &row.id());
    let prepared = row.prepare(buffer.lineage_keys())?;
    prepared.append(&mut buffer)?;
    assert_eq!(buffer.last_buffered_event(table).unwrap().iid, expected);
    let mut again = rtdb_fold_persisted::live::TransactionBuffer::new_borrowed(
        head.snapshot().clone(), db_writer::tx_key(cut)?, Arc::clone(&budget),
    )?;
    prepared.append(&mut again)?;
    assert_eq!(again.last_buffered_event(table), buffer.last_buffered_event(table));
    drop(again);

    let live = head.live().apply(&buffer.stage()?)?;
    let meta = Arc::new(head.meta.advance(cut)?);
    let head = HeadState::from_parts((**head.catalog()).clone(), meta, live, head.snapshot().lineage_keys().clone())?;
    let key = &placed.receipt.key;
    let namespace = placed.receipt_namespace;
    let anchors = [Place::Home, placed.anchor, Place::At([1, 2, 3, 5])];
    let keys = anchors.into_iter().map(|anchor| ReceiptRow::read_key_at(anchor, namespace, key)).collect();
    let mut admission = read_admission(4 << 20)?;
    let reads = prefetch(&head, &buffers, &keys, cut, &mut admission).await?;
    for anchor in anchors {
        assert_eq!(reads.receipt(anchor, namespace.as_ref(), key.as_bytes()).unwrap().is_some(), anchor == placed.anchor);
    }
    Ok(())
}

#[tokio::test]
async fn anchored_tx_status_distinguishes_expired_adapter_receipts_from_absence() -> Result<()> {
    use rtdb_fold_persisted::{history::Restore, persisted::{ReadSet, prefetch, read_admission}};
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let database = [4; 16];
    let mut head = HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis(database), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), Default::default(), rtdb_keys::memory::lineage_keys(),
    );
    let live_key = test_key(&[11; 16]);
    let undone_key = test_key(&[12; 16]);
    let absent_key = test_key(&[13; 16]);
    let fingerprint = [9; 32];
    for (position, key) in [(1u64, &live_key), (2u64, &undone_key)] {
        let cut = Cut { basis: Basis::new(database, position), system_time: Timestamp(30) };
        let stored = StoredReceipt {
            receipt: Receipt {
                key: key.clone(),
                basis: cut.basis,
                system_time: cut.system_time,
                outcome: clock_refused(),
                replayed: false,
                erasure: None,
                adapter: Some(CLOCK_REFUSED),
                reservation_guard: None,
                decision: None,
            },
            fingerprint,
            receipt_namespace: None,
            publication_intent: None,
            anchor: Place::Home,
        };
        let empty = BTreeSet::new();
        let row = stored.row(&empty)?;
        let mut buffer = rtdb_fold_persisted::live::TransactionBuffer::new_borrowed(
            head.snapshot().clone(), db_writer::tx_key(cut)?, Arc::clone(&budget),
        )?;
        let prepared = row.prepare(buffer.lineage_keys())?;
        prepared.append(&mut buffer)?;
        let write = buffer.stage()?;
        let live = head.live().apply(&write)?;
        let meta = Arc::new(head.meta.advance(cut)?);
        head = HeadState::from_parts((**head.catalog()).clone(), meta, live, head.snapshot().lineage_keys().clone())?;
    }
    let original = TransactState::new(head.clone(), Arc::clone(&budget));
    let stale = ReadSet::empty(Cut { basis: Basis::new(database, 1), system_time: Timestamp(30) });
    let stale_error = original.tx_status(&stale, &live_key, None).err().unwrap();
    assert_eq!(stale_error.code, rtdb_fold_persisted::errors::READ_SET_CUT);
    assert!(stale_error.prior_use_unknown());
    let mut admission = read_admission(4 << 20)?;
    // Both claimed origins are inside this head. Neither answers for
    // the event that actually carries the row.
    for (claimed, time) in [(1, Timestamp(30)), (3, Timestamp(29))] {
        let cut = Cut { basis: Basis::new(database, 3), system_time: Timestamp(30) };
        let mut buffer = rtdb_fold_persisted::live::TransactionBuffer::new_borrowed(
            head.snapshot().clone(), db_writer::tx_key(cut)?, Arc::clone(&budget),
        )?;
        let forged = StoredReceipt {
            receipt: Receipt {
                key: absent_key.clone(), basis: Basis::new(database, claimed), system_time: time,
                outcome: clock_refused(), adapter: Some(CLOCK_REFUSED), erasure: None,
                ..receipt(absent_key.as_bytes())
            },
            fingerprint, receipt_namespace: None, publication_intent: None, anchor: Place::Home,
        };
        let prepared = forged.row(&BTreeSet::new())?.prepare(buffer.lineage_keys())?;
        prepared.append(&mut buffer)?;
        let live = head.live().apply(&buffer.stage()?)?;
        let wrong = HeadState::from_parts((**head.catalog()).clone(), Arc::new(head.meta.advance(cut)?),
            live, head.snapshot().lineage_keys().clone())?;
        let state = TransactState::new(wrong, Arc::clone(&budget));
        let keys = BTreeSet::from([TransactState::receipt_read_key(&absent_key, None)]);
        let reads = prefetch(state.head(), &buffers, &keys, state.cut(), &mut admission).await?;
        let error = state.anchored_tx_status(&reads, &absent_key, None, Place::Home,
            ReceiptMatch::AdapterFingerprint(fingerprint)).err().unwrap();
        assert_eq!(error.code, crate::errors::INVALID_RESOLVED_TRANSACTION);
        assert!(error.prior_use_unknown());
    }
    let first = BTreeSet::from([TransactState::receipt_read_key(&live_key, None)]);
    let reads = prefetch(&head, &buffers, &first, original.cut(), &mut admission).await?;
    let status = |digest| original.anchored_tx_status(&reads, &live_key, None, Place::Home, ReceiptMatch::AdapterFingerprint(digest));
    let Lookup::Found(answer) = status(fingerprint)? else { panic!("prefetched receipt") };
    assert_eq!(answer.basis, Basis::new(database, 1));
    let Lookup::Found(repeated) = status(fingerprint)? else { panic!("second retry lost the receipt") };
    assert_eq!(repeated, answer);
    assert!(answer.replayed);
    assert_eq!((answer.outcome, answer.adapter), (clock_refused(), Some(CLOCK_REFUSED)));
    assert_eq!(status([8; 32]).err().unwrap().code, crate::errors::IDEMPOTENCY_KEY);

    // Restore to cap 1 so position 2 reads as redacted/undone, then witness time past adapter retention.
    let restored_meta = head.meta.restored(Restore {
        position: 1, cap: Timestamp(30), marker_commit: Some(Timestamp(50)), at: 3, through: 2,
        root: [0; 32], scope_change: None, previous_marker: None,
    })?;
    let rollback = HeadState::from_parts(
        (**head.catalog()).clone(), Arc::new(restored_meta.clone()), head.live().clone(), head.snapshot().lineage_keys().clone(),
    )?;
    let rollback = TransactState::new(rollback, Arc::clone(&budget))
        .with_adapter_receipt_retention(std::time::Duration::from_micros(100));
    let absent = TransactState::receipt_read_key(&absent_key, None);
    let vacant = prefetch(rollback.head(), &buffers, &BTreeSet::from([absent.clone()]), rollback.cut(), &mut admission).await?;
    let held = vacant.bytes();
    assert!(held > absent_key.as_bytes().len(), "an empty slot retains its map entry and the key");
    let before_lapse = BTreeSet::from([TransactState::receipt_read_key(&undone_key, None)]);
    let reads = prefetch(rollback.head(), &buffers, &before_lapse, vacant, &mut admission).await?;
    assert_eq!(reads.cut(), rollback.cut());
    assert!(reads.contains(&absent) && reads.bytes() > held);
    let retry = |key| rollback.anchored_tx_status(&reads, key, None, Place::Home, ReceiptMatch::AdapterFingerprint(fingerprint));
    assert_eq!(retry(&undone_key).err().unwrap().code, crate::ledger::retry_unverifiable(2).code);
    assert_eq!(retry(&absent_key).err().unwrap().code, rtdb_tx_contract::errors::UNKNOWN_TRANSACTION);

    let meta = Arc::new(restored_meta.witnessed(Timestamp(1_000_000)));
    head = HeadState::from_parts((**head.catalog()).clone(), meta, head.live().clone(), head.snapshot().lineage_keys().clone())?;

    let state = TransactState::new(head, budget)
        .with_adapter_receipt_retention(std::time::Duration::from_micros(100));
    let keys = BTreeSet::from([
        TransactState::anchored_receipt_read_key(&live_key, None, Place::Home),
        TransactState::anchored_receipt_read_key(&undone_key, None, Place::Home),
        TransactState::anchored_receipt_read_key(&absent_key, None, Place::Home),
    ]);
    let mut admission = read_admission(4 << 20)?;
    let reads: ReadSet = prefetch(state.head(), &buffers, &keys, state.cut(), &mut admission).await?;
    let wanted = ReceiptMatch::AdapterFingerprint(fingerprint);

    assert!(matches!(state.tx_status(&reads, &live_key, None)?, Lookup::Found(r) if r.basis.position() == 1));
    assert_eq!(state.tx_status(&reads, &undone_key, None).err().unwrap().code, crate::ledger::retry_unverifiable(2).code);
    for expired_key in [&live_key, &undone_key] {
        let error = state.anchored_tx_status(&reads, expired_key, None, Place::Home, wanted).err().unwrap();
        assert_eq!(error.code, rtdb_domain::errors::KEY_EXPIRED, "expired receipt must never masquerade as absence");
        assert!(error.prior_use_unknown(), "expired receipt must preserve prior_use_unknown");
    }
    let missing = state.anchored_tx_status(&reads, &absent_key, None, Place::Home, wanted).err().unwrap();
    assert_eq!(missing.code, rtdb_tx_contract::errors::UNKNOWN_TRANSACTION, "non-expired absent key stays UNKNOWN_TRANSACTION");

    // The horizon needs only the head. A perpetual key's lapse needs its row, which a foreign cut cannot supply.
    assert_ne!(stale.cut(), state.cut());
    let reached = RetryIdentity::bounded(Timestamp(1_000_000), [14; 16]).unwrap();
    let ahead = RetryIdentity::bounded(Timestamp(1_000_001), [14; 16]).unwrap();
    for query in [ReceiptMatch::Key, wanted] {
        for (key, code) in [
            (&reached, rtdb_domain::errors::KEY_EXPIRED),
            (&ahead, rtdb_fold_persisted::errors::READ_SET_CUT),
            (&live_key, rtdb_fold_persisted::errors::READ_SET_CUT),
            (&absent_key, rtdb_fold_persisted::errors::READ_SET_CUT),
        ] {
            let error = state.anchored_tx_status(&stale, key, None, Place::Home, query).err().unwrap();
            assert_eq!(error.code, code);
            assert!(error.prior_use_unknown());
        }
    }
    Ok(())
}

/// F15-P8-4 negative control: `anchored_tx_status` and `admit_key` share the one
/// already-widened `meta.effective_retry_floor()` and agree for raw readings
/// inside `[horizon, horizon + max_ahead_us)`.
#[tokio::test]
async fn anchored_tx_status_and_admit_key_agree_across_x7_ahead_margin() -> Result<()> {
    use rtdb_fold_persisted::persisted::read_admission;
    let store = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let base = HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([42; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), Default::default(), rtdb_keys::memory::lineage_keys(),
    );
    let bounds = rtdb_domain::lapse::ClockBounds::DEFAULT; // max_ahead_us = 1.5s
    let horizon = Timestamp(10_000_000);
    let key = RetryIdentity::bounded(horizon, b"adapter-f15-p8-4-key").unwrap();
    let fingerprint = [0x55; 32];

    let cut = Cut { basis: Basis::new([42; 16], 1), system_time: Timestamp(5_000_000) };
    let stored = StoredReceipt {
        receipt: Receipt {
            basis: cut.basis, system_time: cut.system_time,
            outcome: clock_refused(), adapter: Some(CLOCK_REFUSED), erasure: None,
            ..receipt(key.as_bytes())
        },
        fingerprint, receipt_namespace: None, publication_intent: None, anchor: Place::Home,
    };
    let empty = BTreeSet::new();
    let row = stored.row(&empty)?;
    let mut buffer = rtdb_fold_persisted::live::TransactionBuffer::new_borrowed(
        base.snapshot().clone(), db_writer::tx_key(cut)?, Arc::clone(&budget),
    )?;
    let prepared = row.prepare(buffer.lineage_keys())?;
    prepared.append(&mut buffer)?;
    let write = buffer.stage()?;
    let live = base.live().apply(&write)?;
    let meta = Arc::new(base.meta.advance(cut)?);

    // Case 1: raw keeper reading equals `horizon`, which widens ONCE to `horizon - 1.5s < horizon`.
    // Both `admit_key` and `anchored_tx_status` must agree the key is still live.
    let safe_before = rtdb_domain::lapse::RawSignedLower::from_raw(horizon)
        .widen_once(bounds)
        .unwrap();
    let live_meta = Arc::new(meta.witnessed(safe_before.as_timestamp()));
    assert_eq!(live_meta.effective_retry_floor(), Some(safe_before.as_timestamp()));
    let request = GuardedWrite { key: key.clone(), ..request_value(vec![4; 16]) };
    assert_eq!(live_meta.history_window(), std::time::Duration::ZERO, "the head never folded a window");
    assert_eq!(request.admit_key(safe_before.as_timestamp(), &live_meta), Ok(()));
    let live_head = HeadState::from_parts((**base.catalog()).clone(), live_meta, live.clone(), base.snapshot().lineage_keys().clone())?;
    let live_state = TransactState::new(live_head, Arc::clone(&budget))
        .with_adapter_receipt_retention(std::time::Duration::from_secs(60));
    let point = TransactState::anchored_receipt_read_key(&key, None, Place::Home);
    let mut admission = read_admission(4 << 20)?;
    let wanted = ReceiptMatch::AdapterFingerprint(fingerprint);
    let mut rounds = 0;
    let (answer, reads) = read_until(live_state.head(), &buffers, &mut admission, BTreeSet::new(), |set| {
        rounds += 1;
        live_state.anchored_tx_status(set, &key, None, Place::Home, wanted)
    }).await?;
    assert_eq!(rounds, 2);
    assert!(reads.contains(&point));
    assert_eq!(answer.basis, cut.basis);

    // Case 2: raw keeper reading reaches `horizon + max_ahead_us`, widening ONCE to `horizon`.
    // Both `admit_key` and `anchored_tx_status` now agree on KeyExpired.
    let safe_at = rtdb_domain::lapse::RawSignedLower::from_raw(Timestamp(horizon.0 + rtdb_domain::lapse::DEFAULT_MAX_AHEAD_US as i64))
        .widen_once(bounds)
        .unwrap();
    let expired_meta = Arc::new(meta.witnessed(safe_at.as_timestamp()));
    assert_eq!(expired_meta.effective_retry_floor(), Some(horizon));
    assert_eq!(request.admit_key(safe_at.as_timestamp(), &expired_meta), Err(crate::ledger::SubmitRefusal::KeyExpired { not_after: horizon }));
    let expired_head = HeadState::from_parts((**base.catalog()).clone(), expired_meta, live, base.snapshot().lineage_keys().clone())?;
    let expired_state = TransactState::new(expired_head, budget)
        .with_adapter_receipt_retention(std::time::Duration::from_secs(60));
    let mut admission2 = read_admission(4 << 20)?;
    for query in [wanted, ReceiptMatch::Key] {
        let mut rounds = 0;
        let err = read_until(expired_state.head(), &buffers, &mut admission2, BTreeSet::new(), |set| {
            rounds += 1;
            assert!(!set.contains(&point));
            expired_state.anchored_tx_status(set, &key, None, Place::Home, query)
        }).await.err().unwrap();
        assert_eq!(rounds, 1);
        assert_eq!(err.code, rtdb_domain::errors::KEY_EXPIRED);
        assert!(err.prior_use_unknown());
    }
    Ok(())
}

#[test]
fn ordered_comparison_uses_current_submit_and_session_digest() -> Result<()> {
    let mut write = BoundedSeats::request(5, vec![BoundedSeats::put(1, None, 1)], DecisionScope::unrestricted());
    let adapter = write.adapter.as_mut().unwrap();
    let before = crate::adapter::ordered_fingerprint(adapter, &adapter.submit).unwrap();
    adapter.submit.ops = vec![BoundedSeats::put(1, None, 2)];
    let after = crate::adapter::ordered_fingerprint(adapter, &adapter.submit).unwrap();
    assert_ne!(before, after);
    assert_eq!(after, crate::adapter::submit_fingerprint(&adapter.submit, adapter.expected_incarnation).unwrap());

    let mut session = native_request(&[5; 16]);
    session.request_digest = Some([7; 32]);
    assert_eq!(session.retry_fingerprint(&session.canonical_request()?), [7; 32]);
    Ok(())
}

#[tokio::test]
async fn series_and_rows_replay_one_decision_and_refuse_together() -> Result<()> {
    use rtdb_fold_persisted::persisted::timeseries_store::{InstantSeriesKey, InstantSeriesManifest};
    use rtdb_schema::instant::Sample;
    use rtdb_series::instant::{Edit, Op};
    use rtdb_submit::submit::Mutation;
    use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, TableName};
    use rtdb_storage_encoding::coord::Version as Position;

    let mut seats = BoundedSeats::new().await?;
    let table = TableName::new("app", "samples").unwrap();
    let key = InstantSeriesKey::new(table.table_ref(), b"home".to_vec(), b"x".to_vec());
    let define = Mutation::Define(TableDef {
        table: table.clone(), valid_mode: rtdb_schema::model::ValidMode::Instant, expires: true,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(), indexes: vec![], primary_key: vec!["_id".into()], partition_by: None,
    });
    let edit = |op| Mutation::InstantSeries(Edit {
        table: table.clone(), place: key.place.clone(), series_id: key.series_id.clone(),
        key_payload: vec![], label: key.place.clone(), op,
    });
    let put = |at_micros, byte| edit(Op::Put(Sample {
        at_micros, value: vec![byte], label: key.place.clone(), units: [vec![byte; 8]].into(),
        expires_micros: None, expires_after_micros: None, accepted_micros: None,
    }));
    let request = |tag, ops| BoundedSeats::request(tag, ops, DecisionScope::unrestricted());
    let first = request(2, vec![define, BoundedSeats::put(2, None, 10), put(4, 1), put(5, 2)]);
    let receipt = seats.adopt_and_replay(&first, 2).await?;
    assert_eq!(receipt.outcome, Outcome::Then);
    let next = request(3, vec![
        put(4, 3), edit(Op::Span { from: 4, to: Some(5) }), put(4, 4), put(4, 5), BoundedSeats::put(3, None, 20),
    ]);
    let append = prepare_typed(&seats.author, &seats.buffers, &next, 3, None).await?;
    assert_eq!(append.write().tables()[&BoundedSeats::table().table_ref()].batch().unwrap().len(), 1);
    let Some(EntryBatch::Application(record)) = EntryBatch::read(&append.entry()?)?
        else { panic!("missing mixed decision") };
    let receipt = seats.author.adopt_prepared(&append)?;
    let replayed = seats.follower.apply_prefetched(&seats.buffers, 3, TransactionRecord::Tx(record)).await?;
    assert_eq!(replayed, Some(receipt.clone()));
    let manifest = seats.author.head().meta.instant_series().clone();
    assert_eq!(&manifest, seats.follower.head().meta.instant_series());
    assert_eq!(InstantSeriesManifest::decode_standalone(&manifest.encode_standalone()?)?, manifest);
    let blocks = manifest.series_store(&key).unwrap().blocks();
    assert_eq!(blocks.len(), 2);
    let hides = |slot, cut| blocks[0].retractions.at(manifest.check_retained_version(Position(cut)).unwrap()).hides(slot);
    assert_eq!((hides(0, 2), hides(0, 3), hides(1, 3)), (false, true, false));
    assert_eq!(blocks[1].created_at, receipt.basis.version());
    let rows = blocks[1].samples(|_| Ok(()))?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].value, [5]);
    assert_eq!(rows[0].accepted_micros, Some(receipt.system_time.0));

    let refused = request(4, vec![put(4, 6), BoundedSeats::put(4, Some(6), 30)]);
    let append = prepare_typed(&seats.author, &seats.buffers, &refused, 4, None).await?;
    let TransactionRecord::Tx(tx) = append.record();
    assert!(matches!(tx.receipt.outcome, Outcome::Refused { .. }));
    assert!(tx.metadata().instant_edits().is_empty());
    assert!(!append.write().tables().contains_key(&BoundedSeats::table().table_ref()));
    assert_eq!(append.meta().instant_series(), &manifest);

    let erase = Mutation::Erase(rtdb_submit::submit::EraseScope { scope_keys: [vec![5; 8]].into() });
    let applied = seats.adopt_and_replay(&request(5, vec![erase]), 4).await?;
    assert_eq!(applied.outcome, Outcome::Then);
    let cleaned = seats.author.head().meta.instant_series();
    assert_eq!(cleaned, seats.follower.head().meta.instant_series());
    let remaining = cleaned.series_store(&key).unwrap().blocks();
    assert_eq!(remaining.len(), 1);
    assert!(remaining[0].retractions.at(cleaned.check_retained_version(Position(4))?).hides(0));
    assert_eq!(remaining[0].samples(|_| Ok(()))?[1].value, [2]);
    Ok(())
}

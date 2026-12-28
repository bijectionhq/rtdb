use super::*;

/// Loses the masking mark at `key`, as a fault of the provider would. No code can delete one through the register store.
async fn lose_mark(store: &rtdb_store::register::RegisterStore, key: &str) {
    let key = rtdb_blob::key::ObjectKey::new(key).unwrap();
    let current = store.space().get_tagged(&key, &rtdb_blob::ReadContext::foreground()).await.unwrap().unwrap().1;
    assert!(store.space().delete_tagged(&key, &current).await.unwrap().is_deleted());
}

crate::pipeline::test_support::cases::erased_family_fixture!();

#[tokio::test]
async fn an_erase_that_its_ledger_has_no_room_for_is_refused_before_it_is_recorded() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for (key, id) in [(1, 1), (2, 2), (3, 3)] { writer.apply_transaction(&put(key, id, "row")).await.unwrap(); }
    // A row, its boundary and the entry.
    let one_erase = 3 * rtdb_erase_ledger::erase_ledger::SUBJECT_BYTES;
    writer.options.erase_ledger_bytes = one_erase;
    cell.erase(&mut writer, &erase(4, 1)).await.expect("an erase that fills the setting exactly fits");
    assert_eq!(cell.incidents.count(crate::incidents::ERASE_LEDGER_FILLING_TOTAL), 1, "the operator is told before the first refusal");
    assert_eq!(cell.incidents.count(crate::incidents::ERASE_LEDGER_FULL_TOTAL), 0);

    let head = writer.head().cut();
    let error = cell.erase(&mut writer, &erase(5, 2)).await.unwrap_err();
    assert_eq!(error.overload(), Some(rtdb_value::error::Overload::Erase));
    let text = error.message.unwrap();
    assert!(text.contains("domainStorage.eraseLedgerBytes") && text.contains(&format!("at least {}", 2 * one_erase)), "{text}");
    assert_eq!(writer.head().cut(), head, "nothing was recorded");
    assert_eq!(cell.incidents.count(crate::incidents::ERASE_LEDGER_FULL_TOTAL), 1);
    writer.erasure_work().refresh_ledgers().await.expect("the refused erase leaves the ledgers readable");
    writer.apply_transaction(&put(6, 4, "after")).await.expect("other writes go on");
    drop(writer);
    let mut writer = cell.writer(DATABASE, 2).await;

    writer.options.erase_ledger_bytes = 2 * one_erase;
    cell.erase(&mut writer, &erase(5, 2)).await.expect("the same request erases once the setting is what the refusal asked for");
}

/// A fork cannot refuse what its ancestors erase, so no size of their ledgers stops its reads, its writes or its next writer.
#[tokio::test(start_paused = true)]
async fn a_fork_reads_and_writes_on_however_much_its_ancestors_erase() {
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    cell.erase(&mut parent, &erase(5, 2)).await.unwrap();
    cell.past_lease();
    child.options.erase_ledger_bytes = 1;
    let told = cell.incidents.count(crate::incidents::ERASE_LEDGER_FILLING_TOTAL);
    child.erasure_work().refresh_ledgers().await.expect("the ledgers of the ancestors are read whole");
    assert_eq!(cell.incidents.count(crate::incidents::ERASE_LEDGER_FILLING_TOTAL), told + 1, "the operator is told");
    child.apply_transaction(&put(6, 3, "the child's own")).await.expect("a fork writes on");
    let error = cell.erase(&mut child, &erase(7, 3)).await.unwrap_err();
    assert_eq!(error.overload(), Some(rtdb_value::error::Overload::Erase), "its own new erase is refused");
    drop(child);
    let mut child = cell.writer(CHILD, 2).await;
    child.options.erase_ledger_bytes = 1;
    child.erasure_work().refresh_ledgers().await.expect("a new writer reads them too");
}

#[tokio::test]
async fn a_fresh_database_was_read_as_one_without_an_erase() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let mut reader = cell.reader(DATABASE).await;
    for database in [&writer, &reader] {
        let read = database.erasure_reader.reading().expect("the open read the ledger");
        assert_eq!(read.mark(), &rtdb_fold_core::erasure::LedgerMark(vec![(*DATABASE.as_bytes(), None)]));
        assert!(database.applied_head().is_ok());
    }
    let owner = Arc::new(());
    let seed = reader.open_replica_follower(&owner).await.unwrap();
    assert!(seed.services.masked(reader.state().transactions.head()).is_ok(), "a follower starts from what its seat read");
}

/// The restart of an issuer and of its fork, each from its root and without a seat. The head of the root stands before any
/// ledger was read, and no row of it is answered.
#[tokio::test(start_paused = true)]
async fn a_root_installed_without_a_seat_answers_no_row_until_its_ledgers_are_read() {
    let (cell, parent, child) = erased_in_a_family().await;
    drop((parent, child));
    cell.past_lease();
    for id in [DATABASE, CHILD] {
        let mut restarted = cell.storage.reader_state(id).await.unwrap();
        restarted.forks().load_newest_root().await.unwrap();
        assert_eq!(restarted.applied_head().err().unwrap().code, rtdb_erase_ledger::errors::ERASES_UNREAD);
        restarted.publish_exact_mirror();
        assert!(restarted.exact_mirror.read().unwrap().is_none(), "no mirror answers for it either");

        restarted.read_erases_once().await.unwrap();
        assert!(restarted.applied_head().is_ok());
        let read = restarted.erasure_reader.reading().unwrap();
        assert!(read.mark().newest(*DATABASE.as_bytes()).is_some(), "the reading holds the parent's erase");
        restarted.read_erases_once().await.unwrap();
        assert!(Arc::ptr_eq(read.erasures(), restarted.erasure_reader.reading().unwrap().erasures()), "one reading is enough");
    }
}

#[tokio::test(start_paused = true)]
async fn the_resolvers_head_reads_under_the_lineage_erasures() {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
    let (cell, _parent, mut child) = erased_in_a_family().await;
    cell.past_lease();
    child.erasure_work().refresh_ledgers().await.unwrap();
    let head = child.seat.phase.writer().unwrap().pipeline.read_head(&put(9, 9, "probe")).unwrap();
    let key = ReadKey::Count { table: table(), range: CountRange::Present { columns: vec!["text".into()], valid_at: None } };
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 1 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
    let reads = rtdb_fold_persisted::persisted::prefetch(&head, &child.buffers, &std::collections::BTreeSet::from([key.clone()]), head.cut(), &mut admission)
        .await.unwrap();
    assert_eq!(reads.count(&key), Some(1), "a constraint resolved at the writer's head never counts the erased row");
}

#[tokio::test(start_paused = true)]
async fn a_descendants_root_is_told_to_its_ancestors_erase_and_the_job_is_armed_and_not_run_here() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let due = Arc::new(DueItems::default());
    child.options.due_reporter = Some(due.clone());
    let ledger = rtdb_blob::key::ObjectKey::new(format!("data/test/erase-ledger/{}", DATABASE.simple())).unwrap();
    for entry in cell.store.list(Some(&ledger)).await.unwrap() {
        cell.plant(&entry.key, bytes::Bytes::from_static(b"not a ledger entry")).await;
    }
    child.flush_cut.unrooted = Some(rtdb_fold_core::erasure::LedgerMark::empty());

    let root = (child.state().head.0, [7; 32]);
    child.erasure_work().cover_unrooted(root).await.expect("a job that ran here could not read the parent's ledger");
    assert!(due.has(DATABASE, &rtdb_history::attachment::due::DueKey::Erase), "the parent's erase job is due");
    assert!(child.flush_cut.unrooted.is_none(), "the due item, not this writer's next root, carries the job");
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let evidence = rtdb_erasure::progress::EraseProgressRecords::new(cell.store.as_ref(), "test").evidence(DATABASE, position).await.unwrap();
    assert_eq!(evidence.owed_roots.get(&CHILD), Some(&[root].into()), "the erase knows the root before it is published");
    assert!(evidence.owes_a_root(), "and has no receipt until an audit judged it");
}

/// Unrun. An error to arming says neither that the due stands nor that it does not. The erase knows the root, the root is withheld,
/// and the job does not run while commits wait. The next root asks again, and before a park the job runs here. Nothing that ran
/// or was told twice does harm: the debt of a root that was never published ends with the next audit.
#[tokio::test(start_paused = true)]
async fn an_unknown_answer_to_arming_withholds_the_root_until_the_job_is_armed_or_nobody_waits() {
    for parks in [false, true] {
        let (cell, _parent, mut child) = erased_in_a_family().await;
        child.flush_writer().flush().await.unwrap();
        let due = Arc::new(DueItems::default());
        due.failing.store(true, Ordering::SeqCst);
        child.options.due_reporter = Some(due.clone());
        child.flush_cut.unrooted = Some(rtdb_fold_core::erasure::LedgerMark::empty());
        let root = (child.state().head.0 + 1, [7; 32]);
        let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
        let progress = rtdb_erasure::progress::EraseProgressRecords::new(cell.store.as_ref(), "test");

        let judged = progress.evidence(DATABASE, position).await.unwrap().judged_roots;

        child.erasure_work().cover_unrooted(root).await.unwrap();
        assert!(child.flush_cut.unrooted.is_some(), "the root stays withheld");
        assert_eq!(cell.incidents.count(crate::incidents::ERASE_JOB_UNARMED_TOTAL), 1, "and an operator hears of it");
        let evidence = progress.evidence(DATABASE, position).await.unwrap();
        assert!(evidence.owed_roots.get(&CHILD).is_some_and(|roots| roots.contains(&root)));
        assert_eq!(evidence.judged_roots, judged, "no job ran while commits wait");

        if parks {
            child.erasure_work().cover_while_nobody_waits(root).await.unwrap();
            assert!(!due.has(DATABASE, &rtdb_history::attachment::due::DueKey::Erase), "the job ran here");
        } else {
            due.failing.store(false, Ordering::SeqCst);
            child.erasure_work().cover_unrooted(root).await.unwrap();
            assert!(due.has(DATABASE, &rtdb_history::attachment::due::DueKey::Erase));
        }
        assert!(child.flush_cut.unrooted.is_none());
    }
}

/// Unrun. A control plane that refuses the due for good never carries the job. The writer runs it, the root is covered, and an
/// operator hears of it.
#[tokio::test(start_paused = true)]
async fn a_job_whose_due_is_refused_for_good_runs_here_and_is_told_of() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    child.flush_writer().flush().await.unwrap();
    let due = Arc::new(DueItems::default());
    due.failing.store(true, Ordering::SeqCst);
    due.refusing.store(true, Ordering::SeqCst);
    child.options.due_reporter = Some(due);
    child.flush_cut.unrooted = Some(rtdb_fold_core::erasure::LedgerMark::empty());
    let root = (child.state().head.0 + 1, [7; 32]);
    child.erasure_work().cover_unrooted(root).await.unwrap();
    assert!(child.flush_cut.unrooted.is_none());
    assert_eq!(cell.incidents.count(crate::incidents::ERASE_JOB_UNARMED_TOTAL), 1);
}

/// The writer drops the sketches of an ancestor's erase and cuts no root after it. Its next root owes the chain's erase
/// jobs all the same, and so does the first root of a successor, which finds the drop in the log. The control has no
/// inherited erase to drop sketches for, and owes nothing.
#[tokio::test(start_paused = true)]
async fn a_sketch_drop_owes_the_chains_erase_jobs_before_any_root_follows_it() {
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    let epoch = parent.authority().unwrap();
    parent.flush_writer().drop_inherited_sketches(epoch).await.unwrap();
    assert!(!parent.flush_cut.sketches_dropped, "the parent inherits no erase");
    assert!(!cell.reader(DATABASE).await.state().holds_unrooted_publication());

    let epoch = child.authority().unwrap();
    child.flush_writer().drop_inherited_sketches(epoch).await.unwrap();
    assert!(child.flush_cut.sketches_dropped);
    drop(child);
    assert!(cell.reader(CHILD).await.state().holds_unrooted_publication(), "a successor finds the debt in the log");
}

/// Commits wait for a job that this writer runs, so it arms the jobs of a sketch drop, and runs them only where no control
/// plane exists. A job that neither ran nor was armed withholds the root.
#[tokio::test(start_paused = true)]
async fn the_jobs_of_a_sketch_drop_are_armed_and_run_here_only_when_they_cannot_be() {
    for armable in [true, false] {
        let (cell, _parent, mut child) = erased_in_a_family().await;
        let due = Arc::new(DueItems::default());
        child.options.due_reporter = armable.then(|| due.clone() as Arc<dyn rtdb_fold_persisted::obligations::DueReporter>);
        // The drop reads the ledger, so the ledger breaks after it: a job that runs here fails.
        let epoch = child.authority().unwrap();
        child.flush_writer().drop_inherited_sketches(epoch).await.unwrap();
        let ledger = rtdb_blob::key::ObjectKey::new(format!("data/test/erase-ledger/{}", DATABASE.simple())).unwrap();
        for entry in cell.store.list(Some(&ledger)).await.unwrap() {
            cell.plant(&entry.key, bytes::Bytes::from_static(b"not a ledger entry")).await;
        }
        let root = (child.state().head.0, [7; 32]);
        assert_eq!(child.erasure_work().cover_unrooted(root).await.is_ok(), armable, "an armed job does not run here");
        assert_eq!(due.has(DATABASE, &rtdb_history::attachment::due::DueKey::Erase), armable);
        assert!(!child.flush_cut.sketches_dropped);
        assert_eq!(child.flush_cut.unrooted.is_none(), armable);
    }
}

#[tokio::test(start_paused = true)]
async fn a_projection_is_overtaken_by_an_ancestors_erase_acknowledged_after_its_mark() {
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    child.erasure_work().refresh_ledgers_now().await.unwrap();
    let planned = child.erasure_reader.reading().unwrap().mark().clone();
    assert!(child.erasure_work().masking_current(&planned).await.unwrap(), "no ledger of the chain moved");
    cell.at(4_000);
    cell.erase(&mut parent, &erase(5, 2)).await.unwrap();
    assert!(!child.erasure_work().masking_current(&planned).await.unwrap());
    let moved = child.erasure_reader.reading().unwrap().mark().clone();
    assert!(child.erasure_work().masking_current(&moved).await.unwrap(), "the next attempt masks under what was just read");
}

#[tokio::test(start_paused = true)]
async fn a_fork_arms_the_erase_job_of_each_issuer_of_its_chain_that_erased_anything() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let due = Arc::new(DueItems::default());
    let storage = cell.storage.reattached(|ports| ports.due_reporter = Some(due.clone()));
    storage.arm_birth_erasures(CHILD, DATABASE, rtdb_unit_store::lineage::Descent::folded(vec![DATABASE], None)).await.unwrap();
    assert!(due.has(DATABASE, &rtdb_history::attachment::due::DueKey::Erase), "the ancestor's job may have run before the birth was listed");
    assert!(due.set(CHILD).is_none(), "the child has erased nothing");
    due.failing.store(true, Ordering::SeqCst);
    assert!(storage.arm_birth_erasures(CHILD, DATABASE, rtdb_unit_store::lineage::Descent::folded(vec![DATABASE], None)).await.is_err(), "a birth whose jobs cannot be armed is not adopted");
}

#[tokio::test(start_paused = true)]
async fn a_puncture_reaches_the_log_of_the_issuer_and_of_a_descendant_as_a_masking_record() {
    use rtdb_storage_encoding::schema::Schema;
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    let outcome = Collector::over(&cell.passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.punctured > 0, "{outcome:?}");
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let logged = |database: &WriterCore| database.state().entry_sections.iter().any(|entry| {
        entry.section(rtdb_fold_persisted::sections::Punctured::NAME)
            .and_then(|section| section.decode::<rtdb_fold_persisted::sections::Punctured>().ok())
            .is_some_and(|punctured| punctured.issuer == DATABASE.into() && punctured.erase.0 == position)
    });

    cell.at(5_000);
    parent.apply_transaction(&put(7, 9, "after the puncture")).await.unwrap();
    parent.forks().retained_root(None).await.unwrap();
    child.apply_transaction(&put(8, 9, "after the puncture")).await.unwrap();
    child.forks().retained_root(None).await.unwrap();
    assert!(logged(&parent) && logged(&child), "each writer of the subtree logs the puncture at its next root");
    for database in [DATABASE, CHILD] {
        assert!(rtdb_erase_ledger::erase_ledger::unlogged_punctures(cell.units().as_ref(), "test", DATABASE, rtdb_erase_ledger::erase_ledger::LoggingDatabase(database)).await.unwrap().is_empty(),
            "a logged puncture is not logged again");
    }
}

#[tokio::test(start_paused = true)]
async fn an_erase_retried_past_its_acknowledgement_bound_stands_but_is_not_acknowledged() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let database_id = writer.writes().adapter_writer().await.unwrap().db_log.bytes();
    let erase = GuardedWrite::adapter([1; 32], rtdb_typed_model::submit::Submit {
        fence_lineage: None, blinding: None, database_id, retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap(),
        guards: vec![], within: None,
        ops: vec![rtdb_typed_model::submit::Mutation::Erase(rtdb_typed_model::submit::EraseUnits {
            units: [b"unit/subject".to_vec()].into(), permit: [7; 32],
            requested_at: None,
        })],
    });
    let erased = cell.erase(&mut writer, &erase).await.unwrap();
    let by = writer.options.erase_inflight.acknowledge_by(erased.system_time).unwrap();

    cell.at(by.0 - 1);
    let inside = cell.erase(&mut writer, &erase).await.unwrap();
    assert!(inside.replayed);
    assert_eq!(inside.basis, erased.basis);

    cell.at(by.0);
    let incidents = cell.incidents.count(crate::incidents::ERASE_ACKNOWLEDGED_LATE_TOTAL);
    let late = cell.erase(&mut writer, &erase).await.unwrap_err();
    assert_eq!(late.context.get("position").and_then(|value| value.as_u64()), Some(erased.basis.position()));
    assert_eq!(late.context.get("acknowledge-by").and_then(|value| value.as_i64()), Some(by.0));
    assert!(cell.incidents.count(crate::incidents::ERASE_ACKNOWLEDGED_LATE_TOTAL) > incidents, "the late reply raises its incident");
    let recorded = writer.writes().tx_status(&erase.key).await.unwrap();
    assert_eq!((recorded.basis, &recorded.adapter), (erased.basis, &erased.adapter), "its receipt still states the erase");
    assert_eq!(late.code, rtdb_fold_core::errors::ERASE_ACKNOWLEDGED_LATE);
    assert_eq!(late.context.get("position").and_then(|position| position.as_u64()), Some(erased.basis.position()));
}

/// Only an outside event deletes a mark. The writer publishes the newest erase again and puts the mark back with it,
/// whether it is seated or opens later, and whether the mark is gone or was opened again at no position.
#[tokio::test]
async fn a_writer_puts_a_lost_masking_mark_back_and_stores_the_incident_first() {
    use rtdb_erase_ledger::{errors::MASKING_MARK_MISSING, erase_ledger, masking_mark::MaskingMarkRegisters};
    use rtdb_unit_store::lineage::lost_mark::{LostMark, Outcome};
    use rtdb_store::register::Db;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    cell.erase(&mut writer, &erase(3, 1)).await.unwrap();
    cell.erase(&mut writer, &erase(4, 2)).await.unwrap();
    let entries = erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
    let [first, second] = entries[..] else { panic!("each erase has its entry: {entries:?}") };

    let registers = rtdb_store::register::RegisterStore::new(cell.marks_space());
    let marks = writer.options.masking_marks.clone().expect("the cell keeps masking marks");
    let key = MaskingMarkRegisters::masking_mark_key("test", Db(DATABASE)).unwrap();
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(second));
    assert_eq!(LostMark::of(cell.store.as_ref(), DATABASE).await.unwrap(), None);

    lose_mark(&registers, key.as_str()).await;
    assert_eq!(marks.purge_positions(cell.store.as_ref(), DATABASE).await.unwrap_err().code, MASKING_MARK_MISSING);
    writer.erasure_work().finish_owed_erasure().await.unwrap();
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(second));
    let incident = LostMark::of(cell.store.as_ref(), DATABASE).await.unwrap().expect("the incident precedes the mark");
    assert_eq!((incident.owed, incident.outcome), (Some(second), Outcome::Restored { erase: Some(second) }));
    assert_eq!(incident.told_through, first, "the log shows that the first erase was told, and nothing about the second");
    assert_eq!(cell.incidents.count(crate::incidents::MASKING_MARK_LOST_TOTAL), 1);

    lose_mark(&registers, key.as_str()).await;
    MaskingMarkRegisters::new(&registers).open_masking_mark("test", Db(DATABASE)).await.unwrap();
    assert_eq!(marks.purge_positions(cell.store.as_ref(), DATABASE).await.unwrap_err().code, MASKING_MARK_MISSING,
        "a mark at no position over two entries is a lost one");
    drop(writer);
    let _successor = cell.writer(DATABASE, 2).await;
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(second));
    assert!(LostMark::of(cell.store.as_ref(), DATABASE).await.unwrap().unwrap().writer_epoch > incident.writer_epoch);
}

/// The next erase closes the one before it, and the mark and the entry of that one are gone. What is left in the ledger has no
/// gap, so only the head shows the loss. A mark that went back below the lost entry would show its row again in every fork.
#[tokio::test]
async fn a_closed_erase_that_lost_its_mark_and_its_entry_is_never_passed_over() {
    use rtdb_erase_ledger::{errors::MASKING_MARK_MISSING, erase_ledger, masking_mark::MaskingMarkRegisters};
    use rtdb_fold_core::erasure::EraseInflight;
    use rtdb_unit_store::lineage::lost_mark::{LostMark, Outcome};
    use rtdb_store::register::Db;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for id in 1..=3 { writer.apply_transaction(&put(id, id.into(), "row")).await.unwrap(); }
    cell.erase(&mut writer, &erase(4, 1)).await.unwrap();
    cell.erase(&mut writer, &erase(5, 2)).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let entries = erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
    let [first, second] = entries[..] else { panic!("each erase has its entry: {entries:?}") };
    assert!(writer.state().newest_root().unwrap().root_publish.frontier.0 >= second);
    drop(writer);

    let closes = rtdb_history::erasure_time::LEGAL_ERASURE_BOUND + EraseInflight::MAX;
    cell.at(2_000 + 2 * i64::try_from(closes.as_micros()).unwrap());
    let mut writer = cell.writer(DATABASE, 2).await;
    assert!(writer.state().transactions.owed_notice().is_none(), "the root covers both erases");
    cell.faults.fail_next_write("/erase-ledger/");
    assert!(cell.erase(&mut writer, &erase(6, 3)).await.unwrap_err().prior_use_unknown());
    let owed = writer.state().transactions.owed_notice().unwrap();
    let third = owed.at().0;
    assert_eq!((owed.after(), owed.before().map(|at| at.0)), (None, Some(second)));
    assert_eq!(writer.state().transactions.head().meta.own_erases(u64::MAX), [second, third], "the third erase closed the others");

    let entry = rtdb_blob::key::ObjectKey::new(format!("data/test/erase-ledger/{}/{second:016x}", DATABASE.simple())).unwrap();
    let (kept, _) = cell.store.get_tagged(&entry).await.unwrap().expect("the entry of the second erase");
    let mark = MaskingMarkRegisters::masking_mark_key("test", Db(DATABASE)).unwrap();
    cell.store.delete(&entry).await.unwrap();
    lose_mark(&rtdb_store::register::RegisterStore::new(cell.marks_space()), mark.as_str()).await;

    assert_eq!(writer.erasure_work().finish_owed_erasure().await.unwrap_err().code, MASKING_MARK_MISSING);
    assert_eq!(LostMark::of(cell.store.as_ref(), DATABASE).await.unwrap().unwrap().outcome, Outcome::Undecided);
    assert_eq!(erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap(), [first], "the third erase took no number");

    cell.store.create(&entry, kept).await.unwrap();
    writer.erasure_work().finish_owed_erasure().await.unwrap();
    let marks = writer.options.masking_marks.clone().expect("the cell keeps masking marks");
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(third));
    assert_eq!(erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap(), [first, second, third]);
}

/// Opens a database with one erase below its root, and takes the entry and the mark of that erase away. A ledger that was lost
/// looks like this, and so does the ledger of an older build that stopped between the erase and its entry. Returns the
/// position, the key and the bytes of the entry.
async fn an_erase_that_only_the_head_names(cell: &Cell) -> (u64, rtdb_blob::key::ObjectKey, bytes::Bytes) {
    use rtdb_erase_ledger::{erase_ledger, masking_mark::MaskingMarkRegisters};

    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for id in 1..=3 { writer.apply_transaction(&put(id, id.into(), "row")).await.unwrap(); }
    cell.erase(&mut writer, &erase(4, 1)).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let entries = erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
    let [only] = entries[..] else { panic!("the erase has its entry: {entries:?}") };
    assert!(writer.state().newest_root().unwrap().root_publish.frontier.0 >= only);
    drop(writer);

    let entry = rtdb_blob::key::ObjectKey::new(format!("data/test/erase-ledger/{}/{only:016x}", DATABASE.simple())).unwrap();
    let (kept, _) = cell.store.get_tagged(&entry).await.unwrap().expect("the entry of the erase");
    let mark = MaskingMarkRegisters::masking_mark_key("test", rtdb_store::register::Db(DATABASE)).unwrap();
    cell.store.delete(&entry).await.unwrap();
    lose_mark(&rtdb_store::register::RegisterStore::new(cell.marks_space()), mark.as_str()).await;
    (only, entry, kept)
}

#[tokio::test]
async fn a_ledger_that_lost_its_mark_and_every_entry_is_an_incident_until_its_entry_is_back() {
    use rtdb_unit_store::lineage::lost_mark::LostMark;

    let cell = Cell::new();
    let (only, entry, kept) = an_erase_that_only_the_head_names(&cell).await;
    let writer = cell.writer(DATABASE, 2).await;
    let incident = LostMark::of(cell.store.as_ref(), DATABASE).await.unwrap().expect("the loss is on record");
    assert_eq!((incident.unsettled_silence(), incident.newest_entry), (Some(only), None));
    assert_eq!(cell.incidents.count(crate::incidents::ERASE_LEDGER_SILENT_TOTAL), 1);
    drop(writer);

    // Collection goes on telling it, so its pass is armed even by a writer that has told it already.
    let mut writer = cell.writer(DATABASE, 2).await;
    let due = Arc::new(DueItems::default());
    writer.options.due_reporter = Some(due.clone());
    let epoch = writer.seat.phase.epoch().expect("it holds the seat");
    for _ in 0..2 { assert!(!writer.erasure().put_silent_mark_back(epoch).await); }
    assert!(due.has(DATABASE, &rtdb_history::attachment::due::DueKey::Collect));
    assert_eq!(cell.incidents.count(crate::incidents::ERASE_LEDGER_SILENT_TOTAL), 2, "each writer tells it once");
    drop(writer);

    cell.store.create(&entry, kept).await.unwrap();
    let writer = cell.writer(DATABASE, 3).await;
    let marks = writer.options.masking_marks.clone().expect("the cell keeps masking marks");
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(only));
}

#[tokio::test]
async fn a_database_whose_old_erase_never_had_an_entry_opens_reads_and_erases() {
    let cell = Cell::new();
    let (old, ..) = an_erase_that_only_the_head_names(&cell).await;
    let mut writer = cell.writer(DATABASE, 2).await;
    writer.erasure().read_masks().await.expect("it reads as before");
    cell.erase(&mut writer, &erase(5, 2)).await.expect("the next erase asks for no mark of the old one");
    let entries = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
    assert!(matches!(entries[..], [next] if next > old), "{entries:?}");
    writer.flush_writer().flush().await.unwrap();
    drop(writer);
    let reported = cell.incidents.count(crate::incidents::ERASE_LEDGER_SILENT_TOTAL);
    cell.writer(DATABASE, 3).await;
    assert_eq!(cell.incidents.count(crate::incidents::ERASE_LEDGER_SILENT_TOTAL), reported, "the ledger names an erase again");
}

/// Takes every entry and the mark of the ledger of `database` away.
pub(super) async fn lose_ledger(cell: &Cell, database: Uuid) {
    let entries = rtdb_blob::key::ObjectKey::new(format!("data/test/erase-ledger/{}", database.simple())).unwrap();
    for entry in cell.store.list(Some(&entries)).await.unwrap() { cell.store.delete(&entry.key).await.unwrap(); }
    let mark = rtdb_erase_ledger::masking_mark::MaskingMarkRegisters::masking_mark_key("test", rtdb_store::register::Db(database)).unwrap();
    lose_mark(&rtdb_store::register::RegisterStore::new(cell.marks_space()), mark.as_str()).await;
}

/// The erase that an incident over a silent ledger of `database` names, if one is stored.
pub(super) async fn silent_erase_of(cell: &Cell, database: Uuid) -> Option<u64> {
    rtdb_unit_store::lineage::lost_mark::LostMark::of(cell.store.as_ref(), database).await.unwrap().and_then(|lost| lost.unsettled_silence())
}

/// The catalog of a fork names the erases that it inherited. They stand in the ledger of the parent, and the own ledger of
/// the fork holds none.
#[tokio::test]
async fn a_fork_with_no_erase_of_its_own_is_no_loss_and_one_with_its_own_is() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    for id in 1..=3 { parent.apply_transaction(&put(id, id.into(), "row")).await.unwrap(); }
    cell.erase(&mut parent, &erase(4, 1)).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.apply_transaction(&put(5, 5, "of the fork")).await.unwrap();
    child.forks().retained_root(None).await.unwrap();
    assert!(child.head().catalog().last_erases().next().is_some(), "the fork inherits what the catalog of its parent names");
    drop(child);
    let mut child = cell.writer(CHILD, 2).await;
    assert_eq!(silent_erase_of(&cell, CHILD).await, None);

    cell.at(3_000);
    cell.erase(&mut child, &erase(6, 2)).await.unwrap();
    child.forks().retained_root(None).await.unwrap();
    let own = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", CHILD).await.unwrap();
    drop(child);
    lose_ledger(&cell, CHILD).await;
    cell.writer(CHILD, 3).await;
    assert_eq!(silent_erase_of(&cell, CHILD).await, own.last().copied());
    assert_eq!(silent_erase_of(&cell, DATABASE).await, None);
}

/// A restore to a time before the erase keeps the erase, and the catalog that it goes back to takes its name over.
#[tokio::test]
async fn a_restored_database_still_misses_the_ledger_of_an_erase_after_the_restored_time() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, before, _) = written_past(&cell).await;
    cell.erase(&mut writer, &erase(3, 1)).await.unwrap();
    let entries = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
    writer.forks().restore_to(before).await.unwrap();
    writer.forks().retained_root(None).await.unwrap();
    drop(writer);
    lose_ledger(&cell, DATABASE).await;
    cell.writer(DATABASE, 2).await;
    assert_eq!(silent_erase_of(&cell, DATABASE).await, entries.last().copied());
}

/// Its fold names no ancestor, and its birth root is an empty one: its line begins at zero.
#[tokio::test]
async fn a_loss_successor_that_was_born_empty_enters_its_erases_and_opens_again() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    drop(cell.writer(DATABASE, 1).await);
    let witnessed = cell.logs.keeper_time(DATABASE).witness().await.unwrap();
    let born = rtdb_fold_persisted::durable_roots::put_unflushed_loss_successor(
        cell.store.as_ref(), DATABASE, CHILD, witnessed, None,
    ).await.unwrap();
    cell.logs.bear(CHILD, &born).await.unwrap();
    let mut writer = cell.writer(CHILD, 1).await;
    assert!(writer.head().meta.succeeds_loss().is_some() && writer.head().meta.ancestors().is_empty());
    for id in 1..=3 { writer.apply_transaction(&put(id, id.into(), "row")).await.unwrap(); }
    for (key, id) in [(4, 1), (5, 2)] { cell.erase(&mut writer, &erase(key, id)).await.unwrap(); }
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    drop(writer);
    cell.writer(CHILD, 2).await;
    assert_eq!(cell.incidents.count(crate::incidents::MASKING_MARK_LOST_TOTAL), 0);
}

/// The second erase closes the first in the head, whose physical erasure never ran. The first stays the earliest due.
#[tokio::test]
async fn an_overdue_erase_stays_in_the_due_report_after_its_entry_closed() {
    use rtdb_fold_persisted::obligations::Disposition;
    use rtdb_history::attachment::due::{DueKey, DuePurpose};
    use rtdb_fold_core::erasure::EraseInflight;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    cell.erase(&mut writer, &erase(3, 1)).await.unwrap();
    let first = writer.state().transactions.head().meta.earliest_erase_by(u64::MAX).unwrap();
    drop(writer);

    let closes = rtdb_history::erasure_time::LEGAL_ERASURE_BOUND + EraseInflight::MAX;
    cell.at(2_000 + 2 * i64::try_from(closes.as_micros()).unwrap());
    let mut writer = cell.writer(DATABASE, 2).await;
    cell.erase(&mut writer, &erase(4, 2)).await.unwrap();
    let head = writer.state().transactions.head();
    assert!(head.meta.closed_own_erase().is_some() && head.meta.earliest_erase_by(u64::MAX) > Some(first));

    let due = async |disposition| writer.erasure().due_report(false, disposition).await.unwrap().1.by_key().get(&DueKey::Erase).cloned();
    assert_eq!(due(Disposition::Serving).await, Some(DuePurpose::Erase { due_at_micros: Some(first.0) }));
    let entries = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
    let entry = rtdb_blob::key::ObjectKey::new(format!("data/test/erase-ledger/{}/{:016x}", DATABASE.simple(), entries[0])).unwrap();
    cell.store.delete(&entry).await.unwrap();
    let Some(DuePurpose::Erase { due_at_micros: Some(at) }) = due(Disposition::Parked).await else { panic!("a damaged ledger hides no due") };
    assert!(at <= head.cut().system_time.0, "it is due at once");

    let entry = rtdb_blob::key::ObjectKey::new(format!("data/test/erase-ledger/{}/{:016x}", DATABASE.simple(), entries[1])).unwrap();
    cell.store.delete(&entry).await.unwrap();
    let mark = rtdb_erase_ledger::masking_mark::MaskingMarkRegisters::masking_mark_key("test", rtdb_store::register::Db(DATABASE)).unwrap();
    lose_mark(&rtdb_store::register::RegisterStore::new(cell.marks_space()), mark.as_str()).await;
    let Some(DuePurpose::Erase { due_at_micros: Some(at) }) = due(Disposition::Parked).await else { panic!("a lost ledger hides no due") };
    assert!(at <= head.cut().system_time.0, "a ledger that reads as empty settles nothing");
}

/// The mark and the entry of the first erase are gone. The writer cannot decide, however often it tries, and says so once.
/// With the entry back it decides by itself.
#[tokio::test]
async fn a_loss_that_no_writer_can_decide_is_counted_once_and_ends_when_the_entry_is_back() {
    use rtdb_erase_ledger::{errors::MASKING_MARK_MISSING, erase_ledger, masking_mark::MaskingMarkRegisters};
    use rtdb_unit_store::lineage::lost_mark::{LostMark, Outcome};
    use rtdb_store::register::Db;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    cell.erase(&mut writer, &erase(3, 1)).await.unwrap();
    cell.erase(&mut writer, &erase(4, 2)).await.unwrap();
    let entries = erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
    let [first, second] = entries[..] else { panic!("each erase has its entry: {entries:?}") };
    let entry = rtdb_blob::key::ObjectKey::new(format!("data/test/erase-ledger/{}/{first:016x}", DATABASE.simple())).unwrap();
    let (kept, _) = cell.store.get_tagged(&entry).await.unwrap().expect("the entry of the first erase");
    let mark = MaskingMarkRegisters::masking_mark_key("test", Db(DATABASE)).unwrap();
    cell.store.delete(&entry).await.unwrap();
    lose_mark(&rtdb_store::register::RegisterStore::new(cell.marks_space()), mark.as_str()).await;

    let metric = crate::incidents::MASKING_MARK_LOST_TOTAL;
    for _ in 0..2 {
        assert_eq!(writer.erasure_work().finish_owed_erasure().await.unwrap_err().code, MASKING_MARK_MISSING);
        assert_eq!(LostMark::of(cell.store.as_ref(), DATABASE).await.unwrap().unwrap().outcome, Outcome::Undecided);
        assert_eq!(cell.incidents.count(metric), 1, "the second attempt of this writer finds the same loss");
    }

    cell.store.create(&entry, kept).await.unwrap();
    writer.erasure_work().finish_owed_erasure().await.unwrap();
    let marks = writer.options.masking_marks.clone().expect("the cell keeps masking marks");
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(second));
    assert_eq!(LostMark::of(cell.store.as_ref(), DATABASE).await.unwrap().unwrap().outcome, Outcome::Restored { erase: Some(second) });
    assert_eq!(cell.incidents.count(metric), 2);
}

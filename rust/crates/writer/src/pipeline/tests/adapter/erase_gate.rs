//! An erase whose publication failed at its commit. Its rows still stand in the masks of the writer, so nothing is decided and no
//! head is shown until it is published.

use super::*;

const SUBJECT: &[u8] = b"unit/gate";

/// A writer whose row `k` carries [`SUBJECT`], and the request that erases it.
async fn subject(cell: &Cell) -> (WriterCore, u64, adapter::Submit) {
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(cell).await;
    let write = submission(cell, &writer, 1, vec![], vec![put_unit(b"k", b"erased", SUBJECT)]);
    assert!(matches!(submit(&mut writer, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    let erase = submission(cell, &writer, 2, vec![], vec![erase_unit(SUBJECT)]);
    (writer, epoch, erase)
}

async fn attempt(writer: &mut WriterCore, epoch: u64, request: adapter::Submit) -> Result<Receipt> {
    writer.writes().adapter_submit(epoch, PRINCIPAL, request, DecisionScope::unrestricted()).await
}

/// A write that applies only where the erased row is gone.
fn needs_the_row_gone(cell: &Cell, writer: &WriterCore, retry: u8) -> adapter::Submit {
    submission(cell, writer, retry, vec![Guard::Absent { predicate: ids_between(b"k", b"l") }], vec![put_value(b"after", b"x")])
}

fn mirrored(writer: &WriterCore) -> bool {
    writer.exact_mirror().probe(rtdb_storage_encoding::coord::Cut::new(writer.database_id(), 0)).is_some()
}

#[tokio::test(start_paused = true)]
async fn a_guard_after_a_failed_erase_publication_reads_the_row_erased() {
    let cell = Cell::new();
    let (mut writer, epoch, erase) = subject(&cell).await;
    cell.faults.fail_next_write("/erase-ledger/");
    assert!(attempt(&mut writer, epoch, erase.clone()).await.unwrap_err().prior_use_unknown());
    assert!(writer.unmasked_erase().is_some());
    assert!(!mirrored(&writer), "no mirror shows the erased row at a cut that holds the erase");

    let guarded = needs_the_row_gone(&cell, &writer, 3);
    let answer = submit(&mut writer, epoch, guarded).await;
    assert!(matches!(answer.adapter, Some(Evidence::Applied { .. })), "{answer:?}");
    assert_eq!(writer.unmasked_erase(), None);
    assert!(mirrored(&writer));
    assert!(submit(&mut writer, epoch, erase).await.replayed);
}

#[tokio::test(start_paused = true)]
async fn nothing_is_decided_while_an_erase_cannot_be_published() {
    let cell = Cell::new();
    let (mut writer, epoch, erase) = subject(&cell).await;
    let told = || cell.incidents.count(crate::incidents::ERASE_PARTS_STALLED_TOTAL);
    cell.marks.failing.store(true, Ordering::SeqCst);
    assert!(attempt(&mut writer, epoch, erase.clone()).await.unwrap_err().prior_use_unknown());

    let head = writer.state().head;
    for retry in [3, 4] {
        let guarded = needs_the_row_gone(&cell, &writer, retry);
        let refused = attempt(&mut writer, epoch, guarded).await.unwrap_err();
        assert_eq!((&refused.code, refused.effect()), (&crate::errors::ERASE_UNFINISHED, OutcomeEffect::NotApplied));
        assert!(refused.retry_after().is_some());
        assert_eq!(told(), 1, "the second refusal waits for the pause and asks no store");
    }
    assert_eq!(writer.state().head, head, "nothing was appended");
    assert!(attempt(&mut writer, epoch, erase.clone()).await.unwrap_err().prior_use_unknown(), "a retry of the erase tells that it may stand");

    cell.marks.failing.store(false, Ordering::SeqCst);
    assert!(submit(&mut writer, epoch, erase).await.replayed, "the retry of the erase finishes it, whatever the pause");
    let guarded = needs_the_row_gone(&cell, &writer, 3);
    assert!(matches!(submit(&mut writer, epoch, guarded).await.adapter, Some(Evidence::Applied { .. })));
}

/// The writer actor refuses its groups, shows no speculative head, and finishes the erase without a caller.
#[tokio::test(start_paused = true)]
async fn a_writer_publishes_its_unfinished_erase_by_itself() {
    let cell = Cell::new();
    let (mut writer, epoch, erase) = subject(&cell).await;
    let marks = cell.storage.masking_marks().cloned().unwrap();
    cell.marks.failing.store(true, Ordering::SeqCst);
    assert!(attempt(&mut writer, epoch, erase).await.unwrap_err().prior_use_unknown());
    let erased = writer.unmasked_erase().unwrap();
    let writer = crate::WriterHandle::new(writer);

    let refused = writer.transact(put(5, 5, "grouped")).await.unwrap_err();
    assert_eq!((&refused.code, refused.effect()), (&crate::errors::ERASE_UNFINISHED, OutcomeEffect::NotApplied));
    assert!(writer.speculative_head(Some(epoch), None).await.is_err());
    writer.monotonic().sleep(std::time::Duration::from_secs(300)).await;
    let attempts = cell.incidents.count(crate::incidents::ERASE_PARTS_STALLED_TOTAL);
    assert!((2..=20).contains(&attempts), "the writer goes on trying, with pauses: {attempts}");

    cell.marks.failing.store(false, Ordering::SeqCst);
    writer.monotonic().sleep(std::time::Duration::from_secs(40)).await;
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(erased));
    writer.speculative_head(Some(epoch), None).await.unwrap();
    writer.transact(put(5, 5, "grouped")).await.unwrap();
}

/// No root covers an erase that is not published. So a successor folds the erase from the log, and finishes it before it decides.
#[tokio::test(start_paused = true)]
async fn a_successor_learns_of_an_unfinished_erase_because_no_root_covers_it() {
    let cell = Cell::new();
    let (mut writer, epoch, erase) = subject(&cell).await;
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let newest = writer.state().newest_root().unwrap().at;
    let marks = cell.storage.masking_marks().cloned().unwrap();
    cell.marks.failing.store(true, Ordering::SeqCst);
    assert!(attempt(&mut writer, epoch, erase).await.unwrap_err().prior_use_unknown());
    let erased = writer.unmasked_erase().unwrap();
    let authority = writer.authority().unwrap();
    assert!(writer.flush_writer().publish_current_root(authority).await.is_err());
    assert_eq!(writer.state().newest_root().unwrap().at, newest);
    drop(writer);

    cell.marks.failing.store(false, Ordering::SeqCst);
    let mut writer = cell.writer(DATABASE, 2).await;
    assert_eq!(writer.unmasked_erase(), None);
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(erased));
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let guarded = needs_the_row_gone(&cell, &writer, 3);
    assert!(matches!(submit(&mut writer, epoch, guarded).await.adapter, Some(Evidence::Applied { .. })));
}

/// The ledger reader is shared. A read that takes the entry first does not make the masks of the writer hold it.
#[tokio::test(start_paused = true)]
async fn an_entry_that_another_reader_took_first_is_not_in_the_masks_of_the_writer() {
    let cell = Cell::new();
    let (mut writer, epoch, erase) = subject(&cell).await;
    cell.marks.failing.store(true, Ordering::SeqCst);
    assert!(attempt(&mut writer, epoch, erase).await.unwrap_err().prior_use_unknown());
    cell.marks.failing.store(false, Ordering::SeqCst);
    let erased = writer.unmasked_erase().unwrap();
    writer.erasure().ensure_owed_ledger_entry(erased).await.unwrap();
    writer.erasure_reader.refresh(std::future::ready(Ok(vec![DATABASE])), rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh).await.unwrap();
    assert_eq!((writer.unread_erase(), writer.unmasked_erase()), (None, Some(erased)));

    let guarded = needs_the_row_gone(&cell, &writer, 3);
    let answer = submit(&mut writer, epoch, guarded).await;
    assert!(matches!(answer.adapter, Some(Evidence::Applied { .. })), "{answer:?}");
}

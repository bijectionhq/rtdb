use super::*;

#[test]
fn publication_uses_its_physical_slot_and_covers_metadata_through_its_logical_frontier() {
    let release = |at| roots::publication_slot(7, at, String::from("image"));
    assert_eq!(release(6), None);
    assert_eq!(release(7).as_deref(), Some("image"));
    assert_eq!(release(8), None);
    assert_eq!(roots::pending_metadata(None, 42), None);
    assert_eq!(roots::pending_metadata(Some(41), 42), None);
    assert_eq!(roots::pending_metadata(Some(42), 42), None);
    assert_eq!(roots::pending_metadata(Some(43), 42), Some(43));
    assert_eq!(roots::pending_metadata(Some(u64::MAX), u64::MAX), None);
}

#[test]
fn an_anchor_can_be_checked_even_at_the_last_position() {
    assert!(replay_step::needs_scan(true, u64::MAX, u64::MAX));
    assert_eq!(replay_step::first_unread(Some(u64::MAX), u64::MAX), Some(u64::MAX));
    assert_eq!(replay_step::first_unread(None, u64::MAX), None);
    assert_eq!(replay_step::first_unread(None, 3), Some(4));
    assert!(!replay_step::read_position(4, 5));
    assert!(!replay_step::opening_advances(4, 4));
    assert!(replay_step::decode_anchor(false, 4, 4));
    assert!(!replay_step::decode_anchor(true, 4, 4));
}

#[test]
fn a_local_root_trims_only_the_applied_prefix() {
    assert_eq!(replay_step::observed_floor(true, 4, 4, Some(5), 2), Some(5));
    assert_eq!(replay_step::observed_floor(false, 4, 4, Some(5), 2), None);
    assert_eq!(replay_step::observed_floor(true, 4, 3, Some(5), 2), None);
    assert!(replay_step::refresh_root(3, 4, Some(2), 2));
    assert!(replay_step::covered_by_trim(4, 4));
    assert_eq!(replay_step::trimmed_floor(4, Some(5)), Some(5));
    assert_eq!(replay_step::trimmed_floor(5, Some(5)), None);
}

#[test]
fn only_eligible_small_records_can_defer_encoding() {
    use replay_step::{defer_record, extend_small_record};

    let limit = 1 << 20;
    assert!(!defer_record(None));
    assert!(defer_record(Some(0)));
    assert!(defer_record(Some(limit)));
    assert!(!defer_record(Some(limit + 1)));
    assert_eq!(extend_small_record(limit - 1, 1), Some(limit));
    assert_eq!(extend_small_record(limit, 0), Some(limit));
    assert_eq!(extend_small_record(limit, 1), None);
    assert_eq!(extend_small_record(1, usize::MAX), None);
}

#[test]
fn the_binding_of_a_staged_batch_keeps_its_bytes_and_takes_its_sections_in_one_order() -> Result<()> {
    use rtdb_fold_persisted::{history::StagingRootEdit, sections::{RowAddresses, TxBatch}};
    use rtdb_format::event::DecisionBinding;
    use rtdb_storage_encoding::schema::{Framed, Schema, SchemaId};

    fn section<T: Schema>(bytes: &[u8]) -> Framed { Framed::from_parts(T::NAME.to_owned(), T::ID, bytes.to_vec()) }
    let digest = |sections: &[Framed]| -> Result<Option<[u8; 32]>> {
        Ok(StagedBatch::digest(&rtdb_history::Entry::new(sections.to_vec())?))
    };
    let batch = section::<TxBatch>(b"batch");
    let owners = [
        section::<StagingRootEdit>(b"a"), section::<RowAddresses>(b"bc"),
        section::<DecisionBinding>(b"ghij"),
    ];
    let mut hash = Sha256::new();
    hash.update(4u64.to_le_bytes());
    for (number, bytes) in [(1u8, &b"a"[..]), (2, b"bc"), (4, b"ghij")] {
        hash.update([number]);
        hash.update((bytes.len() as u64).to_le_bytes());
        hash.update(bytes);
    }
    hash.update(5u64.to_le_bytes());
    hash.update(b"batch");
    let [staging, rows, decision] = owners;
    assert_eq!(digest(&[staging.clone(), rows.clone(), decision.clone(), batch.clone()])?, Some(hash.finalize().into()));
    assert!(digest(&[rows.clone(), decision.clone(), batch.clone()])?.is_some());
    assert_eq!(digest(&[decision, rows.clone(), batch.clone()])?, None);
    assert_eq!(digest(&[batch.clone(), rows.clone()])?, None);
    let other = Framed::from_parts(RowAddresses::NAME.to_owned(), SchemaId([9; 32]), b"bc".to_vec());
    assert_eq!(digest(&[other, batch])?, None);
    Ok(())
}

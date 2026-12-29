use super::*;

const DATABASE: Uuid = Uuid::from_u128(1);

#[test]
fn the_receipt_lookup_distinguishes_absence_from_a_failed_read() {
    use export_step::receipt_status;
    assert_eq!(receipt_status::<u64, u8>(Ok(Some(0))), Ok(true));
    assert_eq!(receipt_status::<u64, u8>(Ok(None)), Ok(false));
    assert_eq!(receipt_status::<u64, u8>(Err(9)), Err(9));
}

#[test]
fn suffix_chunks_keep_every_record_in_order_without_an_empty_tail() {
    for count in [0, 1, SUFFIX_RECORDS, SUFFIX_RECORDS + 1, 2 * SUFFIX_RECORDS] {
        let end = u64::try_from(count).unwrap();
        let records = (0..end).map(|position| ImageRecord {
            position, version: position, system_time: Timestamp::MIN, batch: Zeroizing::new(Vec::new()),
        }).collect();
        let chunks = split(DATABASE, records);
        assert_eq!(chunks.len(), count.div_ceil(SUFFIX_RECORDS));
        assert!(chunks.iter().all(|chunk| chunk.database == DATABASE && (1..=SUFFIX_RECORDS).contains(&chunk.records.len())));
        assert!(chunks.iter().flat_map(|chunk| chunk.records.iter().map(|record| record.position)).eq(0..end));
    }
}

#[test]
fn an_image_with_an_open_erase_of_whole_rows_is_told_with_its_newest_one() {
    assert!(not_covered(DATABASE, Version(9), &[]).is_none());
    let open = [(3, 90), (7, 80)].map(|(position, erase_by)| WholeRows { position, erase_by: Timestamp(erase_by) });
    let told = not_covered(DATABASE, Version(9), &open).unwrap();
    assert_eq!(told.kind, rtdb_dr_recovery::family_head::recovery::image::RECOVERY_IMAGE_NOT_COVERED_TOTAL);
    assert_eq!(told.database, Some(DATABASE.to_string()));
    assert!(told.detail.contains("version 9") && told.detail.contains("2 erases") && told.detail.contains("version 7")
        && told.detail.contains("end by 90 "), "{}", told.detail);
}

#[test]
fn the_last_possible_root_still_scans_its_tenure_record() {
    use super::export_step::scan_from;

    assert_eq!(scan_from(u64::MAX, u64::MAX), u64::MAX);
    assert_eq!(scan_from(u64::MAX - 1, u64::MAX), u64::MAX);
    assert_eq!(scan_from(3, 7), 4);
    assert_eq!(scan_from(0, 0), 0);
}

#[test]
fn a_scan_stops_after_the_cut_even_at_the_last_position() {
    use export_step::{accept_frame, expected_position};

    assert_eq!(expected_position(Some(7), 7), Some(7));
    assert_eq!(accept_frame(7, Some((7, 42))), Some((42, Some(8))));
    assert_eq!(expected_position(Some(8), 7), None);
    assert_eq!(expected_position(Some(u64::MAX), u64::MAX), Some(u64::MAX));
    assert_eq!(accept_frame(u64::MAX, Some((u64::MAX, 42))), Some((42, None)));
    assert_eq!(expected_position(None, u64::MAX), None);
}

#[test]
fn a_scan_refuses_duplicates_skips_and_early_eof() {
    use export_step::accept_frame;

    assert_eq!(accept_frame(7, Some((6, 42))), None);
    assert_eq!(accept_frame(7, Some((8, 42))), None);
    assert_eq!(accept_frame::<u8>(7, None), None);
}

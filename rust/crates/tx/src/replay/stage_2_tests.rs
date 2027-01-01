use super::*;

#[test]
fn a_single_log_reservation_does_not_switch_aligned_replay() {
    let reservation = Record::Reservation(rtdb_format_keys::log_record::reservation::ReservationRecord {
        sequence: 2,
        event: rtdb_format_keys::log_record::reservation::ReservationEvent::Lapsed,
    });
    let entry: Entry<_> = Entry {
        record: reservation, epoch: WriterEpoch(1), fork: None, sections: Default::default(),
        witnessed: Vec::new(), coordinates: Default::default(),
    };
    let bytes = crate::log_entry::encode_continuing(&entry.record, &entry.sections).unwrap();
    let (record, sections) = crate::log_entry::decode_continuing(&bytes).unwrap();
    assert_eq!((record, sections), (entry.record, entry.sections));
}

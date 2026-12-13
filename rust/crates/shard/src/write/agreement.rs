//! Agreement between a shard stream's signed header and its opened record.

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{ContinuingRecord as Record, Record as Operation, RecordCodec, shard::{ShardRecord, XactOutcome}};
use rtdb_history::frame_header::{
    ContinuingTime, FrameCoordinates, FrameHeader, FrameStream, ControlCommitment, RestoredControlFields,
};
use rtdb_shard_proof::{PlacedCommitment, PlacedFrameHeader, PlacedRecordFacts, PlacedTime};
use rtdb_writer::record_protection::FrameAgreement;
use rtdb_tx::log_entry::{ContinuingBody, OpenedBody, PreparedContinuing, decode_continuing_body, prepare_continuing_payload, restored_control_fields, sections_time};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

pub(crate) enum ContinuingInput {
    Ordinary { time: PlacedTime, control: Option<ControlCommitment> },
    Restored(RestoredControlFields),
}

pub(crate) fn prepare_continuing_entry(
    lsn: Lsn, coordinates: FrameCoordinates, entry: &rtdb_log::segment_log::Entry<Record>, grant_time: Option<Timestamp>, placed: bool,
) -> Result<(PreparedContinuing, ContinuingInput)> {
    let control = coordinates.stream == FrameStream::Control;
    let control_record = matches!(&entry.record, Record::Shard(record) if record.is_control_entry());
    if control != control_record || control && !entry.sections.is_empty() {
        return Err(Anomaly::from_code(rtdb_tx::errors::SHARD_FRAME_UNSUPPORTED, "Control carries only placement-control records"));
    }
    coordinates.version(lsn)?;
    if matches!(&entry.record, Record::Shard(ShardRecord::CutoverChecked { .. }))
        && (coordinates.stream != FrameStream::Home || !entry.sections.is_empty())
    {
        return Err(Anomaly::from_code(rtdb_tx::errors::SHARD_FRAME_UNSUPPORTED, "A CutoverChecked belongs to Home data"));
    }
    let timed_xact = placed_xact_time(&entry.record, placed, coordinates, lsn, grant_time)?;
    let payload = prepare_continuing_payload(&entry.record, &entry.sections, &rtdb_shard_proof::PlacedRecordFacts)?;
    let header = match restored_control_fields(lsn, coordinates, &entry.sections)? {
        Some(fields) => ContinuingInput::Restored(fields),
        None => ContinuingInput::Ordinary {
            time: match timed_xact {
                Some(time) => time,
                None => match &entry.record {
                    Record::Shard(operation) => shard_header_time(operation, coordinates.stream),
                    Record::Beacon | Record::Reservation(_) => placed_time(sections_time(&entry.sections)?)?,
                },
            },
            control: control_of(&entry.record),
        },
    };
    Ok((payload, header))
}

fn placed_xact_time(
    record: &Record, placed: bool, coordinates: FrameCoordinates, at: Lsn, grant_time: Option<Timestamp>,
) -> Result<Option<PlacedTime>> {
    if let Record::Shard(ShardRecord::CutoverChecked { time }) = record {
        return Ok(Some(PlacedTime::Committed(*time)));
    }
    let Some(time) = grant_time else {
        return if matches!(record, Record::Shard(ShardRecord::Held { .. })) {
            Err(Anomaly::from_code(rtdb_tx::errors::SHARD_FRAME_UNSUPPORTED, "A Held requires its reserved time"))
        } else {
            Ok(None)
        };
    };
    let valid = match record {
        Record::Shard(ShardRecord::Held { v, terminal_time, .. }) =>
            coordinates.version(at)?.0 < *v && time <= *terminal_time,
        Record::Shard(ShardRecord::Copy { v, .. }) => terminal_after_decision(*v, coordinates, at),
        _ => false,
    };
    if !placed || coordinates.stream == FrameStream::Control || !valid {
        return Err(Anomaly::from_code(rtdb_tx::errors::SHARD_FRAME_UNSUPPORTED,
            "A reserved time requires a Held or terminal at its placed data position"));
    }
    Ok(Some(PlacedTime::Committed(time)))
}

fn shard_header_time(operation: &ShardRecord, stream: FrameStream) -> PlacedTime {
    if stream == FrameStream::Control
        && let ShardRecord::Mark { time_floor: Some(time), .. } = operation
    {
        return PlacedTime::Committed(rtdb_value::timestamp::Timestamp(*time));
    }
    PlacedTime::Untimed
}

fn terminal_after_decision(v: u64, coordinates: FrameCoordinates, at: Lsn) -> bool {
    v.checked_add(1).is_some_and(|decision| coordinates.version(at).is_ok_and(|version| version.0 > decision))
}

fn agrees_with_shard_header(operation: &ShardRecord, next: &PlacedFrameHeader, at: Lsn) -> bool {
    if let ShardRecord::CutoverChecked { time } = operation {
        return next.coordinates.stream == FrameStream::Home
            && next.time == PlacedTime::Committed(*time) && next.commitment.is_none();
    }
    if let ShardRecord::Held { v, .. } = operation {
        return next.placed && next.coordinates.stream != FrameStream::Control
            && matches!(next.time, PlacedTime::Committed(_)) && next.commitment.is_none()
            && next.coordinates.version(at).is_ok_and(|held_at| held_at.0 < *v);
    }
    if let ShardRecord::Copy { v, .. } = operation
        && next.time != PlacedTime::Untimed
    {
        return next.placed && next.coordinates.stream != FrameStream::Control
            && matches!(next.time, PlacedTime::Committed(_)) && next.commitment.is_none()
            && terminal_after_decision(*v, next.coordinates, at);
    }
    if let ShardRecord::Xact { v, coordinator, outcome: XactOutcome::Void, .. } = operation
        && !(next.placed && next.coordinates.stream != FrameStream::Control
            && next.coordinates.stream.ordinal() == coordinator.0
            && v.checked_add(1).is_some_and(|decision| next.coordinates.version(at).is_ok_and(|version| version.0 > decision)))
    {
        return false;
    }
    // Marks written before HC3 remain valid, with no sealed time evidence.
    (next.time == PlacedTime::Untimed || next.time == shard_header_time(operation, next.coordinates.stream))
        && next.commitment == shard_control(operation).map(PlacedCommitment::Control)
}

/// R79 §3.1: the `HEADER_CONTROL` commitment `record`'s frame carries: a home Mark's fold digest, or a coordinator's `Xact`
/// digest over its version, its coordinator and its participants (the coordinator among them). Every other record's
/// frame carries none.
fn control_of(record: &Record) -> Option<rtdb_history::frame_header::ControlCommitment> {
    match record {
        Record::Shard(operation) => shard_control(operation),
        Record::Beacon | Record::Reservation(_) => None,
    }
}

fn shard_control(operation: &ShardRecord) -> Option<rtdb_history::frame_header::ControlCommitment> {
    use rtdb_history::frame_header::{ControlCommitment, ControlKind, xact_control_digest};
    match operation {
        ShardRecord::Mark { fold, .. } => Some(ControlCommitment { kind: ControlKind::Mark, digest: *fold }),
        ShardRecord::Xact { v, coordinator, writes, .. } => Some(ControlCommitment {
            kind: ControlKind::Xact,
            digest: xact_control_digest(rtdb_value::coord::Version(*v), coordinator.0, &writes.iter().map(|share| share.shard.0).collect::<Vec<_>>()),
        }),
        _ => None,
    }
}

#[derive(Debug)]
enum PlacedBody {
    Base(OpenedBody),
    Extension { opaque: Operation, operation: ShardRecord },
}

impl PlacedBody {
    fn into_opened(self) -> OpenedBody {
        match self {
            Self::Base(body) => body,
            Self::Extension { opaque, .. } => OpenedBody::Extension(opaque),
        }
    }
}

/// Admits a continuing payload under the coordinates authenticated by the shard codec.
fn decode_placed_body(bytes: &[u8], next: &PlacedFrameHeader, at: Lsn) -> Result<PlacedBody> {
    open_placed_body(bytes, next, at, |operation| PlacedRecordFacts.open(operation))
}

fn open_placed_body(
    bytes: &[u8], next: &PlacedFrameHeader, at: Lsn,
    open_extension: impl FnOnce(&Operation) -> Result<ShardRecord>,
) -> Result<PlacedBody> {
    let on_control = next.coordinates.stream == FrameStream::Control;
    let opaque = match decode_continuing_body(bytes)? {
        ContinuingBody::Extension(opaque) => opaque,
        _ if on_control => return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "Control requires a placement-control record")),
        ContinuingBody::Sections(sections) => return Ok(PlacedBody::Base(OpenedBody::Sections(sections))),
        ContinuingBody::Reservation(edit, sections) => return Ok(PlacedBody::Base(OpenedBody::Reservation(edit, sections))),
    };
    let operation = open_extension(&opaque)?;
    match &operation {
        operation @ ShardRecord::Held { .. } => {
            if !agrees_with_shard_header(operation, next, at) {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A Held requires a timed, placed data frame below its transaction version"));
            }
        }
        operation @ ShardRecord::CutoverChecked { .. } => {
            if !agrees_with_shard_header(operation, next, at) {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A CutoverChecked requires its signed time on Home data"));
            }
        }
        operation @ ShardRecord::Copy { .. }
            if next.time != PlacedTime::Untimed =>
        {
            if !agrees_with_shard_header(operation, next, at) {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A timed terminal requires a placed data frame above the coordinator's decision"));
            }
        }
        operation @ ShardRecord::Xact { outcome: XactOutcome::Void, .. } => {
            if !agrees_with_shard_header(operation, next, at) {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "An Xact Void requires its coordinator's placed data stream above the decision slot"));
            }
        }
        ShardRecord::FenceIntent { .. } => {
            if !(next.placed && on_control && next.time == PlacedTime::Untimed && next.commitment.is_none())
            {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A FenceIntent requires an untimed, placed Control frame"));
            }
        }
        ShardRecord::LossBatch { .. } | ShardRecord::LossOwnerDecided { .. } => {
            if !(next.placed && on_control && next.time == PlacedTime::Untimed && next.commitment.is_none())
            {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A loss batch or outcome requires an untimed, placed Control frame"));
            }
        }
        operation if on_control && operation.is_control_entry() => {
            if !agrees_with_shard_header(operation, next, at)
            {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "The Control header disagrees with its record"));
            }
        }
        ShardRecord::Lease { .. } | ShardRecord::Mark { tenure_from: Some(_), .. } => {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A Lease or explicit Mark tenure requires Control"));
        }
        _ if on_control => {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "Control requires a placement-control record"));
        }
        _ => {}
    }
    Ok(PlacedBody::Extension { opaque, operation })
}

fn placed_time(time: ContinuingTime) -> Result<PlacedTime> {
    match time {
        ContinuingTime::Untimed => Ok(PlacedTime::Untimed),
        ContinuingTime::Committed(time) => Ok(PlacedTime::Committed(time)),
        ContinuingTime::Idle(_) => Err(rtdb_log::seal_pack::malformed()),
    }
}

fn placed_header(header: &FrameHeader) -> Result<Option<PlacedFrameHeader>> {
    match header {
        FrameHeader::Genesis { .. } => Ok(None),
        FrameHeader::Continuing(next) if next.idle_rounds.is_empty() && !matches!(next.time, ContinuingTime::Idle(_)) => Ok(Some(PlacedFrameHeader {
            segment: next.segment,
            digest: next.digest,
            coordinates: next.coordinates,
            time: placed_time(next.time)?,
            commitment: next.restore_digest().map(PlacedCommitment::Restore),
            placed: false,
        })),
        FrameHeader::Continuing(_) => Ok(None),
        FrameHeader::Extension { .. } => header.extension_bytes().map(PlacedFrameHeader::decode).transpose(),
    }
}

pub(crate) struct PlacedAgreement;

impl FrameAgreement for PlacedAgreement {
    fn record_codec(&self) -> &'static dyn rtdb_format::log_record::RecordCodec {
        &rtdb_shard_proof::PlacedRecordFacts
    }

    fn coordinates(&self, header: &FrameHeader) -> Result<FrameCoordinates> {
        match header.extension_bytes() {
            Some(bytes) => Ok(PlacedFrameHeader::decode(bytes)?.coordinates),
            None => header.coordinates(),
        }
    }

    fn restore_commitment(&self, header: &FrameHeader) -> Result<Option<[u8; 32]>> {
        match header.extension_bytes() {
            Some(bytes) => Ok(match PlacedFrameHeader::decode(bytes)?.commitment {
                Some(PlacedCommitment::Restore(digest)) => Some(digest),
                _ => None,
            }),
            None => header.restore_digest(),
        }
    }

    fn decode_body(&self, at: Lsn, header: &FrameHeader, bytes: &[u8]) -> Result<OpenedBody> {
        strict_body(bytes, header, at)
    }

    fn admit(
        &self, database: uuid::Uuid, at: Lsn, header: &FrameHeader,
        payload: &rtdb_unit_store::record_payload::RecordPayload,
    ) -> Result<OpenedBody> {
        let Some(next) = placed_header(header)? else {
            return rtdb_writer::record_protection::AlignedAgreement.admit(database, at, header, payload);
        };
        let framed = rtdb_log::segment_log::unframe_frame_payload(payload.plaintext(), header)?;
        let body = open_placed_body(&framed.record, &next, at, |operation| {
            PlacedRecordFacts.open(operation).map_err(|error| {
                if error.code == rtdb_format::errors::INVALID_LOG_ENVELOPE || error.code == rtdb_format::errors::LOG_CORRUPTED {
                    rtdb_writer::record_protection::invalid_opening().with_context("cause", error.code.name.into())
                } else {
                    error
                }
            })
        })?;
        let agrees = match &body {
            PlacedBody::Base(OpenedBody::Sections(sections)) => match restored_control_fields(at, next.coordinates, sections)? {
                Some(fields) => next.coordinates.stream == FrameStream::Home && next.time == PlacedTime::Untimed
                    && next.commitment == Some(PlacedCommitment::Restore(payload.restore_digest(&fields)?)),
                None => next.time == placed_time(sections_time(sections)?)? && next.commitment.is_none(),
            },
            PlacedBody::Base(OpenedBody::Reservation(_, sections)) => next.time == placed_time(sections_time(sections)?)? && next.commitment.is_none(),
            PlacedBody::Extension { operation, .. } => agrees_with_shard_header(operation, &next, at),
            _ => false,
        };
        if !agrees { return Err(rtdb_writer::record_protection::invalid_opening()); }
        Ok(body.into_opened())
    }
}

pub(crate) fn strict_body(bytes: &[u8], header: &FrameHeader, at: Lsn) -> Result<OpenedBody> {
    match placed_header(header)? {
        Some(next) => decode_placed_body(bytes, &next, at).map(PlacedBody::into_opened),
        None => rtdb_tx::log_entry::decode_body(bytes, header, at),
    }
}

pub(crate) fn committed_time(header: &FrameHeader) -> Result<Option<Timestamp>> {
    match header.extension_bytes() {
        Some(bytes) => Ok(match PlacedFrameHeader::decode(bytes)?.time {
            PlacedTime::Committed(time) => Some(time),
            _ => None,
        }),
        None => header.system_time(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::log_record::shard::Share;
    use rtdb_history::{Entry as HistoryEntry, frame_header::ControlKind};
    use rtdb_tx::log_entry::{copied_frame, decode_copied, encode_continuing_with};
    use rtdb_value::{coord::Version, schema::Schema};
    #[test]
    fn a_copied_adopted_frame_round_trips_its_version_record_and_sections() {
        use rtdb_format::log_record::shard::{PlaceRange, ShardId};
        let entry = |section: rtdb_value::schema::Framed| HistoryEntry::new(vec![section]).unwrap();
        let frames = [
            (Version(1), Record::Beacon, HistoryEntry::default()),
            (Version(7), Record::Shard(ShardRecord::Place {
                places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], shard: ShardId(1), epoch: 3, seat: None,
            }), HistoryEntry::default()),
            (Version(9), Record::Shard(ShardRecord::Copy { v: 5, kind: rtdb_format::log_record::shard::CopyKind::Xact { share: vec![1, 2, 3], sections: Vec::new() } }), HistoryEntry::default()),
            (Version(u64::MAX), Record::Beacon, entry(rtdb_value::schema::Framed::encode(
                &rtdb_fold_persisted::sections::TxBatch { payload: vec![9, 8, 7], objects: Vec::new() },
            ).unwrap().into_untyped())),
            (Version(12), Record::Beacon, entry(rtdb_value::schema::Framed::encode(
                &rtdb_fold_persisted::sections::HistoryWindow { micros: 1 },
            ).unwrap().into_untyped())),
        ];
        for (version, record, sections) in frames {
            let bytes = copied_frame(version, &record, &sections, &rtdb_shard_proof::PlacedRecordFacts).unwrap();
            assert_eq!(decode_copied(&bytes, &rtdb_shard_proof::PlacedRecordFacts).unwrap(), (version, record, sections));
        }
        assert!(decode_copied(&[0; 7], &rtdb_shard_proof::PlacedRecordFacts).is_err(), "a copied frame shorter than its version is refused");

        let window = entry(rtdb_value::schema::Framed::encode(
            &rtdb_fold_persisted::sections::HistoryWindow { micros: 2 },
        ).unwrap().into_untyped());
        let operation = ShardRecord::Place { places: vec![PlaceRange::Home], shard: ShardId(2), epoch: 1, seat: None };
        let place = Record::Shard(operation.clone());
        assert_eq!(copied_frame(Version(4), &place, &window, &rtdb_shard_proof::PlacedRecordFacts).unwrap_err().code, rtdb_tx::errors::COPIED_FRAME_AMBIGUOUS);
        let old_payload = rtdb_shard_proof::PlacedRecordFacts.encode(&operation).unwrap();
        let old_body = [4_u64.to_be_bytes().as_slice(), b"RTDBR\x02", &Schema::encode(&old_payload).unwrap()].concat();
        assert!(decode_copied(&old_body, &rtdb_shard_proof::PlacedRecordFacts).is_err());
        let bytes = copied_frame(Version(4), &Record::Beacon, &window, &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        assert_eq!(decode_copied(&bytes, &rtdb_shard_proof::PlacedRecordFacts).unwrap(), (Version(4), Record::Beacon, window), "a Beacon with sections round-trips");
    }

    #[test]
    fn copying_a_shard_operation_in_the_sections_argument_is_refused() {
        let operation = ShardRecord::Place {
            places: vec![rtdb_format::log_record::shard::PlaceRange::Home],
            shard: rtdb_format::log_record::shard::ShardId(2), epoch: 1, seat: None,
        };
        let operation = rtdb_shard_proof::PlacedRecordFacts.encode(&operation).unwrap();
        let sections = HistoryEntry::single(&operation).unwrap();
        let error = copied_frame(Version(4), &Record::Beacon, &sections, &rtdb_shard_proof::PlacedRecordFacts).unwrap_err();
        assert_eq!(error.code, rtdb_tx::errors::COPIED_FRAME_AMBIGUOUS);
    }

    #[test]
    fn control_appears_only_on_mark_and_xact_frames_and_commits_to_the_record() {
        use rtdb_format::log_record::shard::{LastGrant, ShardId};
        use rtdb_history::frame_header::xact_control_digest;
        let header = |commitment| PlacedFrameHeader { segment: logkeeper_contract::SegmentId(0),
            time: PlacedTime::Untimed, coordinates: FrameCoordinates::default(), digest: [3; 32], placed: true, commitment,
        };
        let agrees = |record: Record, header: &PlacedFrameHeader| {
            let Record::Shard(operation) = record else { panic!("expected a shard operation") };
            agrees_with_shard_header(&operation, header, Lsn(5))
        };
        let mark = Record::Shard(ShardRecord::Mark {
            time_floor: None, tenure_from: None, issued: Vec::new(), w: 9, lease_v: 9, lease_t: 1, lease_r: 0, last_grant: LastGrant::Delta(Vec::new()), home_epoch: 2, fold: [7; 32],
        });
        let control = |kind, digest| Some(PlacedCommitment::Control(ControlCommitment { kind, digest }));
        assert_eq!(control_of(&mark), Some(ControlCommitment { kind: ControlKind::Mark, digest: [7; 32] }));
        assert!(agrees(mark.clone(), &header(control(ControlKind::Mark, [7; 32]))));
        assert!(!agrees(mark.clone(), &header(None)), "a Mark frame without its control commitment");
        assert!(!agrees(mark.clone(), &header(control(ControlKind::Mark, [8; 32]))), "a forged fold digest");
        assert!(!agrees(mark, &header(control(ControlKind::Xact, [7; 32]))), "another control kind");
        let xact = Record::Shard(ShardRecord::Xact {
            v: 7, transaction: [1; 32], coordinator: ShardId(1), outcome: XactOutcome::Refuse,
            writes: vec![
                Share { kind: rtdb_format::log_record::shard::ShareKind::Coordinator, hold: None, shard: ShardId(1), payload: Vec::new(), sections: Vec::new() },
                Share {
                    kind: rtdb_format::log_record::shard::ShareKind::Holder(rtdb_format::log_record::shard::HolderSlots {
                        held_at: Version(6), terminal_at: Version(9),
                    }),
                    hold: None, shard: ShardId(2), payload: Vec::new(), sections: Vec::new(),
                },
            ], scoped: None,
        });
        let digest = xact_control_digest(Version(7), 1, &[1, 2]);
        assert!(agrees(xact.clone(), &header(control(ControlKind::Xact, digest))));
        assert!(!agrees(xact, &header(control(ControlKind::Xact, xact_control_digest(Version(7), 1, &[1])))), "other participants");
        let copy = Record::Shard(ShardRecord::Copy { v: 7, kind: rtdb_format::log_record::shard::CopyKind::Void });
        assert_eq!(control_of(&copy), None);
        assert!(agrees(copy.clone(), &header(None)));
        assert!(!agrees(copy, &header(control(ControlKind::Mark, [7; 32]))), "CONTROL on a frame that is neither a Mark nor an Xact");
    }

    #[test]
    fn fence_intent_opens_only_as_untimed_placed_control() {
        let record = Record::Shard(ShardRecord::FenceIntent {
            batch: None,
            shard: rtdb_format::log_record::shard::ShardId(1), epoch: 7,
        });
        let bytes = encode_continuing_with(&record, &HistoryEntry::default(), &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        let decode = |stream, placed, time| {
            let header = PlacedFrameHeader {
                segment: logkeeper_contract::SegmentId(0),
                time, coordinates: FrameCoordinates { stream, ..FrameCoordinates::default() },
                digest: [0; 32], placed, commitment: None,
            };
            decode_placed_body(&bytes, &header, Lsn(1))
        };
        assert!(matches!(decode(FrameStream::Control, true, PlacedTime::Untimed).unwrap(),
            PlacedBody::Extension { operation: ShardRecord::FenceIntent { epoch: 7, .. }, .. }));
        let ContinuingBody::Extension(expected) = decode_continuing_body(&bytes).unwrap() else { panic!("fence extension") };
        let body = decode(FrameStream::Control, true, PlacedTime::Untimed).unwrap().into_opened();
        assert!(matches!(body, OpenedBody::Extension(opaque) if opaque == expected));

        for (stream, placed, time) in [
            (FrameStream::Home, true, PlacedTime::Untimed),
            (FrameStream::Control, false, PlacedTime::Untimed),
            (FrameStream::Control, true, PlacedTime::Committed(Timestamp(42))),
        ] {
            assert!(matches!(decode(stream, placed, time), Err(error) if error.code == rtdb_log::errors::LOG_CORRUPTED));
        }
    }

    #[test]
    fn owner_loss_decision_opens_only_as_untimed_placed_control() {
        use rtdb_format::log_record::shard::{LossDecision, LossRefutation, ShardId};

        let decision = ShardRecord::LossOwnerDecided {
            batch: uuid::Uuid::from_u128(42), shard: ShardId(1), outcome: LossDecision::Refuted(LossRefutation::Quorum),
        };
        let bytes = encode_continuing_with(&Record::Shard(decision.clone()), &HistoryEntry::default(), &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        let decode = |stream, placed, time| {
            let header = PlacedFrameHeader {
                segment: logkeeper_contract::SegmentId(0),
                time, coordinates: FrameCoordinates { stream, ..FrameCoordinates::default() },
                digest: [0; 32], placed, commitment: None,
            };
            decode_placed_body(&bytes, &header, Lsn(1))
        };
        assert!(matches!(decode(FrameStream::Control, true, PlacedTime::Untimed).unwrap(),
            PlacedBody::Extension { operation: record, .. } if record == decision));
        for (stream, placed, time) in [
            (FrameStream::Home, true, PlacedTime::Untimed),
            (FrameStream::Control, false, PlacedTime::Untimed),
            (FrameStream::Control, true, PlacedTime::Committed(Timestamp(42))),
        ] {
            assert!(matches!(decode(stream, placed, time), Err(error) if error.code == rtdb_log::errors::LOG_CORRUPTED));
        }
    }

    #[test]
    fn checked_cutover_opens_only_with_its_signed_time_on_home_data() {
        let time = Timestamp(42);
        let record = Record::Shard(ShardRecord::CutoverChecked { time });
        let bytes = encode_continuing_with(&record, &HistoryEntry::default(), &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        let decode = |stream, placed, time| {
            let header = PlacedFrameHeader {
                segment: logkeeper_contract::SegmentId(0),
                time, coordinates: FrameCoordinates { stream, ..FrameCoordinates::default() },
                digest: [0; 32], placed, commitment: None,
            };
            decode_placed_body(&bytes, &header, Lsn(1))
        };
        for placed in [true, false] {
            assert!(matches!(decode(FrameStream::Home, placed, PlacedTime::Committed(time)).unwrap(),
                PlacedBody::Extension { operation: ShardRecord::CutoverChecked { time: observed }, .. } if observed == time));
        }
        for (stream, placed, header_time) in [
            (FrameStream::Home, true, PlacedTime::Untimed),
            (FrameStream::Home, true, PlacedTime::Committed(Timestamp(41))),
            (FrameStream::Control, true, PlacedTime::Committed(time)),
        ] {
            assert!(matches!(decode(stream, placed, header_time), Err(error) if error.code == rtdb_log::errors::LOG_CORRUPTED));
        }
    }

    #[test]
    fn control_body_requires_a_placement_record_and_the_matching_commitment() {
        use rtdb_format::log_record::shard::{LastGrant, PlaceRange, ShardId};

        let header = |stream, commitment| PlacedFrameHeader {
            segment: logkeeper_contract::SegmentId(0),
            time: PlacedTime::Untimed, coordinates: FrameCoordinates { stream, ..FrameCoordinates::default() },
            digest: [0; 32], placed: true, commitment,
        };
        let lease = Record::Shard(ShardRecord::Lease {
            lease_v: 20, lease_t: 30, lease_r: 0, issued: vec![], home_epoch: 1, tenure_from: Some(5),
        });
        let lease_bytes = encode_continuing_with(&lease, &HistoryEntry::default(), &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        assert!(matches!(decode_placed_body(&lease_bytes, &header(FrameStream::Control, None), Lsn(1)).unwrap(),
            PlacedBody::Extension { operation: ShardRecord::Lease { .. }, .. }));
        assert!(decode_placed_body(&lease_bytes, &header(FrameStream::Home, None), Lsn(1)).is_err());

        let mark = Record::Shard(ShardRecord::Mark {
            w: 6, lease_v: 0, lease_t: 0, lease_r: 0, last_grant: LastGrant::Delta(vec![]),
            issued: vec![], home_epoch: 1, fold: [1; 32], time_floor: None, tenure_from: None,
        });
        let commitment = control_of(&mark).map(PlacedCommitment::Control);
        let mark_bytes = encode_continuing_with(&mark, &HistoryEntry::default(), &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        assert!(decode_placed_body(&mark_bytes, &header(FrameStream::Control, commitment.clone()), Lsn(1)).is_ok());
        assert!(decode_placed_body(&mark_bytes, &header(FrameStream::Control, None), Lsn(1)).is_err());
        assert!(decode_placed_body(&lease_bytes, &header(FrameStream::Control, commitment), Lsn(1)).is_err());

        let place = Record::Shard(ShardRecord::Place { places: vec![PlaceRange::Prefixes { start: [1, 0, 0, 0], end: None }],
            shard: ShardId(1), epoch: 1, seat: None });
        let place = encode_continuing_with(&place, &HistoryEntry::default(), &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        assert!(decode_placed_body(&place, &header(FrameStream::Control, None), Lsn(1)).is_err());
    }

    #[test]
    fn held_opens_only_as_a_timed_placed_data_frame() {
        use rtdb_format::log_record::shard::ShardId;


        let held = ShardRecord::Held { hold: None,
            v: 10, coordinator: ShardId(2), coordinator_epoch: 7, transaction: [4; 32], terminal_at: 12, terminal_time: rtdb_value::timestamp::Timestamp(60),
        };
        let record = Record::Shard(held.clone());
        let bytes = encode_continuing_with(&record, &HistoryEntry::default(), &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        let time = PlacedTime::Committed(rtdb_value::timestamp::Timestamp(50));
        let header = |stream, placed, time, commitment| PlacedFrameHeader { segment: logkeeper_contract::SegmentId(0),
            time, coordinates: FrameCoordinates { stream, offset: 4, ordinal: 0 }, digest: [0; 32], placed, commitment,
        };
        let owner = FrameStream::Shard { shard: 1_u32.try_into().unwrap(), epoch: 5, home_epoch: 3 };
        for stream in [FrameStream::Home, owner] {
            let header = header(stream, true, time, None);
            let agrees = |at| agrees_with_shard_header(&held, &header, Lsn(at));
            assert!(matches!(decode_placed_body(&bytes, &header, Lsn(5)).unwrap(), PlacedBody::Extension { operation, .. } if operation == held));
            assert!(agrees(5));
            for at in [6, 7] {
                assert_eq!(decode_placed_body(&bytes, &header, Lsn(at)).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
                assert!(!agrees(at));
            }
        }
        let commitment = PlacedCommitment::Control(ControlCommitment { kind: ControlKind::Xact, digest: [1; 32] });
        for header in [
            header(FrameStream::Control, true, time, None),
            header(FrameStream::Home, false, time, None),
            header(FrameStream::Home, true, PlacedTime::Untimed, None),
            header(FrameStream::Home, true, time, Some(commitment)),
        ] {
            assert_eq!(decode_placed_body(&bytes, &header, Lsn(5)).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
        }
        let prepared = prepare_continuing_payload(&record, &HistoryEntry::default(), &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        assert!(!prepared.masks);
        assert_eq!(held.share_of(), None);
    }

    #[test]
    fn timed_xact_terminal_keeps_the_granted_time_and_requires_placed_data_above_the_decision() {
        use rtdb_format::log_record::shard::CopyKind;

        let coordinates = FrameCoordinates { stream: FrameStream::Home, offset: 4, ordinal: 0 };
        let term_at = Lsn(8);
        let time = Timestamp(80);
        let committed = PlacedTime::Committed(time);
        let record = Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Xact {
            share: vec![], sections: vec![],
        } });
        let bytes = encode_continuing_with(&record, &HistoryEntry::default(), &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        let header = |coordinates, placed, time| PlacedFrameHeader { segment: logkeeper_contract::SegmentId(0),
            time, coordinates, placed, digest: [0; 32], commitment: None,
        };
        let control = FrameCoordinates { stream: FrameStream::Control, ..coordinates };
        assert_eq!(placed_xact_time(&record, true, coordinates, term_at, Some(time)).unwrap(), Some(committed));
        assert!(matches!(decode_placed_body(&bytes, &header(coordinates, true, committed), term_at).unwrap(),
            PlacedBody::Extension { operation: ShardRecord::Copy { v: 10, .. }, .. }));
        for (coordinates, placed, at, header_time) in [
            (coordinates, true, Lsn(7), committed),
            (coordinates, false, term_at, committed),
            (control, true, term_at, committed),
            (coordinates, true, term_at, PlacedTime::Pending(time)),
        ] {
            assert_eq!(decode_placed_body(&bytes, &header(coordinates, placed, header_time), at).unwrap_err().code,
                rtdb_log::errors::LOG_CORRUPTED);
        }
        assert_eq!(placed_xact_time(&record, true, coordinates, Lsn(7), Some(time)).unwrap_err().code,
            rtdb_tx::errors::SHARD_FRAME_UNSUPPORTED);
        assert!(decode_placed_body(&bytes, &header(coordinates, true, PlacedTime::Untimed), term_at).is_ok());
        assert_eq!(placed_xact_time(&Record::Beacon, true, coordinates, term_at, None).unwrap(), None);
        assert_eq!(placed_xact_time(&Record::Beacon, true, coordinates, term_at, Some(time)).unwrap_err().code,
            rtdb_tx::errors::SHARD_FRAME_UNSUPPORTED);
    }

    #[test]
    fn xact_void_opens_only_on_the_coordinator_data_stream_above_the_decision_slot() {
        use rtdb_format::log_record::shard::{ShardId, XactOutcome};

        let owner = |id: u32| FrameStream::Shard { shard: id.try_into().unwrap(), epoch: 5, home_epoch: 3 };
        for (coordinator, stream, wrong_stream) in [
            (ShardId::HOME, FrameStream::Home, owner(1)),
            (ShardId(1), owner(1), FrameStream::Home),
        ] {
            let record = Record::Shard(ShardRecord::Xact {
                v: 10, transaction: [4; 32], coordinator, outcome: XactOutcome::Void,
                writes: vec![Share { kind: rtdb_format::log_record::shard::ShareKind::Coordinator, hold: None, shard: coordinator, payload: vec![], sections: vec![] }], scoped: None,
            });
            let bytes = encode_continuing_with(&record, &HistoryEntry::default(), &rtdb_shard_proof::PlacedRecordFacts).unwrap();
            let commitment = control_of(&record).map(PlacedCommitment::Control);
            let header = |stream, placed| PlacedFrameHeader { segment: logkeeper_contract::SegmentId(0),
                time: PlacedTime::Untimed, coordinates: FrameCoordinates { stream, offset: 4, ordinal: 0 },
                digest: [0; 32], placed, commitment: commitment.clone(),
            };
            assert!(matches!(decode_placed_body(&bytes, &header(stream, true), Lsn(8)).unwrap(),
                PlacedBody::Extension { operation, .. } if operation.share_of().is_none()));
            for (header, lsn) in [
                (header(stream, true), Lsn(7)),
                (header(wrong_stream, true), Lsn(8)),
                (header(FrameStream::Control, true), Lsn(8)),
                (header(stream, false), Lsn(8)),
            ] {
                assert_eq!(decode_placed_body(&bytes, &header, lsn).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
            }
        }
    }

    #[test]
    fn a_control_mark_authenticates_the_composed_line_time() {
        use rtdb_format::log_record::shard::LastGrant;
        use rtdb_value::timestamp::Timestamp;

        let expected = PlacedTime::Committed(Timestamp(-20));
        let mark = |time_floor| ShardRecord::Mark {
            w: 6, lease_v: 0, lease_t: 0, lease_r: 0, last_grant: LastGrant::Delta(vec![]),
            issued: vec![], home_epoch: 1, fold: [1; 32], time_floor, tenure_from: None,
        };
        let timed = mark(Some(-20));
        let unknown = mark(None);
        assert_eq!(shard_header_time(&timed, FrameStream::Control), expected);
        assert_eq!(shard_header_time(&unknown, FrameStream::Control), PlacedTime::Untimed);
        assert_eq!(shard_header_time(&timed, FrameStream::Home), PlacedTime::Untimed);

        let payload = |mark| encode_continuing_with(&Record::Shard(mark), &HistoryEntry::default(), &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        let header = |time| PlacedFrameHeader {
            segment: logkeeper_contract::SegmentId(0),
            time, coordinates: FrameCoordinates { stream: FrameStream::Control, ..FrameCoordinates::default() },
            digest: [0; 32], placed: true, commitment: shard_control(&timed).map(PlacedCommitment::Control),
        };
        let bytes = payload(timed.clone());
        let committed = header(expected);
        assert_eq!(committed.time, PlacedTime::Committed(Timestamp(-20)));
        assert!(decode_placed_body(&bytes, &committed, Lsn(1)).is_ok());
        assert!(decode_placed_body(&bytes, &header(PlacedTime::Untimed), Lsn(1)).is_ok());
        assert!(decode_placed_body(&payload(unknown), &committed, Lsn(1)).is_err());
        assert_eq!(decode_placed_body(&bytes, &header(PlacedTime::Committed(Timestamp(-21))), Lsn(1)).unwrap_err().code,
            rtdb_log::errors::LOG_CORRUPTED);
    }

}

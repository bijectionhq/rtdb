#[test]
fn framing_a_critical_extension_preserves_its_bytes_and_base_decode_refuses_it() -> Result<()> {
    let bytes = [0xc2, 0x03, 0x02, 0xff, 0x00];
    let operation = Operation::try_decode(&bytes)?;
    let record = Record::Extension(operation.clone());
    let framed = encode_continuing(&record, &HistoryEntry::default())?;
    let ContinuingBody::Extension(opened) = decode_continuing_body(&framed)? else {
        panic!("a critical operation body");
    };
    assert_eq!(opened, operation);
    assert_eq!(opened.encode()?, bytes);
    assert_eq!(decode_continuing(&framed).unwrap_err().code, rtdb_format_keys::errors::RECORD_EXTENSION_UNSUPPORTED);
    Ok(())
}

use rtdb_storage_encoding::coord::Version;

use super::*;

#[test]
fn hold_gate_resolves_exact_erase_units_only_from_its_own_family_erase_batch() {
    let erase = Effect::EraseVersions {
        table: rtdb_storage_encoding::id::TableRef::new("app", "rows"),
        id: rtdb_storage_encoding::id::EntityId::Binary(vec![4]), iid: rtdb_storage_encoding::id::Iid([3; 16]),
        versions: Vec::new(), ends_visible: true, kept_counts: Default::default(),
    };
    assert!(hold_writes(&[erase.clone()]).touches_all);
    let writes = hold_writes(&[erase, Effect::FamilyErase { issuer: [3; 16], position: 11, units: vec![[5; 32]], part: 0, more: false }]);
    assert!(hold_writes(&[Effect::RowsOwed { subjects: 3 }]).touches_all, "an erase that leaves its rows to later records reaches them all");
    assert!(!writes.touches_all);
    assert_eq!(writes.masked, [[5; 32]].into());
    assert!(writes.units.is_empty());
}

#[test]
fn a_family_mask_limits_owed_rows_in_either_order() {
    let owed = Effect::RowsOwed { subjects: 1 };
    let family = |unit| Effect::FamilyErase { issuer: [3; 16], position: 11, units: vec![[unit; 32]], part: 0, more: false };
    for effects in [
        [owed.clone(), family(5), family(6)],
        [family(6), family(5), owed],
    ] {
        let writes = hold_writes(&effects);
        assert!(!writes.touches_all);
        assert_eq!(writes.masked, [[5; 32], [6; 32]].into());
    }
}

#[test]
fn only_a_router_taint_paired_with_its_models_erase_is_erasure_work() {
    use rtdb_fold_persisted::router_rows::{generation_cells, router_row_id};
    use rtdb_index::generation::{router_generations_table, router_models_table};
    use rtdb_index::generation::{RouterGeneration, RouterScope};
    use rtdb_storage_encoding::id::Iid;
    use {rtdb_storage_encoding::id::{EntityId, TableRef}, rtdb_value::time::Interval};

    let staged = RouterGeneration::staged(RouterScope {
        table: TableRef::new("app", "items"), projection: [1; 32], table_generation: 1, place: b"alpha".to_vec(),
    }, Version(9));
    let id = router_row_id(staged.id()).unwrap();
    let row = |generation| Effect::Put {
        table: router_generations_table(), valid: Interval::ALL, cells: generation_cells(generation).unwrap(),
    };
    let erase = |id| Effect::EraseVersions {
        table: router_models_table(), id, iid: Iid([3; 16]), versions: Vec::new(), ends_visible: true,
        kept_counts: Default::default(),
    };
    let tainted = staged.clone().taint(Version(10)).unwrap();
    assert!(!effects_commit_beyond_erasure(None, &[row(&tainted), erase(id.clone())]));
    assert!(effects_commit_beyond_erasure(None, &[row(&staged), erase(id)]));
    assert!(effects_commit_beyond_erasure(None, &[row(&tainted), erase(EntityId::String("unrelated".into()))]));
}

#[test]
fn inherited_sections_need_a_fork_and_restores_cannot_end_reservations() {
    assert!(log_entry_step::genesis_admission(true, Some(false)));
    assert!(!log_entry_step::genesis_admission(false, Some(false)));
    assert!(!log_entry_step::genesis_admission(true, Some(true)));
    assert!(!log_entry_step::genesis_census(false, true));
    assert!(log_entry_step::reservation_sections(false, true, true, false));
    assert!(!log_entry_step::reservation_sections(false, true, true, true));
}

#[test]
fn created_genesis_refuses_a_body_or_a_mismatched_epoch() {
    let database = uuid::Uuid::from_u128(1);
    let epoch = WriterEpoch(2);
    let header = FrameHeader::Genesis { segment: SegmentId(0),
        birth: Birth::Created { database: database.into(), writer_epoch: epoch, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) },
        coordinates: FrameCoordinates::default(),
        digest: [0; 32],
    };
    assert!(matches!(decode_body(&[], &header, Lsn(1)).unwrap(), OpenedBody::Created(sections) if sections.is_empty()));
    let extra = HistoryEntry::new(vec![
        rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 }).unwrap(),
    ]).unwrap().encode().unwrap();
    assert_eq!(decode_body(&extra, &header, Lsn(1)).unwrap_err().code.name, "rtdb.log/plain-commitment");
    assert!(created_header_matches(database, Lsn(1), epoch, &header).unwrap());
    assert!(!created_header_matches(database, Lsn(1), WriterEpoch(3), &header).unwrap());
    assert!(!created_header_matches(database, Lsn(2), epoch, &header).unwrap());
}

#[test]
fn a_fork_genesis_keeps_its_inherited_admission_with_its_signed_origin() -> Result<()> {
    use rtdb_history::{admission::AdmittedSchemas, lineage::ForkOrigin};
    use rtdb_storage_encoding::{coord::Cut, schema::Framed};

    let database = uuid::Uuid::from_u128(1);
    let birth = ForkedBirth::new(database.into(), ForkOrigin::Branch { from: Cut::new([2; 16], 4) },
        rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(
            rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]),
        ))?;
    let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
    let empty = AdmittedSchemas::default();
    let admitted = empty.apply(empty.lazy_admissions_for(&inventory, |_| true)?.unwrap(), &inventory)?;
    let admission = admitted.repeat_for_birth(&[<rtdb_fold_persisted::history::GlobalGenerations as rtdb_storage_encoding::schema::Schema>::NAME])?;
    let mut sections = vec![Framed::encode(&admission)?];
    let header = FrameHeader::Genesis { segment: SegmentId(0), birth: Birth::Forked(birth), coordinates: FrameCoordinates::aligned(4), digest: [0; 32] };

    let body = decode_body(&HistoryEntry::new(sections.clone())?.encode()?, &header, Lsn(1))?;
    assert!(agrees_with_header(database, 1, WriterEpoch(2), &body, &header, OpeningPurpose::Read, |_| unreachable!())?);
    let OpenedBody::Forked { genesis, sections: qualifiers } = body else {
        panic!("the genesis carries the admission");
    };
    assert_eq!(genesis, birth);
    assert_eq!(qualifiers.decode_section::<rtdb_history::admission::SchemaAdmitted>()?, Some(admission));
    sections.push(Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 })?);
    assert!(decode_body(&HistoryEntry::new(sections)?.encode()?, &header, Lsn(1)).is_err());
    let OpenedBody::Forked { sections, .. } = decode_body(&[], &header, Lsn(1))? else {
        panic!("a plain genesis carries no admission");
    };
    assert!(sections.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_replacements_imported_genesis_sits_above_its_certified_cut() -> Result<()> {
    use rtdb_history::lineage::{ForkOrigin, ForkPoint, ForkedBirth, LossStart};
    use rtdb_storage_encoding::coord::{Cut, TimedCut};
    use rtdb_value::timestamp::Timestamp;

    let database = uuid::Uuid::from_u128(1);
    let source = uuid::Uuid::from_bytes([2; 16]);
    let point = ForkPoint { cut: TimedCut { basis: Cut::new(*source.as_bytes(), 40), system_time: Timestamp(10) } };
    let birth = ForkedBirth::imported(database.into(), source.into(), point, [8; 32], rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])))?;
    let aligned = FrameCoordinates::aligned_at(Lsn(0), Version(40))?;
    let header = FrameHeader::Genesis { segment: SegmentId(0), birth: Birth::Forked(birth), coordinates: aligned, digest: [0; 32] };
    let body = decode_body(&HistoryEntry::default().encode()?, &header, Lsn(1))?;
    assert!(matches!(&body, OpenedBody::Imported(opened, sections) if Some(*opened) == birth.import_cut() && sections.is_empty()));
    let read = OpeningPurpose::Read;
    assert!(agrees_with_header(database, 1, WriterEpoch(2), &body, &header, read, |_| unreachable!())?);
    assert!(!agrees_with_header(database, 2, WriterEpoch(2), &body, &header, read, |_| unreachable!())?);
    let unaligned = FrameHeader::Genesis { segment: SegmentId(0), birth: Birth::Forked(birth), coordinates: FrameCoordinates::default(), digest: [0; 32] };
    assert!(!agrees_with_header(database, 1, WriterEpoch(2), &body, &unaligned, read, |_| unreachable!())?);

    let ordinary = ForkedBirth::new(database.into(), birth.origin(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])))?;
    let ordinary_header = FrameHeader::Genesis { segment: SegmentId(0), birth: Birth::Forked(ordinary), coordinates: aligned, digest: [0; 32] };
    assert!(matches!(decode_body(&[], &ordinary_header, Lsn(1))?, OpenedBody::Forked { .. }));

    let codec = RecordCodec::aligned(database).with_fork_birth(birth);
    let entry = || Entry { epoch: WriterEpoch(2), record: Record::Beacon, witnessed: Vec::new(), fork: None, sections: HistoryEntry::default(), coordinates: FrameCoordinates::default() };
    let error = encode_genesis(&codec, slot(1, FrameCoordinates::default()), &mut entry(), &GenesisAppend::Imported).await.unwrap_err();
    let bad_birth = invalid_genesis();
    assert_eq!(encode_genesis(&codec, slot(1, aligned), &mut entry(), &GenesisAppend::Forked).await.unwrap_err().code, bad_birth.code);
    assert_eq!(error.code, bad_birth.code, "an imported genesis below its cut");
    assert_eq!(error.message, bad_birth.message);
    let error = encode_genesis(&codec, slot(2, aligned), &mut entry(), &GenesisAppend::Imported).await.unwrap_err();
    assert_eq!(error.code, bad_birth.code, "an imported genesis past its first position");
    assert_eq!(error.message, bad_birth.message);
    for offset in [39, 41] {
        let coordinates = FrameCoordinates::aligned(offset);
        let moved = FrameHeader::Genesis {
            segment: SegmentId(0), birth: Birth::Forked(birth), coordinates, digest: [0; 32],
        };
        assert!(!agrees_with_header(database, 1, WriterEpoch(2), &body, &moved, read, |_| unreachable!())?);
        assert_eq!(decode_body(&HistoryEntry::default().encode()?, &moved, Lsn(1)).unwrap_err().code, bad_birth.code);
        let error = encode_genesis(&codec, slot(1, coordinates), &mut entry(), &GenesisAppend::Imported).await.unwrap_err();
        assert_eq!(error.code, bad_birth.code);
    }
    let unrelated = ForkedBirth::new(database.into(), ForkOrigin::SucceedsLoss {
        lost: uuid::Uuid::from_u128(3).into(), start: LossStart::At(point),
    }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])))?;
    assert!(unrelated.open_import(1, aligned.place()).is_none());
    // At position one above the cut the birth is valid, and sealing requires a protection.
    let error = encode_genesis(&codec, slot(1, aligned), &mut entry(), &GenesisAppend::Imported).await.unwrap_err();
    assert_eq!(error.code, rtdb_log::errors::RECORD_OPENING);
    Ok(())
}

/// SHARD-v2 R60 RV2 (unrun): the genesis of the successor `D′` of a lost home of shards may lie above its log position, at `F′`
/// through the aligned offset its birth fixes; a smaller offset than zero is refused, and any other genesis but a fork's or an import's stays at offset 0.
#[tokio::test]
async fn a_lost_homes_successor_seals_its_genesis_at_its_aligned_offset() {
    use rtdb_history::lineage::{ForkOrigin, ForkPoint, ForkedBirth, LossStart};
    use rtdb_storage_encoding::coord::{Cut, TimedCut};
    use rtdb_value::timestamp::Timestamp;

    let database = uuid::Uuid::from_u128(1);
    let point = ForkPoint { cut: TimedCut { basis: Cut::new([2; 16], 4), system_time: Timestamp(10) } };
    let successor = ForkedBirth::new(database.into(), ForkOrigin::SucceedsLoss { lost: uuid::Uuid::from_bytes([2; 16]).into(), start: LossStart::At(point) }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    let codec = RecordCodec::aligned(database).with_fork_birth(successor);
    let entry = || Entry { epoch: WriterEpoch(2), record: Record::Beacon, witnessed: Vec::new(), fork: None, sections: HistoryEntry::default(), coordinates: FrameCoordinates::default() };
    let forked = GenesisAppend::Forked;
    // The aligned offset passes the genesis checks and reaches sealing, which this unprotected log refuses for another reason.
    let error = encode_genesis(&codec, slot(1, FrameCoordinates::aligned(50)), &mut entry(), &forked).await.unwrap_err();
    assert_ne!(error.code.name, "rtdb.log/plain-commitment", "F′ = 51 at log position 1");
}

#[test]
fn a_beacon_does_not_carry_a_system_time() {
    use rtdb_frame_evidence::frame_header::{FrameHeader, FrameOpening};
    use {crate::record_codec::frame_digest, rtdb_frame_evidence::stored_frame::StoredFrame};

    let beacon = Record::Beacon;
    let time = sections_facts(&HistoryEntry::default(), Basis::new([1; 16], 1)).unwrap().0;
    let header = FrameHeader::Continuing(rtdb_frame_evidence::frame_header::ContinuingHeader { segment: SegmentId(0), idle_rounds: Vec::new(), time, coordinates: Default::default(), digest: [3; 32], commitment: None });
    let opening = FrameOpening { header, record_leaf: [7; 32] };
    let frame = StoredFrame { opening, ciphertext: bytes::Bytes::from_static(b"ciphertext") }.encode().unwrap();
    let FrameHeader::Continuing(decoded) = StoredFrame::decode(&frame).unwrap().opening.header else { panic!("continuing frame") };
    assert_eq!(decoded.system_time(), None);
    assert_eq!(encode_continuing(&beacon, &HistoryEntry::default()).unwrap(), Vec::<u8>::new());
    let frame = Frame { cut: Basis::new([1; 16], 1), epoch: WriterEpoch(1), body: frame };
    assert_eq!(frame_digest(&frame).unwrap(), [3; 32]);
}

#[test]
fn erases_mask_older_cuts_and_row_writes_and_floor_raises_do_not() {
    use {rtdb_storage_encoding::id::{EntityId, TableRef}, rtdb_value::time::Interval};
    let table = TableRef::new("public", "notes");
    let id = EntityId::Integer(1);

    assert!(Effect::is_erase(&Effect::Erase { table: table.clone(), id: id.clone() }));
    assert!(!Effect::is_erase(&Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid: rtdb_storage_encoding::id::Iid([7; 16]), valid: Interval::ALL, units: Default::default() }),
        "a placed delete is a row write, as a delete is");
    assert!(!Effect::is_erase(&Effect::Delete { table, id, valid: Interval::ALL, units: Default::default() }));

    for entry in [
        section_entry(&rtdb_fold_persisted::sections::FlushCut::Own { through_tx: Version(1) }),
        section_entry(&rtdb_fold_persisted::sections::Removed { table_oid: 1, names: Vec::new() }),
        section_entry(&root_publish()),
    ] {
        assert!(!sections_masking(&entry.sections).unwrap(), "{:?}", entry.sections);
    }
    let window_entry = section_entry(&rtdb_fold_persisted::sections::HistoryWindow { micros: 5 });
    assert!(!sections_masking(&window_entry.sections).unwrap());
    assert!(commits_beyond_erasure(&window_entry.record, &window_entry.sections, &AlignedRecordFacts).unwrap());
    let punctured_entry = section_entry(&rtdb_fold_persisted::sections::Punctured {
        issuer: rtdb_storage_encoding::coord::DatabaseId([1; 16]), erase: Version(3),
    });
    assert!(sections_masking(&punctured_entry.sections).unwrap(), "a puncture is masking");
    let lineage_mask: Entry<_> = Entry {
        epoch: WriterEpoch(1),
        record: Record::Beacon,
        witnessed: Vec::new(),
        fork: None,
        sections: HistoryEntry::new(vec![
            rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::history::lineage_mask::LineageMask {
                erases: vec![(rtdb_storage_encoding::coord::DatabaseId([1; 16]), Version(4))],
                rows: Vec::new(),
                subjects: Default::default(),
            }).unwrap(),
            rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusSnapshot {
                entries: vec![rtdb_fold_persisted::sections::PersistedCensus {
                    shard: rtdb_storage_encoding::coord::HOME_OWNER, digest: [1; 32],
                }],
            }).unwrap(),
        ]).unwrap(),
        coordinates: FrameCoordinates::default(),
    };
    assert!(sections_masking(&lineage_mask.sections).unwrap(), "a lineage mask is masking");
    assert!(!commits_beyond_erasure(&lineage_mask.record, &lineage_mask.sections, &AlignedRecordFacts).unwrap(),
        "a lineage mask is admitted on a suspended child as an erase effect");
}

#[test]
fn a_lapse_and_an_expiry_of_releases_commit_nothing_beyond_erasure_and_every_other_turn_or_staging_edit_does() {
    use rtdb_fold_persisted::history::StagingRoot;
    let beyond = |entry: &Entry<Record>| commits_beyond_erasure(&entry.record, &entry.sections, &AlignedRecordFacts).unwrap();
    let turn = |event| entry_of(Record::Reservation(ReservationRecord { sequence: 1, event }));
    let older = |entry: &Entry<Record>| commits_beyond_erasure_to_an_older_server(&entry.record, &entry.sections).unwrap();
    assert!(!beyond(&turn(ReservationEvent::Lapsed)));
    assert!(older(&turn(ReservationEvent::Lapsed)), "an older server seals the lapse as more than erasure");
    assert!(!older(&entry_of(Record::Beacon)));
    assert!(beyond(&turn(ReservationEvent::Ended)));
    assert!(beyond(&turn(ReservationEvent::Reserved { principal: [1; 32], lapse: 5, footprint: vec![1] })));
    assert!(beyond(&turn(ReservationEvent::Redeemed {
        principal: [1; 32], lapse: 5, footprint: vec![1], predecessor: 1, attempt: [2; 32], lease_micros: 5,
    })));

    let page = |sequence| rtdb_cow_tree::cow_page::RootRef::try_from(rtdb_cow_tree::cow_page::RootParts {
        address: rtdb_storage_encoding::object::PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence },
        digest: rtdb_cow_tree::cow_page::PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
    }).unwrap();
    let root = |directory: Option<u64>, charged, ledger: Option<u64>| {
        StagingRoot::new(directory.map(page), charged, ledger.map(page), None).unwrap()
    };
    let edit = |from, to| StagingRootEdit::new(from, to);
    let held = || root(Some(3), 2048, Some(4));
    assert!(!beyond(&section_entry(&edit(held(), root(Some(3), 2048, Some(5))))), "some releases expired");
    assert!(!beyond(&section_entry(&edit(held(), root(Some(3), 2048, None)))), "every release expired");
    assert!(older(&section_entry(&edit(held(), root(Some(3), 2048, None)))), "an older server takes that for a commit too");
    for (other, why) in [
        (edit(held(), root(Some(6), 2048, Some(5))), "a staged part changed"),
        (edit(held(), root(Some(3), 1024, Some(5))), "its charge changed"),
        (edit(held(), root(None, 0, Some(5))), "an abandon ends a part and records its release"),
        (edit(root(Some(3), 2048, None), held()), "a first release"),
        (edit(held(), held()), "no release left"),
        (edit(held(), root(Some(3), 2048, Some(5))).at_stage_decision(Timestamp(1), None).unwrap(), "a decision took a time"),
    ] {
        assert!(beyond(&section_entry(&other)), "{why}");
    }
}

fn slot(at: u64, coordinates: FrameCoordinates) -> FrameSlot {
    FrameSlot { at: Lsn(at), coordinates, segment: SegmentId(0), witnessed: Vec::new() }
}

fn entry_of(record: Record) -> Entry<Record> {
    Entry { epoch: WriterEpoch(1), record, witnessed: Vec::new(), fork: None, sections: HistoryEntry::default(), coordinates: FrameCoordinates::default() }
}

fn section_entry<T: Schema>(section: &T) -> Entry<Record> {
    Entry {
        epoch: WriterEpoch(1),
        record: Record::Beacon,
        witnessed: Vec::new(),
        fork: None,
        sections: HistoryEntry::new(vec![rtdb_storage_encoding::schema::Framed::encode(section).unwrap()]).unwrap(),
        coordinates: FrameCoordinates::default(),
    }
}

/// An unplaced database's continuing header binds its segment and digest
/// without placement flags or a control trailer.
#[test]
fn an_unplaced_database_seals_the_single_log_header() {
    use rtdb_frame_evidence::frame_header::ContinuingHeader;
    let header = FrameHeader::Continuing(ContinuingHeader { segment: SegmentId(0), idle_rounds: Vec::new(),
        time: ContinuingTime::Committed(rtdb_value::timestamp::Timestamp(5)), coordinates: FrameCoordinates::default(),
        digest: [3; 32], commitment: None,
    });
    let mut expected = vec![10_u8, 1];
    expected.extend(0_u128.to_be_bytes());
    expected.extend([3; 32]);
    expected.push(1);
    expected.extend(5_i64.to_be_bytes());
    assert_eq!(header.encode().unwrap(), expected);
    assert_eq!(FrameHeader::decode(&expected).unwrap(), header);
}

#[test]
fn a_tail_of_flushes_and_a_history_window_narrowing_masks_nothing_and_a_restore_does() {
    let committed = 10;
    let last_masking = |tail: &[Entry<Record>]| (committed + 1..).zip(tail)
        .filter(|(_, entry)| sections_masking(&entry.sections).unwrap() || masking(&entry.record, &AlignedRecordFacts).unwrap())
        .map(|(at, _)| at)
        .last()
        .unwrap_or(committed - 1);
    let floor_raises = [
        section_entry(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 }),
        section_entry(&rtdb_fold_persisted::sections::FlushCut::Own { through_tx: Version(11) }),
        section_entry(&root_publish()),
    ];
    assert_eq!(last_masking(&floor_raises), committed - 1);

    let tail = [
        section_entry(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 }),
        section_entry(&rtdb_history::lineage::Restored {
            cap: 4, marker_commit_micros: 40, position: rtdb_storage_encoding::coord::Version(3), at: rtdb_storage_encoding::coord::Lsn(10), root: [1; 32], scope_change: None,
            previous_marker: None,
        }),
    ];
    assert_eq!(last_masking(&tail), committed + 2);
}

#[test]
fn the_restored_header_binds_physical_position_cap_and_version() {
    let entry = section_entry(&rtdb_history::lineage::Restored {
        cap: 4, marker_commit_micros: 40, position: Version(30), at: rtdb_storage_encoding::coord::Lsn(46), root: [1; 32], scope_change: None,
        previous_marker: None,
    });
    let fields = restored_control_fields(Lsn(47), FrameCoordinates::aligned(3), &entry.sections).unwrap().unwrap();
    assert_eq!((fields.marker_position, fields.cap_position, fields.marker_version), (Lsn(47), Version(30), Version(50)));
}

#[test]
fn a_flush_control_opens_only_under_the_untimed_header_its_sections_determine() {
    use rtdb_fold_persisted::sections::{FlushCut, RootCovered};
    use rtdb_frame_evidence::frame_header::ContinuingHeader;

    let database = uuid::Uuid::from_u128(7);
    for entry in [
        section_entry(&FlushCut::Own { through_tx: Version(1) }),
        section_entry(&FlushCut::Boundary { end: rtdb_storage_encoding::coord::Lsn(9), through_tx: None }),
        section_entry(&root_publish()),
        section_entry(&RootCovered { publication: 3, through: 1, root: [1; 32] }),
    ] {
        let body = OpenedBody::Sections(entry.sections);
        let agrees = |time, purpose| {
            let header = FrameHeader::Continuing(ContinuingHeader {
                segment: SegmentId(1), idle_rounds: Vec::new(), time,
                coordinates: FrameCoordinates::aligned(0), digest: [3; 32], commitment: None,
            });
            agrees_with_header(database, 10, WriterEpoch(2), &body, &header, purpose, |_| unreachable!()).unwrap()
        };
        for purpose in [OpeningPurpose::Read, OpeningPurpose::OrderedReplay] {
            assert!(agrees(ContinuingTime::Untimed, purpose));
            assert!(!agrees(ContinuingTime::Committed(Timestamp(5)), purpose));
        }
    }
}

fn root_publish() -> rtdb_fold_persisted::sections::RootPublish {
    rtdb_fold_persisted::sections::RootPublish(rtdb_catalog::publish::RootPublish {
        frontier: rtdb_storage_encoding::coord::Version(1), through: rtdb_storage_encoding::coord::Lsn(1), root: [1; 32], chain: [2; 32], fold: [3; 32],
        t_through: rtdb_value::timestamp::Timestamp(4),
        reader_lease_floor: rtdb_value::timestamp::Timestamp::MIN,
        writer_history_floor: 0,
    })
}

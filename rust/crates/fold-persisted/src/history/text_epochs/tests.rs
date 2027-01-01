use super::*;
use rtdb_text_epochs::epochs::{CorpusDelta, CorpusEpochs, PartitionDelta};
use rtdb_storage_encoding::coord::{Cut, TimedCut};
use rtdb_value::timestamp::Timestamp;

/// The statistics of an SQL search index are kept through a definition that maintains it before and after, and
/// forgotten where its declaration ends and where the maintenance begins: at the first declaration and after a lease that
/// ended.
#[test]
fn a_search_index_maintained_again_starts_without_the_statistics_of_its_earlier_life() -> Result<()> {
    use crate::{index::sql::maintained_targets, meta::BranchTable};
    use rtdb_schema_vocab::index_declaration::IndexDeclaration;

    let table = TableRef::new("public", "docs");
    let declaration = IndexDeclaration {
        table: table.clone(), name: "docs_body".into(), kind: rtdb_schema_vocab::index_declaration::SEARCH_KIND, columns: vec!["body".into()],
        partition_columns: Vec::new(), generation: 1, spec: b"\x01\x01\x06simple".to_vec(),
    };
    let bare = BranchTable::default();
    let active = BranchTable { side_indexes: BTreeMap::from([(declaration.name.clone(), declaration.clone())]), ..BranchTable::default() };
    let key = maintained_targets(&table, &active, 0)?.remove(0).key;
    let at = |position: u64| TimedCut { basis: Cut::new([1; 16], position), system_time: Timestamp(position as i64 * 10) };
    // Each case: the definition at 10, the one at 20, the one at 30, and whether the statistics held at 10 are held at 30.
    for (first, second, third, kept) in [
        (&active, &active, &active, true),
        (&active, &bare, &active, false),
    ] {
        let mut head = DbHead::genesis([1; 16]).advance(at(1))?.define(table.clone(), first.clone(), Timestamp::MIN)?;
        head.install_text_epochs(key.clone(), b"".to_vec(), PlaceEpochs::from_corpus(Version(1), CorpusDelta::default())?);
        let head = head.advance(at(2))?.define(table.clone(), second.clone(), Timestamp::MIN)?;
        assert_eq!(head.text_epochs(&key, b"").is_some(), second != &bare, "a drop leaves nothing under its places");
        let head = head.advance(at(3))?.with_table_definitions(&[(table.clone(), third.clone())], Timestamp::MIN)?;
        assert_eq!(head.text_epochs(&key, b"").is_some(), kept);
        assert_eq!(head.text_checkpoints_at(&table, b"").next().is_some(), kept);
    }
    Ok(())
}

#[test]
fn text_statistics_snapshot_is_required_after_schema_admission() -> Result<()> {
    use rtdb_history::{Entry, admission::SchemaAdmitted};

    let inventory = crate::catalog::roots::base_inventory();
    let without_epoch = |head: &DbHead| {
        Entry::new(head.snapshots()?.sections().iter()
            .filter(|section| section.family() != TextEpochs::NAME).cloned().collect())
    };
    let genesis = DbHead::genesis([1; 16]);
    assert!(DbHead::restore(&without_epoch(&genesis)?, &inventory).is_ok());

    let admitted = genesis.admit_schemas(
        SchemaAdmitted::from_single(TextEpochs::NAME, TextEpochs::ID), &inventory,
    )?;
    assert!(DbHead::restore(&without_epoch(&admitted)?, &inventory).is_err());
    assert!(DbHead::restore(&admitted.snapshots()?, &inventory).is_ok());
    Ok(())
}

#[test]
fn text_statistics_reopen_with_the_same_published_and_live_corpus() -> Result<()> {
    let mut head = DbHead::genesis([1; 16]).advance(TimedCut {
        basis: Cut::new([1; 16], 11), system_time: Timestamp(11),
    })?;
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let term = [7; 32];
    let corpus = CorpusDelta {
        documents: 640, length: 6400, frequencies: BTreeMap::from([(term.to_vec(), 30)]),
    };
    let drift = || CorpusDelta { documents: 10, length: 100, frequencies: BTreeMap::new() };
    let epoch = CorpusEpochs::from_corpus(Version(10), corpus)?.apply(Version(11), drift(), Version(0))?;
    head.install_text_epochs(key.clone(), b"place".to_vec(), PlaceEpochs::from_unlabelled(Arc::new(epoch)));
    let reopened = DbHead::restore(&head.snapshots()?, &crate::catalog::roots::base_inventory())?;
    let before = reopened.text_epochs(&key, b"place").unwrap();
    let held = before.select(Version(11), 0, Some([None]), &[term], 1).unwrap().unwrap();
    assert_eq!(held.statistics.documents, 640);
    let delta = PartitionDelta { corpus: drift(), ..PartitionDelta::default() };
    let after = before.apply(Version(12), 12, BTreeMap::from([(None, delta)]), Version(0))?;
    assert_eq!(after.first_change(&held.epochs, Version(11), Version(12)), Some(Version(12)));
    assert_eq!(after.select(Version(12), 0, Some([None]), &[term], 1).unwrap().unwrap().statistics.documents, 660);
    assert!(reopened.text_epochs(&key, b"foreign").is_none());
    Ok(())
}

#[test]
fn text_statistics_reopen_with_the_predecessor_contribution_of_each_source() -> Result<()> {
    use rtdb_index::projection::VersionId;

    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let source = VersionId { iid: [4; 16], system_from: 100, version: 0, ordinal: 2 };
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let delta = |sign| PartitionDelta {
        corpus: CorpusDelta { documents: sign, length: 3 * sign, frequencies: BTreeMap::new() },
        expiries: BTreeMap::from([(1000, sign)]),
    };
    let mut owner = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
    let checkpoint = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([(source, (None, delta(1)))]))?;
    owner.install_text_epochs(key.clone(), b"place".to_vec(), checkpoint);

    let reopened = DbHead::restore(&owner.snapshots()?, &crate::catalog::roots::base_inventory())?;
    let before = reopened.text_epochs(&key, b"place").unwrap();
    let after = before.apply_sources(cut(11, 110), BTreeMap::from([(source, (None, delta(-1)))]), Version(0))?;
    assert_eq!(after.statistics(Version(10), &[]).unwrap().1.documents, 1);
    assert_eq!(after.statistics(Version(11), &[]).unwrap().1.documents, 0);
    let missing = VersionId { ordinal: 3, ..source };
    assert!(before.apply_sources(cut(11, 110), BTreeMap::from([(missing, (None, delta(-1)))]), Version(0)).is_err());
    Ok(())
}

#[test]
fn text_statistics_carry_sample_clocks_across_checkpoint_and_handoff() -> Result<()> {
    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let open = || DbHead::genesis([1; 16]).advance(cut(11, 301));
    let mut giver = open()?;
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let corpus = || CorpusDelta { documents: 400, length: 800, frequencies: BTreeMap::new() };
    let delta = || CorpusDelta { documents: 1, length: 2, frequencies: BTreeMap::new() };
    let epochs = CorpusEpochs::from_corpus(cut(10, 200), corpus())?.apply(cut(11, 300), delta(), Version(0))?;
    giver.install_text_epochs(key.clone(), b"place".to_vec(), PlaceEpochs::from_unlabelled(Arc::new(epochs)));
    let snapshot = giver.index.text_epochs.encode()?;
    let reopened = DbHead::restore(&giver.snapshots()?, &crate::catalog::roots::base_inventory())?;
    let keep = |table: &TableRef, place: &[u8]| *table == key.table && place == b"place";
    let receiver = open()?.with_handed_text_epochs(keep, &reopened.moved_text_epochs(keep), &reopened.moved_text_partials(keep));
    assert_eq!(receiver.index.text_epochs.encode()?, snapshot);

    let before = receiver.text_epochs(&key, b"place").unwrap();
    let updates = || BTreeMap::from([(None, PartitionDelta { corpus: delta(), ..PartitionDelta::default() })]);
    assert!(before.apply(Version(12), 299, updates(), Version(0)).is_err());
    assert!(before.apply(Version(12), 300, updates(), Version(0)).is_ok());
    Ok(())
}

#[test]
fn text_checkpoint_requires_the_positioned_source_identity_revision() -> Result<()> {
    let encoded = TextEpochs::default().encode()?;
    let mut frame = proto::TextEpochsSnapshot::decode(encoded.as_slice()).unwrap();
    assert_eq!(frame.source_identity_revision, Some(VersionId::ENCODING_REVISION));
    assert!(TextEpochs::try_decode(&encoded).is_ok());

    let without_partials = proto::TextEpochsSnapshot { owner_partials: None, ..frame.clone() };
    assert!(TextEpochs::try_decode(&without_partials.encode_to_vec()).is_err());

    frame.source_identity_revision = None;
    assert!(TextEpochs::try_decode(&frame.encode_to_vec()).is_err());
    Ok(())
}

#[test]
fn text_statistics_erase_evidence_round_trips_and_folds_at_its_bound_cut() -> Result<()> {
    use rtdb_text_epochs::epochs::SourceErase;
    use rtdb_storage_encoding::schema::Framed;

    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let before = cut(10, 100);
    let erase = cut(11, 150);
    let mut head = DbHead::genesis([1; 16]).advance(before)?;
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let place = b"here".to_vec();
    let foreign = b"there".to_vec();
    let row = |id| VersionId { iid: [id; 16], system_from: 100, version: 0, ordinal: 1 };
    let documents = (0..10).map(|id| (row(id), (None, PartitionDelta {
        corpus: CorpusDelta { documents: 1, length: 2, frequencies: BTreeMap::new() },
        ..PartitionDelta::default()
    }))).collect();
    let initial = PlaceEpochs::from_sources(before, None, documents)?;
    head.install_text_epochs(key.clone(), place.clone(), initial.clone());
    head.install_text_epochs(key.clone(), foreign.clone(), initial);
    let evidence = head.prepare_text_erase(erase, BTreeMap::from([((key.clone(), place.clone()), SourceErase {
        retired: BTreeSet::from([row(0)]), changes: BTreeMap::new(),
    })]))?;
    let section = Framed::encode(&evidence)?;
    let decoded: TextEraseCorrections = section.decode()?;
    assert_eq!(decoded, evidence);
    assert!(head.with_text_erase_corrections(decoded.clone()).is_err());
    assert!(head.advance(cut(11, 151))?.with_text_erase_corrections(decoded.clone()).is_err());
    let mut foreign_database = DbHead::genesis([2; 16]).advance(TimedCut {
        basis: Cut::new([2; 16], 11), system_time: erase.system_time,
    })?;
    foreign_database.install_text_epochs(key.clone(), place.clone(), head.text_epochs(&key, &place).unwrap().clone());
    assert!(foreign_database.with_text_erase_corrections(decoded.clone()).is_err());
    let (partitions, sources) = decoded.clone().into_transitions();
    let absent = (key.clone(), b"missing".to_vec());
    let wrong_place = TextEraseCorrections::from_transitions(
        erase,
        BTreeMap::from([(absent.clone(), partitions.into_values().next().unwrap())]),
        BTreeMap::from([(absent, sources.into_values().next().unwrap())]),
    )?;
    assert!(head.advance(erase)?.with_text_erase_corrections(wrong_place).is_err());
    let erased = head.advance(erase)?.with_text_erase_corrections(decoded.clone())?;
    assert!(erased.with_text_erase_corrections(decoded).is_err());
    let reopened = DbHead::restore(&erased.snapshots()?, &crate::catalog::roots::base_inventory())?;
    let stats = |place: &[u8]| reopened.text_epochs(&key, place).unwrap()
        .statistics(before.basis.version(), &[]).unwrap().1;
    assert_eq!((stats(&place).documents, stats(&place).length), (9, 18));
    assert_eq!((stats(&foreign).documents, stats(&foreign).length), (10, 20));
    Ok(())
}

#[test]
fn numeric_erase_replay_accepts_an_unplaced_aggregate_checkpoint() -> Result<()> {
    use rtdb_format_keys::log_record::scope::{PlaceRange};
    use rtdb_text_epochs::epochs::{SampleSubtraction, StatisticsAxis};

    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let place = b"place".to_vec();
    let mut head = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
    let epochs = PlaceEpochs::from_corpus(Version(10), CorpusDelta {
        documents: 10, length: 20, frequencies: BTreeMap::new(),
    })?;
    head.install_text_epochs(key.clone(), place.clone(), epochs);
    let erase = cut(11, 110);
    let evidence = TextEraseCorrections::new(erase, BTreeMap::from([((key.clone(), place.clone()),
        BTreeMap::from([(None, ErasePartition {
            published: vec![
                SampleSubtraction { axis: StatisticsAxis::Documents, from: Version(10), through: Version(10), count: 1 },
                SampleSubtraction { axis: StatisticsAxis::Length, from: Version(10), through: Version(10), count: 2 },
            ],
            live: PartitionDelta {
                corpus: CorpusDelta { documents: -1, length: -2, frequencies: BTreeMap::new() },
                ..PartitionDelta::default()
            },
        })]),
    )]))?;

    let staged = head.advance(erase)?;
    assert!(staged.with_owner_text_erase_corrections(1, evidence.clone()).is_err());
    let applied = staged.with_text_erase_corrections(evidence)?;
    let epochs = applied.text_epochs(&key, &place).unwrap();
    for at in [Version(10), Version(11)] {
        let (_, stats) = epochs.statistics(at, &[]).unwrap();
        assert_eq!((stats.documents, stats.length), (9, 18));
    }
    Ok(())
}

#[test]
fn text_statistics_erase_evidence_retires_historical_sources_with_same_cut_writes() -> Result<()> {
    use rtdb_index::projection::VersionId;
    use rtdb_text_epochs::epochs::SourceErase;
    use rtdb_storage_encoding::schema::Framed;

    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let version = |id, time| VersionId { iid: [id; 16], system_from: time, version: 0, ordinal: 1 };
    let erase = version(1, 100);
    let kept = version(2, 100);
    let replacement = version(1, 110);
    let inserted = version(3, 120);
    let delta = |sign, length| (None, PartitionDelta {
        corpus: CorpusDelta { documents: sign, length: sign * length, frequencies: BTreeMap::new() },
        ..PartitionDelta::default()
    });
    let seed = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([
        (erase, delta(1, 3)), (kept, delta(1, 2)),
    ]))?;
    let before = seed.apply_sources(cut(11, 110), BTreeMap::from([
        (erase, delta(-1, 3)), (replacement, delta(1, 4)),
    ]), Version(0))?;
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let place = b"place".to_vec();
    let mut head = DbHead::genesis([1; 16]).advance(cut(11, 110))?;
    head.install_text_epochs(key.clone(), place.clone(), before);
    let sources = BTreeMap::from([((key.clone(), place.clone()), SourceErase {
        retired: [erase].into_iter().collect(), changes: BTreeMap::from([(inserted, delta(1, 2))]),
    })]);
    let evidence = head.prepare_text_erase(cut(12, 120), sources)?;
    let frame = Framed::encode(&evidence)?;
    let opened: TextEraseCorrections = frame.decode()?;
    assert_eq!(opened, evidence);
    let (mut partitions, sources) = opened.into_transitions();
    partitions.get_mut(&(key.clone(), place.clone())).unwrap().get_mut(&None).unwrap().live.corpus.length += 1;
    let wrong = TextEraseCorrections::from_transitions(cut(12, 120), partitions, sources)?;
    let staged = head.advance(cut(12, 120))?;
    assert!(staged.with_text_erase_corrections(wrong).is_err());
    let applied = staged.with_text_erase_corrections(evidence)?;
    let epochs = applied.text_epochs(&key, &place).unwrap();
    let historical = epochs.statistics(Version(10), &[]).unwrap().1;
    let current = epochs.statistics(Version(12), &[]).unwrap().1;
    assert_eq!((historical.documents, historical.length), (1, 2));
    assert_eq!((current.documents, current.length), (3, 8));
    let retry = epochs.source_erasure(cut(13, 130), &SourceErase {
        retired: [erase].into_iter().collect(), changes: BTreeMap::new(),
    })?;
    assert!(retry.unwrap().is_empty());
    Ok(())
}

#[test]
fn inherited_text_erase_plans_only_the_named_sources_from_the_reflected_suffix() -> Result<()> {
    use rtdb_history::admission::SchemaAdmitted;
    use rtdb_storage_encoding::schema::Framed;
    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let table = TableRef::new("app", "docs");
    let legacy = TableRef::new("app", "legacy");
    let key = SectionKey { table: table.clone(), identity: [2; 32], generation: 1 };
    let a = VersionId { iid: [1; 16], system_from: 50, version: 0, ordinal: 1 };
    let b = VersionId { iid: [2; 16], system_from: 50, version: 0, ordinal: 1 };
    let newer = VersionId { iid: a.iid, system_from: 110, version: 0, ordinal: 3 };
    let contribution = |documents, length| (None, PartitionDelta {
        corpus: CorpusDelta { documents, length, frequencies: BTreeMap::new() },
        ..PartitionDelta::default()
    });
    let first = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([(a, contribution(1, 3))]))?;
    let left = first.apply_sources(cut(11, 110), BTreeMap::from([
        (a, contribution(-1, -3)), (newer, contribution(1, 5)),
    ]), Version(0))?;
    let inventory = crate::catalog::roots::base_inventory();
    let mut head = DbHead::genesis([1; 16]).with_ancestors([9; 16], 4, &DbHead::genesis([9; 16]))
        .advance(cut(11, 110))?.admit_schemas(
        SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID), &inventory,
    )?;
    head.install_text_epochs(key.clone(), b"left".to_vec(), left);
    head.install_text_epochs(key.clone(), b"right".to_vec(), PlaceEpochs::from_sources(cut(10, 100), None,
        BTreeMap::from([(b, contribution(1, 4))]))?);
    head.install_text_epochs(key.clone(), b"other".to_vec(), PlaceEpochs::from_sources(cut(11, 110), None,
        BTreeMap::from([(VersionId { iid: [3; 16], ..b }, contribution(1, 7))]))?);
    let rewound = PlaceEpochs::from_sources(cut(10, 100), None,
        BTreeMap::from([(VersionId { iid: [4; 16], ..b }, contribution(1, 3))]))?
        .apply_sources(cut(11, 110), BTreeMap::new(), Version(0))?
        .at_restore_cap(Version(10)).unwrap();
    assert!(!rewound.has_live_source_history());
    head.install_text_epochs(key.clone(), b"rewound".to_vec(), rewound);
    let suffix = [
        ErasedSubjects {
            t_e: Timestamp(110), version: 0,
            tables: BTreeMap::from([
                (table.clone(), BTreeMap::from([(Iid(a.iid), 2)])),
                (legacy.clone(), BTreeMap::from([(Iid(a.iid), 2)])),
            ]),
            versions: BTreeMap::from([(table.clone(), BTreeMap::from([(Iid(b.iid), BTreeSet::from([
                EraseMark { time: Timestamp(50), version: 0, ordinal: 1 },
                EraseMark { time: Timestamp(57), version: 0, ordinal: 1 },
            ]))]))]),
        },
        ErasedSubjects {
            t_e: Timestamp(49), version: 0,
            tables: BTreeMap::from([(table.clone(), BTreeMap::from([(Iid(a.iid), 1)]))]),
            versions: BTreeMap::new(),
        },
    ];
    let erases = [([9; 16], 7)];
    let plan = head.prepare_masked_text_erase(cut(20, 110), &erases, &masked_text_subjects(&suffix))?;
    assert_eq!(plan.affected_tables, BTreeSet::from([table.clone(), legacy]));
    let edits = plan.corrections.source_transitions();
    assert_eq!(edits[&(key.clone(), b"left".to_vec())].retired, BTreeSet::from([a]));
    assert_eq!(edits[&(key.clone(), b"right".to_vec())].retired, BTreeSet::from([b]));
    let section = Framed::encode(&plan.corrections)?;
    let evidence: TextEraseCorrections = section.decode()?;
    assert!(head.with_corrected_lineage_mask(Version(21), &erases, evidence.clone()).is_err());
    let reflected = head.with_corrected_lineage_mask(Version(20), &erases, evidence)?;
    assert_eq!(reflected.head(), head.head());
    assert_eq!(reflected.applied_erase_mask([9; 16]), Some(7));
    let epochs = |head: &DbHead| head.index.table_versions().clone();
    assert_eq!(epochs(&reflected).erasure, epochs(&head).erasure + 1);
    assert_eq!(epochs(&reflected), epochs(&head.record_lineage_masks(Version(20), &erases)), "a mask advances the same with evidence and without");
    let reopened = DbHead::restore(&reflected.snapshots()?, &inventory)?;
    assert!(reopened.text_epochs(&key, b"rewound").is_none());
    let stats = |at, place: &[u8]| reopened.text_epochs(&key, place).unwrap().statistics(at, &[]).unwrap().1;
    assert_eq!(stats(Version(10), b"left").documents, 0);
    assert_eq!(stats(Version(11), b"left").length, 5);
    assert_eq!(stats(Version(11), b"other").length, 7);
    assert!(reopened.text_epochs(&key, b"right").is_none(), "no row version is left there, so its name is gone");
    assert!(reopened.text_locations_of(&table, Iid(b.iid)).next().is_none());
    Ok(())
}

#[test]
fn the_name_of_a_place_leaves_the_text_statistics_with_its_last_row_version() -> Result<()> {
    use rtdb_text_epochs::epochs::SourceErase;

    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let row = |id| VersionId { iid: [id; 16], system_from: 100, version: 0, ordinal: 1 };
    let counted = || (None, PartitionDelta {
        corpus: CorpusDelta { documents: 1, length: 2, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
    });
    // The empty place is the one of a table that no column places. Its name says nothing.
    for (place, stays) in [(&b"person"[..], false), (&b""[..], true)] {
        let mut head = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
        head.install_text_epochs(key.clone(), place.to_vec(), PlaceEpochs::from_sources(cut(10, 100), None,
            BTreeMap::from([(row(1), counted()), (row(2), counted())]))?);
        for (at, id, held) in [(11, 1, true), (12, 2, stays)] {
            let erase = cut(at, 100 + at as i64);
            let evidence = head.prepare_text_erase(erase, BTreeMap::from([((key.clone(), place.to_vec()), SourceErase {
                retired: BTreeSet::from([row(id)]), changes: BTreeMap::new(),
            })]))?;
            head = head.advance(erase)?.with_text_erase_corrections(evidence)?;
            assert_eq!(head.text_epochs(&key, place).is_some(), held);
            assert_eq!(head.text_checkpoints_at(&key.table, place).next().is_some(), held);
            assert!(head.text_locations_of(&key.table, Iid(row(id).iid)).next().is_none());
        }
    }
    Ok(())
}

/// A version that an update or a delete retracted, and that compaction dropped, is named by no erase of a unit.
#[test]
fn a_retracted_row_version_does_not_keep_the_name_of_its_place() -> Result<()> {
    use rtdb_text_epochs::epochs::SourceErase;

    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let version = |at| VersionId { iid: [1; 16], system_from: at, version: 0, ordinal: 1 };
    let counted = |sign| (None, PartitionDelta {
        corpus: CorpusDelta { documents: sign, length: 2 * sign, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
    });
    let place = b"person".to_vec();
    let written = |changes| -> Result<DbHead> {
        let mut head = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
        let first = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([(version(100), counted(1))]))?;
        head = head.advance(cut(11, 110))?;
        head.install_text_epochs(key.clone(), place.clone(), first.apply_sources(cut(11, 110), changes, Version(0))?);
        Ok(head)
    };

    // The first version was replaced. The erase names the second one alone.
    let updated = written(BTreeMap::from([(version(100), counted(-1)), (version(110), counted(1))]))?;
    let erase = cut(12, 120);
    let evidence = updated.prepare_text_erase(erase, BTreeMap::from([((key.clone(), place.clone()), SourceErase {
        retired: BTreeSet::from([version(110)]), changes: BTreeMap::new(),
    })]))?;
    let erased = updated.advance(erase)?.with_text_erase_corrections(evidence)?;
    assert!(erased.text_epochs(&key, &place).is_none());
    assert!(erased.text_locations_of(&key.table, Iid([1; 16])).next().is_none());

    // The row was deleted, and no erase comes. The place leaves with the first commit past the window.
    let deleted = written(BTreeMap::from([(version(100), counted(-1))]))?;
    let window = i64::try_from(deleted.readable_window().as_micros()).unwrap();
    for (at, clock, held) in [(12, 110 + window, true), (13, 111 + window, false)] {
        let mut head = deleted.advance(cut(at, clock))?;
        // A head that was opened again knows the same resting places.
        head.index_mut().text_epochs = TextEpochs::try_decode(&deleted.index.text_epochs.encode()?)?;
        head.retire_resting_text();
        assert_eq!(head.text_epochs(&key, &place).is_some(), held);
    }
    // A place that still counts a row stays however long ago it was written.
    let mut late = updated.advance(cut(13, 111 + window))?;
    late.retire_resting_text();
    assert!(late.text_epochs(&key, &place).is_some());
    Ok(())
}

/// The place was emptied at 11 and filled again at 13. A restore to a cut between them undoes the second row.
#[test]
fn a_restore_brings_back_no_place_that_counted_nothing() -> Result<()> {
    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let version = |at| VersionId { iid: [1; 16], system_from: at, version: 0, ordinal: 1 };
    let counted = |sign| (None, PartitionDelta {
        corpus: CorpusDelta { documents: sign, length: 2 * sign, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
    });
    let refilled = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([(version(100), counted(1))]))?
        .apply_sources(cut(11, 110), BTreeMap::from([(version(100), counted(-1))]), Version(0))?
        .apply_sources(cut(13, 130), BTreeMap::from([(version(130), counted(1))]), Version(0))?;
    for (place, cap, held) in [(&b"person"[..], 10, true), (b"person", 12, false), (b"person", 13, true), (b"", 12, true)] {
        let mut head = DbHead::genesis([1; 16]).advance(cut(13, 130))?;
        head.install_text_epochs(key.clone(), place.to_vec(), refilled.clone());
        head.index_mut().text_epochs.rewind(Version(cap))?;
        assert_eq!(head.text_epochs(&key, place).is_some(), held, "{place:?} at {cap}");
        assert_eq!(head.text_locations_of(&key.table, Iid([1; 16])).next().is_some(), held);
    }
    Ok(())
}

#[test]
fn text_statistics_refuse_an_axis_checkpoint_without_sample_clocks() {
    let place = (SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 }, vec![1u8]);
    let at = Version(10);
    let partitions = BTreeMap::from([(None::<[u8; 32]>, (
        at, None::<()>, BTreeMap::from([(at, 30i128)]), BTreeMap::from([(at, 90i128)]),
        BTreeMap::<Vec<u8>, ()>::new(),
    ))]);
    let image = (None::<String>, at, at, partitions);
    let expiry = BTreeMap::from([(None::<[u8; 32]>, (
        None::<BTreeMap<i64, i128>>, BTreeMap::from([(at, Some(40i64))]),
    ))]);
    let axes = (image, expiry);
    let partitions_with_axes = codec().serialize(&BTreeMap::from([(place.clone(), axes)])).unwrap();
    let bytes = proto::TextEpochsSnapshot {
        partitions_with_axes, source_identity_revision: Some(VersionId::ENCODING_REVISION), ..Default::default()
    }.encode_to_vec();
    assert!(TextEpochs::try_decode(&bytes).is_err());
}

/// SHARD-v2 R57 §3.1, the double count: a place the giver held whole is shared with a receiver that takes rows 2 and 3 by
/// handoff and holds no set of it. The receiver's delete of moved row 2 and the giver's delete of its own row 1 each fold
/// into the deleting owner's partial; nothing is recounted, so the owners' sum is the one row left, counted once.
/// Today's bug recounted the receiver's rows (2 and 3) into a set of its own while the giver still counted them.
#[test]
fn a_shared_place_s_deletes_at_both_owners_fold_into_their_partials_and_never_count_twice() -> Result<()> {
    use rtdb_text_epochs::epochs::sum_partials;

    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let row = |id| VersionId { iid: [id; 16], system_from: 10, version: 0, ordinal: 1 };
    let document = |sign| (None, PartitionDelta {
        corpus: CorpusDelta { documents: sign, length: 4 * sign, frequencies: BTreeMap::new() },
        ..PartitionDelta::default()
    });
    let whole = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([
        (row(1), document(1)), (row(2), document(1)), (row(3), document(1)),
    ]))?;
    let mut giver = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
    giver.install_text_epochs(key.clone(), b"place".to_vec(), whole);
    let mut receiver = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
    assert!(!receiver.holds_text_partials(&key, b"place") && giver.text_partials(&key, b"place")?.len() == 1);

    receiver.fold_text_partial(&key, b"place", Version(11), &BTreeMap::from([(row(2), document(-1))]))?;
    giver.fold_text_partial(&key, b"place", Version(12), &BTreeMap::from([(row(1), document(-1))]))?;
    let receiver = receiver.advance(cut(11, 110))?;
    let giver = giver.advance(cut(12, 120))?;
    let own = |head: &DbHead| head.text_partials(&key, b"place").unwrap();
    assert_eq!(own(&receiver)[0].1.label(None).documents, -1, "the moved row's delete is a signed delta at the receiver");
    assert_eq!(own(&giver)[0].1.label(None).documents, 2, "the giver's partial is its whole set's counts less its own delete");
    assert!(giver.text_epochs(&key, b"place").unwrap().is_history(), "the giver's set stays as the published history alone");
    assert!(receiver.text_epochs(&key, b"place").is_none(), "no set is recounted at the receiver");
    assert!(giver.text_locations_of(&key.table, Iid(row(3).iid)).next().is_none(), "a history indexes no source");
    let partials: Vec<_> = own(&giver).into_iter().chain(own(&receiver)).map(|(_, partial)| partial).collect();
    let sum = sum_partials(partials.iter().map(|partial| partial.as_ref()))?;
    assert_eq!(sum[&None].corpus.documents, 1, "only row 3 is left, counted once");

    let reopened = DbHead::restore(&receiver.snapshots()?, &crate::catalog::roots::base_inventory())?;
    assert_eq!(own(&reopened)[0].1.label(None).documents, -1, "the partial register reopens from its own snapshot field");
    Ok(())
}

/// SHARD-v2 R57 §3.1 (#4): the anchor's sample is a durable record. Folding it advances the published history exactly as
/// the anchor published it; a replay from the anchor's snapshot, or a failover that reopens its stream, folds the same
/// record to the same history; a new anchor owner that took the history at handoff continues from it; and a record whose
/// fold does not reproduce the recorded history is refused.
#[test]
fn an_anchor_s_sample_record_reproduces_its_publication_on_replay_and_failover() -> Result<()> {
    use rtdb_text_epochs::epochs::sum_partials;
    use rtdb_storage_encoding::schema::Framed;

    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let documents = (0..200u8).map(|id| (VersionId { iid: [id; 16], system_from: 10, version: 0, ordinal: 1 }, (None, PartitionDelta {
        corpus: CorpusDelta { documents: 1, length: 10, frequencies: BTreeMap::new() },
        ..PartitionDelta::default()
    }))).collect();
    let whole = PlaceEpochs::from_sources(cut(10, 100), None, documents)?;
    let mut anchor = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
    anchor.install_text_epochs(key.clone(), b"place".to_vec(), whole.clone());
    anchor.fold_text_partial(&key, b"place", Version(11), &BTreeMap::new())?;
    let anchor = anchor.advance(cut(12, 120))?;
    // Another owner grew the place by 100 documents: the sum at the pinned cut is outside the band.
    let own = OwnerPartial::of_whole(&whole)?;
    let grown = (0..100u8).map(|id| (VersionId { iid: [id; 16], system_from: 11, version: 0, ordinal: 1 }, (None, PartitionDelta {
        corpus: CorpusDelta { documents: 1, length: 10, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
    }))).collect();
    let other = OwnerPartial::default().apply(Version(11), &grown)?;
    let sum = sum_partials([&own, &other])?;
    let record = anchor.text_sample(&key, b"place", cut(12, 120), sum, Vec::new())?;
    let section = Framed::encode(&record)?;
    let decoded: crate::history::TextSamplePublished = section.decode()?;
    assert_eq!(decoded, record, "the record round-trips");

    let before = DbHead::restore(&anchor.snapshots()?, &crate::catalog::roots::base_inventory())?;
    let published = anchor.fold_control(&section, 13)?;
    let replayed = before.fold_control(&section, 13)?;
    let documents = |head: &DbHead, at| head.text_epochs(&key, b"place").unwrap().statistics(Version(at), &[]).unwrap().1.documents;
    assert_eq!(documents(&published, 12), 300, "the anchor published the sum");
    assert_eq!(documents(&published, 10), 200, "an earlier sample is unchanged");
    assert_eq!(crate::history::published_digest(published.text_epochs(&key, b"place").unwrap())?, record.published);
    assert_eq!(crate::history::published_digest(replayed.text_epochs(&key, b"place").unwrap())?, record.published,
        "a replay or a failover folds the record to the same history");
    assert!(published.text_epochs(&key, b"place").unwrap().is_history());
    assert_eq!(published.text_partials(&key, b"place")?[0].1.label(None).documents, 200, "the anchor's own share stays its partial");

    let mut forged = record.clone();
    forged.published[0] ^= 1;
    assert!(anchor.fold_control(&Framed::encode(&forged)?, 13).is_err(), "a fold must reproduce the record");

    // A new anchor owner takes the history at handoff and continues from it with its next sample.
    let keep = |table: &TableRef, place: &[u8]| *table == key.table && place == b"place";
    let successor = DbHead::genesis([1; 16]).advance(cut(13, 130))?
        .with_text_histories(keep, &published.moved_text_histories(keep))?;
    let next = successor.text_sample(&key, b"place", cut(14, 140), sum_partials([&own])?, Vec::new())?;
    let continued = successor.fold_control(&Framed::encode(&next)?, 15)?;
    assert_eq!(documents(&continued, 12), 300, "the new anchor holds what the old one published");
    assert_eq!(documents(&continued, 14), 200, "and publishes its own sample after it");
    Ok(())
}

/// SHARD-v2 R57 §3.1, R51: an erase at a shared place is charged to the partial of the owner of the erased rows' cells.
/// The owner's correction is its source transition alone, with no label partition of the place; applying it retires the
/// rows' records from the owner's own partial, and a correction that names a label partition there is refused.
#[test]
fn a_shared_place_s_erase_retires_the_rows_from_the_owner_s_partial() -> Result<()> {
    use rtdb_text_epochs::epochs::SourceErase;

    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let row = |id| VersionId { iid: [id; 16], system_from: 10, version: 0, ordinal: 1 };
    let document = (None, PartitionDelta {
        corpus: CorpusDelta { documents: 1, length: 4, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
    });
    let mut owner = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
    owner.fold_text_partial(&key, b"place", Version(10), &BTreeMap::from([(row(1), document.clone()), (row(2), document)]))?;
    let sources = BTreeMap::from([((key.clone(), b"place".to_vec()), SourceErase {
        retired: [row(1)].into_iter().collect(), changes: BTreeMap::new(),
    })]);
    let evidence = owner.prepare_text_erase(cut(11, 110), sources)?;
    assert!(evidence.covers(&key, b"place"));
    let staged = owner.advance(cut(11, 110))?;
    assert!(staged.with_text_erase_corrections(evidence.clone()).is_err());
    let applied = staged.with_owner_text_erase_corrections(1, evidence)?;
    assert_eq!(applied.text_partials(&key, b"place")?[0].1.label(None).documents, 1, "the erased row left the owner's partial");
    assert!(applied.text_epochs(&key, b"place").is_none(), "no set is installed or recounted");

    let labelled = TextEraseCorrections::from_transitions(cut(11, 110), BTreeMap::from([((key.clone(), b"place".to_vec()),
        BTreeMap::from([(None, rtdb_text_epochs::epochs::ErasePartition::default())]))]), BTreeMap::from([((key.clone(), b"place".to_vec()),
        SourceErase { retired: [row(1)].into_iter().collect(), changes: BTreeMap::new() })]))?;
    assert!(staged.with_owner_text_erase_corrections(1, labelled).is_err());
    Ok(())
}

/// SHARD-v2 R57 §3.1, R51 (the signed carrier): an owner's erase at a split place owes the anchor its signed correction of the
/// samples published before it. The anchor applies it with its next sample, once per (decision, owner): the next sample
/// carries none, a record that names a settled one is refused, and the ledger and the owed set reopen from their snapshot.
/// GUESSED fixture (unrun): three one-document rows published at cut 10; the anchor is the owner.
#[test]
fn an_owner_s_erase_correction_reaches_the_anchor_s_published_history_once() -> Result<()> {
    use rtdb_text_epochs::epochs::{SourceErase, sum_partials};
    use rtdb_storage_encoding::schema::Framed;

    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let row = |id| VersionId { iid: [id; 16], system_from: 10, version: 0, ordinal: 1 };
    let document = (None, PartitionDelta {
        corpus: CorpusDelta { documents: 1, length: 4, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
    });
    let whole = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([
        (row(1), document.clone()), (row(2), document.clone()), (row(3), document),
    ]))?;
    let mut anchor = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
    anchor.install_text_epochs(key.clone(), b"place".to_vec(), whole);
    // The place came to be shared: the set stays as the published history and the partial keeps the sources.
    anchor.fold_text_partial(&key, b"place", Version(11), &BTreeMap::new())?;
    let sources = BTreeMap::from([((key.clone(), b"place".to_vec()), SourceErase {
        retired: [row(1)].into_iter().collect(), changes: BTreeMap::new(),
    })]);
    let evidence = anchor.prepare_text_erase(cut(12, 120), sources)?;
    let erased = anchor.advance(cut(12, 120))?.with_owner_text_erase_corrections(1, evidence)?;
    let owed = erased.owed_text_corrections(&key, b"place");
    assert_eq!(owed.len(), 1, "the erase owes the anchor one correction, authored by its owner");
    assert_eq!((owed[0].decision, owed[0].owner), (12, 1));
    assert!(owed[0].correction[&None].iter().any(|subtraction| subtraction.count == 1), "the erased row's document, over its sample interval");

    let documents = |head: &DbHead, at| head.text_epochs(&key, b"place").unwrap().statistics(Version(at), &[]).unwrap().1.documents;
    assert_eq!(documents(&erased, 10), 3, "the published sample still counts the erased row");
    let sum = |head: &DbHead| sum_partials(head.text_partials(&key, b"place").unwrap().iter().map(|(_, partial)| partial.as_ref()));
    let record = erased.text_sample(&key, b"place", cut(13, 130), sum(&erased)?, owed.clone())?;
    assert_eq!(record.corrections.len(), 1);
    let decoded: crate::history::TextSamplePublished = Framed::encode(&record)?.decode()?;
    assert_eq!(decoded, record, "the record carries its corrections");
    let published = erased.advance(cut(13, 130))?.fold_control(&Framed::encode(&record)?, 14)?;
    assert_eq!(documents(&published, 10), 2, "the correction subtracted the erased row from the sample it was published in");
    assert!(published.text_correction_settled(&key, b"place", 12, 1));

    let again = published.text_sample(&key, b"place", cut(15, 150), sum(&published)?, owed)?;
    assert!(again.corrections.is_empty(), "a correction the ledger holds is applied once, though the owner still shows it owed");
    let mut replayed = record.clone();
    replayed.sample = cut(15, 150);
    assert!(published.fold_control(&Framed::encode(&replayed)?, 16).is_err(), "a settled correction is never applied again");

    let reopened = DbHead::restore(&published.snapshots()?, &crate::catalog::roots::base_inventory())?;
    assert!(reopened.text_correction_settled(&key, b"place", 12, 1), "the settle-once ledger is durable");
    assert_eq!(reopened.owed_text_corrections(&key, b"place").len(), 1, "what is owed is durable");
    Ok(())
}

/// SHARD-v2 R57 §3.1, R51: an inherited mask erases a row of a split place from the partial of the owner that holds its
/// record, never from another owner's or from the place's history, and the erase is owed to the anchor as a signed
/// correction like any other. GUESSED fixture (unrun): the head stands in for a placed owner, whose fold takes its shard
/// as `owner`; the partial of row `a` is at the owner that folds the mask.
#[test]
fn an_inherited_mask_at_a_split_place_goes_through_the_owner_s_partial_and_is_owed_to_the_anchor() -> Result<()> {
    use rtdb_fold_core::erasure::ErasedSubjects;
    use rtdb_history::admission::SchemaAdmitted;

    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let table = TableRef::new("app", "docs");
    let key = SectionKey { table: table.clone(), identity: [3; 32], generation: 2 };
    let a = VersionId { iid: [1; 16], system_from: 50, version: 0, ordinal: 1 };
    let b = VersionId { iid: [2; 16], system_from: 50, version: 0, ordinal: 1 };
    let contribution = |documents, length| (None, PartitionDelta {
        corpus: CorpusDelta { documents, length, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
    });
    let inventory = crate::catalog::roots::base_inventory();
    let mut head = DbHead::genesis([1; 16]).advance(cut(11, 110))?.admit_schemas(
        SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID), &inventory,
    )?;
    head.fold_text_partial(&key, b"split", Version(10), &BTreeMap::from([(a, contribution(1, 3)), (b, contribution(1, 4))]))?;
    let suffix = [ErasedSubjects {
        t_e: Timestamp(110), version: 0,
        tables: BTreeMap::from([(table.clone(), BTreeMap::from([(Iid(a.iid), 2)]))]),
        versions: BTreeMap::new(),
    }];
    let erases = [([9; 16], 7)];
    let plan = head.prepare_masked_text_erase(cut(20, 110), &erases, &masked_text_subjects(&suffix))?;
    let edits = plan.corrections.source_transitions();
    assert_eq!(edits[&(key.clone(), b"split".to_vec())].retired, BTreeSet::from([a]), "the owner's partial holds the row's record");
    assert!(plan.corrections.covers(&key, b"split"));

    let section = rtdb_storage_encoding::schema::Framed::encode(&plan.corrections)?;
    let evidence: TextEraseCorrections = section.decode()?;
    assert!(head.fold_corrected_lineage_mask(Version(20), &erases, evidence.clone(), None).is_err(),
        "a partial is only ever corrected as a shard's");
    let reflected = head.fold_corrected_lineage_mask(Version(20), &erases, evidence, Some(3))?;
    assert_eq!(reflected.applied_erase_mask([9; 16]), Some(7));
    assert_eq!(reflected.text_partials(&key, b"split")?[0].1.label(None).documents, 1, "the erased row left the owner's partial");
    let owed = reflected.owed_text_corrections(&key, b"split");
    assert_eq!(owed.iter().map(|owed| (owed.decision, owed.owner)).collect::<Vec<_>>(), vec![(20, 3)], "owed to the anchor, by owner 3");
    Ok(())
}

#[test]
fn text_retirement_distinguishes_tied_sources_on_diverged_histories() {
    let (root, parent, child) = ([1; 16], [2; 16], [3; 16]);
    let root_head = DbHead::genesis(root);
    let parent_head = DbHead::genesis(parent).with_ancestors(root, 4, &root_head);
    let child_head = DbHead::genesis(child).with_ancestors(parent, 5, &parent_head);
    let applying = child_head.record_lineage_masks(Version(7), &[(root, 9), (parent, 9)]);
    let source = |version| VersionId { iid: [1; 16], system_from: 100, version, ordinal: 1 };
    let epoch = |version| EraseMark { time: Timestamp(100), version, ordinal: 1 };
    let held = [source(4), source(5), source(6), source(7)];
    let exact = InheritedEraseMarks { through: None, exact: BTreeSet::from([epoch(4), epoch(5), epoch(6)]) };
    assert_eq!(exact.retired(&applying, root, &held), BTreeSet::from([source(4)]));
    assert_eq!(exact.retired(&applying, parent, &held), BTreeSet::from([source(4), source(5)]));
    let whole = InheritedEraseMarks { through: Some(epoch(9)), exact: BTreeSet::new() };
    assert_eq!(whole.retired(&applying, root, &held), BTreeSet::from([source(4), source(5), source(6)]));
}

/// SHARD-v2 R57 §3.1: a place born split holds no set and so no history to sample. Its anchor starts the history empty at
/// the cut below its first sample and advances it by that sample, as any later one: the record reproduces on a replay, a
/// forged digest is refused, and the history is the published one (no source records). GUESSED fixture (unrun): the owner of
/// the anchor cell holds the only partial, two one-document rows, and the table has no visibility.
#[test]
fn a_place_born_split_publishes_on_its_first_sample() -> Result<()> {
    use rtdb_text_epochs::epochs::sum_partials;
    use rtdb_storage_encoding::schema::Framed;

    let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
    let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
    let row = |id| VersionId { iid: [id; 16], system_from: 10, version: 0, ordinal: 1 };
    let document = (None, PartitionDelta {
        corpus: CorpusDelta { documents: 1, length: 4, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
    });
    let mut anchor = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
    anchor.fold_text_partial(&key, b"place", Version(10), &BTreeMap::from([(row(1), document.clone()), (row(2), document)]))?;
    assert!(anchor.text_epochs(&key, b"place").is_none(), "born split: no set and no history yet");
    assert!(anchor.text_partial_places().contains(&(key.clone(), b"place".to_vec())), "the owners' partials name the place");

    let sum = sum_partials(anchor.text_partials(&key, b"place")?.iter().map(|(_, partial)| partial.as_ref()))?;
    let record = anchor.text_sample(&key, b"place", cut(12, 120), sum.clone(), Vec::new())?;
    let section = Framed::encode(&record)?;
    let before = DbHead::restore(&anchor.snapshots()?, &crate::catalog::roots::base_inventory())?;
    let published = anchor.fold_control(&section, 13)?;
    let replayed = before.fold_control(&section, 13)?;
    let history = published.text_epochs(&key, b"place").expect("the first sample published a history");
    assert!(history.is_history(), "a history holds no source records");
    assert_eq!(history.statistics(Version(12), &[]).unwrap().1.documents, 2);
    assert_eq!(history.statistics(Version(12), &[]).unwrap().1.length, 8);
    assert_eq!(crate::history::published_digest(history)?, record.published);
    assert_eq!(crate::history::published_digest(replayed.text_epochs(&key, b"place").unwrap())?, record.published,
        "a replay folds the record to the same history, from the record alone");
    assert_eq!(published.text_partials(&key, b"place")?[0].1.label(None).documents, 2, "the owner's share stays its partial");

    let mut forged = record.clone();
    forged.published[0] ^= 1;
    assert!(anchor.fold_control(&Framed::encode(&forged)?, 13).is_err(), "a fold must reproduce the record");

    // The next sample advances the history it started, and starts none again.
    let later = published.text_sample(&key, b"place", cut(14, 140), sum, Vec::new())?;
    assert!(published.fold_control(&Framed::encode(&later)?, 15).is_ok());
    Ok(())
}

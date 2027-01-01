use super::*;
use rtdb_storage_encoding::schema::{Framed, SchemaId};

fn initial<R: RegisterSet<IndexHead>>(rest: R) -> Head<R> {
    Head::new(TimedCut { basis: Cut::new([1; 16], 0), system_time: Timestamp(10) }, rest).unwrap()
}

#[test]
fn an_unclaimed_section_refuses_the_whole_generation() {
    let head = initial(());
    let mut inventory = SchemaInventory::default();
    inventory.add::<Entry>().unwrap();
    let admission = head.index.admitted().admissions(&inventory).unwrap().unwrap();
    let entry = Entry::new(vec![
        Framed::encode(&admission).unwrap(),
        Section::from_parts("rtdb.test.Unclaimed".into(), SchemaId([1; 32]), Vec::new()),
    ]).unwrap();
    assert_eq!(head.fold(Cut::new([1; 16], 1), None, None, &entry, &inventory).unwrap_err().code.name, "rtdb.history/invalid-fold");
    assert!(head.index.admitted().schemas().next().is_none());
    assert_eq!(head.index.cut().basis, Cut::new([1; 16], 0));
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SeesAdmission(bool);

impl Register<IndexHead> for SeesAdmission {
    const FAMILIES: &'static [&'static str] = &[Entry::NAME];
    const SNAPSHOT: &'static str = "rtdb.test.SeenAdmission";

    fn fold(&self, _: &Section, index: &IndexHead) -> Result<Self> {
        Ok(Self(index.admitted().schemas().any(|(family, id)| family == Entry::NAME && id == Entry::ID)))
    }

    fn snapshot(&self, _: &IndexHead) -> Result<Section> {
        Ok(Section::from_parts(Self::SNAPSHOT.into(), Entry::ID, vec![u8::from(self.0)]))
    }

    fn restore(snapshot: &Section, _: &IndexHead) -> Result<Self> {
        match snapshot.bytes() {
            [0] => Ok(Self(false)),
            [1] => Ok(Self(true)),
            _ => Err(invalid("Invalid test snapshot")),
        }
    }
}

#[test]
fn host_registers_see_the_index_folds_of_the_same_entry() {
    let head = initial((SeesAdmission(false),));
    let mut inventory = SchemaInventory::default();
    inventory.add::<Entry>().unwrap();
    let admission = head.index.admitted().admissions(&inventory).unwrap().unwrap();
    let entry = Entry::new(vec![
        Framed::encode(&Entry::default()).unwrap(),
        Framed::encode(&admission).unwrap(),
    ]).unwrap();
    let folded = head.fold(Cut::new([1; 16], 1), None, None, &entry, &inventory).unwrap();
    assert_eq!(folded.rest(), &(SeesAdmission(true),));
    assert_eq!(head.rest(), &(SeesAdmission(false),));
    let snapshots = folded.snapshots().unwrap();
    let restored = Head::<(SeesAdmission,)>::restore_base(&snapshots, &inventory).unwrap();
    assert_eq!(restored.rest(), folded.rest());
}

#[tokio::test]
async fn a_beacon_advances_the_reader_generation_without_advancing_time() {
    let mut watch = HeadWatch::new(initial(()));
    let reader = watch.reader();
    let cut = Cut::new([1; 16], 1);
    let folded = watch.head().fold(cut, None, None, &Entry::default(), &SchemaInventory::default()).unwrap();
    let waiting = reader.wait_for_cut(cut);
    futures::pin_mut!(waiting);
    assert!(futures::poll!(&mut waiting).is_pending());
    watch.publish(folded).unwrap();
    let (reached, index) = waiting.await.unwrap();
    assert_eq!(reached, TimedCut { basis: cut, system_time: Timestamp(10) });
    assert_eq!(index.cut(), reached);
}

#[test]
fn index_head_folds_materialization_and_retention_sections() {
    let head = initial(());
    let inventory = crate::catalog::roots::base_inventory();
    let settlement = Entry::new(vec![
        Framed::encode(&ForkMaterialized { at: rtdb_storage_encoding::coord::Version(5) }).unwrap(),
    ]).unwrap();
    let settled = head.fold(Cut::new([1; 16], 2), None, None, &settlement, &inventory).unwrap();
    assert!(settled.index().fork_caps().is_empty());

    let retention = Entry::new(vec![
        Framed::encode(&HistoryWindow { micros: 60_000_000 }).unwrap(),
        Framed::encode(&HistoryPin {
            name: "nightly".into(), time: 10, expires: 100, after: None, original_at: None, cursor_started: None, class: rtdb_history::history_pin::PinClass::Read,
            settling: None, account: None,
        }).unwrap(),
        Framed::encode(&Punctured {
            issuer: rtdb_storage_encoding::coord::DatabaseId([1; 16]), erase: rtdb_storage_encoding::coord::Version(2),
        }).unwrap(),
    ]).unwrap();
    let after_retention = settled.fold(Cut::new([1; 16], 3), None, None, &retention, &inventory).unwrap();
    assert_eq!(after_retention.index().history_window(), std::time::Duration::from_micros(60_000_000));
    assert_eq!(after_retention.index().history_pin("nightly").map(|pin| pin.time), Some(Timestamp(10)));
    assert_eq!(after_retention.index().catalog().punctured().len(), 1);

    let drop_pin = Entry::new(vec![
        Framed::encode(&HistoryPinReleased { name: "nightly".into() }).unwrap(),
    ]).unwrap();
    let after_drop = after_retention.fold(Cut::new([1; 16], 4), None, None, &drop_pin, &inventory).unwrap();
    assert!(after_drop.index().history_pin("nightly").is_none());
}

#[test]
fn db_head_folds_index_and_host_registers_and_round_trips_protobuf_snapshots() {
    let inventory = crate::catalog::roots::base_inventory();
    let initial = DbHead::new(
        TimedCut { basis: Cut::new([1; 16], 0), system_time: Timestamp(10) },
        HostRegisters::default(),
    ).unwrap();
    let admission = initial.index().admitted().admissions(&inventory).unwrap().unwrap();
    let census = crate::sections::CensusSnapshot {
        entries: vec![crate::sections::PersistedCensus { shard: HOME_OWNER, digest: [7; 32] }],
    };
    let entry = Entry::new(vec![
        Framed::encode(&admission).unwrap(),
        Framed::encode(&HistoryWindow { micros: 120_000_000 }).unwrap(),
        Framed::encode(&census).unwrap(),
    ]).unwrap();
    let folded = initial.fold(Cut::new([1; 16], 1), None, None, &entry, &inventory).unwrap();
    assert_eq!(folded.index().history_window(), std::time::Duration::from_micros(120_000_000));
    assert_eq!(folded.rest().0.persisted(), census.entries.as_slice());
    let mut recounted = crate::census::CensusFold::empty();
    recounted.advance_at(Timestamp(5), Timestamp(7)).unwrap();
    let folded = folded.with_census_fold(recounted);
    assert_eq!(folded.index().live().moment_time(), Timestamp(7));

    let snapshots = folded.snapshots().unwrap();
    let restored = DbHead::restore(&snapshots, &inventory).unwrap();
    assert_eq!(restored.index().history_window(), folded.index().history_window());
    assert_eq!(restored.index().live(), folded.index().live());
    assert_eq!(restored.rest(), folded.rest());

    let tx = Entry::single(&TxBatch { record: Default::default(), objects: Vec::new() }).unwrap();
    assert_eq!(restored.fold(Cut::new([1; 16], 2), None, None, &tx, &inventory).unwrap_err().code.name, "rtdb.history/invalid-fold");
    assert!(restored.fold(Cut::new([1; 16], 2), Some(Timestamp(25)), None, &tx, &inventory).is_err());
    let committed = restored.fold(Cut::new([1; 16], 2), Some(Timestamp(25)), None, &Entry::default(), &inventory).unwrap();
    assert_eq!(committed.index().cut(), TimedCut { basis: Cut::new([1; 16], 2), system_time: Timestamp(25) });
}

/// Every erase by unit reads a capped file of unit index entries whole. Its rows' table has a unit filter, and before any
/// restore no version is undone.
#[test]
fn only_a_restore_puts_the_caps_of_unit_index_entries_before_compaction() {
    let name = rtdb_schema::model::TableName::new("app", "docs").unwrap();
    let (rows, units) = (name.table_ref(), rtdb_typed_index::seek::Index::Units.of(&name));
    let head = DbHead::genesis([1; 16]).advance(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) }).unwrap();
    assert!(!head.uncaps_first(&units));
    let restored = head.restored(Restore {
        position: 3, cap: Timestamp(300), marker_commit: Some(Timestamp(1_000)), at: 10, through: 9, root: [9; 32],
        scope_change: None, previous_marker: None,
    }).unwrap();
    assert!(restored.uncaps_first(&units));
    assert!(!restored.uncaps_first(&rows));
}

#[test]
fn genesis_has_no_floor_and_accepts_a_first_witness_before_the_epoch() {
    let head = DbHead::genesis([1; 16]);
    assert_eq!(head.index().witnessed_lo(), None);
    assert_eq!(head.witnessed(Timestamp(-1)).index().witnessed_lo(), Some(Timestamp(-1)));
}

#[test]
fn index_head_folds_a_restore_as_the_installed_fold_does_and_snapshots_every_register() {
    let inventory = crate::catalog::roots::base_inventory();
    let head = initial(()).fold(Cut::new([1; 16], 9), Some(Timestamp(900)), Some(Timestamp(800)), &Entry::default(), &inventory).unwrap();
    let restore = Restored {
        cap: 300, marker_commit_micros: 1_000,
        position: rtdb_storage_encoding::coord::Version(3),
        at: rtdb_storage_encoding::coord::Lsn(9),
        root: [9; 32],

        scope_change: None,
        previous_marker: None,
    };
    let restored = Entry::single(&restore).unwrap();
    let folded = head.fold(Cut::new([1; 16], 10), None, None, &restored, &inventory).unwrap();

    let installed = DbHead::genesis([1; 16])
        .advance(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) }).unwrap()
        .restored(Restore {
            position: 3, cap: Timestamp(300), marker_commit: Some(Timestamp(1_000)), at: 10, through: 9, root: [9; 32],
            scope_change: None, previous_marker: None,
        }).unwrap();
    assert_eq!(folded.index().fork_caps(), installed.fork_caps());
    assert_eq!(folded.index().restores(), installed.restores());
    assert_eq!(folded.index().last_restore_marker(), Some(10));
    assert_eq!(folded.index().witnessed_lo(), Some(Timestamp(800)));

    let snapshots = folded.snapshots().unwrap();
    let prior = head.snapshots().unwrap();
    let shortened = Entry::new(snapshots.sections().iter().map(|section| {
        if section.family() == Lineage::NAME { prior.section(Lineage::NAME).unwrap().clone() }
        else { section.clone() }
    }).collect()).unwrap();
    assert!(Head::<()>::restore_base(&shortened, &inventory).is_err());
    let restored_head = Head::<()>::restore_base(&snapshots, &inventory).unwrap();
    assert_eq!(restored_head.index().fork_caps(), folded.index().fork_caps());
    assert_eq!(restored_head.index().restores(), folded.index().restores());
    assert_eq!(restored_head.index().witnessed_lo(), Some(Timestamp(800)));
    assert_eq!(restored_head.snapshots().unwrap(), snapshots);

    let next = Restored { at: rtdb_storage_encoding::coord::Lsn(10), marker_commit_micros: 1_100, ..restore };
    let cut = Cut::new([1; 16], 11);
    let unlinked = Entry::single(&next).unwrap();
    let replayed = folded.fold(cut, None, None, &unlinked, &inventory).unwrap_err();
    assert_eq!(replayed.code, crate::errors::RESTORE_CHAIN, "a second restore must name the first as its predecessor");
    let linked = Entry::single(&Restored { previous_marker: Some(Version(10)), ..next }).unwrap();
    assert_eq!(folded.fold(cut, None, None, &linked, &inventory).unwrap().index().last_restore_marker(), Some(11));
}

#[test]
fn index_head_folds_a_transaction_s_definitions_then_its_scoped_hold_at_the_entry_s_cut() {
    use rtdb_fold_contract::scoped_hold::{ExpiresAt, HoldFloor, HoldRequest, PublicationAddress, PublicationRow, WrittenAt};
    let inventory = crate::catalog::roots::base_inventory();
    let table = TableRef::new("public", "docs");
    let definition = BranchTable { erasable: true, ..BranchTable::default() };
    let request = HoldRequest {
        id: [4; 16], owner: [5; 32], basis: Cut::new([1; 16], 0), valid_at: Timestamp(1), expires_at: ExpiresAt(Timestamp(500)),
        publication: PublicationRow { table: table.clone(), id: rtdb_storage_encoding::id::EntityId::String("p".into()) },
        publication_written: WrittenAt(Cut::new([1; 16], 0)),
    };
    let address = PublicationAddress { table: 3, iid: rtdb_storage_encoding::id::Iid([6; 16]) };
    let entry = Entry::new(vec![
        Framed::encode(&TableDefinitions { floor: Timestamp::MIN, defines: vec![(table.clone(), definition.clone())] }).unwrap(),
        Framed::encode(&ScopedHoldEdit {
            observed_at: Timestamp(20), floor: HoldFloor(Timestamp(5)), change: HoldChange::Retain { request, address },
        }).unwrap(),
    ]).unwrap();
    let folded = initial(()).fold(Cut::new([1; 16], 1), Some(Timestamp(20)), None, &entry, &inventory).unwrap();
    assert_eq!(folded.index().table(&table), Some(&definition));
    assert_eq!(folded.index().defined_at(&table), Some(Cut::new([1; 16], 1)));
    assert_eq!(folded.index().scoped_hold([4; 16], [5; 32]).map(|hold| hold.publication), Some(address));
    assert_eq!(folded.index().oldest_scoped_hold_floor(), Some(Timestamp(5)));

    let release = Entry::single(&ScopedHoldEdit {
        observed_at: Timestamp(30), floor: HoldFloor(Timestamp(5)), change: HoldChange::Release { id: [4; 16], owner: [5; 32] },
    }).unwrap();
    let released = folded.fold(Cut::new([1; 16], 2), Some(Timestamp(30)), None, &release, &inventory).unwrap();
    assert!(released.index().scoped_hold([4; 16], [5; 32]).is_none());
    assert_eq!(released.index().table(&table), Some(&definition));
}

#[test]
fn a_restored_head_refuses_a_missing_register_snapshot() {
    let inventory = crate::catalog::roots::base_inventory();
    let head = initial(());
    let snapshots = head.snapshots().unwrap();
    let without_lineage = Entry::new(snapshots.sections().iter()
        .filter(|section| section.family() != Lineage::NAME).cloned().collect()).unwrap();
    assert_eq!(Head::<()>::restore_base(&without_lineage, &inventory).unwrap_err().code.name, "rtdb.history/invalid-fold");
    let without_cut = Entry::new(snapshots.sections().iter()
        .filter(|section| section.family() != HeadCut::NAME).cloned().collect()).unwrap();
    assert_eq!(Head::<()>::restore_base(&without_cut, &inventory).unwrap_err().code.name, "rtdb.history/invalid-fold");
}

#[test]
fn a_reopened_head_rejects_another_witness_at_the_same_transaction_cut() -> Result<()> {
    let inventory = crate::catalog::roots::base_inventory();
    let head = DbHead::genesis([1; 16]).advance(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) })?;
    let reached = head.witnessed(Timestamp(950)).snapshots()?;
    let reopened = DbHead::restore(&reached, &inventory)?;
    assert_eq!(reopened.effective_retry_floor(), Some(Timestamp(950)));
    assert_eq!(reopened.head(), head.head());
    for other in [head.snapshots()?, head.witnessed(Timestamp(949)).snapshots()?, head.witnessed(Timestamp(951)).snapshots()?] {
        let replaced = Entry::new(reached.sections().iter().map(|section| {
            if section.family() == HeadWitness::NAME { other.section(HeadWitness::NAME).unwrap().clone() }
            else { section.clone() }
        }).collect())?;
        assert_eq!(DbHead::restore(&replaced, &inventory).unwrap_err().code, crate::errors::INVALID_FOLD);
    }
    Ok(())
}

#[test]
fn a_same_cut_empty_erase_register_cannot_replace_the_recorded_one() -> Result<()> {
    let inventory = crate::catalog::roots::base_inventory();
    let head = DbHead::genesis([1; 16]).advance(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) })?;
    let absent = head.snapshots()?;
    let present = head.record_erase(Timestamp(2000))?.snapshots()?;
    let restored = DbHead::restore(&present, &inventory)?;
    assert_eq!(restored.erasure().erases_above(8)?, vec![(9, Timestamp(900))]);
    let replaced = Entry::new(present.sections().iter().map(|section| {
        if section.family() == Erasure::NAME { absent.section(Erasure::NAME).unwrap().clone() }
        else { section.clone() }
    }).collect())?;
    assert_eq!(DbHead::restore(&replaced, &inventory).unwrap_err().code, crate::errors::INVALID_FOLD);
    Ok(())
}

#[test]
fn a_restored_head_stands_at_the_cut_its_snapshots_record() {
    let inventory = crate::catalog::roots::base_inventory();
    let head = initial(()).fold(Cut::new([1; 16], 9), Some(Timestamp(900)), None, &Entry::default(), &inventory).unwrap();
    let restored = Head::<()>::restore_base(&head.snapshots().unwrap(), &inventory).unwrap();
    assert_eq!(restored.index().cut(), TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) });
}

#[test]
fn a_db_head_with_no_placement_map_snapshots_no_placement_and_restores_absent() {
    let inventory = crate::catalog::roots::base_inventory();
    let head = DbHead::new(TimedCut { basis: Cut::new([1; 16], 0), system_time: Timestamp(10) }, HostRegisters::default()).unwrap();
    let snapshots = head.snapshots().unwrap();
}

#[test]
fn a_single_log_checkpoints_a_reservation_without_a_placement() {
    use rtdb_format_keys::log_record::reservation::ReservationEvent;
    use rtdb_read::filter::{Predicate, ValidSelect};
    use rtdb_tx_contract::reservation::ticket::ConflictId;
    use rtdb_tx_contract::reservation::Footprint;
    use rtdb_schema::model::TableName;

    let head = DbHead::new(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(10) }, HostRegisters::default()).unwrap();
    let footprint = Footprint::encode_all(&[Footprint::Predicate(Predicate {
        table: TableName::new("app", "events").unwrap(),
        partition_in: [b"one".to_vec()].into(),
        partition_prefixes: Default::default(),
        valid: ValidSelect::All,
        filter: None,
    })]).unwrap();
    let redeemed = ReservationRecord { sequence: 12, event: ReservationEvent::Redeemed {
        principal: [1; 32], lapse: 90, footprint,
        predecessor: 8, attempt: [3; 32], lease_micros: 80,
    } };
    let held = head.fold_reservation(&redeemed).unwrap();
    assert!(!held.placed());
    let inventory = crate::catalog::roots::base_inventory();
    let reopened = DbHead::restore(&held.snapshots().unwrap(), &inventory).unwrap();
    let reservations = reopened.reservation_register();
    assert!(!reopened.placed());
    let (sequence, live) = reservations.live_turns(Timestamp(20), 0).next().unwrap();
    assert_eq!((sequence, live.principal, live.lapse), (12, [1; 32], 90));

    let ended = reopened.fold_reservation(
        &ReservationRecord { sequence: 12, event: ReservationEvent::Ended },
    ).unwrap();
    let restored = DbHead::restore(&ended.snapshots().unwrap(), &inventory).unwrap();
    let reservations = restored.reservation_register();
    assert_eq!(reservations.issued_floor(), 12);
    assert_eq!(reservations.reservations().count(), 0);
    assert_eq!(reservations.reservation_redemption(ConflictId { predecessor: 8, attempt: [3; 32] }).unwrap().lease_micros, 80);
}

#[test]
fn a_pin_past_the_register_cap_refuses_capacity_and_keeps_the_head() {
    let inventory = crate::catalog::roots::base_inventory();
    let limits = HeadLimits { pins: rtdb_history::history_pin::PinLimits { read: 1, durable: 1, system: 1 }, ..HeadLimits::default() };
    let head = initial(()).with_limits(limits).unwrap();
    let pin = |name: &str| Framed::encode(&HistoryPin { name: name.into(), time: 10, expires: 100, after: None, original_at: None, cursor_started: None, class: rtdb_history::history_pin::PinClass::Read, settling: None, account: None })
        .unwrap();
    let one = head.fold(Cut::new([1; 16], 1), None, None, &Entry::new(vec![pin("a")]).unwrap(), &inventory).unwrap();
    let refused = one.fold(Cut::new([1; 16], 2), None, None, &Entry::new(vec![pin("b")]).unwrap(), &inventory).unwrap_err();
    assert_eq!(refused.limit(), Some(rtdb_value::error::LimitKind::PinCount));
    assert_eq!(rtdb_history::history_pin::refused_class(&refused), Some(rtdb_history::history_pin::PinClass::Read));
    assert!(one.index().history_pin("b").is_none());
}

#[test]
fn a_raised_floor_folds_as_a_control_section_survives_the_register_snapshot_and_never_falls() {
    let raise = |position, time| control_section(&HistoryFloorRaised { position: rtdb_storage_encoding::coord::Version(position), time });
    assert!(SectionFamily::HistoryFloorRaised.is_control());
    let cut = TimedCut { basis: Cut::new([1; 16], 7), system_time: Timestamp(70) };
    let head = DbHead::genesis([1; 16]).advance(cut).unwrap().fold_control(&raise(5, 50), 7).unwrap();
    assert_eq!(head.raised_floor(), Some(RaisedFloor { position: 5, time: Timestamp(50) }));
    assert_eq!(head.fold_control(&raise(4, 60), 8).unwrap_err().code.name, crate::errors::HISTORY_FLOOR_LOWERED.name);
    let restored = DbHead::restore(&head.snapshots().unwrap(), &crate::catalog::roots::base_inventory()).unwrap();
    assert_eq!(restored.raised_floor(), head.raised_floor(), "a root image carries the raised floor");
}

/// A head whose writer signs its row addresses.
fn signing(inventory: &SchemaInventory) -> Head<()> {
    let admission = SchemaAdmitted::from_single(RowAddresses::NAME, RowAddresses::ID);
    initial(()).fold(Cut::new([1; 16], 1), None, None, &Entry::single(&admission).unwrap(), inventory).unwrap()
}

#[test]
fn signed_row_addresses_survive_checkpoint_without_the_entry_and_trim_below_the_floor() {
    use crate::sections::RowAddress;
    use rtdb_storage_encoding::{coord::Version};
    use rtdb_domain::cell::Cell;

    let inventory = crate::catalog::roots::base_inventory();
    let address = RowAddress {
        table: TableRef::new("public", "notes"), cell: Cell::At(9), owner: 2, governed: true,
    };
    let record = |at, key| RowAddresses::from_writer([1; 16], Version(at), vec![(address.clone(), [key; 32])]).unwrap();
    let fold = |head: &Head<()>, at, record: &RowAddresses| {
        let entry = Entry::single(record).unwrap();
        head.fold(Cut::new([1; 16], at), Some(Timestamp(20)), None, &entry, &inventory)
    };
    assert!(fold(&initial(()), 3, &record(3, 5)).is_err(), "no commit signs before the schema is admitted");
    let head = signing(&inventory);
    assert!(fold(&head, 4, &record(3, 5)).is_err());
    let head = fold(&head, 3, &record(3, 5)).unwrap();
    let head = fold(&head, 4, &record(4, 9)).unwrap();
    let snapshots = head.snapshots().unwrap();
    let checkpoint = Head::<()>::restore_base(&snapshots, &inventory).unwrap();
    assert_eq!(checkpoint.index().row_addresses(Version(1)..=Version(4)).cloned().collect::<Vec<_>>(),
        vec![record(3, 5), record(4, 9)]);

    let raise = Entry::single(&HistoryFloorRaised { position: Version(4), time: 20 }).unwrap();
    let head = checkpoint.fold(Cut::new([1; 16], 5), None, None, &raise, &inventory).unwrap();
    let checkpoint = Head::<()>::restore_base(&head.snapshots().unwrap(), &inventory).unwrap();
    assert_eq!(checkpoint.index().row_addresses(Version(1)..=Version(5)).cloned().collect::<Vec<_>>(), vec![record(4, 9)]);
}

#[test]
fn local_event_slots_survive_a_checkpoint_with_no_rows_or_log_entries() {
    use crate::sections::RowSlot;
    use rtdb_storage_encoding::coord::Version;

    let inventory = crate::catalog::roots::base_inventory();
    let table = TableRef::new("public", "notes");
    let slots = vec![
        RowSlot { table: table.clone(), writer_receipt: [2; 32] },
        RowSlot { table, writer_receipt: [7; 32] },
    ];
    let record = RowAddresses::from_local_slots([1; 16], Version(3), slots.clone()).unwrap();
    let head = signing(&inventory).fold(Cut::new([1; 16], 3), Some(Timestamp(20)), None, &Entry::single(&record).unwrap(), &inventory).unwrap();
    let restored = Head::<()>::restore_base(&head.snapshots().unwrap(), &inventory).unwrap();
    let retained = restored.index().row_addresses(Version(3)..=Version(3)).next().unwrap();
    assert_eq!(retained.local_slots(), Some(slots.as_slice()));
    assert!(retained.rows().is_empty());
    assert!(retained.positioned_rows().is_none());
}

#[test]
fn the_index_head_readers_answer_as_the_installed_fold_meta_does() {
    let inventory = crate::catalog::roots::base_inventory();
    let window = Entry::single(&HistoryWindow { micros: 60_000_000 }).unwrap();
    let head = initial(()).fold(Cut::new([1; 16], 9), Some(Timestamp(900)), Some(Timestamp(800)), &window, &inventory).unwrap();
    let restored = Entry::single(&Restored {
        cap: 300, marker_commit_micros: 1_000, position: rtdb_storage_encoding::coord::Version(3), at: rtdb_storage_encoding::coord::Lsn(9), root: [9; 32],

        scope_change: None, previous_marker: None,
    }).unwrap();
    let folded = head.fold(Cut::new([1; 16], 10), None, None, &restored, &inventory).unwrap();
    let installed = DbHead::genesis([1; 16])
        .fold_control(&control_section(&HistoryWindow { micros: 60_000_000 }), 9).unwrap()
        .advance(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) }).unwrap()
        .restored(Restore {
            position: 3, cap: Timestamp(300), marker_commit: Some(Timestamp(1_000)), at: 10, through: 9, root: [9; 32],
            scope_change: None, previous_marker: None,
        }).unwrap();
    let index = folded.index();
    assert_eq!(index.retention.readable_window(), installed.readable_window());
    assert_eq!(index.lineage.restore_coverage(0), installed.restore_coverage(0));
    assert_eq!(index.lineage.feed_restore(3), installed.feed_restore(3));
    assert_eq!(index.lineage.check_feed_resume(5).map_err(|refusal| refusal.code), installed.check_feed_resume(5).map_err(|refusal| refusal.code));
    assert_eq!(index.lineage_id(), installed.lineage_id());
    assert_eq!(index.inherited_cap(rtdb_storage_encoding::coord::Version(4)), installed.inherited_cap(rtdb_storage_encoding::coord::Version(4)));
    assert!(index.require_applied(Cut::new([1; 16], 10)).is_ok());
    assert_eq!(index.require_applied(Cut::new([1; 16], 11)).unwrap_err().code.name, "rtdb/unknown-basis");
    assert_eq!(index.require_applied(Cut::new([2; 16], 1)).unwrap_err().code.name, "rtdb/foreign-basis");
}

#[test]
fn absent_grouped_expiry_carries_restores_while_empty_encoded_section_is_refused() {
    let inventory = crate::catalog::roots::base_inventory();
    let head = initial(());
    let snapshots = head.snapshots().unwrap();
    let restored = Head::<()>::restore_base(&snapshots, &inventory).unwrap();
    assert!(restored.index().grouped_expiry_carries.is_empty());

    let mut sections = snapshots.sections().to_vec();
    sections.push(Framed::encode(&GroupedExpiryCarries::default()).unwrap());
    let with_empty = Entry::new(sections).unwrap();
    let err = Head::<()>::restore_base(&with_empty, &inventory).unwrap_err();
    assert_eq!(err.code, rtdb_index::errors::CORRUPT_SECTION);
}

#[test]
fn checkpoint_bytes_without_addresses_matches_full_encode_and_invalidates_on_define() {
    let mut head = DbHead::genesis([1; 16]);
    let exact = |h: &DbHead| -> u64 {
        let mut copy = h.clone();
        copy.index_mut().row_addresses = RowAddressHistory::default();
        Entry::new(copy.base_checkpoint_sections().unwrap()).unwrap().encode().unwrap().len() as u64
    };
    assert_eq!(head.checkpoint_bytes_without_addresses().unwrap(), exact(&head));
    let table = TableRef::new("public", "docs");
    let def = BranchTable { generation: 1, ..BranchTable::default() };
    let cut = TimedCut { basis: Cut::new([1; 16], 2), system_time: Timestamp(20) };
    head = head.advance(cut).unwrap();
    head.index_mut().definitions.define(table, def, cut, Timestamp::MIN, 8).unwrap();
    assert_eq!(head.checkpoint_bytes_without_addresses().unwrap(), exact(&head));
    // Second call hits the cached Definitions framed section and matches exactly.
    assert_eq!(head.checkpoint_bytes_without_addresses().unwrap(), exact(&head));
}

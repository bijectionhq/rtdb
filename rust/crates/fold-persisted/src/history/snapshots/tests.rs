use super::*;
use rtdb_storage_encoding::coord::TimedCut;

use super::super::{Restore};

#[test]
fn catalog_head_recovers_the_exact_cut_between_punctures_and_root() -> Result<()> {
    use rtdb_storage_encoding::coord::DatabaseId;

    let punctured = vec![
        Punctured { issuer: DatabaseId([3; 16]), erase: Version(0) },
        Punctured { issuer: DatabaseId([4; 16]), erase: Version(u64::MAX) },
    ];
    let root = rtdb_catalog::publish::RootPublish {
        frontier: Version(9),
        through: Lsn(8),
        root: [1; 32],
        chain: [3; 32],
        fold: [4; 32],
        t_through: Timestamp(-5),
        reader_lease_floor: Timestamp::MIN,
        writer_history_floor: 0,
    };
    for (cut, pending) in [
        (None, None),
        (Some(FlushCut::Boundary { end: Lsn(7), through_tx: None }),
         Some(proto::FlushCut { through_tx: None, boundary_end: Some(7) })),
        (Some(FlushCut::Boundary { end: Lsn(7), through_tx: Some(Version(0)) }),
         Some(proto::FlushCut { through_tx: Some(0), boundary_end: Some(7) })),
        (Some(FlushCut::Own { through_tx: Version(u64::MAX) }),
         Some(proto::FlushCut { through_tx: Some(u64::MAX), boundary_end: None })),
    ] {
        let head = CatalogHead {
            punctured: punctured.clone(), pending_flush_cut: cut, last_root_publish: Some(root.clone()),
        };
        let declared = proto::CatalogHeadSnapshot {
            punctured: punctured.iter().map(|p| proto::Punctured {
                issuer: Some(p.issuer.0.to_vec()), erase: Some(p.erase.0),
            }).collect(),
            pending_flush_cut: pending,
            last_root_publish: Some(RootPublish(root.clone()).to_proto()?),
        }.encode_to_vec();
        assert_eq!(head.encode()?, declared);
        assert_eq!(CatalogHead::try_decode(&declared)?, head);
    }
    Ok(())
}

#[test]
fn catalog_head_rejects_torn_duplicate_and_malformed_pending_fields() -> Result<()> {
    let only_cut = [18, 2, 24, 7];
    assert_eq!(CatalogHead::try_decode(&only_cut)?.pending_flush_cut(),
        Some(FlushCut::Boundary { end: Lsn(7), through_tx: None }));
    // Dropping the entire optional field leaves a valid shorter message.
    // The enclosing section must protect its length and contents.
    assert_eq!(CatalogHead::try_decode(&[])?, CatalogHead::default());
    for end in 1..only_cut.len() {
        assert!(CatalogHead::try_decode(&only_cut[..end]).is_err());
    }
    assert_eq!(CatalogHead::try_decode(&[18, 2, 8, 7])?.pending_flush_cut(),
        Some(FlushCut::Own { through_tx: Version(7) }));
    for malformed in [
        &[18, 0][..],
        &[18, 2, 16, 7],
        &[18, 130, 0, 24, 7],
        &[18, 3, 24, 135, 0],
        &[18, 4, 24, 7, 24, 9],
        &[18, 2, 24, 7, 18, 2, 24, 8],
        &[18, 2, 24, 7, 10, 0],
        &[18, 2, 24, 7, 34, 0],
    ] {
        assert!(CatalogHead::try_decode(malformed).is_err());
    }
    Ok(())
}

#[test]
fn definitions_round_trip_declared_types_indexes_and_carried_runs() -> Result<()> {
    let fields: StructFields<LogicalType> = [
        ("_id".to_owned(), LogicalType::Scalar(ScalarType::Utf8)),
        ("tags".to_owned(), LogicalType::List { kind: ListKind::Set, element: Box::new(LogicalType::Scalar(ScalarType::Keyword)) }),
        ("at".to_owned(), LogicalType::Maybe(Box::new(LogicalType::Scalar(ScalarType::Timestamp {
            unit: TimeUnit::Microsecond, timezone: Some("UTC".into()),
        })))),
        ("shape".to_owned(), LogicalType::Struct([("x".to_owned(), LogicalType::Scalar(ScalarType::Decimal {
            precision: 9, scale: 2, bit_width: 128,
        }))].into())),
        ("either".to_owned(), LogicalType::Union([LogicalType::Null, LogicalType::Scalar(ScalarType::I64)].into())),
        ("runs".to_owned(), LogicalType::RunEndEncoded { width: RunEndWidth::I32, value: Box::new(LogicalType::Scalar(ScalarType::Interval(IntervalUnit::MonthDayNano))) }),
    ].into();
    let table = BranchTable {
        schema: TableSchema::default().declare(&fields)?,
        indexes: [("by_tag".to_owned(), IndexDefinition { name: "by_tag".into(), column: "tags".into(), additional_columns: vec!["at".into()] })].into(),
        side_indexes: [("search".to_owned(), rtdb_schema_vocab::index_declaration::IndexDeclaration {
            table: TableRef::new("public", "docs"),
            name: "search".into(),
            kind: rtdb_schema_vocab::index_declaration::KindId::literal("vector"),
            columns: vec!["shape".into()],
            partition_columns: vec![],
            generation: 2,
            spec: vec![1, 1, 0, 0, 0, 8],
        })].into(),
        primary_key: Vec::new(),
        ttl_micros: Some(5),
        constraints: [("few".to_owned(), CountRange {
            table: TableRef::new("public", "docs"), index: "by_tag".into(), lower: Some(vec![1]), upper: None, valid_at: Some(Timestamp(7)), n: 3,
        })].into(),
        grouped_constraints: [("per".to_owned(), GroupedCount {
            column: "tags".into(), prefix_bytes: Some(2), equals: [("kind".to_owned(), vec![9])].into(), valid_at: None, n: 4,
        })].into(),
        generation: 6,
        visibility: Some(ScopeTagColumn { column: "label".into() }),
        single_scope_per_tx: true,
        erasable: true,
        history: HistoryAccess::Archive,
        ..BranchTable::default()
    };
    let mut definitions = Definitions::default();
    let head = TimedCut { basis: Basis::new([1; 16], 4), system_time: Timestamp(40) };
    definitions.define(TableRef::new("public", "docs"), table, head, Timestamp::MIN, 8)?;
    definitions.define(TableRef::new("public", "open"), BranchTable::default(), head, Timestamp::MIN, 8)?;
    let decoded = Definitions::try_decode(&definitions.encode()?)?;
    assert_eq!(decoded.tables, definitions.tables);
    assert_eq!(decoded.changed, definitions.changed);
    assert_eq!(decoded.encode()?, definitions.encode()?);
    let name = TableRef::new("public", "open");
    let open = encode_branch_table(&BranchTable::default());
    assert!(decode_branch_table(&name, open.clone())?.visibility.is_none());
    let silent = proto::BranchTableEntry { visible_by: None, ..open.clone() };
    assert!(decode_branch_table(&name, silent).is_err(), "a table that lost its label column is not open to every reader");
    let uncounted = proto::BranchTableEntry { constraints_count: Some(1), ..open };
    assert!(decode_branch_table(&name, uncounted).is_err(), "a table that lost a constraint does not let every row in");
    Ok(())
}

#[test]
fn lineage_preserves_sparse_valid_times_across_nested_fork_caps() -> Result<()> {
    let mut lineage = Lineage::genesis([1; 16]);
    for cap in [
        ForkCap { at: 5, position: 4, system_time: Timestamp(200), valid_time: Some(Timestamp(-10)) },
        ForkCap { at: 8, position: 6, system_time: Timestamp(300), valid_time: None },
        ForkCap { at: 9, position: 7, system_time: Timestamp(400), valid_time: Some(Timestamp(0)) },
    ] { lineage.caps.add_birth(cap); }
    let decoded = Lineage::try_decode(&lineage.encode()?)?;
    assert_eq!(decoded.caps, lineage.caps);
    assert_eq!(decoded.inherited_cap(Version(5)).unwrap().valid_time, Some(Timestamp(-10)));
    assert_eq!(decoded.inherited_cap(Version(6)).unwrap().valid_time, Some(Timestamp(0)));
    assert_eq!(decoded.inherited_cap(Version(10)), None);
    Ok(())
}

#[test]
fn lineage_refuses_incomplete_unknown_or_duplicate_valid_time_entries() -> Result<()> {
    let mut lineage = Lineage::genesis([1; 16]);
    lineage.caps.add_birth(ForkCap { at: 5, position: 4, system_time: Timestamp(200), valid_time: Some(Timestamp(100)) });
    for (cap_index, valid_time) in [(None, Some(50)), (Some(0), None), (Some(1), Some(50)), (Some(0), Some(150))] {
        let mut bytes = lineage.encode()?;
        LineageSnapshotBitemporalExt {
            cap_valid_times: vec![BitemporalCapValidTime { cap_index, valid_time }],
        }.encode(&mut bytes).unwrap();
        proto::LineageSnapshot { cap_valid_times_count: Some(2), ..Default::default() }.encode(&mut bytes).unwrap();
        assert_eq!(Lineage::try_decode(&bytes).unwrap_err().code.name, crate::errors::FOLD_INVALID_SNAPSHOT.name);
    }
    Ok(())
}

#[test]
fn lineage_round_trips_its_edge_caps_pins_restores_markers() -> Result<()> {
    let mut lineage = Lineage::genesis([1; 16]);
    lineage.edge = Some(ForkEdge { predecessor: SpaceId([3; 32]), through: Lsn(2), frontier: Version(9), evidence: [4; 32] });
    lineage.depth = 1;
    lineage.ancestors.push(Ancestor { database_id: [5; 16], forked_at: 2 });
    lineage.restore(Restore {
        position: 3, cap: Timestamp(300), marker_commit: Some(Timestamp(300 + 1_000)), at: 10, through: 9, root: [9; 32],
        scope_change: None, previous_marker: None,
    })?;
    lineage.inherited_undone.push(rtdb_history::basis::UndoneSpan { cap: 0, marker: 2 });
    lineage.inherited_restore = lineage.inherited_undone.last().copied();
    let decoded = Lineage::try_decode(&lineage.encode()?)?;
    assert_eq!((&decoded.inherited_undone, decoded.inherited_restore), (&lineage.inherited_undone, lineage.inherited_restore));
    assert!(decoded.receipt_undone(1) && decoded.receipt_undone(5), "a reopened checkpoint judges inherited and own restores");
    assert!(!decoded.receipt_undone(2) && !decoded.receipt_undone(3));
    assert_eq!(decoded.id.0, lineage.id.0);
    assert_eq!(decoded.edge, lineage.edge);
    assert_eq!((decoded.depth, decoded.succeeds_loss), (lineage.depth, lineage.succeeds_loss));
    assert_eq!(decoded.ancestors, lineage.ancestors);
    assert_eq!(decoded.caps, lineage.caps);
    assert_eq!(decoded.restores, lineage.restores);
    assert_eq!(decoded.evicted_restore, lineage.evicted_restore);
    Ok(())
}

#[tokio::test]
async fn snapshot_reopen_preserves_the_time_intervals_of_evicted_restores() -> Result<()> {
    use rtdb_history::basis::History;

    let mut lineage = Lineage::genesis([1; 16]);
    for step in 0..super::super::MAX_RESTORES as u64 + 2 {
        let cap = 10 * step + 3;
        let marker = cap + 5;
        lineage.restore(Restore {
            position: cap, cap: Timestamp(cap as i64), marker_commit: Some(Timestamp(marker as i64)),
            at: marker, through: marker - 1, root: [0; 32], scope_change: None,
            previous_marker: lineage.last_restore_marker(),
        })?;
    }
    let reopened = Lineage::try_decode(&lineage.encode()?)?;
    assert_eq!(reopened.evicted_restore.len(), 2);
    let encoded = lineage.encode()?;
    let original = proto::LineageSnapshot::decode(encoded.as_slice()).unwrap();
    let mut invalid_partition = original.clone();
    invalid_partition.restore_cap_count = Some(invalid_partition.caps.len() as u64 + 1);
    assert!(Lineage::try_decode(&invalid_partition.encode_to_vec()).is_err());
    let mut missing = original.clone();
    missing.evicted_restore.remove(0);
    assert!(Lineage::try_decode(&missing.encode_to_vec()).is_err(), "fewer entries than the record counted");
    missing.evicted_restore_count = Some(1);
    assert!(Lineage::try_decode(&missing.encode_to_vec()).is_err());
    let mut detached = original.clone();
    detached.restores[0].previous_marker = None;
    assert!(Lineage::try_decode(&detached.encode_to_vec()).is_err());
    let mut timed_genesis = original.clone();
    timed_genesis.evicted_restore[0].position = Some(0);
    assert!(Lineage::try_decode(&timed_genesis.encode_to_vec()).is_err());
    let mut explicit_sentinel = original.clone();
    explicit_sentinel.evicted_restore[0].cap = Some(i64::MIN);
    assert!(Lineage::try_decode(&explicit_sentinel.encode_to_vec()).is_err());
    let mut partial = original;
    partial.restores[0].position = Some(5);
    assert!(Lineage::try_decode(&partial.encode_to_vec()).is_err());
    let links = reopened.restore_links().collect::<Vec<_>>();
    let head = History::new(Basis::new([1; 16], 1_000), Version(0), None);
    for (ask, cap, marker) in [(4, 3, 8), (14, 13, 18)] {
        let error = head.open_as_of(Timestamp(ask), Some(Timestamp(1_000)), &links, |_| async {
            unreachable!("the retained signed interval must be judged before looking up a batch")
        }, ()).await.unwrap_err();
        assert_eq!(error.code.name, rtdb_value::error::CUT_UNDONE);
        assert_eq!(error.context["cap-position"], cap);
        assert_eq!(error.context["restored-marker"], marker);
        let held = History::retention_version_at(Version(1_000), Timestamp(ask), Some(Timestamp(1_000)), &links, |_| async {
            unreachable!("the retained signed interval already identifies the held version")
        }).await?;
        assert_eq!(held, Version(cap));
    }
    Ok(())
}

#[test]
fn a_leg_of_a_union_is_named_once() {
    let leg = encode_logical(&LogicalType::Null);
    let union = |legs| rtdb_tx_contract::fold::LogicalTypeEntry {
        kind: Some(rtdb_tx_contract::fold::logical_type_entry::Kind::Union(rtdb_tx_contract::fold::UnionType { legs }.into())),
    };
    assert!(decode_logical(union(vec![leg.clone()])).is_ok());
    assert!(decode_logical(union(vec![leg.clone(), leg])).is_err());
}

#[test]
fn erase_spans_require_ordered_complete_observations() {
    use proto::erase_deadline_entry::Observation::{Admitted, CompactedThrough};
    let entry = |at, observation| proto::EraseDeadlineEntry { at: Some(at), deadline: Some(900), observation };
    for deadlines in [
        vec![entry(4, None)],
        vec![entry(4, Some(CompactedThrough(4)))],
        vec![entry(4, Some(CompactedThrough(8))), entry(7, Some(Admitted(100)))],
        vec![entry(4, Some(Admitted(100))), entry(4, Some(Admitted(100)))],
        vec![entry(5, Some(Admitted(100))), entry(4, Some(Admitted(100)))],
    ] {
        let snapshot = proto::ErasureSnapshot {
            deadlines_count: Some(counted(&deadlines)), deadlines, ..Default::default()
        };
        assert!(Erasure::try_decode(&snapshot.encode_to_vec()).is_err());
    }
}

#[test]
fn retention_erasure_witness_and_catalog_round_trip() -> Result<()> {
    let mut retention = Retention::default();
    retention.set_window(60_000_000)?;
    retention.refused.insert([4; 32], Timestamp(90));
    retention.closed.close("early-closed", None);
    assert!(retention.closed.rejects("early-closed", Timestamp(120), None));
    retention.closed.close("unbounded-closed", None);
    retention.apply_pin("nightly".into(), HistoryPinState { time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: Some(1), cursor_started: None, class: rtdb_history::history_pin::PinClass::Durable, settling: None, account: None }, None, rtdb_history::history_pin::PinLimits { read: 8, durable: 8, system: 8 })?;
    let window = rtdb_history::history_pin::CursorPinWindow::starting(Timestamp(20), Some(Timestamp(10)))?;
    retention.apply_cursor_pin("cursor".into(), HistoryPinState {
        time: Timestamp(10), expires: window.expires, at: Some(4), after: Some(3), cursor_started: Some(Timestamp(20)), class: rtdb_history::history_pin::PinClass::Read,
        settling: None, account: None,
    }, 4, Some(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(20))), rtdb_history::history_pin::PinLimits { read: 8, durable: 8, system: 8 })?;
    let hold = ScopedHold {
        id: [8; 16], owner: [7; 32], basis: Basis::new([1; 16], 2), valid_at: Timestamp(5), expires_at: ExpiresAt(Timestamp(50)),
        publication: PublicationAddress { table: 3, iid: Iid([4; 16]) }, publication_written: WrittenAt(Basis::new([1; 16], 1)),
    };
    retention.scoped.insert((hold.owner, hold.id), HeldScope { hold, floor: HoldFloor(Timestamp(1)) });
    let decoded = Retention::try_decode(&retention.encode()?)?;
    assert_eq!((decoded.scoped, decoded.pins, decoded.window_micros), (retention.scoped.clone(), retention.pins.clone(), retention.window_micros));
    assert_eq!(decoded.refused, retention.refused);
    assert_eq!(decoded.closed, retention.closed);

    let mut erasure = Erasure::default();
    let entry = OpenEntry { start: 4, deadline: 400, observation: Observation::Admitted(100) };
    erasure.open = Arc::new(OpenErases::restored(Some(2), vec![entry]).unwrap());
    erasure.record_lineage_masks(Version(11), &[([5; 16], 7)]);
    let decoded = Erasure::try_decode(&erasure.encode()?)?;
    assert_eq!((decoded.open, decoded.applied_lineage_erases),
        (erasure.open.clone(), erasure.applied_lineage_erases.clone()));

    let witness = HeadWitness(Some(Timestamp(800)));
    assert_eq!(HeadWitness::try_decode(&witness.encode()?)?, witness);
    let cut = HeadCut::anchored(TimedCut { basis: Basis::new([1; 16], 9), system_time: Timestamp(900) }, &witness.encode()?, b"lineage", b"erasure");
    assert_eq!(HeadCut::try_decode(&cut.encode()?)?, cut);
    assert!(HeadCut::try_decode(&proto::HeadCutSnapshot { basis: Some(basis_entry(cut.0.basis)), history_digest: Some(cut.1.to_vec()), system_time: None }.encode_to_vec()).is_err(),
        "a head cut without its system time is refused");
    let mut catalog = CatalogHead::default();
    catalog.puncture(Punctured { issuer: rtdb_storage_encoding::coord::DatabaseId([1; 16]), erase: rtdb_storage_encoding::coord::Version(2) });
    assert_eq!(CatalogHead::try_decode(&catalog.encode()?)?, catalog);
    Ok(())
}

#[test]
fn oversized_close_snapshot_cannot_silently_displace_a_name() {
    let snapshot = proto::RetentionSnapshot {
        window_micros: Some(60_000_000),
        closed_pins: (0..=rtdb_history::history_pin::MAX_CLOSED_PINS)
            .map(|i| proto::ClosedPin { name: Some(i.to_string()), until: None }).collect(),
        closed_pins_count: Some(rtdb_history::history_pin::MAX_CLOSED_PINS as u64 + 1),
        scoped_count: Some(0), pins_count: Some(0), refused_pin_requests_count: Some(0),
        ..Default::default()
    };
    assert_eq!(Retention::try_decode(&snapshot.encode_to_vec()).unwrap_err().code.name, "rtdb.fold/invalid-snapshot");
}

#[test]
fn a_register_snapshot_missing_a_required_field_refuses() {
    assert_eq!(Lineage::try_decode(&[]).unwrap_err().code.name, "rtdb.fold/invalid-snapshot");
    assert_eq!(Retention::try_decode(&[]).unwrap_err().code.name, "rtdb.fold/invalid-snapshot");
    let unknown_history = proto::DefinitionsSnapshot {
        tables: vec![proto::TableDefinitionsEntry { table_schema: Some("public".into()), table_name: Some("docs".into()), history: Vec::new() }],
        changed: None,
    };
    assert_eq!(Definitions::try_decode(&unknown_history.encode_to_vec()).unwrap_err().code.name, "rtdb.fold/invalid-snapshot");
}

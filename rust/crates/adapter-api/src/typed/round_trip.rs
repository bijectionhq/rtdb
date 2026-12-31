use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use rtdb_schema::model::{F32, F64, ValidTime};
use rtdb_read::{
    query::{AggregateFragment, Answer, FuseComponent, FuseRank, FusedHit, GroupFragment, MeasureFragment, RankedPage},
    read::AdapterOrigin,
};
use rtdb_submit::submit::Guard;

use super::*;

fn protobuf<T: Message + Default>(wire: T) -> T {
    T::decode(wire.encode_to_vec().as_slice()).unwrap()
}

fn schema() -> TableDef {
    TableDef {
        table: TableName::new("app", "items").unwrap(),
        columns: vec![
            ColumnDef {
                name: "label".into(),
                ty: ColumnType::Binary,
                nullable: false,
                backfill: None,
            },
            ColumnDef {
                name: "name".into(),
                ty: ColumnType::Utf8,
                nullable: true,
                backfill: Some(Value::Utf8("new".into())),
            },
        ],
        indexes: Vec::new(),
        valid_mode: true.into(),
        expires: true,
        primary_key: vec!["_id".into()], partition_by: None,
    }
}

fn row() -> Row {
    Row {
        key: rtdb_schema::model::PrimaryKey { prefix: b"place".to_vec(), suffix: b"id".to_vec() },
        units: BTreeSet::from([b"unit".to_vec()]),
        valid: ValidTime {
            from: -10,
            to: Some(19),
        },
        expires: Some(60),
        columns: BTreeMap::from([
            ("label".into(), Value::Binary(b"red".to_vec())),
            ("name".into(), Value::Utf8("raven".into())),
        ]),
    }
}

fn selection_predicate() -> Predicate {
    Predicate {
        table: schema().table,
        partition_in: BTreeSet::from([b"place".to_vec()]),
        partition_prefixes: BTreeSet::from([b"family".to_vec()]),
        valid: ValidSelect::Overlaps(ValidTime {
            from: -10,
            to: Some(19),
        }),
        filter: Some(Filter::And(vec![
            Filter::Prefix {
                column: Column::Field("name".into()),
                prefix: Value::Utf8("rav".into()),
            },
            Filter::Not(Box::new(Filter::Or(vec![
                Filter::IsNull(Column::Expires),
                Filter::In {
                    column: Column::Field("name".into()),
                    values: vec![Value::Utf8("crow".into())],
                },
                Filter::Contains {
                    column: Column::Units,
                    value: Value::Binary(b"other".to_vec()),
                },
            ]))),
            Filter::Keyset {
                order: order(),
                key: Keyset(vec![Value::Id(b"old".to_vec())]),
                side: KeysetSide::Through,
            },
            Filter::Compare {
                column: Column::ValidFrom,
                op: Compare::Ge,
                value: Value::Timestamp(-10),
            },
        ])),
    }
}

fn order() -> Vec<OrderKey> {
    vec![OrderKey {
        column: Column::ValidFrom,
        descending: true,
    }]
}

fn ranked() -> RankedCursor {
    RankedCursor {
        cut: Cut::new([1; 16], 42),
        generation: [2; 32],
        ranking: [3; 32],
        position: RankedPosition {
            table: None,
            score: F64(0.5),
            cell: 6,
            key: rtdb_schema::model::PrimaryKey { prefix: b"place".to_vec(), suffix: b"id".to_vec() },
            version: rtdb_storage_encoding::coord::Version(7),
            ordinal: 8,
            valid_from: -10,
        },
    }
}

fn fused_cursor(table: &TableName) -> RankedCursor {
    let mut cursor = ranked();
    cursor.position.table = Some(table.clone());
    cursor
}

fn section() -> SealedSectionCursor {
    SealedSectionCursor::from_wire(&proto::SectionCursor {
        cut: Some(proto::Cut {
            database_id: Bytes::from_static(&[1; 16]),
            position: Some(42),
            time_micros: Some(100),
        }),
        token: Bytes::from_static(b"sealed section position"),
    })
    .unwrap()
}

#[test]
fn a_printed_section_cursor_tells_its_time_and_not_its_token() {
    let printed = format!("{:?}", section());
    assert!(printed.contains("time_micros: Some(100)"), "{printed}");
    assert!(!printed.contains("token") && !printed.contains("sealed section position"), "{printed}");
}

#[test]
fn codec_round_trips_an_indexed_key_in_and_its_residual() {
    use rtdb_read::filter::{IndexedMembership, MembershipRegistry, MembershipSelector};

    let mut selected = selection_predicate();
    selected.partition_in.clear();
    selected.partition_prefixes.clear();
    selected.filter = Some(Filter::KeyIn { union: rtdb_read::filter::KeyInputs::scan(b"family".to_vec(), IndexedMembership {
            registry: MembershipRegistry {
                table: TableName::new("app", "grants").unwrap(), index: "by_clearance".into(), partition_key: b"grant-index".to_vec(),
                valid: None, member_column: "destination".into(),
            },
            selector: MembershipSelector::Group(vec![Value::Binary(b"principal".to_vec())]),
        }), residual: Some(Box::new(Filter::IsNull(Column::Expires))),
    });
    let wire = protobuf(predicate_to_wire(&selected));
    assert_eq!(predicate(Some(&wire)).unwrap(), selected);
    let mut missing_column = wire.clone();
    let Some(proto::filter::Filter::KeyIn(set)) = missing_column.filter.as_mut().unwrap().filter.as_mut() else { unreachable!() };
    let Some(proto::filter::key_in::source::Input::Scan(scan)) = &mut set.sources[0].input else { unreachable!() };
    scan.query.as_mut().unwrap().project.clear();
    assert!(predicate(Some(&missing_column)).is_err());
    let selection = proto::Selection { table: wire.table, filter: wire.filter, ..Default::default() };
    assert!(super::selection(&selection).is_err());
    assert!(matches!(super::change_selection(&selection), Ok(ChangeSelection::Indexed(_))));
    for selector in [
        MembershipSelector::Prefix(vec![Value::Int64(1)]),
        MembershipSelector::Range { lower: None, upper: Some(vec![Value::Int64(3), Value::Utf8("clear".into())]) },
    ] {
        let Some(Filter::KeyIn { union, .. }) = &mut selected.filter else { unreachable!() };
        let rtdb_read::filter::KeySource::Indexed { membership, .. } = union.first_mut() else { unreachable!() };
        membership.selector = selector;
        membership.registry.valid = Some(ValidSelect::At(194));
        let mut wire = protobuf(predicate_to_wire(&selected));
        assert_eq!(predicate(Some(&wire)).unwrap(), selected);
        let Some(proto::filter::Filter::KeyIn(set)) = wire.filter.as_mut().unwrap().filter.as_mut() else { unreachable!() };
        let Some(proto::filter::key_in::source::Input::Scan(scan)) = &mut set.sources[0].input else { unreachable!() };
        scan.query.as_mut().unwrap().group.push(super::value_to_wire(&Value::Int64(9)));
        assert!(predicate(Some(&wire)).is_err());
    }
}

#[test]
fn change_columns_have_canonical_names_and_distinguish_empty_from_ids() {
    let mut selection = Selection {
        table: schema().table, partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(), filter: None,
        projection: ChangeProjection::Columns(BTreeSet::new()),
    };
    for projection in [
        ChangeProjection::Full, ChangeProjection::Ids, ChangeProjection::Columns(BTreeSet::new()),
        ChangeProjection::Columns(["body".into(), "title".into()].into()),
    ] {
        selection.projection = projection;
        let wire = protobuf(selection_to_wire(&selection));
        assert_eq!(wire.ids_only, selection.projection == ChangeProjection::Ids);
        assert_eq!(wire.columns.is_some(), matches!(selection.projection, ChangeProjection::Columns(_)));
        assert_eq!(super::selection(&wire).unwrap(), selection);
    }
    let mut wire = selection_to_wire(&selection);
    wire.ids_only = true;
    assert!(super::selection(&wire).is_err());
    wire.ids_only = false;
    for names in [vec!["title", "body"], vec!["title", "title"], vec!["_units"]] {
        wire.columns.as_mut().unwrap().names = names.into_iter().map(str::to_owned).collect();
        assert!(super::selection(&wire).is_err());
    }
}

#[test]
fn a_literal_union_interest_stays_an_exact_selection() {
    let filter = Filter::KeyIn {
        union: KeyInputs::new([b"".as_slice(), b"group\0member", b"group\0member"].map(|place| {
            KeySource::Literal(place.to_vec())
        })).unwrap(),
        residual: Some(Box::new(Filter::IsNull(Column::Expires))),
    };
    let query = Predicate { partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(), filter: Some(filter), ..selection_predicate() };
    let wire = predicate_to_wire(&query);
    let mut interest = proto::Selection { table: wire.table, filter: wire.filter, ids_only: true, ..Default::default() };
    let selection = super::selection(&interest).unwrap();
    assert_eq!(selection.partition_in, [Vec::new(), b"group\0member".to_vec()].into());
    assert!(!selection.every_place());
    assert!(!selection.admits_place(b"group\0other"));
    assert_eq!(selection.filter, Some(Filter::IsNull(Column::Expires)));
    assert!(selection.projection == rtdb_changes::interest::ChangeProjection::Ids);
    interest.partition_in.push(Bytes::from_static(b"extra"));
    assert!(super::selection(&interest).is_err());
}

#[test]
fn codec_round_trips_a_key_in_and_refuses_malformed_selectors() {
    let registry = |family: &[u8], rank| KeySource::Indexed {
        output_prefix: family.to_vec(),
        membership: IndexedMembership {
            registry: MembershipRegistry {
                table: TableName::new("app", "grants").unwrap(), index: "by_rank".into(), partition_key: b"registry".to_vec(),
                valid: Some(ValidSelect::At(rank)), member_column: "member".into(),
            },
            selector: MembershipSelector::Prefix(vec![Value::Int64(rank)]),
        },
    };
    let selected = Predicate {
        partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
        filter: Some(Filter::KeyIn {
            union: KeyInputs::new([
                registry(b"first", 1), registry(b"second", 3),
                KeySource::Literal(b"compound\0member".to_vec()),
                KeySource::Literal(Vec::new()),
            ]).unwrap(),
            residual: Some(Box::new(Filter::IsNull(Column::Expires))),
        }),
        ..selection_predicate()
    };
    let wire = protobuf(predicate_to_wire(&selected));
    assert_eq!(predicate(Some(&wire)).unwrap(), selected);
    let selection = proto::Selection { table: wire.table.clone(), filter: wire.filter.clone(), ..Default::default() };
    let ChangeSelection::Indexed(interest) = super::change_selection(&selection).unwrap() else { panic!("expected indexed selection") };
    assert_eq!(interest.predicate(), &Predicate { valid: ValidSelect::All, ..selected.clone() });
    for bad in ["empty", "missing input", "missing query"] {
        let mut malformed = wire.clone();
        let Some(proto::filter::Filter::KeyIn(union)) = malformed.filter.as_mut().unwrap().filter.as_mut()
            else { unreachable!() };
        match bad {
            "empty" => union.sources.clear(),
            "missing input" => union.sources[0].input = None,
            _ => {
                let Some(proto::filter::key_in::source::Input::Scan(scan)) = &mut union.sources[0].input else { unreachable!() };
                scan.query = None;
            }
        }
        assert!(predicate(Some(&malformed)).is_err(), "{bad}");
    }
}

#[test]
fn codec_round_trips_membership_interval_sets_and_refuses_unordered_or_overlapping_ranges() {
    let interval = |family: &[u8], lower, upper| MembershipInterval {
        output_prefix: family.to_vec(),
        lower: Some(vec![Value::Int64(lower)]),
        upper: Some(vec![Value::Int64(upper)]),
    };
    let selected = Predicate {
        partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
        filter: Some(Filter::KeyIn {
            union: KeyInputs::new([KeySource::IndexedIntervals {
                registry: MembershipRegistry {
                    table: TableName::new("app", "registry").unwrap(), index: "by_rank".into(),
                    partition_key: b"registry".to_vec(), member_column: "member".into(), valid: None,
                },
                intervals: MembershipIntervalSet::new(vec![interval(b"first", 1, 3), interval(b"second", 4, 6)]).unwrap(),
            }]).unwrap(),
            residual: None,
        }),
        ..selection_predicate()
    };
    let wire = protobuf(predicate_to_wire(&selected));
    assert_eq!(predicate(Some(&wire)).unwrap(), selected);
    for ordered in [false, true] {
        let mut malformed = wire.clone();
        let Some(proto::filter::Filter::KeyIn(union)) = malformed.filter.as_mut().unwrap().filter.as_mut()
            else { unreachable!() };
        let Some(proto::filter::key_in::source::Input::Ranges(ranges)) = &mut union.sources[0].input else { unreachable!() };
        let scan = ranges.query.as_mut().unwrap();
        if ordered {
            scan.ordered_selector = Some(proto::filter::index_scan::OrderedSelector::Prefix(Default::default()));
        } else {
            scan.group.push(value_to_wire(&Value::Int64(1)));
        }
        assert_eq!(key_source(&union.sources[0]).unwrap_err().message(), "an interval scan supplies its bounds once");
    }
    let invalid = |edit: fn(&mut Vec<proto::filter::key_in::Interval>)| {
        let mut malformed = wire.clone();
        let Some(proto::filter::Filter::KeyIn(union)) = malformed.filter.as_mut().unwrap().filter.as_mut()
            else { unreachable!() };
        let Some(proto::filter::key_in::source::Input::Ranges(ranges)) = &mut union.sources[0].input else { unreachable!() };
        edit(&mut ranges.intervals);
        let status = predicate(Some(&malformed)).unwrap_err();
        let refusal = proto::Refusal::decode(status.details()).unwrap();
        assert!(matches!(refusal.reason(), Some(proto::Reason::InvalidPredicate(_))));
    };
    invalid(|ranges| ranges.reverse());
    invalid(|ranges| {
        let lower = ranges[0].range.as_ref().unwrap().lower.clone();
        ranges[1].range.as_mut().unwrap().lower = lower;
    });
    invalid(|ranges| ranges.clear());
}

#[test]
fn codec_round_trips_every_typed_query_shape() {
    let project = Projection::Columns(BTreeSet::from(["name".to_owned()]));
    let opaque = section();
    let shapes = [
        Shape::InstantSeries {
            reduction: None, direction: rtdb_read::query::SeriesDirection::Descending,
            ids: [vec![7]].into(), prefix: None, limit: 1, after: None,
        },
        Shape::Rows {
            project: project.clone(),
            order: order(),
            limit: 3,
            after: Some(Keyset(vec![Value::Timestamp(-9), Value::Id(vec![7])])),
        },
        Shape::UnitRows {
            project: project.clone(),
            limit: 3,
            after: Some(Keyset(vec![Value::Binary(rtdb_storage_encoding::row_key::row_key(b"place", b"row"))])),
        },
        Shape::PrimaryRows {
            project: project.clone(),
            limit: 3,
            after: Some(Keyset(vec![Value::Binary(rtdb_storage_encoding::row_key::row_key(b"place", b"row")), Value::Timestamp(-9)])),
            include_system_from: true,
        },
        Shape::Count,
        Shape::CompleteCount,
        Shape::CompleteGroups { group_by: vec!["body".into()], measures: vec![Measure::Count] },
        Shape::CountContributors(rtdb_read::count_contributors::Request {
            witness: rtdb_read::query_witness::QueryWitness { sealed: vec![1], recipe: vec![2] }, columns: BTreeSet::from(["name".into()]),
            after: Some(rtdb_read::count_contributors::Position {
                key: rtdb_storage_encoding::row_key::row_key(b"place", b"row"), valid_from: -9, delivered: 128,
            }),
        }),
        Shape::Aggregate {
            group_by: vec!["name".into()],
            measures: vec![
                Measure::Count,
                Measure::Sum("n".into()),
                Measure::Min("a".into()),
                Measure::Max("b".into()),
            ],
        },
        Shape::Total {
            index: "totals".into(),
            group: vec![Value::Utf8("x".into())],
            frame: Some(rtdb_index::total::TotalFrame {
                live_at: rtdb_value::timestamp::Timestamp(31), moving_valid_time: false,
            }),
        },
        Shape::Text {
            index: "terms".into(),
            query: "raven OR crow".into(),
            project: project.clone(),
            limit: 10,
            after: Some(ranked()),
        },
        Shape::Vector {
            index: "embeddings".into(),
            vector: vec![F32(1.0), F32(0.0)],
            near: None,
            project: project.clone(),
            limit: 5,
            after: Some(ranked()),
            within: Some(F64(0.4)),
        },
        Shape::Spatial {
            index: "points".into(),
            area: SpatialArea::Knn {
                lon: F64(2.0),
                lat: F64(1.0),
            },
            project: project.clone(),
            limit: 10,
            after: Some(ranked()),
        },
        Shape::Spatial {
            index: "points".into(),
            area: SpatialArea::Intersects { relation: SpatialRelation::Intersects, wkb: vec![1, 7, 0, 0, 0, 0, 0, 0, 0], distance_m: Some(F64(25.0)) },
            project: project.clone(),
            limit: 10,
            after: Some(ranked()),
        },
        Shape::Spatial {
            index: "points".into(),
            area: SpatialArea::NearGeometry { wkb: vec![1, 7, 0, 0, 0, 0, 0, 0, 0], radius_m: Some(F64(25.0)) },
            project: project.clone(),
            limit: 10,
            after: Some(ranked()),
        },
        Shape::Fuse {
            components: vec![
                FuseComponent {
                    project: project.clone(),
                    predicate: selection_predicate(),
                    rank: FuseRank::Text { index: "terms".into(), query: "raven".into() },
                    weight: F64(1.0), staged: Default::default(),
                },
                FuseComponent {
                    project: Projection::Columns(["title".into()].into()),
                    predicate: Predicate { table: TableName::new("app", "embeddings").unwrap(), ..selection_predicate() },
                    rank: FuseRank::Vector { index: "embeddings".into(), vector: vec![F32(1.0)],
                        near: Some(Nearness::Approximate { recall: F64(0.75) }), within: None },
                    weight: F64(0.75), staged: Default::default(),
                },
                FuseComponent {
                    project: project.clone(), predicate: selection_predicate(),
                    rank: FuseRank::Spatial { index: "points".into(), area: SpatialArea::NearGeometry {
                        wkb: vec![1, 7, 0, 0, 0, 0, 0, 0, 0], radius_m: Some(F64(25.0)),
                    } },
                    weight: F64(2.0), staged: Staged::new(vec![row()], vec![]).unwrap(),
                },
            ],
            limit: 3,
            after: Some(fused_cursor(&selection_predicate().table)),
        },
    ];
    for shape in shapes {
        let section_after = supports_section_cursor(&shape).then_some(&opaque);
        let staged = if matches!(shape, Shape::Fuse { .. }) { Staged::default() } else {
            Staged::new(vec![row()], vec![(b"place".to_vec(), b"removed".to_vec())]).unwrap()
        };
        let request = Query {
            predicate: selection_predicate(), shape, section_after: None, staged,
        };
        let encoded = protobuf(query_to_wire(&request, section_after).unwrap());
        let mut malformed = encoded.clone();
        if let Some(proto::query::Shape::Fuse(fuse)) = &mut malformed.shape {
            fuse.components[1].project = None;
            assert!(query(&malformed).is_err());
        }
        if let Some(proto::query::Shape::Fuse(fuse)) = &encoded.shape {
            use proto::query::{fuse::component::Rank, spatial::Area};
            let Some(Rank::Spatial(probe)) = &fuse.components[2].rank else { panic!() };
            assert!(probe.project.is_none() && probe.after.is_none() && probe.limit == 0);
            for bad in [
                proto::query::Spatial { limit: 1, ..probe.clone() },
                proto::query::Spatial { project: Some(Default::default()), ..probe.clone() },
                proto::query::Spatial { after: fuse.after.clone(), ..probe.clone() },
                proto::query::Spatial { area: None, ..probe.clone() },
                proto::query::Spatial { area: Some(Area::Within(proto::Within {
                    west: Some(0.0), south: Some(0.0), east: Some(1.0), north: Some(1.0),
                })), ..probe.clone() },
            ] {
                let mut wire = encoded.clone();
                let Some(proto::query::Shape::Fuse(fuse)) = &mut wire.shape else { unreachable!() };
                fuse.components[2].rank = Some(Rank::Spatial(bad));
                assert!(query(&wire).is_err());
            }
        }
        assert_eq!(
            query(&encoded).unwrap(),
            DecodedQuery {
                query: request,
                section_after: section_after.cloned()
            }
        );
    }
}

#[test]
fn expiry_ordered_rows_preserve_bounds_projection_and_cursor() {
    let mut predicate = selection_predicate();
    predicate.filter = Some(Filter::And(vec![
        Filter::Compare { column: Column::Expires, op: Compare::Gt, value: Value::Timestamp(0) },
        Filter::Compare { column: Column::Expires, op: Compare::Le, value: Value::Timestamp(i64::MAX) },
    ]));
    let request = Query {
        predicate, staged: Default::default(), section_after: None,
        shape: Shape::Rows {
            project: Projection::Expiry, order: vec![OrderKey { column: Column::Expires, descending: false }],
            limit: 1, after: Some(Keyset(vec![Value::Timestamp(5), Value::Id(vec![7])])),
        },
    };
    let wire = protobuf(query_to_wire(&request, None).unwrap());
    assert_eq!(query(&wire).unwrap().query, request);
}

#[test]
fn spatial_queries_and_joins_preserve_independent_relations_and_optional_radii() {
    use SpatialRelation::*;
    let wkb = vec![1, 7, 0, 0, 0, 0, 0, 0, 0];
    let round_trip = |shape| {
        let request = Query { predicate: selection_predicate(), shape, section_after: None, staged: Default::default() };
        let wire = protobuf(query_to_wire(&request, None).unwrap());
        assert_eq!(query(&wire).unwrap().query, request);
        wire
    };
    let spatial = |area| Shape::Spatial { index: "geo".into(), area, project: Projection::All, limit: 3, after: None };
    let join = |area, relation| Shape::SpatialJoin {
        index: "geo".into(), area, relation, distance_m: None,
        right: JoinRight {
            predicate: selection_predicate(), index: "other".into(), project: Projection::All, staged: Default::default(),
        },
        project: Projection::All, limit: 3, after: None,
    };
    for area in [
        SpatialArea::NearGeometry { wkb: wkb.clone(), radius_m: None },
        SpatialArea::NearGeometry { wkb: wkb.clone(), radius_m: Some(F64(0.0)) },
        SpatialArea::CoveredByBox { west: F64(175.0), south: F64(-5.0), east: F64(-175.0), north: F64(5.0) },
    ] {
        round_trip(spatial(area.clone()));
        round_trip(join(area, CoveredBy));
    }
    for relation in [Intersects, Within, CoveredBy, Contains, Covers, Touches, Crosses, Overlaps, Equals] {
        let area = SpatialArea::Intersects { wkb: wkb.clone(), relation, distance_m: None };
        round_trip(spatial(area.clone()));
        let mut wire = round_trip(join(area, if relation == Within { Contains } else { Within }));
        let Some(proto::query::Shape::SpatialJoin(join)) = wire.shape.as_mut() else { unreachable!() };
        join.distance_m = Some(0.0);
        assert!(query(&wire).is_err());
    }
    let area = SpatialArea::Intersects { wkb: wkb.clone(), relation: Within, distance_m: Some(F64(0.0)) };
    for shape in [spatial(area.clone()), join(area, Intersects)] {
        let bad = Query { predicate: selection_predicate(), shape, section_after: None, staged: Default::default() };
        assert!(query_to_wire(&bad, None).is_err());
    }
    let left = SpatialArea::NearGeometry { wkb: wkb.clone(), radius_m: None };
    let mut wire = round_trip(join(left.clone(), Intersects));
    let Some(proto::query::Shape::SpatialJoin(probe)) = wire.shape.as_mut() else { unreachable!() };
    probe.relation = None;
    assert_eq!(query(&wire).unwrap().query.shape, join(left, Intersects));
    let mut area = proto::Intersects { wkb: wkb.clone().into(), ..Default::default() };
    assert_eq!(super::intersects(&area).unwrap(), SpatialArea::Intersects { wkb, relation: Intersects, distance_m: None });
    area.relation = Some(99);
    assert!(super::intersects(&area).is_err());
    area.relation = Some(proto::SpatialRelation::Touches as i32);
    area.distance_m = Some(0.0);
    assert!(super::intersects(&area).is_err());
}

#[test]
fn a_total_frame_preserves_zero_and_false_and_names_the_first_missing_coordinate() {
    let request = Query {
        predicate: selection_predicate(),
        shape: Shape::Total {
            index: "totals".into(),
            group: vec![Value::Utf8("x".into())],
            frame: Some(rtdb_index::total::TotalFrame {
                live_at: rtdb_value::timestamp::Timestamp(0), moving_valid_time: false,
            }),
        },
        section_after: None,
        staged: Staged::default(),
    };
    let encoded = protobuf(query_to_wire(&request, None).unwrap());
    assert_eq!(query(&encoded).unwrap().query, request);
    let Some(proto::query::Shape::Total(mut total)) = encoded.shape else { panic!("missing total") };
    total.frame.as_mut().unwrap().moving_valid_time = None;
    assert_eq!(decode_total_shape(&total).unwrap_err().message(), "total.frame.moving_valid_time is missing");
    total.frame.as_mut().unwrap().live_at_micros = None;
    assert_eq!(decode_total_shape(&total).unwrap_err().message(), "total.frame.live_at_micros is missing");
}

#[test]
fn a_strict_scan_cursor_round_trips_and_pins_its_read() {
    let cursor = section();
    let mut predicate = selection_predicate();
    predicate.partition_in.clear();
    predicate.partition_prefixes.clear();
    predicate.filter = None;
    let scan = Query {
        predicate,
        shape: Shape::StrictScan {
            cells: rtdb_domain::cell::CellRange::new(4, Some(99)).unwrap(),
            project: Projection::All,
            limit: 3,
        },
        staged: Default::default(),
        section_after: None,
    };
    let encoded = protobuf(query_to_wire(&scan, Some(&cursor)).unwrap());
    assert_eq!(query(&encoded).unwrap(), DecodedQuery { query: scan, section_after: Some(cursor.clone()) });
    let mut request = crate::v1::QueryRequest { queries: vec![encoded], ..Default::default() };
    assert_eq!(typed_read_cursor_cut(&request).unwrap(), Some(cursor.cut()));
    pin_typed_read(&mut request).unwrap();
    assert_eq!(ReadAt::from_wire(request.selector.as_ref()).unwrap(), ReadAt::Exact(cursor.cut().position()));
    assert_eq!(request.named_database(), Some(cursor.cut().database_id().as_slice()));
}

#[test]
fn a_definition_round_trips_its_uncovered_fields() {
    let def = schema();
    let uncovered_fields = def.columns.iter().map(|column| column.name.clone()).collect();
    let wire = protobuf(definition_with_coverage_to_wire(&def, Some("label"), &uncovered_fields));
    let decoded = definition(&wire).unwrap();
    assert_eq!(decoded.uncovered_fields, uncovered_fields);
    let mut repeated = wire;
    repeated.uncovered_fields.push(repeated.uncovered_fields[0].clone());
    assert!(definition(&repeated).is_err());
}

#[test]
fn codec_round_trips_governed_definition_and_all_guards() {
    let def = schema();
    let wire = protobuf(definition_to_wire(&def, Some("label")));
    assert_eq!(
        definition(&wire).unwrap(),
        DecodedDefinition {
            def,
            visibility: Some(ScopeTagColumn {
                column: "label".into()
            }),
            uncovered_fields: Default::default(),
        }
    );

    for assertion in [
        Guard::Absent {
            predicate: selection_predicate(),
        },
        Guard::Unchanged {
            predicate: selection_predicate(),
            since: 9,
        },
        Guard::Witnessed {
            sealed: vec![1, 0, 3, 5],
        },
    ] {
        assert_eq!(
            guard(&protobuf(guard_to_wire(&assertion).unwrap())).unwrap(),
            assertion
        );
    }
}

#[test]
fn decimal_totals_round_trip_their_declaration_rows_and_wire_coefficients() {
    let mut def = schema();
    let amount = Value::Decimal { scale: 4, unscaled: -10i128.pow(37) };
    def.columns.push(ColumnDef {
        name: "amount".into(), ty: ColumnType::Decimal { precision: 38, scale: 4 }, nullable: true,
        backfill: Some(amount.clone()),
    });
    def.indexes.push(IndexDef {
        name: "total".into(),
        kind: IndexKind::Total { group_by: Vec::new(), sums: vec!["amount".into()], keeps_erased: false, overflow: Overflow::Clamp, on_expire: Default::default(), bound: None, },
    });
    let wire = protobuf(definition_to_wire(&def, None));
    assert_eq!(definition(&wire).unwrap().def, def);
    let mut invalid_policy = wire.clone();
    let Some(proto::index_def::Kind::Total(total)) = &mut invalid_policy.indexes[0].kind else { unreachable!() };
    total.overflow = Some(77);
    assert!(definition(&invalid_policy).is_err());
    let lost = |lose: fn(&mut proto::index_def::Total)| {
        let mut wire = wire.clone();
        let Some(proto::index_def::Kind::Total(total)) = &mut wire.indexes[0].kind else { unreachable!() };
        lose(total);
        definition(&wire).unwrap_err().message().to_owned()
    };
    assert_eq!(lost(|total| total.limit = None), "total.limit is missing", "a lost bound does not let every spend through");
    assert_eq!(lost(|total| total.keeps_erased = None), "total.keeps_erased is missing");
    assert_eq!(lost(|total| total.on_expire = None), "total.on_expire is missing");
    assert_eq!(lost(|total| total.overflow = None), "total.overflow is missing");

    assert!(!def.columns[2].ty.admits(&Value::Decimal { scale: 3, unscaled: 12 }));
    assert!(!def.columns[2].ty.admits(&Value::Decimal { scale: 4, unscaled: 10i128.pow(38) }));

    let mut row = row();
    row.columns.insert("amount".into(), amount);
    let ipc = rows::encode(&def, std::slice::from_ref(&row), None).unwrap();
    assert_eq!(rows::decode(&def, &ipc).unwrap(), [row.clone()]);
    assert_eq!(rows::decode_untyped(&ipc).unwrap(), [row]);

    let reply = DecodedAnswer {
        answer: Answer::Total { count: 2, sums: vec![i128::MIN] }, section_footprint: None, witness: None, count_contributors: None, row_system_from: None, unwitnessed: false,
    };
    let wire = protobuf(answer_to_wire(&def, &reply).unwrap());
    let Some(proto::answer::Answer::Total(total)) = &wire.answer else { panic!("expected a total") };
    assert_eq!(total.sums[0].as_ref(), i128::MIN.to_be_bytes().as_slice());
    assert_eq!(answer(&def, &wire).unwrap(), reply);
}

#[test]
fn a_decoded_answer_preserves_its_seal_on_the_wire() {
    let def = schema();
    let sealed = bytes::Bytes::from_static(b"opaque recorded answer");
    let wire = proto::Answer {
        answer: Some(proto::answer::Answer::Count(7)),
        witness: Some(proto::QueryWitness { token: sealed.clone(), recipe: Bytes::from_static(b"opaque replay input") }), count_contributors: None,
        summary_footprint: None,
    };
    let decoded = answer(&def, &protobuf(wire.clone())).unwrap();
    assert_eq!(decoded.witness.as_ref().map(|witness| &witness.token), Some(&sealed));
    assert_eq!(protobuf(answer_to_wire(&def, &decoded).unwrap()), wire);
}

#[test]
fn a_held_count_contributor_page_round_trips_its_projection_and_occurrence() {
    use rtdb_index::projection::VersionId;
    use rtdb_read::count_contributors::{Contributor, Occurrence, Page};

    let def = schema();
    let projected = Contributor {
        id: b"one".to_vec(),
        place: b"place".to_vec(),
        label: Some(b"label".to_vec()),
        units: BTreeSet::from([b"unit".to_vec()]),
        valid: rtdb_schema::model::ValidTime::new(4, Some(9)).unwrap(),
        columns: BTreeMap::from([("name".into(), Value::Utf8("release source".into()))]),
        occurrence: Some(Occurrence {
            version: VersionId { iid: [1; 16], system_from: 4, version: 5, ordinal: 3 },
            database: Some([2; 16]),
            position: 5,
        }),
    };
    let reply = DecodedAnswer {
        answer: Answer::Count(2), section_footprint: None, witness: None,
        count_contributors: Some(Page {
            contributors: vec![projected],
            next: Some(rtdb_read::count_contributors::Position {
                key: rtdb_storage_encoding::row_key::row_key(b"place", b"one"), valid_from: 4, delivered: 1,
            }),
            charge: 184,
        }),
        row_system_from: None, unwitnessed: false,
    };
    let mut wire = protobuf(answer_to_wire(&def, &reply).unwrap());
    assert_eq!(wire.count_contributors.as_ref().unwrap().frames.iter().map(Bytes::len).collect::<Vec<_>>(), [184]);
    assert_eq!(answer(&def, &wire).unwrap(), reply);
    let frames = &mut wire.count_contributors.as_mut().unwrap().frames;
    frames[0] = [frames[0].as_ref(), &[0]].concat().into();
    assert!(answer(&def, &wire).is_err());
    let mut misstated = reply;
    misstated.count_contributors.as_mut().unwrap().charge += 1;
    assert!(answer_to_wire(&def, &misstated).is_err());
}

#[test]
fn a_count_contributor_digest_round_trips_with_its_derived_witness() {
    let def = schema();
    let footprint = ReadFootprint {
        table: def.table.clone(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
        derived: Some(Bytes::from_static(b"sealed count witness")), text_statistics_partition_limit: false,
        text_scores_may_be_sampled: false,
        count_contributor_digest: Some([9; 32]),
        aggregate_contributor_digest: None,
    };
    let reply = DecodedAnswer { answer: Answer::Count(3), section_footprint: Some(footprint), witness: None, count_contributors: None, row_system_from: None, unwitnessed: false };
    let mut wire = protobuf(answer_to_wire(&def, &reply).unwrap());
    assert_eq!(answer(&def, &wire).unwrap(), reply);
    wire.summary_footprint.as_mut().unwrap().count_contributor_digest = Some(Bytes::from_static(b"short"));
    assert!(answer(&def, &wire).is_err());
}

#[test]
fn an_unwitnessed_answer_says_so_and_presents_nothing() {
    use proto::read_footprint::Dependency;

    let def = schema();
    let footprint = ReadFootprint {
        table: def.table.clone(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(), derived: None,
        text_statistics_partition_limit: false, text_scores_may_be_sampled: false,
        count_contributor_digest: None, aggregate_contributor_digest: None,
    };
    for value in [Answer::Count(3), Answer::Groups(Vec::new())] {
        let reply = DecodedAnswer {
            answer: value, section_footprint: Some(footprint.clone()), witness: None,
            count_contributors: None, row_system_from: None, unwitnessed: true,
        };
        let wire = protobuf(answer_to_wire(&def, &reply).unwrap());
        assert!(matches!(wire.summary_footprint.as_ref().unwrap().dependency, Some(Dependency::Unwitnessed(_))));
        assert_eq!(answer(&def, &wire).unwrap(), reply);

        let recorded = proto::Answer { witness: Some(proto::QueryWitness { token: Bytes::from_static(b"handle"), ..Default::default() }), ..wire.clone() };
        assert!(answer(&def, &recorded).is_err());
        let mut digest = wire;
        digest.summary_footprint.as_mut().unwrap().count_contributor_digest = Some(Bytes::from_static(&[9; 32]));
        assert!(answer(&def, &digest).is_err());
    }
}

#[test]
fn aggregate_contributor_evidence_requires_a_complete_value_witness() {
    let def = schema();
    for value in [Answer::Groups(Vec::new()), Answer::Total { count: 0, sums: Vec::new() }] {
        let footprint = ReadFootprint {
            table: def.table.clone(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
            derived: Some(Bytes::from_static(b"sealed aggregate witness")), text_statistics_partition_limit: false,
            text_scores_may_be_sampled: false,
            count_contributor_digest: None, aggregate_contributor_digest: Some([9; 32]),
        };
        let reply = DecodedAnswer { answer: value, section_footprint: Some(footprint), witness: None, count_contributors: None, row_system_from: None, unwitnessed: false };
        let mut wire = protobuf(answer_to_wire(&def, &reply).unwrap());
        assert_eq!(answer(&def, &wire).unwrap(), reply);
        wire.summary_footprint.as_mut().unwrap().aggregate_contributor_digest = Some(Bytes::from_static(b"short"));
        assert!(answer(&def, &wire).is_err());
    }
}

#[test]
fn codec_round_trips_section_pages_ranked_pages_and_summary_answers() {
    let def = schema();
    let row = (
        row(),
        AdapterOrigin::Committed {
            database: Some([9; 16]),
            position: 22,
        },
    );
    let footprint = ReadFootprint {
        table: def.table.clone(),
        partition_in: BTreeSet::from([b"place".to_vec()]),
        partition_prefixes: BTreeSet::new(),
        derived: Some(Bytes::from_static(b"the original R26 witness")),
        text_statistics_partition_limit: true,
        text_scores_may_be_sampled: true,
        count_contributor_digest: None,
        aggregate_contributor_digest: None,
    };
    let page = RankedPage {
        rows: vec![(row.clone(), F64(0.5))],
        resume: Some(ranked()),
        footprint: footprint.clone(),
        meta: None,
    };
    let served = VectorServed {
        route: rtdb_read::query::VectorRoute::Router,
        mode: Nearness::Approximate { recall: F64(0.95) },
        exact: false,
        bound: F64(0.6),
        examined: 7,
        beyond: 3,
        after_approximate: true,
    };
    let fused = RankedPage {
        rows: vec![(
            FusedHit {
                table: footprint.table.clone(),
                row: row.clone(),
                ranks: vec![Some(1), None],
            },
            F64(0.01),
        )],
        resume: Some(fused_cursor(&footprint.table)),
        footprint: footprint.clone(),
        meta: None,
    };
    let component_footprints = vec![footprint.clone(), ReadFootprint {
        table: TableName::new("app", "embeddings").unwrap(), ..footprint.clone()
    }];
    for (body, section_footprint) in [
        (
            Answer::Rows {
                rows: vec![row.clone()],
                resume: Some(Keyset(vec![Value::Id(vec![7])])),
            },
            None,
        ),
        (
            Answer::SectionRows {
                rows: vec![row],
                resume: section(),
            },
            Some(footprint.clone()),
        ),
        (Answer::Count(7), None),
        (
            Answer::Groups(vec![Group {
                key: vec![Value::Bool(true)],
                measures: vec![Value::Null],
            }]),
            None,
        ),
        (
            Answer::Total {
                count: 10,
                sums: vec![i128::MAX, i128::MIN],
            },
            Some(footprint.clone()),
        ),
        (
            Answer::SectionAggregate {
                fragment: AggregateFragment::Groups(vec![GroupFragment {
                    key: vec![Value::Int64(8)],
                    measures: vec![
                        MeasureFragment::Value(Value::Bool(true)),
                        MeasureFragment::IntegerSum(-14),
                    ],
                }]),
                resume: Some(section()),
            },
            Some(footprint),
        ),
        (Answer::Ranked(page.clone()), None),
        (Answer::Nearest { page, served }, None),
        (
            Answer::Fused {
                page: fused,
                served: vec![None, Some(served)],
                truncated: vec![true, false],
                footprints: component_footprints,
            },
            None,
        ),
    ] {
        let reply = DecodedAnswer {
            answer: body,
            section_footprint,
            witness: None, count_contributors: None, row_system_from: None, unwitnessed: false,
        };
        assert_eq!(
            answer(&def, &protobuf(answer_to_wire(&def, &reply).unwrap())).unwrap(),
            reply
        );
    }
}

// SHARD-v2 R59 (fixture is a guess, unrun): a total's bound crosses data.v1 and back, and a total without one is unchanged.
#[test]
fn a_totals_bound_round_trips_through_its_declaration() {
    let mut def = schema();
    def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: true, backfill: Some(Value::Int64(0)) });
    let total = |bound| IndexDef {
        name: "total".into(),
        kind: IndexKind::Total {
            group_by: Vec::new(), sums: vec!["amount".into()], keeps_erased: false, overflow: Default::default(),
            on_expire: Default::default(), bound,
        },
    };
    for max in [None, Some(0), Some(500)] {
        def.indexes = vec![total(max.map(|max| rtdb_schema::model::TotalBound::new("amount".into(), max, Vec::new())))];
        let wire = protobuf(definition_to_wire(&def, None));
        let Some(proto::index_def::Kind::Total(total_wire)) = &wire.indexes[0].kind else { unreachable!() };
        assert_eq!(match total_wire.limit.as_ref().unwrap() {
            proto::index_def::total::Limit::Bound(bound) => bound.max,
            proto::index_def::total::Limit::Unbounded(_) => None,
        }, max);
        assert_eq!(definition(&wire).unwrap().def, def);
    }
}

#[test]
fn columnar_decode_submit_matches_row_decode_bit_for_bit_across_all_types() {
    let def = TableDef {
        table: TableName::new("app", "all_types").unwrap(),
        columns: vec![
            ColumnDef { name: "b".into(), ty: ColumnType::Bool, nullable: true, backfill: None },
            ColumnDef { name: "i".into(), ty: ColumnType::Int64, nullable: true, backfill: None },
            ColumnDef { name: "f".into(), ty: ColumnType::Float64, nullable: true, backfill: None },
            ColumnDef { name: "d".into(), ty: ColumnType::Decimal { precision: 18, scale: 3 }, nullable: true, backfill: None },
            ColumnDef { name: "s".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
            ColumnDef { name: "bin".into(), ty: ColumnType::Binary, nullable: true, backfill: None },
            ColumnDef { name: "rid".into(), ty: ColumnType::Id, nullable: true, backfill: None },
            ColumnDef { name: "ts".into(), ty: ColumnType::Timestamp, nullable: true, backfill: None },
            ColumnDef { name: "vec".into(), ty: ColumnType::Vector { dims: 3 }, nullable: true, backfill: None },
            ColumnDef { name: "pt".into(), ty: ColumnType::Point, nullable: true, backfill: None },
            ColumnDef { name: "lst".into(), ty: ColumnType::List(Box::new(ColumnType::Int64)), nullable: true, backfill: None },
            ColumnDef {
                name: "st".into(),
                ty: ColumnType::Struct(vec![
                    FieldType { name: "a".into(), ty: ColumnType::Utf8, nullable: true },
                    FieldType { name: "n".into(), ty: ColumnType::Int64, nullable: true },
                ]),
                nullable: true,
                backfill: None,
            },
        ],
        indexes: Vec::new(),
        valid_mode: true.into(),
        expires: true,
        primary_key: vec!["_id".into()], partition_by: None,
    };

    let r1 = Row {
        key: rtdb_schema::model::PrimaryKey { prefix: b"tenant-a".to_vec(), suffix: b"row-1".to_vec() },
        units: BTreeSet::from([b"unit-0001".to_vec(), b"unit-0002".to_vec()]),
        valid: ValidTime { from: 100, to: Some(500) },
        expires: Some(900),
        columns: BTreeMap::from([
            ("b".into(), Value::Bool(true)),
            ("i".into(), Value::Int64(-42)),
            ("f".into(), Value::Float64(F64(3.25))),
            ("d".into(), Value::Decimal { scale: 3, unscaled: 987_654 }),
            ("s".into(), Value::Utf8("hello".into())),
            ("bin".into(), Value::Binary(vec![0, 1, 255])),
            ("rid".into(), Value::Id(b"ref-42".to_vec())),
            ("ts".into(), Value::Timestamp(123_456)),
            ("vec".into(), Value::Vector(vec![F32(1.0), F32(-0.5), F32(0.25)])),
            ("pt".into(), Value::Point { lon: F64(2.35), lat: F64(48.85) }),
            ("lst".into(), Value::List(vec![Value::Int64(1), Value::Null, Value::Int64(3)])),
            ("st".into(), Value::Struct(BTreeMap::from([
                ("a".into(), Value::Utf8("nested".into())),
                ("n".into(), Value::Int64(7)),
            ]))),
        ]),
    };
    let r2 = Row {
        key: rtdb_schema::model::PrimaryKey { prefix: b"tenant-b".to_vec(), suffix: b"row-2".to_vec() },
        units: BTreeSet::new(),
        valid: ValidTime::ALWAYS,
        expires: None,
        columns: BTreeMap::from([("s".into(), Value::Utf8("sparse".into()))]),
    };

    assert!(rows::encode(&def, std::slice::from_ref(&r1), None).is_err());
    let mut r1 = r1;
    r1.columns.insert("lst".into(), Value::List(vec![Value::Int64(1), Value::Int64(3)]));
    let ipc = rows::encode(&def, &[r1, r2], None).unwrap();
    let row_decoded = rows::decode_submit(&ipc).unwrap();
    let col_decoded = rows::decode_submit_columnar(&ipc, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
    assert_eq!(col_decoded.len(), row_decoded.len());

    for (idx, legacy) in row_decoded.iter().enumerate() {
        assert_eq!(col_decoded.row_charged_bytes(idx).unwrap(), legacy.image().charged_bytes());
        assert_eq!(col_decoded.put_row(idx).unwrap(), legacy.put());
    }

    // Malformed Arrow IPC stream is refused identically by both decoders.
    assert!(rows::decode_submit_columnar(b"not-arrow-ipc", &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_err());
    assert!(rows::decode_submit(b"not-arrow-ipc").is_err());
}

/// A client may compress its rows. What they take once they are read is charged to the call, and goes back with the batch.
#[test]
fn compressed_rows_of_a_submit_are_charged_by_what_they_hold() {
    use rtdb_arrow_ipc::{CompressionType, MetadataVersion, writer::{IpcWriteOptions, StreamWriter}};
    use rtdb_budget::memory::MemoryBudget;

    let def = TableDef {
        table: TableName::new("app", "texts").unwrap(),
        columns: vec![ColumnDef { name: "s".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: Vec::new(),
        valid_mode: true.into(),
        expires: true,
        primary_key: vec!["_id".into()], partition_by: None,
    };
    let row = Row {
        key: rtdb_schema::model::PrimaryKey { prefix: b"tenant-a".to_vec(), suffix: b"row-1".to_vec() },
        units: BTreeSet::new(),
        valid: ValidTime::ALWAYS,
        expires: None,
        columns: BTreeMap::from([("s".into(), Value::Utf8("0".repeat(1 << 20)))]),
    };
    let plain = rows::encode(&def, &[row], None).unwrap();
    let batch = rtdb_arrow_ipc::reader::StreamReader::try_new(plain.as_ref(), None).unwrap().next().unwrap().unwrap();
    let options = IpcWriteOptions::try_new(64, false, MetadataVersion::V5).unwrap()
        .try_with_compression(Some(CompressionType::ZSTD)).unwrap();
    let mut writer = StreamWriter::try_new_with_options(Vec::new(), batch.schema_ref(), options).unwrap();
    writer.write(&batch).unwrap();
    let packed = writer.into_inner().unwrap();
    assert!(packed.len() < 1 << 14);

    let short = MemoryBudget::new(1 << 19);
    assert!(matches!(rows::decode_submit_columnar(&packed, &short), Err(super::append::AppendEnvelopeError::OverMemory(_))));
    assert_eq!(short.used_bytes(), 0);
    let memory = MemoryBudget::new(1 << 22);
    let decoded = rows::decode_submit_columnar(&packed, &memory).unwrap();
    assert!(decoded.len() == 1 && memory.used_bytes() >= 1 << 20);
    drop(decoded);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn remaining_answer_payloads_stream_and_preserve_legacy_compat() {
    use rtdb_index::projection::VersionId;
    use rtdb_read::count_contributors::{Contributor, Occurrence, Page};

    let def = schema();

    // 1. Answer.Groups streams via arrow_ipc (including nulls and heterogeneous columns)
    // and still decodes legacy repeated Group.
    let groups_val = vec![
        Group {
            key: vec![Value::Utf8("us".into()), Value::Int64(1)],
            measures: vec![Value::Int64(100), Value::Null],
        },
        Group {
            key: vec![Value::Utf8("eu".into()), Value::Null],
            measures: vec![Value::Int64(250), Value::Null],
        },
    ];
    let groups_reply = DecodedAnswer {
        answer: Answer::Groups(groups_val.clone()),
        section_footprint: None,
        witness: None,
        count_contributors: None,
        row_system_from: None, unwitnessed: false,
    };
    let wire_groups = protobuf(answer_to_wire(&def, &groups_reply).unwrap());
    let Some(proto::answer::Answer::Groups(g)) = &wire_groups.answer else {
        panic!("expected Groups");
    };
    assert!(!g.arrow_ipc.is_empty(), "Groups must stream via arrow_ipc");
    assert!(g.groups.is_empty(), "Groups should not duplicate protobuf rows");
    assert_eq!(answer(&def, &wire_groups).unwrap(), groups_reply);

    // Legacy repeated Group fallback decodes identically.
    let legacy_groups = proto::Answer {
        answer: Some(proto::answer::Answer::Groups(proto::answer::Groups {
            groups: groups_val.iter().map(group_to_wire).collect(),
            arrow_ipc: Bytes::new(),
        })),
        ..Default::default()
    };
    assert_eq!(answer(&def, &legacy_groups).unwrap(), groups_reply);

    // 2. Answer.Fused streams via arrow_ipc across heterogeneous multi-table hits.
    let footprint_a = ReadFootprint {
        table: def.table.clone(),
        partition_in: BTreeSet::from([b"place".to_vec()]),
        partition_prefixes: BTreeSet::new(),
        derived: Some(Bytes::from_static(b"witness-a")),
        text_statistics_partition_limit: false,
        text_scores_may_be_sampled: false,
        count_contributor_digest: None,
        aggregate_contributor_digest: None,
    };
    let table_b = TableName::new("app", "other").unwrap();
    let footprint_b = ReadFootprint { table: table_b.clone(), ..footprint_a.clone() };
    let mut row_b = row();
    row_b.key.suffix = b"id-b".to_vec();
    row_b.columns.insert("private_region".into(), Value::Null);
    // Same column name "name" with a DIFFERENT type across tables exercises dynamic wire_value column encoding!
    row_b.columns.insert("name".into(), Value::Int64(777));
    let fused_reply = DecodedAnswer {
        answer: Answer::Fused {
            page: RankedPage {
                rows: vec![
                    (
                        FusedHit {
                            table: def.table.clone(),
                            row: (row(), AdapterOrigin::Committed { database: Some([3; 16]), position: 10 }),
                            ranks: vec![Some(1), None],
                        },
                        F64(0.9),
                    ),
                    (
                        FusedHit {
                            table: table_b.clone(),
                            row: (row_b, AdapterOrigin::Staged),
                            ranks: vec![None, Some(2)],
                        },
                        F64(0.4),
                    ),
                ],
                resume: Some(fused_cursor(&def.table)),
                footprint: footprint_a.clone(),
                meta: None,
            },
            served: vec![None, None],
            truncated: vec![false, true],
            footprints: vec![footprint_a, footprint_b],
        },
        section_footprint: None,
        witness: None,
        count_contributors: None,
        row_system_from: None, unwitnessed: false,
    };
    let mut empty = fused_reply.clone();
    let Answer::Fused { page, .. } = &mut empty.answer else { unreachable!() };
    page.rows.clear();
    let wire_empty = protobuf(answer_to_wire(&def, &empty).unwrap());
    assert_eq!(answer(&def, &wire_empty).unwrap(), empty);
    for (dependencies, reports, flags) in [
        (3, 2, 2), (2, 3, 2), (2, 2, 3), (1, 2, 2), (2, 1, 2), (2, 2, 1), (1, 1, 1), (33, 33, 33),
    ] {
        let mut malformed = empty.clone();
        let Answer::Fused { footprints, served, truncated, .. } = &mut malformed.answer else { unreachable!() };
        footprints.resize(dependencies, footprints[0].clone());
        served.resize(reports, None);
        truncated.resize(flags, false);
        assert!(answer_to_wire(&def, &malformed).is_err());
    }
    let wire_fused = protobuf(answer_to_wire(&def, &fused_reply).unwrap());
    let Some(proto::answer::Answer::Fused(f)) = &wire_fused.answer else {
        panic!("expected Fused");
    };
    assert!(!f.arrow_ipc.is_empty(), "Fused must stream via arrow_ipc");
    assert!(f.hits.is_empty(), "Fused should not duplicate protobuf hits");
    assert_eq!(answer(&def, &wire_fused).unwrap(), fused_reply);
    let mut mixed = wire_fused.clone();
    let Some(proto::answer::Answer::Fused(fused)) = &mut mixed.answer else { unreachable!() };
    fused.components[1].footprint.as_mut().unwrap().dependency =
        Some(proto::read_footprint::Dependency::Unwitnessed(proto::Empty {}));
    assert!(answer(&def, &mixed).is_err(), "one part of an answer cannot be unwitnessed alone");

    // 3. Query.Staged streams via arrow_ipc (additions + retractions).
    let mut staged_row = row();
    staged_row.columns.insert("region".into(), Value::Null);
    let staged_overlay = Staged::new(
        vec![staged_row.clone()],
        vec![(b"place".to_vec(), b"retracted-id".to_vec())],
    )
    .unwrap();
    let staged_query = Query {
        predicate: selection_predicate(),
        shape: Shape::Count,
        staged: staged_overlay.clone(),
        section_after: None,
    };
    let wire_q = protobuf(query_to_wire(&staged_query, None).unwrap());
    let wire_staged = wire_q.staged.as_ref().unwrap();
    assert!(!wire_staged.arrow_ipc.is_empty(), "Staged must stream via arrow_ipc");
    assert!(wire_staged.additions.is_empty());
    assert!(wire_staged.retractions.is_empty());
    assert_eq!(query(&wire_q).unwrap().query, staged_query);

    // Legacy Query.Staged protobuf fallback still decodes identically.
    let mut staged_rows = wire_q.clone();
    staged_rows.staged = Some(proto::query::Staged {
        instant_series: Vec::new(),
        additions: vec![encode::typed_row_to_wire(&staged_row)],
        retractions: vec![rtdb_storage_encoding::row_key::row_key(b"place", b"retracted-id").into()],
        arrow_ipc: Bytes::new(),
    });
    assert_eq!(query(&staged_rows).unwrap().query, staged_query);

    // 4. CountContributorPage carries one frame per contributor (with empty page staying Default).
    let empty_cc_reply = DecodedAnswer {
        answer: Answer::Count(0),
        section_footprint: None,
        witness: None,
        count_contributors: Some(Page { contributors: Vec::new(), next: None, charge: 0 }),
        row_system_from: None, unwitnessed: false,
    };
    let wire_empty_cc = protobuf(answer_to_wire(&def, &empty_cc_reply).unwrap());
    assert_eq!(wire_empty_cc.count_contributors, Some(proto::CountContributorPage::default()));
    assert_eq!(answer(&def, &wire_empty_cc).unwrap(), empty_cc_reply);

    let full_cc_reply = DecodedAnswer {
        answer: Answer::Count(2),
        section_footprint: None,
        witness: None,
        row_system_from: None, unwitnessed: false,
        count_contributors: Some(Page {
            contributors: vec![
                Contributor {
                    id: b"c1".to_vec(),
                    place: b"p1".to_vec(),
                    label: Some(b"lbl".to_vec()),
                    units: BTreeSet::from([b"u1".to_vec(), b"u2".to_vec()]),
                    valid: ValidTime::new(10, Some(20)).unwrap(),
                    columns: BTreeMap::from([
                        ("name".into(), Value::Utf8("alice".into())),
                        ("region".into(), Value::Null),
                        ("balance".into(), Value::Float64(F64(-0.0))),
                    ]),
                    occurrence: Some(Occurrence {
                        version: VersionId { iid: [5; 16], system_from: 10, version: 12, ordinal: 1 },
                        database: Some([6; 16]),
                        position: 12,
                    }),
                },
                Contributor {
                    id: b"c2".to_vec(),
                    place: b"p2".to_vec(),
                    label: None,
                    units: BTreeSet::new(),
                    valid: ValidTime::ALWAYS,
                    columns: BTreeMap::new(),
                    occurrence: None,
                },
            ],
            next: Some(rtdb_read::count_contributors::Position {
                key: rtdb_storage_encoding::row_key::row_key(b"p2", b"c2"), valid_from: ValidTime::ALWAYS.from, delivered: 2,
            }),
            charge: 263,
        }),
    };
    let wire_full_cc = protobuf(answer_to_wire(&def, &full_cc_reply).unwrap());
    let cc = wire_full_cc.count_contributors.as_ref().unwrap();
    assert_eq!(cc.frames.iter().map(Bytes::len).collect::<Vec<_>>(), [216, 47]);
    assert_eq!(answer(&def, &wire_full_cc).unwrap(), full_cc_reply);
}


#[test]
fn same_binary_storage_does_not_authorize_relabelling_an_id() {
    let mut def = schema();
    def.columns = vec![ColumnDef { name: "ref".into(), ty: ColumnType::Id, nullable: true, backfill: None }];
    let ipc = rows::encode(&def, &[], None).unwrap();
    def.columns[0].ty = ColumnType::Binary;
    assert!(rows::decode(&def, &ipc).is_err());
}

#[test]
fn a_second_stream_is_not_part_of_one_table() {
    let def = schema();
    let ipc = rows::encode(&def, &[row()], None).unwrap();
    let joined = [ipc.as_ref(), ipc.as_ref()].concat();
    assert!(rows::decode(&def, &joined).is_err());
    assert!(rows::decode_submit(&joined).is_err());
    assert!(rows::decode_submit_columnar(&joined, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_err());
}

#[test]
fn instant_valid_mode_round_trips_and_unknown_modes_refuse() {
    use rtdb_schema::model::ValidMode;
    let mut def = schema();
    def.columns[1] = ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: false, backfill: None };
    for mode in [ValidMode::None, ValidMode::Period, ValidMode::Instant] {
        def.valid_mode = mode;
        let wire = protobuf(definition_to_wire(&def, None));
        assert_eq!(wire.valid_mode, Some(mode as i32));
        assert_eq!(definition(&wire).unwrap().def, def);
    }
    let mut wire = definition_to_wire(&def, None);
    wire.valid_mode = Some(3);
    assert!(definition(&wire).is_err());
}

#[test]
fn a_value_keeps_the_sign_of_its_zeros_and_no_field_is_dropped() {
    use crate::v1::tables::typed_value::{self as wire, Value as Wire};
    let point = Value::Point { lon: F64(-0.0), lat: F64(0.0) };
    let sent = value_to_wire(&point);
    assert_ne!(sent.encode_to_vec(), value_to_wire(&Value::Point { lon: F64(0.0), lat: F64(0.0) }).encode_to_vec());
    let Value::Point { lon, lat } = value(Some(&protobuf(sent))).unwrap() else { panic!("a point reads back as a point") };
    assert_eq!((lon.0.to_bits(), lat.0.to_bits()), ((-0.0f64).to_bits(), 0.0f64.to_bits()));

    let half = proto::TypedValue { value: Some(Wire::Point(wire::Point { lon: Some(1.0), lat: None })) };
    assert!(value(Some(&half)).is_err(), "a point without a latitude");
    let field = |item| wire::Field { name: "a".into(), value: Some(value_to_wire(&Value::Int64(item))) };
    let twice = proto::TypedValue { value: Some(Wire::Struct(wire::Fields { fields: vec![field(1), field(2)] })) };
    assert!(value(Some(&twice)).is_err(), "a struct that names a field twice");
}

/// Each kind of column with a null row, at the top, in a struct and in a list. The encoder refuses a batch that holds more
/// than its rows, so a builder that says nothing of the children of a null would refuse a good answer.
#[test]
fn a_null_of_every_type_is_encoded() {
    use rtdb_schema::model::FieldType;
    let scalars = [
        (ColumnType::Bool, Value::Bool(true)), (ColumnType::Int64, Value::Int64(7)), (ColumnType::Utf8, Value::Utf8("a".into())),
        (ColumnType::Binary, Value::Binary(vec![1])), (ColumnType::Timestamp, Value::Timestamp(5)),
        (ColumnType::Vector { dims: 3 }, Value::Vector(vec![F32(1.0), F32(2.0), F32(3.0)])),
        (ColumnType::Point, Value::Point { lon: F64(2.0), lat: F64(4.0) }),
    ];
    for (ty, value) in scalars {
        let record = ColumnType::Struct(vec![FieldType { name: "f".into(), ty: ty.clone(), nullable: true }]);
        let list = ColumnType::List(Box::new(ty.clone()));
        let shapes = [
            (ty.clone(), value.clone()),
            (record, Value::Struct([("f".to_owned(), value.clone())].into())),
            (list, Value::List(vec![value.clone(), value.clone()])),
        ];
        for (ty, value) in shapes {
            let array = rows::build(&ty, &[&Value::Null, &value, &Value::Null]).unwrap();
            let batch = arrow_array::RecordBatch::try_from_iter_with_nullable([("c", array, true)]).unwrap();
            assert!(rtdb_columnar::page_holds_only_rows(&batch).unwrap(), "{ty:?}");
            assert!(rows::encode_built(&batch, None).is_ok(), "{ty:?}");
        }
    }
}

#[test]
fn a_lost_number_of_a_request_is_refused_and_never_read_as_zero() {
    let kept = protobuf(ranked_cursor_to_wire(&ranked()));
    assert_eq!(ranked_cursor(&kept).unwrap(), ranked());
    for lost in [
        proto::RankedCursor { primary_key: Default::default(), ..kept.clone() },
        proto::RankedCursor { primary_key: vec![1, 0].into(), ..kept.clone() },
        proto::RankedCursor { score: None, ..kept.clone() },
        proto::RankedCursor { cell: None, ..kept.clone() },
        proto::RankedCursor { ordinal: None, ..kept.clone() },
        proto::RankedCursor { valid_from_micros: None, ..kept },
    ] {
        assert!(ranked_cursor(&lost).is_err(), "{lost:?}");
    }

    let column = Some(proto::Column { column: Some(proto::column::Column::Id(proto::Empty {})) });
    let refused = super::order(&[proto::OrderKey { column, descending: None }]).unwrap_err();
    assert_eq!(refused.message(), "order.descending is missing");
}

#[test]
fn spatial_filter_areas_round_trip_and_require_coordinates_and_bounded_wkb() {
    use proto::filter::{Filter as Wire, Spatial, spatial::Area};
    for area in [
        SpatialArea::Within { west: F64(175.0), south: F64(-5.0), east: F64(-175.0), north: F64(5.0) },
        SpatialArea::CoveredByBox { west: F64(175.0), south: F64(-5.0), east: F64(-175.0), north: F64(5.0) },
        SpatialArea::Near { lon: F64(1.0), lat: F64(2.0), radius_m: F64(20.0) },
        SpatialArea::NearGeometry { wkb: vec![1, 7, 0, 0, 0, 0, 0, 0, 0], radius_m: Some(F64(2.0)) },
        SpatialArea::NearGeometry { wkb: vec![1, 7, 0, 0, 0, 0, 0, 0, 0], radius_m: None },
        SpatialArea::Intersects {
            wkb: vec![1, 7, 0, 0, 0, 0, 0, 0, 0], relation: SpatialRelation::Intersects, distance_m: Some(F64(0.0)),
        },
        SpatialArea::Intersects {
            wkb: vec![1, 7, 0, 0, 0, 0, 0, 0, 0], relation: SpatialRelation::CoveredBy, distance_m: None,
        },
        SpatialArea::Knn { lon: F64(-0.0), lat: F64(45.0) },
    ] {
        let term = Filter::Not(Box::new(Filter::Spatial { column: "point".into(), area }));
        assert_eq!(filter(&protobuf(filter_to_wire(&term))).unwrap(), term);
    }
    for area in [
        None, Some(Area::Within(proto::Within::default())),
        Some(Area::CoveredByBox(proto::Within::default())),
        Some(Area::Intersects(proto::Intersects { wkb: vec![0; MAX_WKB_BYTES + 1].into(), distance_m: None, relation: None })),
        Some(Area::Intersects(proto::Intersects {
            wkb: vec![1, 7, 0, 0, 0, 0, 0, 0, 0].into(),
            distance_m: Some(0.0), relation: Some(proto::SpatialRelation::Within as i32),
        })),
    ] {
        let wire = proto::Filter { filter: Some(Wire::Spatial(Spatial { column: "point".into(), area })) };
        assert!(filter(&wire).is_err());
    }
}

#[test]
fn nearest_rows_preserve_order_projection_and_the_outer_keyset_through_protobuf() {
    use rtdb_read::query::JoinCursor;

    let cursor = JoinCursor {
        cut: Cut::new([7; 16], 4), generation: [3; 32], skip: 0, right: None,
        left: Some(JoinLeft::Rows(Keyset(vec![
            Value::Timestamp(9), Value::Utf8("priority".into()), Value::Id(vec![5]),
            Value::Binary(b"place".to_vec()), Value::Timestamp(-10),
        ]))),
    };
    let request = |after| Query {
        predicate: selection_predicate(), staged: Default::default(), section_after: None,
        shape: Shape::NearestJoin {
            left: Box::new(Shape::Rows {
                project: Projection::Columns(["name".into()].into()), limit: 32, after: None,
                order: vec![
                    OrderKey { column: Column::ValidFrom, descending: false },
                    OrderKey { column: Column::Field("name".into()), descending: true },
                ],
            }),
            origin: "pickup".into(), radius_m: Some(F64(10_000.0)), per: 5, after,
            right: JoinRight {
                predicate: selection_predicate(), index: "geo".into(), project: Projection::All, staged: Default::default(),
            },
        },
    };
    for radius in [None, Some(0.0), Some(10_000.0)] {
        for mut asked in [request(None), request(Some(cursor.clone()))] {
            let Shape::NearestJoin { radius_m, .. } = &mut asked.shape else { unreachable!() };
            *radius_m = radius.map(F64);
            let wire = protobuf(query_to_wire(&asked, None).unwrap());
            let Some(proto::query::Shape::NearestJoin(join)) = &wire.shape else { unreachable!() };
            assert_eq!(join.radius_m, radius);
            assert_eq!(query(&wire).unwrap().query, asked);
        }
    }
    let mut wire = protobuf(encode::join_cursor_to_wire(&cursor));
    assert_eq!(join_cursor(&wire).unwrap(), cursor);
    wire.left.as_mut().unwrap().score = Some(0.0);
    assert!(join_cursor(&wire).is_err());
    let mut wire = protobuf(query_to_wire(&request(None), None).unwrap());
    let Some(proto::query::Shape::NearestJoin(join)) = &mut wire.shape else { unreachable!() };
    let Some(proto::query::nearest_join::Left::Text(rows)) = &mut join.left else { unreachable!() };
    rows.limit = 0;
    assert!(decode_nearest_join_shape(join).is_err());
    let Some(proto::query::nearest_join::Left::Text(rows)) = &mut join.left else { unreachable!() };
    rows.limit = 32;
    rows.query = "invalid order".into();
    assert!(decode_nearest_join_shape(join).is_err());
    let mut bad = request(None);
    let Shape::NearestJoin { left, .. } = &mut bad.shape else { unreachable!() };
    let Shape::Rows { after, .. } = left.as_mut() else { unreachable!() };
    *after = Some(Keyset(vec![Value::Id(vec![1])]));
    assert!(query_to_wire(&bad, None).is_err());
}

#[test]
fn spatial_origin_preserves_delimiters_after_the_canonical_relation_tag() {
    assert_eq!(correlated_origin("2:place:point").unwrap(), (2, "place:point"));
    for tagged in ["2:", "02:point", "+2:point", "-0:point", "2"] {
        assert!(correlated_origin(tagged).is_err());
    }
}

#[test]
fn correlated_spatial_pages_preserve_the_left_selector_and_both_positions() {
    use rtdb_read::query::JoinCursor;

    let project = Projection::Columns(["name".into()].into());
    let mut pending = ranked();
    pending.position.score = F64(0.0);
    let request = |left: Shape, relation, distance_m| {
        let position = if matches!(left, Shape::Rows { .. }) {
            JoinLeft::Rows(Keyset(vec![
                Value::Timestamp(9), Value::Id(vec![5]), Value::Binary(b"place".to_vec()), Value::Timestamp(-10),
            ]))
        } else {
            JoinLeft::Ranked(ranked())
        };
        let cursor = JoinCursor {
            cut: pending.cut, generation: [8; 32], left: Some(position), skip: 1, right: Some(pending.clone()),
        };
        Query {
            predicate: selection_predicate(), staged: Staged::new(vec![row()], vec![]).unwrap(), section_after: None,
            shape: Shape::CorrelatedSpatialJoin {
                left: Box::new(left), origin: "fence".into(), relation, distance_m, limit: 4096, after: Some(cursor),
                right: JoinRight {
                    predicate: selection_predicate(), index: "geo".into(), project: Projection::All,
                    staged: Staged::new(vec![], vec![(b"place".to_vec(), vec![7])]).unwrap(),
                },
            },
        }
    };
    let rows = Shape::Rows { order: order(), project: project.clone(), limit: 2, after: None };
    for left in [
        rows.clone(),
        Shape::Text { index: "body".into(), query: "fox".into(), project: project.clone(), limit: 3, after: None },
        Shape::Vector {
            index: "vec".into(), vector: vec![F32(0.25), F32(-1.0)], project: project.clone(), near: Some(Nearness::Exact),
            within: Some(F64(0.5)), limit: 4, after: None,
        },
        Shape::Spatial {
            index: "another".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(1.0) }, project, limit: 5, after: None,
        },
    ] {
        for (relation, distance) in [(SpatialRelation::CoveredBy, None), (SpatialRelation::Intersects, Some(F64(0.0)))] {
            let asked = request(left.clone(), relation, distance);
            let wire = protobuf(query_to_wire(&asked, None).unwrap());
            assert_eq!(query(&wire).unwrap().query, asked);
        }
    }
    let asked = request(rows.clone(), SpatialRelation::Within, None);
    let mut wire = protobuf(query_to_wire(&asked, None).unwrap());
    let Some(proto::query::Shape::NearestJoin(join)) = &mut wire.shape else { unreachable!() };
    join.radius_m = Some(0.0);
    assert!(decode_nearest_join_shape(join).is_err());
    join.radius_m = None;
    for suffix in ["", "99:fence", "00:fence", "0:"] {
        join.origin = format!("{JOIN_REGION}{suffix}");
        assert!(decode_nearest_join_shape(join).is_err());
    }
    let Shape::CorrelatedSpatialJoin { right, .. } = asked.shape else { unreachable!() };
    let collision = Query {
        shape: Shape::NearestJoin {
            left: Box::new(rows), origin: format!("{JOIN_REGION}0:fence"), right, radius_m: None, per: 1, after: None,
        },
        ..asked
    };
    assert!(query_to_wire(&collision, None).is_err());
}

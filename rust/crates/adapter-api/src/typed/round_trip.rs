use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use rtdb_typed::{
    model::{F32, F64, ValidTime},
    query::{
        AggregateFragment, Answer, ComponentRanks, FusedHit, GroupFragment, MeasureFragment,
        RankedPage,
    },
    read::AdapterOrigin,
    submit::Guard,
};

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
        valid_time: true,
        expires: true,
    }
}

fn row() -> Row {
    Row {
        id: b"id".to_vec(),
        place: b"place".to_vec(),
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
        places: BTreeSet::from([b"place".to_vec()]),
        families: BTreeSet::from([b"family".to_vec()]),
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
            score: F64(0.5),
            id: b"id".to_vec(),
            place: b"place".to_vec(),
            system_from: 7,
            ordinal: 8,
            valid_from: -10,
        },
    }
}

fn section() -> SealedSectionCursor {
    SealedSectionCursor::from_wire(&proto::SectionCursor {
        cut: Some(proto::Cut {
            database_id: Bytes::from_static(&[1; 16]),
            position: 42,
            time_micros: Some(100),
        }),
        token: Bytes::from_static(b"sealed section position"),
    })
    .unwrap()
}

#[test]
fn codec_round_trips_every_typed_query_shape() {
    let project = Projection::Columns(BTreeSet::from(["name".to_owned()]));
    let opaque = section();
    let shapes = [
        Shape::Rows {
            project: project.clone(),
            order: order(),
            limit: 3,
            after: Some(Keyset(vec![Value::Timestamp(-9), Value::Id(vec![7])])),
        },
        Shape::Count,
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
        Shape::Fuse {
            text: TextProbe {
                index: "terms".into(),
                query: "raven".into(),
                limit: 3,
            },
            vector: VectorProbe {
                index: "embeddings".into(),
                vector: vec![F32(1.0)],
                near: Some(Nearness::Approximate { recall: F64(0.75) }),
                limit: 4,
            },
            project,
            limit: 3,
            after: Some(ranked()),
        },
    ];
    for shape in shapes {
        let section_after = supports_section_cursor(&shape).then_some(&opaque);
        let request = Query {
            predicate: selection_predicate(),
            shape,
            section_after: None,
            staged: Staged::new(vec![row()], vec![(b"place".to_vec(), b"removed".to_vec())])
                .unwrap(),
        };
        let encoded = protobuf(query_to_wire(&request, section_after).unwrap());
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
fn codec_round_trips_governed_definition_and_all_guards() {
    let def = schema();
    let wire = protobuf(definition_to_wire(&def, Some("label")));
    assert_eq!(
        definition(&wire).unwrap(),
        DecodedDefinition {
            def,
            visibility: Some(Visibility {
                column: "label".into()
            })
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
            guard(&protobuf(guard_to_wire(&assertion))).unwrap(),
            assertion
        );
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
        places: BTreeSet::from([b"place".to_vec()]),
        families: BTreeSet::new(),
        derived: Some(Bytes::from_static(b"the original R26 witness")),
    };
    let page = RankedPage {
        rows: vec![(row.clone(), F64(0.5))],
        resume: Some(ranked()),
        footprint: footprint.clone(),
    };
    let served = VectorServed {
        mode: Nearness::Approximate { recall: F64(0.95) },
        exact: false,
        bound: F64(0.6),
        examined: 7,
    };
    let fused = RankedPage {
        rows: vec![(
            FusedHit {
                row: row.clone(),
                ranks: ComponentRanks {
                    text: Some(1),
                    vector: None,
                },
            },
            F64(0.01),
        )],
        resume: Some(ranked()),
        footprint: footprint.clone(),
    };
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
                served,
            },
            None,
        ),
    ] {
        let reply = DecodedAnswer {
            answer: body,
            section_footprint,
        };
        assert_eq!(
            answer(&def, &protobuf(answer_to_wire(&def, &reply).unwrap())).unwrap(),
            reply
        );
    }
}

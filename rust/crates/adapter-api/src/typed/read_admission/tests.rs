use super::*;
use bytes::Bytes;
use rtdb_typed_model::filter::ValidSelect;
use rtdb_schema::model::{ColumnDef, ColumnType, ValidMode};

const DB: DatabaseId = DatabaseId([7; 16]);

fn count() -> (Query, proto::ReadPage) {
    let table = TableName::new("app", "docs").unwrap();
    let def = TableDef {
        table: table.clone(),
        columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
        indexes: vec![], valid_mode: ValidMode::None, expires: false, primary_key: vec!["_id".into()], partition_by: None,
    };
    let answer = proto::Answer {
        answer: Some(Wire::Count(2)),
        summary_footprint: Some(proto::ReadFootprint {
            text_statistics_partition_limit: Some(false),
            text_scores_may_be_sampled: Some(false),
            table: Some(crate::typed::table_to_wire(&table)), partition_in: vec![Bytes::from_static(b"market")],
            dependency: Some(proto::read_footprint::Dependency::PartitionWide(proto::Empty {})),
            ..Default::default()
        }),
        ..Default::default()
    };
    let predicate = Predicate {
        table, partition_in: [b"market".to_vec()].into(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
    };
    (Query { predicate, shape: Shape::Count, staged: Default::default(), section_after: None }, proto::ReadPage {
        cut: Some(proto::Cut { database_id: Bytes::from_static(&[7; 16]), position: Some(4), time_micros: Some(5) }),
        complete: true, answers: vec![answer],
        definitions: vec![crate::typed::definition_to_wire(&def, None)], ..Default::default()
    })
}

fn admit(query: &Query, page: &proto::ReadPage, record: bool, after: Option<&SealedSectionCursor>) -> Result<(), Status> {
    let header = Page::admit(DB, ReadAt::Exact(4), [&query.predicate.table].into_iter(), record, false, page)?;
    header.answer(query, after, &page.answers[0])?.decode()?;
    Ok(())
}

#[test]
fn witnessed_time_needs_a_complete_head_opening_and_an_ordered_lower_bound() {
    let (_, mut page) = count();
    page.answers.clear();
    page.definitions.clear();
    let check = |page: &proto::ReadPage| Page::admit(DB, ReadAt::Head, std::iter::empty(), false, false, page).map(|_| ());
    for (lo, hi) in [(None, None), (Some(5), None), (Some(5), Some(5)), (Some(-1), Some(5))] {
        page.witnessed_lo_micros = lo;
        page.witnessed_hi_micros = hi;
        check(&page).unwrap();
    }
    for lo in [None, Some(6)] {
        page.witnessed_lo_micros = lo;
        assert_eq!(check(&page).unwrap_err().message(), "Invalid witnessed time interval");
    }
    page.complete = false;
    assert_eq!(check(&page).unwrap_err().message(), "Only a complete head opening can report witnessed time");
}

#[test]
fn count_requires_one_definition_matching_shape_cut_and_selection() {
    let (query, page) = count();
    admit(&query, &page, false, None).unwrap();
    let mut stale = page.clone();
    stale.cut.as_mut().unwrap().position = Some(3);
    let mut undated = page.clone();
    undated.cut.as_mut().unwrap().time_micros = None;
    let mut witnessed = page.clone();
    witnessed.witnessed_lo_micros = Some(5);
    let mut extra = page.clone();
    extra.definitions.push(page.definitions[0].clone());
    let mut missing = page.clone();
    missing.answers.clear();
    let mut replacement = page.clone();
    replacement.answers[0].answer = Some(Wire::Groups(Default::default()));
    let mut other = page;
    other.answers[0].summary_footprint.as_mut().unwrap().partition_in.clear();
    for invalid in [stale, undated, witnessed, extra, missing, replacement, other] {
        assert!(admit(&query, &invalid, false, None).is_err());
    }
}

#[test]
fn a_replayable_count_carries_both_handles_exactly_when_requested() {
    let (query, mut page) = count();
    assert!(admit(&query, &page, true, None).is_err());
    page.answers[0].witness = Some(proto::QueryWitness::default());
    assert!(admit(&query, &page, false, None).is_err());
    page.answers[0].witness.as_mut().unwrap().token = Bytes::from_static(b"held");
    assert!(admit(&query, &page, true, None).is_err());
    page.answers[0].witness.as_mut().unwrap().recipe = Bytes::from_static(b"operand");
    admit(&query, &page, true, None).unwrap();
    assert!(admit(&query, &page, false, None).is_err());
    let header = Page::admit(DB, ReadAt::Head, [&query.predicate.table].into_iter(), false, true, &page).unwrap();
    assert!(header.answer(&query, None, &page.answers[0]).is_err());
}

#[test]
fn both_ends_of_a_section_must_share_the_cut_and_progress() {
    let (query, mut page) = count();
    let mut prior = proto::SectionCursor { cut: page.cut.clone(), token: Bytes::from_static(b"prior") };
    let supplied = SealedSectionCursor::from_wire(&prior).unwrap();
    let next = proto::SectionCursor { token: Bytes::from_static(b"next"), ..prior.clone() };
    let fragment = |cursor| Wire::SectionPage(proto::answer::SectionPage {
        fragment: Some(Fragment::Count(1)), resume: Some(cursor),
    });
    page.answers[0].answer = Some(fragment(next));
    admit(&query, &page, false, Some(&supplied)).unwrap();
    page.answers[0].answer = Some(fragment(prior.clone()));
    assert!(admit(&query, &page, false, Some(&supplied)).is_err());
    prior.cut.as_mut().unwrap().time_micros = Some(6);
    let other = SealedSectionCursor::from_wire(&prior).unwrap();
    assert!(admit(&query, &page, false, Some(&other)).is_err());
    page.answers[0].answer = Some(fragment(prior));
    assert!(admit(&query, &page, false, None).is_err());
}

#[test]
fn split_fusion_checks_spatial_reports_and_recording() {
    use rtdb_schema::model::F64;
    use rtdb_typed_model::query::{FuseComponent, Projection, SpatialArea};
    let (mut query, mut page) = count();
    let mut def = crate::typed::definition(&page.definitions[0]).unwrap().def;
    let mut predicate = query.predicate.clone();
    predicate.partition_in = [b"archive".to_vec()].into();
    query.shape = Shape::Fuse {
        components: vec![
            FuseComponent {
                predicate: query.predicate.clone(), project: Projection::All, weight: F64(1.0), staged: Default::default(),
                rank: FuseRank::Text { index: "words".into(), query: "fox".into() },
            },
            FuseComponent {
                predicate, project: Projection::All, weight: F64(1.0), staged: Default::default(),
                rank: FuseRank::Spatial { index: "geo".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) } },
            },
        ],
        limit: 1, after: None,
    };
    let footprint = page.answers[0].summary_footprint.take().unwrap();
    let mut archive = footprint.clone();
    archive.partition_in = vec![Bytes::from_static(b"archive")];
    let mut fused = proto::answer::Fused {
        footprint: Some(footprint.clone()),
        components: vec![
            proto::answer::fused::Component {
                footprint: Some(footprint), truncated: Some(false),
                witness: Some(proto::QueryWitness { token: Bytes::from_static(b"held"), recipe: Bytes::from_static(b"recipe") }),
                ..Default::default()
            },
            proto::answer::fused::Component { footprint: Some(archive), truncated: Some(false), ..Default::default() },
        ],
        ..Default::default()
    };
    page.answers[0].answer = Some(Wire::Fused(fused.clone()));
    assert!(admit(&query, &page, true, None).is_err());
    def.valid_mode = ValidMode::Period;
    page.definitions[0] = crate::typed::definition_to_wire(&def, None);
    assert!(admit(&query, &page, true, None).is_err());
    fused.components[1].witness = Some(proto::QueryWitness {
        token: Bytes::from_static(b"held"), recipe: Bytes::from_static(b"recipe"),
    });
    page.answers[0].answer = Some(Wire::Fused(fused.clone()));
    admit(&query, &page, true, None).unwrap();
    fused.components[1].served = Some(Default::default());
    page.answers[0].answer = Some(Wire::Fused(fused));
    assert!(admit(&query, &page, true, None).is_err());
}

#[test]
fn spatial_count_requires_a_spatial_field_in_the_answer_definition() {
    use rtdb_typed_model::{filter::Filter, query::SpatialArea};
    use rtdb_schema::model::F64;
    let (mut query, mut page) = count();
    query.predicate.filter = Some(Filter::Spatial {
        column: "text".into(), area: SpatialArea::Near { lon: F64(1.0), lat: F64(2.0), radius_m: F64(3.0) },
    });
    assert!(admit(&query, &page, false, None).is_err());
    let def = TableDef {
        table: query.predicate.table.clone(),
        columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Point, nullable: false, backfill: None }],
        indexes: vec![], valid_mode: ValidMode::None, expires: false, primary_key: vec!["_id".into()], partition_by: None,
    };
    page.definitions = vec![crate::typed::definition_to_wire(&def, None)];
    admit(&query, &page, false, None).unwrap();
}

#[test]
fn joins_reject_extra_left_columns_bad_right_order_scores_and_continuations() {
    use rtdb_storage_encoding::coord::Version;
    use rtdb_schema::model::{F64, IndexDef, PrimaryKey, Row, ValidTime, Value};
    use rtdb_typed_model::{
        query::{Answer, JoinCursor, JoinRight, Projection, RankedCursor, RankedPage, RankedPosition, ReadFootprint, SpatialArea, SpatialRelation},
        read::AdapterOrigin,
    };

    let (mut query, page) = count();
    let mut def = crate::typed::definition(&page.definitions[0]).unwrap().def;
    def.columns.push(ColumnDef { name: "location".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    def.indexes.push(IndexDef { name: "geo".into(), kind: IndexKind::Spatial { column: "location".into(), filter_fields: vec![] } });
    let def = Arc::new(def);
    let cut = Cut::new(DB.0, 4);
    let right = JoinRight { predicate: query.predicate.clone(), index: "geo".into(), project: Projection::All, staged: Default::default() };
    let area = SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) };
    let project = Projection::Columns(["text".into()].into());
    let hit = |id, score| {
        let row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"market".to_vec(), suffix: vec![id] }, valid: ValidTime::ALWAYS, expires: None, units: Default::default(),
            columns: [("location".into(), Value::Point { lon: F64(0.0), lat: F64(0.0) })].into(),
        };
        ((row, AdapterOrigin::Committed { database: None, position: 2 }), F64(score))
    };
    let cursor = |id, cell, score| RankedCursor {
        cut, generation: [3; 32], ranking: [4; 32],
        position: RankedPosition {
            table: None, score: F64(score), cell, key: PrimaryKey { prefix: b"market".to_vec(), suffix: vec![id] }, version: Version(2),
            ordinal: 0, valid_from: ValidTime::ALWAYS.from(),
        },
    };
    let continuation = |right| JoinCursor { cut, generation: [9; 32], left: None, skip: 0, right: Some(right) };
    let admits = |query: &Query, extra: bool, rows, next: Option<RankedCursor>| {
        let slot = Slot { request: query, def: &def, wire: &page.answers[0], cut };
        let side = |rows, resume| RankedPage {
            rows, resume, meta: None, footprint: ReadFootprint::from(&query.predicate).carry_derived(|_| Bytes::new()),
        };
        let mut left = hit(9, 0.0);
        if !extra { left.0.0.columns.clear(); }
        let resume = if matches!(query.shape, Shape::SpatialJoin { .. } | Shape::CorrelatedSpatialJoin { .. }) {
            next.clone().map(continuation)
        } else { None };
        let decoded = crate::typed::DecodedAnswer {
            answer: Answer::Joined {
                left: side(vec![left], None), right: vec![side(rows, next)], right_def: Box::new((*def).clone()), resume,
            },
            section_footprint: None, witness: None, count_contributors: None,
            row_system_from: None, unwitnessed: true,
        };
        slot.materialized(&decoded).is_ok()
    };
    let cell = rtdb_typed_model::query::spatial::point_leaf([0.0, 0.0]).unwrap();
    query.shape = Shape::SpatialJoin {
        index: "geo".into(), area: area.clone(), right: right.clone(), relation: SpatialRelation::Intersects,
        distance_m: None, project: project.clone(), limit: 2, after: Some(continuation(cursor(1, cell, 0.0))),
    };
    let region = vec![hit(2, 0.0), hit(3, 0.0)];
    assert!(admits(&query, false, region.clone(), Some(cursor(3, cell, 0.0))));
    assert!(!admits(&query, true, region.clone(), None));
    assert!(!admits(&query, false, vec![hit(3, 0.0), hit(2, 0.0)], None));
    assert!(!admits(&query, false, vec![hit(2, 1.0)], None));
    assert!(!admits(&query, false, vec![hit(1, 0.0)], None));
    assert!(!admits(&query, false, vec![], Some(cursor(1, cell, 0.0))));
    assert!(!admits(&query, false, region, Some(cursor(2, cell, 0.0))));
    query.shape = Shape::CorrelatedSpatialJoin {
        left: Box::new(Shape::Rows { order: vec![], project: project.clone(), limit: 1, after: None }),
        origin: "location".into(), right: right.clone(), relation: SpatialRelation::Intersects,
        distance_m: None, limit: 2, after: Some(continuation(cursor(1, cell, 0.0))),
    };
    let region = vec![hit(2, 0.0), hit(3, 0.0)];
    assert!(admits(&query, false, region.clone(), Some(cursor(3, cell, 0.0))));
    assert!(!admits(&query, true, region.clone(), None));
    assert!(!admits(&query, false, vec![hit(1, 0.0)], None));
    assert!(!admits(&query, false, vec![hit(3, 0.0), hit(2, 0.0)], None));
    assert!(!admits(&query, false, vec![hit(2, 1.0)], None));
    assert!(!admits(&query, false, region, Some(cursor(2, cell, 0.0))));
    query.shape = Shape::NearestJoin {
        left: Box::new(Shape::Spatial { index: "geo".into(), area, project, limit: 1, after: None }),
        origin: "location".into(), right, per: 2, radius_m: Some(F64(10.0)), after: None,
    };
    let nearest = vec![hit(2, 1.0), hit(3, 2.0)];
    assert!(admits(&query, false, nearest.clone(), Some(cursor(3, 0, 2.0))));
    assert!(!admits(&query, true, nearest.clone(), None));
    assert!(!admits(&query, false, vec![hit(3, 2.0), hit(2, 1.0)], None));
    assert!(!admits(&query, false, vec![hit(2, 11.0)], None));
    assert!(!admits(&query, false, vec![hit(2, 1.0)], Some(cursor(2, 0, 1.0))));
    assert!(!admits(&query, false, nearest.clone(), Some(cursor(2, 0, 1.0))));
    assert!(!admits(&query, false, nearest, Some(cursor(3, cell, 2.0))));

    let Shape::NearestJoin { radius_m, .. } = &mut query.shape else { unreachable!() };
    *radius_m = None;
    let far = vec![hit(2, 0.0), hit(3, 5_000_000.0)];
    assert!(admits(&query, false, far.clone(), Some(cursor(3, 0, 5_000_000.0))));
    assert!(!admits(&query, false, far.clone(), Some(cursor(2, 0, 0.0))));
    assert!(!admits(&query, false, vec![hit(3, 11.0), hit(2, 1.0)], None));
    assert!(!admits(&query, false, vec![hit(3, 11.0)], Some(cursor(3, 0, 11.0))));
    for score in [-1.0, f64::INFINITY, f64::NAN] {
        assert!(!admits(&query, false, vec![hit(2, score)], None));
        assert!(!admits(&query, false, far.clone(), Some(cursor(3, 0, score))));
    }
}

#[test]
fn correlated_joins_admit_only_the_projected_order_and_its_matching_keyset() {
    use rtdb_typed_model::{
        filter::{Column, Keyset, OrderKey},
        query::{Answer, JoinCursor, JoinLeft, JoinRight, Projection, RankedPage, ReadFootprint},
        read::AdapterOrigin,
    };
    use rtdb_schema::model::{F64, IndexDef, Row, ValidTime, Value};

    let (mut query, page) = count();
    let mut def = crate::typed::definition(&page.definitions[0]).unwrap().def;
    def.columns.push(ColumnDef { name: "location".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    def.indexes.push(IndexDef { name: "geo".into(), kind: IndexKind::Spatial { column: "location".into(), filter_fields: vec![] } });
    let def = Arc::new(def);
    let cut = Cut::new(DB.0, 4);
    let cursor = |text: &str, id| JoinCursor {
        cut, generation: [3; 32], skip: 0, right: None,
        left: Some(JoinLeft::Rows(Keyset(vec![Value::Utf8(text.into()), Value::Id(vec![id])]))),
    };
    query.shape = Shape::NearestJoin {
        left: Box::new(Shape::Rows {
            order: vec![OrderKey { column: Column::Field("text".into()), descending: true }],
            project: Projection::Columns(["text".into()].into()), limit: 2, after: None,
        }),
        right: JoinRight { predicate: query.predicate.clone(), index: "geo".into(), project: Projection::All, staged: Default::default() },
        origin: "location".into(), per: 2, radius_m: Some(F64(10.0)), after: Some(cursor("z", 1)),
    };
    let hit = |text: &str, id| {
        let row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"market".to_vec(), suffix: vec![id] }, valid: ValidTime::ALWAYS, expires: None, units: Default::default(),
            columns: [("text".into(), Value::Utf8(text.into()))].into(),
        };
        ((row, AdapterOrigin::Committed { database: None, position: 2 }), F64(0.0))
    };
    let admits = |request: &Query, rows, resume| {
        let slot = Slot { request, def: &def, wire: &page.answers[0], cut };
        let side = |rows| RankedPage {
            rows, resume: None, meta: None, footprint: ReadFootprint::from(&query.predicate).carry_derived(|_| Bytes::new()),
        };
        slot.materialized(&crate::typed::DecodedAnswer {
            answer: Answer::Joined {
                left: side(rows), right: vec![side(vec![]), side(vec![])], right_def: Box::new((*def).clone()), resume,
            },
            section_footprint: None, witness: None, count_contributors: None,
            row_system_from: None, unwitnessed: true,
        }).is_ok()
    };
    let rows = vec![hit("b", 3), hit("a", 2)];
    assert!(admits(&query, rows.clone(), Some(cursor("a", 2))));
    assert!(!admits(&query, rows.clone(), Some(cursor("a", 3))));
    assert!(!admits(&query, vec![hit("a", 2), hit("b", 3)], None));
    assert!(!admits(&query, vec![hit("z", 1), hit("b", 3)], None));
    let mut bad = rows.clone();
    bad[0].1 = F64(1.0);
    assert!(!admits(&query, bad, None));
    let mut leaked = rows.clone();
    leaked[0].0.0.columns.insert("location".into(), Value::Point { lon: F64(0.0), lat: F64(0.0) });
    assert!(!admits(&query, leaked, None));

    let mut hidden = query.clone();
    let Shape::NearestJoin { left, .. } = &mut hidden.shape else { unreachable!() };
    let Shape::Rows { project, .. } = left.as_mut() else { unreachable!() };
    *project = Projection::Columns(Default::default());
    let mut projected = rows;
    for ((row, _), _) in &mut projected { row.columns.clear(); }
    assert!(admits(&hidden, projected.clone(), Some(cursor("a", 2))));
    assert!(!admits(&hidden, projected.clone(), Some(cursor("a", 3))));
    assert!(!admits(&hidden, projected.clone(), Some(cursor("z", 1))));

    let spatial = |request: &Query| {
        let Shape::NearestJoin { left, right, origin, after, .. } = &request.shape else { unreachable!() };
        Query {
            shape: Shape::CorrelatedSpatialJoin {
                left: left.clone(), origin: origin.clone(), right: right.clone(), after: after.clone(),
                relation: rtdb_typed_model::query::SpatialRelation::Intersects, distance_m: None, limit: 3,
            },
            ..request.clone()
        }
    };
    let visible = spatial(&query);
    let rows = vec![hit("b", 3), hit("a", 2)];
    assert!(admits(&visible, rows.clone(), Some(cursor("a", 2))));
    assert!(!admits(&visible, rows.clone(), Some(cursor("a", 3))));
    assert!(!admits(&visible, rows.clone(), Some(cursor("z", 1))));
    assert!(!admits(&visible, vec![hit("a", 2), hit("b", 3)], None));
    let mut skipped = cursor("z", 1);
    skipped.skip = 1;
    assert!(!admits(&visible, rows.clone(), Some(skipped)));
    let mut scored = rows;
    scored[0].1 = F64(1.0);
    assert!(!admits(&visible, scored, None));
    assert!(admits(&spatial(&hidden), projected.clone(), Some(cursor("a", 2))));
    assert!(!admits(&spatial(&hidden), projected, Some(cursor("a", 3))));
}

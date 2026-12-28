use super::*;
use rtdb_geometry::{Coords, Geometry, GeometrySpace, Kind};
use rtdb_typed_model::{
    filter::{Column, Compare, Filter}, model::F64, query::{MAX_SPATIAL_CANDIDATES, RankedPage, SpatialArea, Staged},
    read::AdapterRow,
};
use rtdb_query::sections::query::{RankQuery, SpatialProbe};

fn point(id: u8, from: i64, to: i64, lon: f64) -> Mutation {
    let Mutation::Put { table, mut row } = put(id, "point", b"unit/subject") else { unreachable!() };
    row.valid_from = Some(Instant::At(from));
    row.valid_to = Some(Instant::At(to));
    row.columns.insert("point".into(), Term::Value(Value::Point { lon: F64(lon), lat: F64(0.0) }));
    Mutation::Put { table, row }
}

fn database() -> MemoryDatabase {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.valid_mode = true.into();
    def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_point".into(),
        kind: IndexKind::Spatial { column: "point".into(), filter_fields: Vec::new() },
    }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 2, vec![point(1, 10, 40, 0.0), point(2, 10, 40, 0.0), point(3, 10, 40, 0.0)]);
    apply(&mut db, 3, vec![point(1, 20, 30, 0.0)]);
    db
}

fn within() -> SpatialArea {
    SpatialArea::Within { west: F64(-1.0), south: F64(-1.0), east: F64(1.0), north: F64(1.0) }
}

fn query(area: SpatialArea, limit: u32) -> Query {
    Query {
        shape: Shape::Spatial { index: "by_point".into(), area, project: Projection::All, limit, after: None },
        ..text()
    }
}

fn agrees(db: &MemoryDatabase, answer: &QueryReplay) -> bool {
    let table = &db.state.tables[&table()];
    let rows: Vec<_> = table.rows.values().flat_map(|events| table.visible(events, |_| false)).collect();
    let slices = rows.iter().rev().map(|(row, event)| (row.as_ref(), event.origin(db.id).rank_position(event.version.ordinal)));
    answer.agrees(&table.def.def, slices, db.cut().system_time, RowAccess::All, None).unwrap()
}

fn page(db: &MemoryDatabase, query: &Query) -> (RankedPage<AdapterRow>, QueryReplay, Guard) {
    let cut = db.cut();
    let read = complete(db.read(
        std::slice::from_ref(query), Some(cut.basis.position()), &ScopeFilter::Database, 1 << 22, cut.system_time, None,
    )).unwrap();
    let sealed = read.query_dependencies.into_iter().next().flatten().expect("recorded spatial page");
    let held = db.open_query_replay(&sealed, &BTreeSet::new()).unwrap();
    let Answer::Ranked(page) = read.result.answers.into_iter().next().unwrap().answer else { panic!("ranked page") };
    assert!(page.meta.is_none());
    assert!(agrees(db, &held), "{query:?}");
    (page, held, sealed.guard())
}

fn judge(db: &mut MemoryDatabase, time: u8, guard: Guard) -> Result<Evidence, Refusal> {
    let submit = Submit {
        blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        guards: vec![guard], ops: Vec::new(), within: None,
    };
    db.submit(&submit, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
}

#[test]
fn regions_resume_between_pieces_and_then_at_the_newer_version_of_the_same_key() {
    let wkb = Geometry::new(Kind::Point, Coords::Point([0.0, 0.0]), GeometrySpace::wgs84_xy()).wkb();
    for area in [within(), SpatialArea::Intersects { wkb, relation: rtdb_typed_model::query::SpatialRelation::Intersects, distance_m: None }] {
        let mut db = database();
        let mut query = query(area, 1);
        let mut second = None;
        for (i, (id, from, to)) in [(1, 10, 20), (1, 30, 40), (1, 20, 30), (2, 10, 40), (3, 10, 40)].into_iter().enumerate() {
            let (page, held, guard) = page(&db, &query);
            assert_eq!(page.rows.len(), 1);
            let ((row, _), score) = &page.rows[0];
            assert_eq!((row.key.suffix[0], row.valid.from, row.valid.to, *score), (id, from, Some(to), F64(0.0)));
            assert_eq!(page.resume.is_some(), i < 4);
            if let Some(cursor) = &page.resume {
                assert_eq!(cursor.position.valid_from, from);
                assert_ne!(cursor.position.version, Version(u64::MAX));
            }
            if i == 1 { second = Some((held, guard)); }
            let Shape::Spatial { after, .. } = &mut query.shape else { unreachable!() };
            *after = page.resume;
        }
        let (held, guard) = second.unwrap();
        apply(&mut db, 4, vec![point(3, 10, 40, 0.0)]);
        assert!(agrees(&db, &held));
        assert!(matches!(judge(&mut db, 5, guard.clone()), Ok(Evidence::Validated { .. })));
        apply(&mut db, 6, vec![Mutation::Retract {
            table: table(), key: rtdb_typed_model::model::PrimaryKey { prefix: b"one".to_vec(), suffix: vec![1] }, units: Default::default(),
            from: Some(Instant::At(30)), to: Some(Instant::At(40)),
        }]);
        assert!(!agrees(&db, &held));
        assert!(matches!(judge(&mut db, 7, guard), Err(Refusal::AssertFailed { guard: 0, .. })));
    }
}

#[test]
fn a_region_work_cursor_skips_every_piece_of_the_last_identity() {
    let db = database();
    let mut query = query(within(), 1);
    let (mut first, held, _) = page(&db, &query);
    let hit = first.resume.as_ref().unwrap();
    let at = &hit.position;
    let probe = SpatialProbe::new(&db.state.tables[&table()].def.def, &query).unwrap();
    let cut = probe.region_cut((at.cell, &at.key.suffix, &at.key.prefix));
    assert_eq!((cut.version, cut.ordinal, cut.valid_from), (Version(u64::MAX), u64::MAX, i64::MAX));
    let window = query.spatial_window::<AdapterOrigin>(held.witness().cut(), hit.generation).unwrap();
    let resume = window.finish_cut(Some(cut)).unwrap().resume.unwrap();
    first.resume = Some(resume.clone());
    assert!(!held.agrees_signed_answer(&Answer::Ranked(first)).unwrap());
    let Shape::Spatial { after, .. } = &mut query.shape else { unreachable!() };
    *after = Some(resume);
    let (next, _, _) = page(&db, &query);
    assert_eq!(next.rows[0].0.0.key.suffix, [2]);
}

fn replacement(id: u8, from: i64, to: i64, lon: f64) -> Row {
    Row {
        key: rtdb_typed_model::model::PrimaryKey { prefix: b"one".to_vec(), suffix: vec![id] }, units: Default::default(), expires: None,
        valid: ValidTime { from, to: Some(to) },
        columns: [("point".into(), Value::Point { lon: F64(lon), lat: F64(0.0) })].into(),
    }
}

#[test]
fn distance_pages_replay_the_staged_timeline_and_only_the_selected_slices() {
    for area in [
        SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(5_000.0) },
        SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
    ] {
        let mut db = database();
        apply(&mut db, 4, vec![point(4, 10, 40, 0.02)]);
        let mut query = query(area, 1);
        query.staged = Staged::new(vec![replacement(2, 30, 40, 0.01)], vec![(b"one".to_vec(), vec![3])]).unwrap();
        query.predicate.valid = ValidSelect::Overlaps(ValidTime { from: 20, to: Some(35) });
        let mut observations = Vec::new();
        for (id, from) in [(1, 30), (1, 20), (2, 30), (4, 10)] {
            let (page, held, _) = page(&db, &query);
            assert_eq!(page.rows.len(), 1);
            let ((row, origin), score) = &page.rows[0];
            assert_eq!((row.key.suffix[0], row.valid.from), (id, from));
            assert_eq!(*origin == AdapterOrigin::Staged, id == 2);
            assert_eq!(score.0 == 0.0, id == 1);
            assert_eq!(page.resume.is_some(), id != 4);
            let Shape::Spatial { after, .. } = &mut query.shape else { unreachable!() };
            *after = page.resume;
            observations.push(held);
        }
        query.predicate.valid = ValidSelect::At(25);
        let Shape::Spatial { limit, .. } = &mut query.shape else { unreachable!() };
        *limit = 10;
        let (at, held, guard) = page(&db, &query);
        assert_eq!(at.rows.iter().map(|((row, _), _)| (row.key.suffix[0], row.valid.from)).collect::<Vec<_>>(), [(1, 20), (4, 10)]);
        apply(&mut db, 5, vec![point(2, 20, 30, 0.0), point(3, 20, 30, 0.0)]);
        assert!(observations.iter().all(|held| agrees(&db, held)));
        assert!(matches!(judge(&mut db, 6, guard.clone()), Ok(Evidence::Validated { .. })));
        apply(&mut db, 7, vec![point(4, 10, 40, 0.03)]);
        assert!(!agrees(&db, &held));
        assert!(matches!(judge(&mut db, 8, guard), Err(Refusal::AssertFailed { guard: 0, .. })));
    }
}

#[test]
fn region_work_counts_admitted_identities_before_residuals_and_skips_staged_keys() {
    let db = database();
    let mut query = query(within(), 1);
    query.predicate.valid = ValidSelect::Overlaps(ValidTime { from: 10, to: Some(40) });
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("absent".into()),
    });
    query.staged = Staged::new(vec![replacement(2, 10, 40, 0.0)], vec![(b"one".to_vec(), vec![3])]).unwrap();
    let (page, held, _) = page(&db, &query);
    assert!(page.rows.is_empty() && page.resume.is_none());
    let table = &db.state.tables[&table()];
    let visible: Vec<_> = table.rows.values().flat_map(|events| table.visible(events, |_| false)).collect();
    let misses: Vec<_> = (0..MAX_SPATIAL_CANDIDATES).map(|id| Row {
        key: rtdb_typed_model::model::PrimaryKey { prefix: b"one".to_vec(), suffix: (id as u32).to_be_bytes().to_vec() }, ..replacement(0, 10, 40, 0.0)
    }).collect();
    let outside = replacement(4, 40, 50, 0.0);
    let replay = |count| {
        let rows = visible.iter().map(|(row, event)| (row.as_ref(), event.origin(db.id).rank_position(event.version.ordinal)))
            .chain(std::iter::once((&outside, (Version(2), 0))))
            .chain(misses.iter().take(count).map(|row| (row, (Version(2), 0))));
        held.agrees(&table.def.def, rows, db.cut().system_time, RowAccess::All, None).unwrap()
    };
    assert!(replay(MAX_SPATIAL_CANDIDATES - 1));
    assert!(!replay(MAX_SPATIAL_CANDIDATES));
}

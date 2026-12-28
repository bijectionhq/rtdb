use super::*;
use rtdb_typed_model::operators::maintained::{
    FusedLegSpec, FusedLegSpecKind, MaintainedRankedState, RankedChangeEvent, RankedChangePage, RankedCommitGroup,
    RankedEntry, RankedProjection, RankedSeedSession, RankedSeedStep, RankedSnapshot, RankedStateSpec, RankedStateStep,
    SpatialLegSpec, TextLegSpec, VectorLegSpec,
};
use rtdb_typed_model::{
    model::{F32, F64, Row, ValidTime}, query::{FuseComponent, FuseRank, Nearness, SpatialArea, Staged},
    read::AdapterOrigin,
};

fn database() -> MemoryDatabase {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.extend([
        ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: false, backfill: None },
        ColumnDef { name: "emb".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None },
    ]);
    def.indexes.extend([
        IndexDef { name: "geo".into(), kind: IndexKind::Spatial { column: "point".into(), filter_fields: vec![] } },
        IndexDef { name: "vec".into(), kind: IndexKind::Vector {
            column: "emb".into(), filter_fields: vec![], model: None, recall: None, router: Default::default(),
        } },
    ]);
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    db
}

fn doc(id: u8, body: &str, lon: f64, vector: [f32; 2]) -> Row {
    Row {
        id: vec![id], place: b"one".to_vec(), valid: ValidTime::ALWAYS, expires: None, units: BTreeSet::new(),
        columns: BTreeMap::from([
            ("body".into(), Value::Utf8(body.into())),
            ("point".into(), Value::Point { lon: F64(lon), lat: F64(0.0) }),
            ("emb".into(), Value::Vector(vector.into_iter().map(F32).collect())),
        ]),
    }
}

fn words() -> FuseRank { FuseRank::Text { index: "body".into(), query: "fox".into() } }

fn vector(within: Option<F64>) -> FuseRank {
    FuseRank::Vector { index: "vec".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact), within }
}

fn spatial(area: SpatialArea) -> FuseRank { FuseRank::Spatial { index: "geo".into(), area } }

fn fusion(legs: impl IntoIterator<Item = (FuseRank, f64)>, staged: Staged, limit: u32) -> Query {
    let mut query = text();
    let components = legs.into_iter().map(|(rank, weight)| FuseComponent {
        predicate: query.predicate.clone(), project: Projection::Columns(["body".into()].into()),
        rank, weight: F64(weight), staged: staged.clone(),
    }).collect();
    query.shape = Shape::Fuse { components, limit, after: None };
    query
}

fn read(db: &MemoryDatabase, query: &Query) -> MemoryRead {
    complete(db.read(std::slice::from_ref(query), None, &ScopeFilter::Unrestricted, 1 << 24, db.cut().system_time, None)).unwrap()
}

#[test]
fn text_and_near_page_the_staged_union_and_bind_the_radius_even_when_ranks_do_not_change() {
    let mut db = database();
    let point = |id, body: &str, lon| doc(id, body, lon, [1.0, 0.0]);
    apply(&mut db, 2, [
        point(1, "fox", 0.1), point(2, "fox", 0.2), point(3, "fox", 0.0),
    ].into_iter().map(put_scoped_vector).collect());
    let staged = Staged::new(vec![point(2, "fox", 0.0), point(4, "oak", 0.001)], vec![(b"one".to_vec(), vec![3])]).unwrap();
    let near = |radius| spatial(SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(radius) });
    let mut query = fusion([(words(), 1.0), (near(200.0), 2.0)], staged, 1);
    let mut hits = Vec::new();
    for number in 0..3 {
        let result = read(&db, &query);
        let Answer::Fused { page, served, truncated, footprints } = &result.result.answers[0].answer else { panic!() };
        assert_eq!(served.as_slice(), &[None, None]);
        assert_eq!(truncated.as_slice(), &[false, false]);
        assert_eq!(footprints.len(), 2);
        assert!(footprints[1].derived.is_some());
        assert_eq!(page.rows.len(), 1);
        let (hit, score) = &page.rows[0];
        assert_eq!(hit.row.0.columns.len(), 1);
        hits.push((hit.row.0.id[0], hit.ranks.clone(), *score));
        if number < 2 { assert_eq!(hit.row.1, AdapterOrigin::Staged); }
        assert_eq!(page.resume.is_some(), number < 2);
        let Shape::Fuse { after, .. } = &mut query.shape else { unreachable!() };
        *after = page.resume.clone();
        if number == 0 {
            let mut changed = query.clone();
            let Shape::Fuse { components, .. } = &mut changed.shape else { unreachable!() };
            components[1].rank = near(201.0);
            let refused = complete(db.read(&[changed], None, &ScopeFilter::Unrestricted, 1 << 24, db.cut().system_time, None))
                .err().unwrap();
            assert!(refused.reason.is(&rtdb_typed_model::errors::INVALID_PREDICATE.kind));
        }
    }
    assert_eq!(hits, vec![
        (2, vec![Some(2), Some(1)], F64(1.0 / 62.0 + 2.0 / 61.0)),
        (4, vec![None, Some(2)], F64(2.0 / 62.0)),
        (1, vec![Some(1), None], F64(1.0 / 61.0)),
    ]);
}

#[test]
fn vector_ceiling_filters_the_spatial_winner_after_distance_ranks_are_assigned() {
    let mut db = database();
    apply(&mut db, 2, [
        doc(1, "fox", 0.0, [-1.0, 0.0]), doc(2, "fox", 0.001, [0.0, 1.0]), doc(3, "oak", 0.002, [1.0, 0.0]),
    ].into_iter().map(put_scoped_vector).collect());
    let area = SpatialArea::NearGeometry { wkb: [vec![1, 1, 0, 0, 0], vec![0; 16]].concat(), radius_m: Some(F64(200.0)) };
    let query = fusion([(vector(Some(F64(1.0))), 1.0), (spatial(area), 1.0)], Staged::default(), 2);
    let result = read(&db, &query);
    let Answer::Fused { page, served, .. } = &result.result.answers[0].answer else { panic!() };
    assert!(served[0].is_some_and(|report| report.exact && report.beyond == 1));
    assert_eq!(served[1], None);
    assert_eq!(page.rows.len(), 2);
    assert_eq!(page.rows[0].0.row.0.id, [2]);
    assert_eq!(page.rows[0].0.ranks, [Some(2), Some(2)]);
    assert_eq!(page.rows[1].0.row.0.id, [3]);
    assert_eq!(page.rows[1].0.ranks, [Some(1), None]);
}

#[test]
fn shared_fusion_replays_the_spatial_window_against_signed_sections() {
    let mut db = database();
    let point = |id, lon| put_scoped_vector(doc(id, "fox", lon, [1.0, 0.0]));
    apply(&mut db, 2, vec![point(1, 0.01), point(2, 0.02)]);
    let area = SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) };
    let query = fusion([(words(), 1.0), (spatial(area), 2.0)], Staged::default(), 1);
    let result = read(&db, &query);
    let held = result.recorded_answers[0].as_ref().unwrap();
    let judge = |db: &mut MemoryDatabase, time| {
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: perpetual_key(time), guards: vec![held.clone().guard()], ops: Vec::new(), within: None,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    apply(&mut db, 3, vec![point(2, 0.03)]);
    assert!(matches!(judge(&mut db, 4), Ok(Evidence::Validated { .. })));
    apply(&mut db, 5, vec![point(2, 0.0)]);
    assert!(matches!(judge(&mut db, 6), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

fn seed(db: &MemoryDatabase, query: &Query) -> MaintainedRankedState {
    let Shape::Fuse { components, limit, .. } = &query.shape else { unreachable!() };
    let legs = components.iter().zip(query.fuse_queries().unwrap()).map(|(leg, probe)| FusedLegSpec {
        weight: leg.weight,
        kind: match &leg.rank {
            FuseRank::Text { .. } => FusedLegSpecKind::Text(TextLegSpec::from_query(probe, "body", Default::default()).unwrap()),
            FuseRank::Vector { .. } => FusedLegSpecKind::Vector(VectorLegSpec::from_query(probe, "emb", 2, true).unwrap()),
            FuseRank::Spatial { .. } => FusedLegSpecKind::Spatial(SpatialLegSpec::from_query(probe, "point").unwrap()),
        },
    }).collect();
    let spec = RankedStateSpec::Fused {
        legs, limit: *limit as usize, lookahead: 2, require_all: false,
        projection: RankedProjection::columns(["body".into()].into()),
    };
    let mut session = RankedSeedSession::new(spec, 1 << 24).unwrap();
    while let RankedSeedStep::Read { leg_index, query, .. } = session.next_step() {
        let result = read(db, &query);
        let (page, served) = match &result.result.answers[0].answer {
            Answer::Ranked(page) => (page, None),
            Answer::Nearest { page, served } => (page, Some(*served)),
            _ => panic!(),
        };
        session.ingest_ranked_page(leg_index, page.clone(), served).unwrap();
    }
    session.finish().unwrap()
}

#[test]
fn maintained_text_vector_and_spatial_ranks_match_fresh_reads_when_a_point_moves_and_leaves() {
    let mut db = database();
    let first = doc(1, "fox", 0.001, [1.0, 0.0]);
    let mut second = doc(2, "fox", 0.002, [0.0, 1.0]);
    apply(&mut db, 2, vec![put_scoped_vector(first), put_scoped_vector(second.clone())]);
    let area = SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(300.0) };
    let query = fusion([(words(), 1.0), (vector(None), 1.0), (spatial(area), 3.0)], Staged::default(), 2);
    let mut state = seed(&db, &query);
    let check = |db: &MemoryDatabase, state: &MaintainedRankedState, winner: u8| {
        let result = read(db, &query);
        let Answer::Fused { page, truncated, .. } = &result.result.answers[0].answer else { panic!() };
        let RankedSnapshot::Fused { entries, leg_served, leg_truncated, .. } = state.snapshot_answer() else { panic!() };
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].id, [winner]);
        assert_eq!(&leg_truncated, truncated);
        assert!(matches!(leg_served.as_slice(), [None, Some(_), None]));
        assert_eq!(page.rows.len(), entries.len());
        for (entry, (hit, score)) in entries.iter().zip(&page.rows) {
            assert_eq!(entry.row.row, hit.row.0);
            assert_eq!(entry.ranks, hit.ranks);
            assert_eq!(entry.score, *score);
        }
    };
    check(&db, &state, 1);
    for (time, lon, winner) in [(3, 0.0, 2), (4, 0.01, 1)] {
        let before = second.clone();
        second.columns.insert("point".into(), Value::Point { lon: F64(lon), lat: F64(0.0) });
        apply(&mut db, time, vec![put_scoped_vector(second.clone())]);
        let origin = AdapterOrigin::Committed { database: None, position: db.cut().basis.position() };
        let event = RankedChangeEvent::Put {
            table: table(), before: vec![before], after: RankedEntry { row: second.clone(), origin },
        };
        let step = state.step_page(&RankedChangePage {
            restored: false, groups: vec![RankedCommitGroup { erasure_clear: true, events: vec![event] }],
        });
        assert!(matches!(step, RankedStateStep::Changed { .. }));
        check(&db, &state, winner);
    }
}

#[test]
fn only_visible_spatial_candidates_take_the_128_ranks_and_lookahead() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: false, backfill: None });
    def.indexes.push(IndexDef {
        name: "geo".into(), kind: IndexKind::Spatial { column: "point".into(), filter_fields: vec![] },
    });
    let visibility = ScopeTagColumn { column: rtdb_typed_model::model::KEY_PREFIX.into() };
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility }]);
    let point = |id, place: &[u8]| {
        let Mutation::Put { table, mut row } = put(id, "oak", b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        row.columns.insert("point".into(), Term::Value(Value::Point { lon: F64(f64::from(id) / 100_000.0), lat: F64(0.0) }));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![point(0, b"private")]);
    apply(&mut db, 3, (1..=64).map(|id| point(id, b"one")).collect());
    apply(&mut db, 4, (65..=129).map(|id| point(id, b"one")).collect());
    let area = SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) };
    let mut query = fusion([(words(), 1.0), (spatial(area), 1.0)], Staged::default(), 128);
    query.predicate.partition_in.insert(b"private".to_vec());
    let Shape::Fuse { components, .. } = &mut query.shape else { unreachable!() };
    for leg in components { leg.predicate = query.predicate.clone(); }
    let scope = ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec()].into(), write: BTreeSet::new() });
    let result = complete(db.read(&[query], None, &scope, 1 << 24, db.cut().system_time, None)).unwrap();
    let Answer::Fused { page, truncated, .. } = &result.result.answers[0].answer else { panic!() };
    assert_eq!(truncated.as_slice(), &[false, true]);
    assert!(page.resume.is_none());
    assert_eq!(page.rows.len(), 128);
    for (index, (hit, _)) in page.rows.iter().enumerate() {
        assert_eq!(hit.row.0.id, [(index + 1) as u8]);
        assert_eq!(hit.ranks, [None, Some((index + 1) as u32)]);
    }
}

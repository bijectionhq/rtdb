use super::*;
use rtdb_geometry::{Coords, Geometry, GeometrySpace, Kind};
use rtdb_typed_model::{
    filter::{Column, Compare, Filter, OrderKey}, model::{F64, Row, ValidTime},
    query::{Group, Measure, SpatialArea, Staged}, read::AccessPath,
};

fn definition_with_locations(indexed: bool) -> TableDef {
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.extend([
        ColumnDef { name: "location".into(), ty: ColumnType::Point, nullable: true, backfill: None },
        ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
        ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
    ]);
    def.indexes.clear();
    if indexed {
        def.indexes.push(IndexDef {
            name: "geo".into(), kind: IndexKind::Spatial { column: "location".into(), filter_fields: vec!["body".into()] },
        });
    }
    def
}

fn location(id: u8, lon: f64, body: &str, amount: i64, label: &[u8]) -> Row {
    Row {
        key: rtdb_typed_model::model::PrimaryKey { prefix: b"one".to_vec(), suffix: vec![id] }, valid: ValidTime::ALWAYS, expires: None,
        units: [b"unit/subject".to_vec()].into(),
        columns: BTreeMap::from([
            ("location".into(), Value::Point { lon: F64(lon), lat: F64(0.0) }),
            ("body".into(), Value::Utf8(body.into())),
            ("amount".into(), Value::Int64(amount)),
            ("label".into(), Value::Binary(label.to_vec())),
        ]),
    }
}

fn inside() -> Filter {
    Filter::Spatial {
        column: "location".into(),
        area: SpatialArea::Within { west: F64(-1.0), south: F64(-1.0), east: F64(1.0), north: F64(1.0) },
    }
}

fn query(filter: Filter, shape: Shape) -> Query {
    let mut query = Query { shape, ..text() };
    query.predicate.filter = Some(filter);
    query
}

fn read(db: &MemoryDatabase, query: Query, scope: &ScopeFilter) -> MemoryRead {
    complete(db.read(&[query], None, scope, 1 << 24, Timestamp(20), Some(&std::time::Instant::now))).unwrap()
}


#[test]
fn same_leaf_neighbours_still_need_exact_distance_and_erased_hits_disappear() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![Mutation::Define(definition_with_locations(true))]);
    let lon = 1.0;
    let nearby = lon + 1e-10;
    assert_eq!(rtdb_geometry::cells::leaf_of([lon, 0.0]), rtdb_geometry::cells::leaf_of([nearby, 0.0]));
    let mut neighbour = location(2, nearby, "x", 1, b"a");
    neighbour.units = [b"unit/other".to_vec()].into();
    apply(&mut db, 2, vec![put_scoped_vector(location(1, lon, "x", 1, b"a")), put_scoped_vector(neighbour)]);
    let count = query(Filter::Spatial {
        column: "location".into(), area: SpatialArea::Near { lon: F64(lon), lat: F64(0.0), radius_m: F64(0.0) },
    }, Shape::Count);
    let result = read(&db, count.clone(), &ScopeFilter::Database);
    assert_eq!(result.result.work[0].rows_examined, 2);
    assert_eq!(result.result.answers[0].answer, Answer::Count(1));
    apply(&mut db, 3, vec![erase_unit(b"unit/subject")]);
    assert_eq!(read(&db, count, &ScopeFilter::Database).result.answers[0].answer, Answer::Count(0));
}

#[test]
fn an_empty_spatial_count_watches_the_sought_ranges_for_the_first_hit() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![Mutation::Define(definition_with_locations(true))]);
    let scope = ScopeFilter::Database;
    let empty = read(&db, query(inside(), Shape::Count), &scope);
    assert_eq!(empty.result.answers[0].answer, Answer::Count(0));
    let watch = db.register_witness(empty.witnesses[0].as_deref().unwrap(), &scope).unwrap();
    apply(&mut db, 2, vec![put_scoped_vector(location(1, 120.0, "x", 1, b"a"))]);
    assert_eq!(db.witness_changes(&watch, &scope, Timestamp(20)).unwrap(), None);
    apply(&mut db, 3, vec![put_scoped_vector(location(1, 0.0, "x", 1, b"a"))]);
    assert_eq!(db.witness_changes(&watch, &scope, Timestamp(20)).unwrap(), Some(Version(3)));
}

#[test]
fn spatial_groups_and_keyset_pages_use_the_whole_region_and_the_requested_order() {
    for indexed in [false, true] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![Mutation::Define(definition_with_locations(indexed))]);
        apply(&mut db, 2, vec![
            location(1, 0.8, "a", 30, b"a"),
            location(2, 0.1, "b", 50, b"a"),
            location(3, -0.5, "a", 30, b"a"),
            location(4, 75.0, "a", 90, b"a"),
        ].into_iter().map(put_scoped_vector).collect());
        let run = |shape| read(&db, query(inside(), shape), &ScopeFilter::Database);
        let groups = run(Shape::Aggregate {
            group_by: vec!["body".into()], measures: vec![Measure::Count, Measure::Sum("amount".into())],
        });
        assert_eq!(groups.result.answers[0].answer, Answer::Groups(vec![
            Group { key: vec![Value::Utf8("a".into())], measures: vec![Value::Int64(2), Value::Int64(60)] },
            Group { key: vec![Value::Utf8("b".into())], measures: vec![Value::Int64(1), Value::Int64(50)] },
        ]));
        let page = |after| run(Shape::Rows {
            order: vec![OrderKey { column: Column::Field("amount".into()), descending: true }],
            project: Projection::Columns(["body".into()].into()), limit: 2, after,
        });
        let first = page(None);
        for answer in [&groups, &first] {
            assert_eq!(answer.result.work[0].access == AccessPath::Spatial, indexed);
        }
        let Answer::Rows { rows, resume: Some(next) } = &first.result.answers[0].answer else { panic!("first page") };
        assert_eq!(rows.iter().map(|(r, _)| r.key.suffix[0]).collect::<Vec<_>>(), [2, 1]);
        assert!(rows.iter().all(|(r, _)| r.columns.len() == 1 && r.columns.contains_key("body")));
        let last = page(Some(next.clone()));
        let Answer::Rows { rows, resume: None } = &last.result.answers[0].answer else { panic!("last page") };
        assert_eq!(rows.iter().map(|(r, _)| r.key.suffix[0]).collect::<Vec<_>>(), [3]);
    }
}

#[test]
fn spatial_count_preserves_split_valid_slices_and_does_not_seek_under_or_or_not() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let mut def = definition_with_locations(true);
    def.valid_mode = true.into();
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let timed = |lon, from, to| {
        let Mutation::Put { table, mut row } = put_scoped_vector(location(1, lon, "x", 1, b"a")) else { unreachable!() };
        row.valid_from = Some(Instant::At(from));
        row.valid_to = Some(Instant::At(to));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![timed(0.2, 0, 30)]);
    apply(&mut db, 3, vec![timed(80.0, 10, 20)]);
    let near = Filter::Spatial {
        column: "location".into(), area: SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(30_000.0) },
    };
    let run = |filter, valid| {
        let mut count = query(filter, Shape::Count);
        count.predicate.valid = valid;
        read(&db, count, &ScopeFilter::Database)
    };
    for (valid, expected) in [(ValidSelect::All, 2), (ValidSelect::At(10), 0), (ValidSelect::At(20), 1)] {
        let result = run(near.clone(), valid);
        assert_eq!(result.result.work[0].access, AccessPath::Spatial);
        assert_eq!(result.result.answers[0].answer, Answer::Count(expected));
    }
    let outside = Filter::Not(Box::new(near));
    assert_eq!(run(outside.clone(), ValidSelect::All).result.answers[0].answer, Answer::Count(1));
    let either = run(Filter::Or(vec![inside(), outside]), ValidSelect::All);
    assert_eq!(either.result.answers[0].answer, Answer::Count(3));
    assert_ne!(either.result.work[0].access, AccessPath::Spatial);
}

#[test]
fn spatial_geometry_count_meets_a_crossing_line_once_and_excludes_empty_shapes() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let mut def = definition_with_locations(true);
    def.columns.iter_mut().find(|c| c.name == "location").unwrap().ty = ColumnType::Geometry;
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let line = |id, coords| {
        let mut row = location(id, 0.0, "x", 1, b"a");
        let shape = Geometry::new(Kind::LineString, coords, GeometrySpace::wgs84_xy());
        row.columns.insert("location".into(), Value::Geometry(shape.wkb()));
        put_scoped_vector(row)
    };
    apply(&mut db, 2, vec![
        line(1, Coords::Points(vec![[-20.0, 0.0], [20.0, 0.0]])),
        line(2, Coords::Points(vec![[-20.0, 5.0], [20.0, 5.0]])),
        line(3, Coords::Empty),
    ]);
    let result = read(&db, query(inside(), Shape::Count), &ScopeFilter::Database);
    assert_eq!(result.result.answers[0].answer, Answer::Count(1));
    assert_eq!(result.result.work[0].access, AccessPath::Spatial);
}

#[test]
fn geofenced_interest_delivers_entry_update_and_exit_before_projecting() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let def = definition_with_locations(false);
    let selection = Selection {
        table: table(), partition_in: [b"one".to_vec()].into(), partition_prefixes: BTreeSet::new(), filter: Some(inside()),
        projection: ChangeProjection::Columns(["body".into()].into()),
    };
    selection.check_projection(&def).unwrap();
    let mut fields = Some(BTreeSet::new());
    selection.include_fields(&mut fields);
    assert_eq!(fields, Some(["body".into(), "location".into()].into()));
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    for (at, lon, body) in [(2, 70.0, "outside"), (3, 0.2, "enter"), (4, 1.0, "update"), (5, 1.1, "exit"), (6, 75.0, "away")] {
        let row = location(1, lon, body, 1, b"a");
        assert_eq!(selection.matches(&row), at == 3 || at == 4);
        apply(&mut db, at, vec![put_scoped_vector(row)]);
    }
    let Changes::Page { groups, .. } = db.changes(
        ChangeCursor::Commit(Version(1)), None, ChangeLimits::default(), &selection, &ScopeFilter::Database,
    ).unwrap() else { panic!("change page") };
    assert_eq!(groups.iter().map(|g| g.at.0).collect::<Vec<_>>(), [3, 4, 5]);
    let entry = &groups[0].events[0].change;
    assert!(entry.before.is_empty());
    let ChangeAction::Put(entered) = &entry.action else { panic!("entry") };
    assert_eq!(entered.columns, BTreeMap::from([("body".into(), Value::Utf8("enter".into()))]));
    let update = &groups[1].events[0].change;
    assert_eq!(update.before, [entered.clone()]);
    let ChangeAction::Put(updated) = &update.action else { panic!("update") };
    assert_eq!(updated.columns, BTreeMap::from([("body".into(), Value::Utf8("update".into()))]));
    let exit = &groups[2].events[0].change;
    assert_eq!(exit.before, [updated.clone()]);
    assert_eq!(exit.action, ChangeAction::Delete);
}


fn damage_location(db: &mut MemoryDatabase, row: &Row) {
    let stored = Arc::make_mut(&mut db.state).tables.get_mut(&table()).unwrap();
    let rows = &mut Arc::make_mut(stored).rows;
    let key = row.key();
    let mut history = rows.get(&key).unwrap().clone();
    let EventOperation::Put(image) = &mut Arc::make_mut(history.slot_mut(0)).operation else { unreachable!() };
    image.columns.insert("location".into(), Value::Geometry(vec![1, 2, 3]));
    rows.insert(key, history);
    Arc::make_mut(db.history.get_mut(&db.head).unwrap()).state = Arc::clone(&db.state);
}

fn geometry_row() -> Row {
    let mut row = location(1, 0.0, "fox", 1, b"visible");
    let point = Geometry::new(Kind::Point, Coords::Point([0.0, 0.0]), GeometrySpace::wgs84_xy());
    row.columns.insert("location".into(), Value::Geometry(point.wkb()));
    row
}

#[test]
fn covered_rejection_precedes_corrupt_geometry_on_index_scan_and_replay() {
    for indexed in [false, true] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let mut def = definition_with_locations(indexed);
        def.columns.iter_mut().find(|c| c.name == "location").unwrap().ty = ColumnType::Geometry;
        apply(&mut db, 1, vec![Mutation::Define(def.clone())]);
        let mut row = geometry_row();
        apply(&mut db, 2, vec![put_scoped_vector(row.clone())]);
        damage_location(&mut db, &row);
        let open = Filter::Compare { column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("open".into()) };
        let count = query(Filter::And(vec![Filter::And(vec![inside()]), open]), Shape::Count);
        let empty = read(&db, count, &ScopeFilter::Database);
        assert_eq!(empty.result.answers[0].answer, Answer::Count(0));
        let sealed = empty.query_dependencies.into_iter().next().flatten().unwrap();
        let held = db.open_query_replay(&sealed, &BTreeSet::new()).unwrap();
        row.columns.insert("location".into(), Value::Geometry(vec![1, 2, 3]));
        let replay = |row: &Row| held.agrees(&def, std::iter::once((row, (Version(2), 0))), db.cut().system_time, RowAccess::All, None);
        assert!(replay(&row).unwrap());
        row.columns.insert("body".into(), Value::Utf8("open".into()));
        assert!(replay(&row).unwrap_err().code.is(&rtdb_typed_model::errors::STORED_GEOMETRY));
    }
}

#[test]
fn an_absence_guard_cannot_treat_unreadable_geometry_as_a_miss() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let mut def = definition_with_locations(false);
    def.columns.iter_mut().find(|c| c.name == "location").unwrap().ty = ColumnType::Geometry;
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let row = geometry_row();
    apply(&mut db, 2, vec![put_scoped_vector(row.clone())]);
    damage_location(&mut db, &row);
    let request = Submit {
        blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(3),
        guards: vec![Guard::Absent { predicate: query(inside(), Shape::Count).predicate }],
        ops: Vec::new(), within: None,
    };
    let refused = db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(3)).unwrap_err();
    assert_eq!(refused, Refusal::StoredContradiction { table: table() });
}

#[test]
fn every_row_and_ranked_residual_reports_the_unreadable_stored_row() {
    use rtdb_typed_model::{model::F32, query::Nearness};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let mut def = definition_with_locations(false);
    def.columns.iter_mut().find(|c| c.name == "location").unwrap().ty = ColumnType::Geometry;
    def.columns.extend([
        ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None },
        ColumnDef { name: "vector".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None },
    ]);
    def.expires = true;
    let Mutation::Define(words) = definition() else { unreachable!() };
    def.indexes = words.indexes;
    def.indexes.extend([
        IndexDef { name: "geo".into(), kind: IndexKind::Spatial { column: "point".into(), filter_fields: vec![] } },
        IndexDef { name: "by_vector".into(), kind: IndexKind::Vector {
            column: "vector".into(), filter_fields: vec![], model: None, recall: None, router: Default::default(),
        } },
    ]);
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let mut row = geometry_row();
    row.columns.insert("point".into(), Value::Point { lon: F64(0.0), lat: F64(0.0) });
    row.columns.insert("vector".into(), Value::Vector(vec![F32(1.0), F32(0.0)]));
    apply(&mut db, 2, vec![put_scoped_vector(row.clone())]);
    let mut count = query(inside(), Shape::Count);
    let at = db.cut().basis.position();
    let observed = complete(db.read(std::slice::from_ref(&count), Some(at), &ScopeFilter::Database, 1 << 24, Timestamp(20), None)).unwrap();
    let held = observed.query_dependencies.into_iter().next().flatten().unwrap();
    count.shape = Shape::CountContributors(rtdb_typed_model::count_contributors::Request {
        witness: held, columns: ["body".into()].into(), after: None,
    });
    let unit = Filter::Contains { column: Column::Units, value: Value::Binary(b"unit/subject".to_vec()) };
    damage_location(&mut db, &row);
    for request in [
        query(inside(), Shape::PrimaryRows { project: Projection::All, limit: 1, after: None, include_system_from: false }),
        query(inside(), Shape::Rows { project: Projection::Expiry, order: vec![], limit: 1, after: None }),
        query(Filter::And(vec![unit, inside()]), Shape::UnitRows { project: Projection::All, limit: 1, after: None }),
        query(inside(), text().shape),
        query(inside(), Shape::Vector {
            index: "by_vector".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact),
            project: Projection::All, limit: 1, after: None, within: None,
        }),
        query(inside(), Shape::Spatial {
            index: "geo".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
            project: Projection::All, limit: 1, after: None,
        }),
        query(Filter::Not(Box::new(inside())), Shape::Count),
        count,
    ] {
        let result = complete(db.read(std::slice::from_ref(&request), Some(at), &ScopeFilter::Database, 1 << 24, Timestamp(20), None));
        let Err(refusal) = result else { panic!("missed corrupt row for {:?}", request.shape) };
        assert!(refusal.reason.code.is(&rtdb_typed_model::errors::STORED_GEOMETRY), "{:?}: {refusal}", request.shape);
        assert_eq!(refusal.reason.context["row-id"], "01");
        assert_eq!(refusal.reason.context["row-place"], "6f6e65");
    }
}

#[test]
fn both_joins_share_one_ceiling_across_the_left_and_two_right_pages() {
    use rtdb_typed_model::query::{JoinRight, SpatialRelation};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![Mutation::Define(definition_with_locations(true))]);
    apply(&mut db, 2, (1..=2).map(|id| put_scoped_vector(location(id, 0.0, "fox", 1, b"a"))).collect());
    let right = JoinRight { predicate: text().predicate, index: "geo".into(), project: Projection::All, staged: Staged::default() };
    let area = SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) };
    for shape in [
        Shape::SpatialJoin {
            index: "geo".into(), area: area.clone(), right: right.clone(), relation: SpatialRelation::Intersects,
            distance_m: None, project: Projection::All, limit: 8, after: None,
        },
        Shape::NearestJoin {
            left: Box::new(Shape::Spatial { index: "geo".into(), area, project: Projection::All, limit: 2, after: None }),
            origin: "location".into(), right, radius_m: Some(F64(100.0)), per: 2, after: None,
        },
    ] {
        let request = Query { shape, ..text() };
        let bounded = |cap| complete(db.read_bounded(
            std::slice::from_ref(&request), None, &ScopeFilter::Database, 1 << 24, Some(cap), Timestamp(20), Some(&std::time::Instant::now),
        ));
        let Err(zero) = bounded(0) else { panic!("zero ceiling") };
        assert!(zero.reason.code.is(&rtdb_typed_model::errors::INVALID_PREDICATE));
        assert!(zero.work.is_empty());
        let mut wide = bounded(1 << 23).unwrap();
        let answer = &mut wide.result.answers[0];
        let Answer::Joined { left, right, .. } = &mut answer.answer else { panic!("joined page") };
        assert_eq!((left.rows.len(), right.len()), (2, 2));
        assert!(right.iter().all(|side| side.rows.len() == 2));
        right.truncate(1);
        let (mut low, mut high) = (0, 1 << 23);
        while low + 1 < high {
            let mid = (low + high) / 2;
            if answer.check_page_bytes(Some(mid)).is_ok() { high = mid; } else { low = mid; }
        }
        let Err(refusal) = bounded(high) else { panic!("the second probe cannot fit") };
        assert!(refusal.reason.code.is(&rtdb_typed_model::errors::READ_PAGE_BYTES));
        assert_eq!(refusal.work.len(), 1);
        assert_eq!(refusal.work[0].rows_examined, 4);
        assert_eq!(refusal.work[0].rows_returned, 0);
        assert!(refusal.work[0].join.is_none());

        let Err(left_only) = bounded(1) else { panic!("left footprint exceeds one byte") };
        assert!(left_only.reason.code.is(&rtdb_typed_model::errors::READ_PAGE_BYTES));
        assert_eq!(left_only.work[0].rows_examined, 2);
    }
}

fn nearest_location() -> Query {
    use rtdb_typed_model::query::JoinRight;

    let right = JoinRight { predicate: text().predicate, index: "geo".into(), project: Projection::All, staged: Staged::default() };
    let left = Shape::Spatial {
        index: "geo".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
        project: Projection::All, limit: 1, after: None,
    };
    Query {
        shape: Shape::NearestJoin { left: Box::new(left), origin: "location".into(), right, radius_m: Some(F64(1.0)), per: 1, after: None },
        ..text()
    }
}

#[test]
fn an_oversized_empty_nearest_join_stops_the_batch_before_the_next_read() {
    use rtdb_typed_model::read::AnswerCharge;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![Mutation::Define(definition_with_locations(true))]);
    apply(&mut db, 2, vec![put_scoped_vector(location(1, 0.0, "fox", 1, b"a"))]);
    let mut nearest = nearest_location();
    nearest.predicate.partition_in = [b"absent".to_vec()].into();
    let queries = [nearest, Query { shape: Shape::Count, ..text() }];
    let bounded = |cap| complete(db.read_bounded(
        &queries, None, &ScopeFilter::Database, 1 << 24, Some(cap), Timestamp(20), Some(&std::time::Instant::now),
    ));
    let wide = bounded(1 << 23).unwrap();
    let answer = &wide.result.answers[0].answer;
    let Answer::Joined { left, right, .. } = answer else { panic!("joined page") };
    assert!(left.rows.is_empty() && right.is_empty());
    let mut charge = AnswerCharge::new(Some(u64::MAX));
    charge.materialized(answer, None);
    let exact = u64::MAX - charge.remaining().unwrap();
    assert_eq!(bounded(exact).unwrap().result.answers[1].answer, Answer::Count(1));
    let Err(refusal) = bounded(exact - 1) else { panic!("empty footprint exceeds the ceiling") };
    assert!(refusal.reason.code.is(&rtdb_typed_model::errors::READ_PAGE_BYTES));
    assert_eq!(refusal.work.len(), 2);
    assert_eq!(refusal.work[0].access, AccessPath::Spatial);
    assert_eq!(refusal.work[1].access, AccessPath::NoAccess);
}

#[test]
fn a_nearest_join_keeps_left_work_when_the_origin_is_empty_or_corrupt() {
    use rtdb_typed_model::read::AnswerCharge;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let mut def = definition_with_locations(false);
    def.columns.iter_mut().find(|c| c.name == "location").unwrap().ty = ColumnType::Geometry;
    def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    def.indexes.push(IndexDef { name: "geo".into(), kind: IndexKind::Spatial { column: "point".into(), filter_fields: vec![] } });
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let mut row = geometry_row();
    row.columns.insert("point".into(), Value::Point { lon: F64(0.0), lat: F64(0.0) });
    let empty = Geometry::new(Kind::Point, Coords::Empty, GeometrySpace::wgs84_xy()).wkb();
    row.columns.insert("location".into(), Value::Geometry(empty));
    apply(&mut db, 2, vec![put_scoped_vector(row.clone())]);
    let request = nearest_location();
    let bounded = |db: &MemoryDatabase, cap| complete(db.read_bounded(
        std::slice::from_ref(&request), None, &ScopeFilter::Database, 1 << 24, Some(cap), Timestamp(20), Some(&std::time::Instant::now),
    ));
    let wide = bounded(&db, 1 << 23).unwrap();
    let answer = &wide.result.answers[0].answer;
    let Answer::Joined { left, right, .. } = answer else { panic!("joined page") };
    assert_eq!((left.rows.len(), right.len()), (1, 1));
    assert!(right[0].rows.is_empty() && right[0].resume.is_none());
    assert_eq!(right[0].footprint.partition_in, request.predicate.partition_in);
    assert_eq!(wide.result.work[0].join.unwrap().right_probes, 0);
    let mut charge = AnswerCharge::new(Some(u64::MAX));
    charge.materialized(answer, None);
    let exact = u64::MAX - charge.remaining().unwrap();
    let Err(short) = bounded(&db, exact - 1) else { panic!("empty right footprint must fit") };
    assert!(short.reason.code.is(&rtdb_typed_model::errors::READ_PAGE_BYTES));
    assert_eq!(short.work[0].rows_examined, 1);
    damage_location(&mut db, &row);
    let Err(corrupt) = bounded(&db, 1 << 23) else { panic!("unreadable origin") };
    assert!(corrupt.reason.code.is(&rtdb_typed_model::errors::STORED_GEOMETRY));
    assert_eq!(corrupt.reason.context["row-id"], "01");
    assert_eq!(corrupt.work[0].rows_examined, 1);
    assert_eq!(corrupt.work[0].rows_returned, 0);
}

#[test]
fn joins_charge_only_emitted_left_projections_even_when_resuming_with_a_skip() {
    use rtdb_typed_model::{query::{JoinRight, SpatialRelation}, read::AnswerCharge};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![Mutation::Define(definition_with_locations(true))]);
    let wide = vec![3; 32 * 1024];
    apply(&mut db, 2, (1..=3).map(|id| put_scoped_vector(location(id, f64::from(id), "fox", 1, &wide))).collect());
    let at = db.cut().basis.position();
    let exact = |query: &Query| {
        let read = |cap| complete(db.read_bounded(
            std::slice::from_ref(query), Some(at), &ScopeFilter::Database, 1 << 24, cap, Timestamp(20), None,
        ));
        let expected = read(None).unwrap().result.answers.remove(0).answer;
        let mut charge = AnswerCharge::new(Some(u64::MAX));
        charge.materialized(&expected, None);
        let cap = u64::MAX - charge.remaining().unwrap();
        assert_eq!(read(Some(cap)).unwrap().result.answers[0].answer, expected);
        expected
    };
    let project = Projection::Columns(["amount".into()].into());
    let right = JoinRight { predicate: text().predicate, index: "geo".into(), project: project.clone(), staged: Staged::default() };
    let area = SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) };
    let mut spatial = Query {
        shape: Shape::SpatialJoin {
            index: "geo".into(), area: area.clone(), right: right.clone(), relation: SpatialRelation::Intersects,
            distance_m: None, project: project.clone(), limit: 1, after: None,
        },
        ..text()
    };
    for id in 1_u8..=3 {
        let Answer::Joined { left, resume, .. } = exact(&spatial) else { panic!("joined page") };
        assert_eq!(left.rows.len(), 1);
        let ((row, _), _) = &left.rows[0];
        assert_eq!(row.key.suffix, vec![id]);
        assert_eq!(row.columns, BTreeMap::from([("amount".into(), Value::Int64(1))]));
        assert_eq!(resume.as_ref().map(|cursor| cursor.skip), (id < 3).then_some(u32::from(id)));
        let Shape::SpatialJoin { after, .. } = &mut spatial.shape else { unreachable!() };
        *after = resume;
    }
    let nearest = Query {
        shape: Shape::NearestJoin {
            left: Box::new(Shape::Spatial { index: "geo".into(), area, project, limit: 2, after: None }),
            origin: "location".into(), right, radius_m: Some(F64(100.0)), per: 1, after: None,
        },
        ..text()
    };
    let Answer::Joined { left, right, resume, .. } = exact(&nearest) else { panic!("joined page") };
    assert_eq!((left.rows.len(), right.len()), (2, 2));
    assert!(resume.is_some());
}

#[test]
fn narrowed_dense_probe_resumes_at_the_expiring_tables_later_evaluation_time() {
    use rtdb_typed_model::query::{JoinRight, SpatialRelation};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let mut def = definition_with_locations(true);
    def.expires = true;
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 2, (1..=3).map(|id| put_scoped_vector(location(id, 0.0, "fox", 1, b"a"))).collect());
    let cut = db.cut();
    apply(&mut db, 8, vec![put_scoped_vector(location(4, 0.0, "fox", 1, b"a"))]);
    assert!(db.order_time().unwrap().timestamp() > cut.system_time);
    let page = |after| {
        let request = Query {
            shape: Shape::SpatialJoin {
                index: "geo".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
                right: JoinRight { predicate: text().predicate, index: "geo".into(), project: Projection::All, staged: Staged::default() },
                relation: SpatialRelation::Intersects, distance_m: None, project: Projection::All, limit: 4, after,
            },
            ..text()
        };
        let mut read = complete(db.read(&[request], Some(cut.basis.position()), &ScopeFilter::Database, 1 << 24, Timestamp(20), None)).unwrap();
        let Answer::Joined { left, right, resume, .. } = read.result.answers.remove(0).answer else { panic!("joined page") };
        let pairs = left.rows.iter().zip(right).flat_map(|(((row, _), _), page)| {
            page.rows.into_iter().map(move |((other, _), _)| (row.key.suffix[0], other.key.suffix[0]))
        }).collect::<Vec<_>>();
        (pairs, resume)
    };
    let (first, next) = page(None);
    assert_eq!(first, [(1, 1), (1, 2), (1, 3), (2, 1)]);
    assert!(next.as_ref().is_some_and(|c| c.skip == 1 && c.right.is_some()));
    let (second, next) = page(next);
    assert_eq!(second, [(2, 2), (2, 3), (3, 1), (3, 2)]);
    assert_eq!(page(next), (vec![(3, 3)], None));
}

fn ordered_nearest(limit: u32) -> Query {
    let mut request = nearest_location();
    request.predicate = filtered_at(b"one", "open");
    let Shape::NearestJoin { left, right, .. } = &mut request.shape else { unreachable!() };
    **left = Shape::Rows {
        order: vec![OrderKey { column: Column::Field("amount".into()), descending: false }],
        project: Projection::Columns(["body".into()].into()), limit, after: None,
    };
    right.predicate.table = TableName::new("app", "drivers").unwrap();
    right.project = Projection::Columns(["amount".into()].into());
    request
}

#[test]
fn ordered_nearest_pages_filtered_rows_without_a_left_spatial_index_and_charges_the_keyset() {
    use rtdb_typed_model::{query::{JOIN_LEFT_ROWS, JoinLeft}, read::AnswerCharge};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let mut orders = definition_with_locations(false);
    orders.indexes.push(IndexDef { name: "age".into(), kind: IndexKind::Ordered { columns: vec!["amount".into()] } });
    let mut drivers = definition_with_locations(true);
    drivers.table = TableName::new("app", "drivers").unwrap();
    apply(&mut db, 1, vec![Mutation::Define(orders.clone()), Mutation::Define(drivers.clone())]);
    let driver = |id, lon| {
        let Mutation::Put { row, .. } = put_scoped_vector(location(id, lon, "free", 1, b"a")) else { unreachable!() };
        Mutation::Put { table: drivers.table.clone(), row }
    };
    let mut missing = location(3, 0.0, "open", 20, b"a");
    missing.columns.remove("location");
    apply(&mut db, 2, vec![
        put_scoped_vector(location(1, 1.0, "open", 30, b"a")),
        put_scoped_vector(location(2, 0.0, "closed", 5, b"a")),
        put_scoped_vector(missing),
        put_scoped_vector(location(4, 0.0, "open", 10, &[3; 8192])),
        driver(7, 0.0), driver(8, 1.0),
    ]);
    let at = db.cut().basis.position();
    let run = |request: &Query, cap| complete(db.read_bounded(
        std::slice::from_ref(request), Some(at), &ScopeFilter::Database, 1 << 24, cap, Timestamp(20), Some(&std::time::Instant::now),
    ));
    let mut request = ordered_nearest(2);
    let first = run(&request, None).unwrap();
    let answer = &first.result.answers[0].answer;
    let Answer::Joined { left, right, resume: Some(next), .. } = answer else { panic!("ordered left continuation") };
    assert!(matches!(next.left, Some(JoinLeft::Rows(_))));
    assert!(left.resume.is_none() && next.skip == 0 && next.right.is_none());
    assert_eq!(left.rows.iter().map(|((r, _), _)| r.key.suffix[0]).collect::<Vec<_>>(), [4, 3]);
    assert!(left.rows.iter().all(|((r, _), score)| *score == F64(0.0)
        && r.columns == BTreeMap::from([("body".into(), Value::Utf8("open".into()))])));
    assert_eq!(right[0].rows[0].0.0.key.suffix, [7]);
    assert_eq!(right[0].rows[0].0.0.columns, BTreeMap::from([("amount".into(), Value::Int64(1))]));
    assert!(right[1].rows.is_empty() && right[1].resume.is_none());
    assert_eq!(first.result.work[0].join.unwrap().right_probes, 1);
    let mut charge = AnswerCharge::new(Some(u64::MAX));
    charge.materialized(answer, None);
    let cap = u64::MAX - charge.remaining().unwrap();
    assert_eq!(run(&request, Some(cap)).unwrap().result.answers[0].answer, *answer);
    let Err(short) = run(&request, Some(cap - 1)) else { panic!("short page") };
    assert!(short.reason.code.is(&rtdb_typed_model::errors::READ_PAGE_BYTES));
    assert_eq!(short.work[0].rows_returned, 0);

    let Shape::NearestJoin { after, .. } = &mut request.shape else { unreachable!() };
    *after = Some(next.clone());
    let last = run(&request, None).unwrap();
    let Answer::Joined { left, right, resume: None, .. } = &last.result.answers[0].answer else { panic!("last page") };
    assert_eq!(left.rows.len(), 1);
    assert_eq!(left.rows[0].0.0.key.suffix, [1]);
    assert_eq!(right[0].rows[0].0.0.key.suffix, [8]);
    for change in 0..4 {
        let mut bad = request.clone();
        let Shape::NearestJoin { left, after: Some(cursor), .. } = &mut bad.shape else { unreachable!() };
        let Shape::Rows { order, after, .. } = left.as_mut() else { unreachable!() };
        let Some(JoinLeft::Rows(key)) = &mut cursor.left else { unreachable!() };
        match change {
            0 => key.0[0] = Value::Int64(21),
            1 => order[0].descending = true,
            2 => *after = Some(key.clone()),
            _ => cursor.left = None,
        }
        assert!(run(&bad, None).is_err());
    }
    for limit in [0, JOIN_LEFT_ROWS + 1] {
        assert!(ordered_nearest(limit).check_nearest(&orders, &drivers).is_err());
    }
    let mut empty = ordered_nearest(JOIN_LEFT_ROWS);
    empty.predicate = filtered_at(b"one", "absent");
    let result = run(&empty, None).unwrap();
    let Answer::Joined { left, right, resume: None, .. } = &result.result.answers[0].answer else { panic!("empty join") };
    assert!(left.rows.is_empty() && right.is_empty());
    assert_eq!(result.result.work[0].join.unwrap().right_probes, 0);
}


#[test]
fn unbounded_ordered_nearest_expands_from_a_point_or_the_nearest_part_of_a_line() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let mut orders = definition_with_locations(false);
    orders.columns.push(ColumnDef { name: "route".into(), ty: ColumnType::Geometry, nullable: true, backfill: None });
    let mut drivers = definition_with_locations(true);
    drivers.table = TableName::new("app", "drivers").unwrap();
    apply(&mut db, 1, vec![Mutation::Define(orders), Mutation::Define(drivers.clone())]);
    let driver = |id, lon| {
        let Mutation::Put { row, .. } = put_scoped_vector(location(id, lon, "free", 1, b"a")) else { unreachable!() };
        Mutation::Put { table: drivers.table.clone(), row }
    };
    let mut order = location(1, 0.0, "open", 1, b"a");
    let line = Geometry::new(Kind::LineString, Coords::Points(vec![[0.0, 0.0], [10.0, 0.0]]), GeometrySpace::wgs84_xy());
    order.columns.insert("route".into(), Value::Geometry(line.wkb()));
    apply(&mut db, 2, vec![
        put_scoped_vector(order), put_scoped_vector(location(2, 20.0, "open", 2, b"a")),
        driver(7, -2.0), driver(8, 11.0), driver(9, 20.0),
    ]);
    for (column, expected) in [("location", [7, 8]), ("route", [8, 7])] {
        let mut request = ordered_nearest(1);
        let Shape::NearestJoin { origin, radius_m, per, .. } = &mut request.shape else { unreachable!() };
        *origin = column.into();
        *radius_m = None;
        *per = 2;
        let first = read(&db, request.clone(), &ScopeFilter::Database);
        let Answer::Joined { left, right, resume: Some(next), .. } = &first.result.answers[0].answer else { panic!("first page") };
        assert_eq!(left.rows[0].0.0.key.suffix, [1]);
        assert!(!left.rows[0].0.0.columns.contains_key(column));
        assert_eq!(right[0].rows.iter().map(|((row, _), _)| row.key.suffix[0]).collect::<Vec<_>>(), expected);
        assert!(right[0].rows[0].1.0 > 100_000.0 && right[0].rows[0].1.0 < right[0].rows[1].1.0);
        assert!(right[0].resume.is_some() && next.right.is_none() && next.skip == 0);
        let Shape::NearestJoin { after, .. } = &mut request.shape else { unreachable!() };
        *after = Some(next.clone());
        let last = read(&db, request.clone(), &ScopeFilter::Database);
        let Answer::Joined { right, resume: None, .. } = &last.result.answers[0].answer else { panic!("last page") };
        if column == "route" {
            assert!(right[0].rows.is_empty());
        } else {
            assert_eq!(right[0].rows[0].1, F64(0.0));
        }
        let Shape::NearestJoin { radius_m, .. } = &mut request.shape else { unreachable!() };
        *radius_m = Some(F64(0.0));
        assert!(complete(db.read(&[request], None, &ScopeFilter::Database, 1 << 24, Timestamp(20), None)).is_err());
    }
}

fn ordered_regions(rows: u32, limit: u32) -> Query {
    let mut request = ordered_nearest(rows);
    let Shape::NearestJoin { mut left, origin, right, .. } = request.shape else { unreachable!() };
    let Shape::Rows { order, .. } = left.as_mut() else { unreachable!() };
    order[0].descending = true;
    request.shape = Shape::CorrelatedSpatialJoin {
        left, origin, right, relation: rtdb_typed_model::query::SpatialRelation::Intersects,
        distance_m: None, limit, after: None,
    };
    request
}

#[test]
fn ordered_regions_keep_dense_and_keyset_positions_at_the_expiry_floor() {
    use rtdb_typed_model::{query::JoinLeft, read::AnswerCharge};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let mut orders = definition_with_locations(false);
    orders.expires = true;
    let mut drivers = definition_with_locations(true);
    drivers.table = TableName::new("app", "drivers").unwrap();
    drivers.expires = true;
    apply(&mut db, 1, vec![Mutation::Define(orders), Mutation::Define(drivers.clone())]);
    let driver = |id| {
        let Mutation::Put { row, .. } = put_scoped_vector(location(id, 0.0, "free", 1, b"a")) else { unreachable!() };
        Mutation::Put { table: drivers.table.clone(), row }
    };
    let mut expired = put_scoped_vector(location(5, 0.0, "open", 50, b"a"));
    let Mutation::Put { row, .. } = &mut expired else { unreachable!() };
    row.expires = Some(Instant::At(6));
    apply(&mut db, 2, vec![
        put_scoped_vector(location(1, 0.0, "open", 10, b"a")),
        put_scoped_vector(location(2, 0.0, "open", 20, b"a")),
        put_scoped_vector(location(3, 0.0, "open", 30, &[1; 8192])),
        put_scoped_vector(location(6, 0.0, "closed", 60, b"a")),
        expired, driver(7), driver(8), driver(9),
    ]);
    let at = db.cut().basis.position();
    let run = |db: &MemoryDatabase, request: &Query, cap| complete(db.read_bounded(
        std::slice::from_ref(request), Some(at), &ScopeFilter::Database, 1 << 24, cap, Timestamp(20), Some(&std::time::Instant::now),
    ));
    let mut request = ordered_regions(2, 4);
    request.staged = Staged::new(vec![location(4, 0.0, "open", 40, b"a")], vec![]).unwrap();
    let Shape::CorrelatedSpatialJoin { right, .. } = &mut request.shape else { unreachable!() };
    right.staged = Staged::new(vec![location(10, 0.0, "free", 1, b"a")], vec![(b"one".to_vec(), vec![9])]).unwrap();
    let before = run(&db, &request, None).unwrap();
    let Answer::Joined { left, resume: Some(old), .. } = &before.result.answers[0].answer else { panic!("before expiry") };
    assert_eq!(left.rows[0].0.0.key.suffix, [5]);
    apply(&mut db, 8, vec![driver(11)]);
    let mut stale = request.clone();
    let Shape::CorrelatedSpatialJoin { after, .. } = &mut stale.shape else { unreachable!() };
    *after = Some(old.clone());
    assert!(run(&db, &stale, None).is_err());

    let mut pairs = Vec::new();
    for number in 0..4 {
        let read = run(&db, &request, None).unwrap();
        let answer = &read.result.answers[0].answer;
        let Answer::Joined { left, right, resume, .. } = answer else { panic!("joined page") };
        assert!(left.resume.is_none());
        assert_eq!(right.len(), left.rows.len());
        assert_eq!(read.result.work[0].join.unwrap().right_probes as usize, right.len());
        for (((row, _), score), side) in left.rows.iter().zip(right) {
            assert_eq!(row.columns, BTreeMap::from([("body".into(), Value::Utf8("open".into()))]));
            assert_eq!(*score, F64(0.0));
            for ((other, _), score) in &side.rows {
                assert_eq!(other.columns, BTreeMap::from([("amount".into(), Value::Int64(1))]));
                assert_eq!(*score, F64(0.0));
                pairs.push((row.key.suffix[0], other.key.suffix[0]));
            }
        }
        let mut charge = AnswerCharge::new(Some(u64::MAX));
        charge.materialized(answer, None);
        let exact = u64::MAX - charge.remaining().unwrap();
        assert_eq!(run(&db, &request, Some(exact)).unwrap().result.answers[0].answer, *answer);
        if number == 1 {
            let Err(short) = run(&db, &request, Some(exact - 1)) else { panic!("keyset must fit") };
            assert!(short.reason.code.is(&rtdb_typed_model::errors::READ_PAGE_BYTES));
        }
        if number == 3 {
            assert!(resume.is_none());
            break;
        }
        let cursor = resume.as_ref().unwrap();
        assert_eq!(cursor.right.as_ref(), right.last().unwrap().resume.as_ref());
        assert_eq!(cursor.skip, if number == 1 { 0 } else { 1 });
        assert_eq!(cursor.right.is_some(), number != 1);
        assert_eq!(matches!(cursor.left, Some(JoinLeft::Rows(_))), number != 0);
        let Shape::CorrelatedSpatialJoin { after, .. } = &mut request.shape else { unreachable!() };
        *after = Some(cursor.clone());
        let mut altered = request.clone();
        let Shape::CorrelatedSpatialJoin { after: Some(forged), .. } = &mut altered.shape else { unreachable!() };
        if let Some(JoinLeft::Rows(key)) = &mut forged.left {
            key.0[0] = Value::Int64(31);
        } else {
            forged.skip = 0;
        }
        assert!(run(&db, &altered, None).is_err());
    }
    assert_eq!(pairs, [4, 3, 2, 1].into_iter().flat_map(|id| [7, 8, 10].map(|other| (id, other))).collect::<Vec<_>>());
}

#[test]
fn correlated_regions_follow_text_exact_vector_and_spatial_rankings_across_pages() {
    use rtdb_typed_model::{model::F32, query::{JoinLeft, JoinRight, Nearness, SpatialRelation}};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let mut def = definition_with_locations(true);
    def.columns.push(ColumnDef { name: "vec".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None });
    def.indexes.extend([
        IndexDef { name: "words".into(), kind: IndexKind::Text {
            column: "body".into(), analyzer: Default::default(), filter_fields: vec![],
        } },
        IndexDef { name: "vectors".into(), kind: IndexKind::Vector {
            column: "vec".into(), filter_fields: vec![], model: None, recall: None, router: Default::default(),
        } },
    ]);
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let item = |id, vector: [f32; 2]| {
        let mut row = location(id, f64::from(id), "fox", 1, b"a");
        row.columns.insert("vec".into(), Value::Vector(vector.map(F32).to_vec()));
        put_scoped_vector(row)
    };
    apply(&mut db, 2, vec![item(1, [0.0, 1.0]), item(2, [1.0, 0.0])]);
    let project = Projection::Columns(["body".into()].into());
    for (left, expected) in [
        (Shape::Text { index: "words".into(), query: "fox".into(), project: project.clone(), limit: 1, after: None }, [1, 2]),
        (Shape::Vector {
            index: "vectors".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact),
            within: None, project: project.clone(), limit: 1, after: None,
        }, [2, 1]),
        (Shape::Spatial {
            index: "geo".into(), area: SpatialArea::Knn { lon: F64(2.0), lat: F64(0.0) }, project, limit: 1, after: None,
        }, [2, 1]),
    ] {
        let mut request = Query {
            shape: Shape::CorrelatedSpatialJoin {
                left: Box::new(left), origin: "location".into(), relation: SpatialRelation::Intersects, distance_m: None,
                right: JoinRight { predicate: text().predicate, index: "geo".into(), project: Projection::All, staged: Staged::default() },
                limit: 2, after: None,
            },
            ..text()
        };
        for (page, id) in expected.into_iter().enumerate() {
            let result = read(&db, request.clone(), &ScopeFilter::Database);
            let Answer::Joined { left, right, resume, .. } = &result.result.answers[0].answer else { panic!("ranked join") };
            assert_eq!(left.rows.len(), 1);
            assert_eq!(left.rows[0].0.0.key.suffix, [id]);
            assert!(!left.rows[0].0.0.columns.contains_key("location"));
            assert_eq!(right[0].rows.len(), 1);
            assert_eq!(right[0].rows[0].0.0.key.suffix, [id]);
            assert_eq!(resume.is_some(), page == 0);
            assert!(resume.as_ref().is_none_or(|c| matches!(c.left, Some(JoinLeft::Ranked(_))) && c.skip == 0 && c.right.is_none()));
            let Shape::CorrelatedSpatialJoin { after, .. } = &mut request.shape else { unreachable!() };
            *after = resume.clone();
        }
    }
}

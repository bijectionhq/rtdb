//! A recorded page is read again in steps of a few row keys, and must be the page that was read in one piece.

use std::sync::atomic::Ordering;

use rtdb_typed_model::filter::{Column, Compare, Filter, OrderKey};
use rtdb_query::sections::read::ServingRanked;

use super::*;

const PLACES: [&[u8]; 2] = [b"one", b"two"];

fn next(state: &mut u64, below: u64) -> u64 {
    *state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
    (*state >> 33) % below
}

fn by_ordinal(valid_time: bool) -> Mutation {
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.valid_mode = valid_time.into();
    def.columns.push(ColumnDef { name: "ordinal".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    def.indexes = vec![IndexDef { name: "by_ordinal".into(), kind: IndexKind::Ordered { columns: vec!["ordinal".into()] } }];
    Mutation::Define(def)
}

fn row(place: &[u8], number: u32, ordinal: i64, body: &str, valid: Option<(i64, i64)>) -> Mutation {
    let Mutation::Put { table, mut row } = put(1, body, b"unit/subject") else { unreachable!() };
    row.key.suffix = number.to_be_bytes().to_vec();
    row.key.prefix = place.to_vec();
    row.columns.insert("ordinal".into(), Term::Value(Value::Int64(ordinal)));
    if let Some((from, to)) = valid {
        row.valid_from = Some(Instant::At(from));
        row.valid_to = Some(Instant::At(to));
    }
    Mutation::Put { table, row }
}

fn pages(places: &[&[u8]], reverse: bool, limit: u32, kept: bool) -> Query {
    let mut query = text();
    query.predicate.partition_in = places.iter().map(|place| place.to_vec()).collect();
    query.predicate.filter = kept.then(|| Filter::Compare {
        column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("keep".into()),
    });
    let mut order = vec![OrderKey { column: Column::Field("ordinal".into()), descending: reverse }];
    if reverse { order.push(OrderKey { column: Column::Id, descending: true }); }
    query.shape = Shape::Rows { project: Projection::All, order, limit, after: None };
    query
}

/// Reads every page of `query`, and each one again in steps of each size. Returns the rows, the pages and the fronts taken.
fn walk(db: &MemoryDatabase, mut query: Query, sizes: &[usize]) -> (usize, usize, usize) {
    let (scope, erased) = (ScopeFilter::Database, BTreeSet::new());
    let defined = &db.state.tables[&table()].def;
    let (mut found, mut read, mut taken) = (0, 0, 0);
    loop {
        let page = complete(db.read(std::slice::from_ref(&query), None, &scope, 1 << 26, Timestamp(240), None)).unwrap();
        let held = page.query_dependencies.into_iter().next().flatten().expect("a page of named places is recorded");
        let answer = db.open_query_replay(&held, &erased).unwrap();
        assert!(answer.replays_sections(&defined.def, RowAccess::All, None));
        for &keys in sizes {
            let mut source = source::MemorySections::new(db, answer.witness().cut(), &scope, &db.state, &db.state.carries, &erased);
            source.in_steps = Some(source::InSteps { keys, taken: Default::default() });
            let mut budget = source::Budget::new(usize::MAX);
            let agrees = complete(answer.replays(
                &ServingRanked(&source), answer.witness().cut(), defined, &query.predicate.partition_in, &mut budget, RowAccess::All,
            )).unwrap();
            assert!(agrees, "{keys} keys a step: {query:?}");
            taken += source.in_steps.unwrap().taken.load(Ordering::Relaxed);
        }
        read += 1;
        match &page.result.answers[0].answer {
            Answer::Rows { rows, resume } => {
                found += rows.len();
                let Some(resume) = resume else { return (found, read, taken) };
                let Shape::Rows { after, .. } = &mut query.shape else { unreachable!() };
                *after = Some(resume.clone());
                query.section_after = None;
            }
            Answer::SectionRows { rows, resume } => {
                found += rows.len();
                query.section_after = Some(resume.clone());
            }
            _ => panic!("a page of rows"),
        }
    }
}

#[test]
fn a_recorded_page_reads_the_same_in_steps_over_random_histories() {
    for (valid_time, mut state) in [(false, 5), (true, 6)] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![by_ordinal(valid_time)]);
        let mut standing = BTreeSet::new();
        for commit in 2..=61 {
            let first = next(&mut state, 24);
            let ops = (0..6).filter_map(|step| {
                let number = u32::try_from((first + step * 5) % 24).unwrap();
                let place = PLACES[next(&mut state, 2) as usize];
                if next(&mut state, 4) == 0 {
                    return standing.remove(&(place, number)).then(|| Mutation::Delete {
                        table: table(), key: rtdb_typed_model::model::PrimaryKey { prefix: place.to_vec(), suffix: number.to_be_bytes().to_vec() }, units: BTreeSet::new(),
                    });
                }
                standing.insert((place, number));
                let valid = valid_time.then(|| { let from = next(&mut state, 40) as i64; (from, from + 1 + next(&mut state, 40) as i64) });
                let body = if next(&mut state, 3) == 0 { "keep" } else { "skip" };
                Some(row(place, number, next(&mut state, 4) as i64, body, valid))
            }).collect::<Vec<_>>();
            if !ops.is_empty() { apply(&mut db, commit, ops); }
            if commit % 20 != 1 { continue; }
            for (places, reverse, limit, kept) in [
                (&PLACES[..], false, 5, false), (&PLACES[..], true, 5, false), (&PLACES[..], false, 40, true),
                (&PLACES[..], true, 3, true), (&PLACES[..1], false, 1, false), (&PLACES[1..], true, 7, true),
            ] {
                let (rows, pages, taken) = walk(&db, pages(places, reverse, limit, kept), &[1, 2, 3, 16]);
                assert!(taken > 4 * places.len() * pages, "{rows} rows on {pages} pages took {taken} fronts");
                if !valid_time && places.len() == 2 && !kept { assert_eq!(rows, standing.len()); }
            }
        }
    }
}

/// Three rows share each place in the order, so steps also stop within the rows of one value.
#[test]
fn a_page_that_ends_after_its_work_ends_at_the_same_row_in_steps() {
    let work = u32::try_from(read::SECTION_PAGE_WORK).unwrap();
    for reverse in [false, true] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![by_ordinal(false)]);
        for (batch, start) in (0..work + 60).step_by(64).enumerate() {
            let rows = (start..(start + 64).min(work + 60)).map(|number| row(b"one", number, i64::from(number / 3), "skip", None));
            apply(&mut db, u8::try_from(batch + 2).unwrap(), rows.collect());
        }
        let (rows, pages, _) = walk(&db, pages(&[b"one"], reverse, 1, true), &[50, 1_000]);
        assert_eq!((rows, pages), (0, 2));
    }
}

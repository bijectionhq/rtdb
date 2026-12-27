//! A selection over the places that flow to a reader, and the two guards that hold what it read.

use super::*;
use rtdb_typed::{filter::{Column, Compare, Filter}, model::SPAN};
use rtdb_value::place::{Clearance, row_key};

const PUBLIC: &[u8] = b"[]";
const TEAM: &[u8] = br#"["team"]"#;
const MEMBER: &[u8] = b"[\"team\"]\0[\"team:one\"]";
const SECRET: &[u8] = br#"["secret"]"#;

fn grants() -> TableName { TableName::new("app", "grants").unwrap() }

fn defined() -> Mutation {
    Mutation::Define(TableDef {
        table: grants(), columns: vec![ColumnDef { name: SPAN.into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(), valid_mode: false.into(), expires: true, place_by: None, domain: None, rewind_exempt: false,
    })
}

fn grant(place: &[u8], id: u8, holder: Option<&[u8]>) -> Mutation {
    Mutation::Put { table: grants(), row: PutRow {
        bound_debits: Default::default(), id: vec![id], place: place.to_vec(), units: [format!("unit/{id}").into_bytes()].into(),
        valid_from: None, valid_to: None, expires: None,
        columns: holder.map(|holder| (SPAN.to_owned(), Term::Value(Value::Binary(holder.to_vec())))).into_iter().collect(),
    } }
}

fn revoked(place: &[u8], id: u8) -> Mutation {
    Mutation::Delete { table: grants(), place: place.to_vec(), id: vec![id], units: BTreeSet::new() }
}

fn of(holder: &[u8]) -> Filter {
    Filter::Compare { column: Column::Field(SPAN.into()), op: Compare::Eq, value: Value::Binary(holder.to_vec()) }
}

fn predicate(places: &[&[u8]], filter: Filter) -> Predicate {
    Predicate {
        table: grants(), places: places.iter().map(|place| place.to_vec()).collect(), families: BTreeSet::new(), valid: ValidSelect::All,
        filter: Some(filter),
    }
}

fn cleared(reader: &str, except: &[&[u8]], holder: &[u8]) -> Predicate {
    predicate(&[], Filter::Cleared {
        reader: Clearance::read(reader.as_bytes()).unwrap(), except: except.iter().map(|place| place.to_vec()).collect(), residual: Box::new(of(holder)),
    })
}

/// The keys that one page after another returns.
fn pages(db: &MemoryDatabase, reader: &str, limit: u32) -> Vec<Vec<u8>> {
    let (mut keys, mut after) = (Vec::new(), None);
    loop {
        let query = Query {
            predicate: cleared(reader, &[], b"holder"), shape: Shape::UnitRows { project: Projection::All, limit, after },
            staged: Default::default(), section_after: None,
        };
        let read = complete(db.read(std::slice::from_ref(&query), None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(9), None)).unwrap();
        let Answer::Rows { rows, resume } = read.result.answers.into_iter().next().unwrap().answer else { panic!("rows") };
        keys.extend(rows.iter().map(|(row, _)| row.key()));
        if let Some(Value::Binary(key)) = resume.as_ref().and_then(|resume| resume.0.first()) {
            assert_eq!(keys.last(), Some(key), "a page resumes after a row that it returned, and names no other");
        }
        after = resume;
        if after.is_none() { return keys; }
    }
}

fn judge(db: &mut MemoryDatabase, time: u8, guards: Vec<Guard>) -> Result<Evidence, Refusal> {
    let request = Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        guards, alternative: None, within: None, ops: Vec::new(),
    };
    db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
}

/// A database with one grant of the holder at each place, and one of another holder that the reader sees.
fn seeded() -> MemoryDatabase {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![defined()]);
    apply(&mut db, 2, vec![
        grant(PUBLIC, 1, Some(b"holder")), grant(MEMBER, 2, Some(b"holder")), grant(SECRET, 3, Some(b"holder")),
        grant(PUBLIC, 4, Some(b"other")), grant(PUBLIC, 5, None),
    ]);
    db
}

/// What a reader of `["team"]` holds after it read the holder's grants at `since`: those of two places, and no other.
fn held(since: u64) -> Vec<Guard> {
    let named = [PUBLIC, MEMBER];
    vec![
        Guard::Unchanged { predicate: predicate(&named, of(b"holder")), since },
        Guard::Absent { predicate: cleared(r#"["team"]"#, &named, b"holder") },
    ]
}

#[test]
fn a_reader_pages_the_grants_of_a_holder_at_the_places_that_flow_to_it() {
    let db = seeded();
    let (public, member, secret) = (row_key(PUBLIC, &[1]), row_key(MEMBER, &[2]), row_key(SECRET, &[3]));
    for limit in 1..4 {
        let sorted = |reader| { let mut keys = pages(&db, reader, limit); keys.sort(); keys };
        let all = |keys: &[&Vec<u8>]| { let mut keys: Vec<_> = keys.iter().map(|key| (*key).clone()).collect(); keys.sort(); keys };
        assert_eq!(sorted("[]"), all(&[&public]));
        assert_eq!(sorted(r#"["team"]"#), all(&[&public, &member]));
        assert_eq!(sorted(r#"["secret","team"]"#), all(&[&public, &member, &secret]));
    }
}

#[test]
fn a_write_that_the_reader_may_not_see_breaks_no_guard_and_every_other_one_does() {
    let hidden: [Vec<Mutation>; 3] = [
        vec![grant(SECRET, 9, Some(b"holder"))], vec![revoked(SECRET, 3)], vec![grant(br#"["else"]"#, 9, Some(b"holder"))],
    ];
    let unrelated = vec![grant(TEAM, 9, Some(b"other"))];
    for writes in hidden.into_iter().chain([unrelated]) {
        let mut db = seeded();
        let since = db.cut().basis.position();
        apply(&mut db, 3, writes);
        judge(&mut db, 4, held(since)).unwrap();
    }
    let visible: [Vec<Mutation>; 4] = [
        vec![grant(TEAM, 9, Some(b"holder"))], vec![grant(PUBLIC, 9, Some(b"holder"))], vec![revoked(MEMBER, 2)],
        vec![grant(br#"["team:two"]"#, 9, Some(b"holder"))],
    ];
    for writes in visible {
        let mut db = seeded();
        let since = db.cut().basis.position();
        apply(&mut db, 3, writes);
        assert!(matches!(judge(&mut db, 4, held(since)), Err(Refusal::AssertFailed { .. })));
    }
}

#[test]
fn a_cleared_selection_needs_a_posting_and_is_no_guard_of_changes() {
    let mut db = seeded();
    let since = db.cut().basis.position();
    let mut without = cleared("[]", &[], b"holder");
    let Some(Filter::Cleared { residual, .. }) = &mut without.filter else { unreachable!() };
    **residual = Filter::IsNull(Column::Expires);
    let mut placed = cleared("[]", &[], b"holder");
    placed.places.insert(PUBLIC.to_vec());
    for guard in [
        Guard::Absent { predicate: without }, Guard::Absent { predicate: placed },
        Guard::Unchanged { predicate: cleared("[]", &[], b"holder"), since },
    ] {
        assert!(matches!(judge(&mut db, 4, vec![guard]), Err(Refusal::InvalidMutation { .. } | Refusal::InvalidPredicate { .. })));
    }
    let rows = Query {
        predicate: cleared("[]", &[], b"holder"), shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after: None, include_system_from: false },
        staged: Default::default(), section_after: None,
    };
    assert!(complete(db.read(std::slice::from_ref(&rows), None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(9), None)).is_err());
}

/// The entry of a holder goes with the last version that names it.
#[test]
fn an_erase_leaves_no_entry_of_a_holder_that_no_version_has() {
    let entries = |db: &MemoryDatabase, holder: &[u8]| {
        db.state.tables[&grants()].posted_keys(&rtdb_typed::seek::Posting::Span(holder.to_vec()).entries()).len()
    };
    let mut db = seeded();
    assert_eq!((entries(&db, b"holder"), entries(&db, b"other")), (3, 1));
    apply(&mut db, 3, vec![erase_unit(b"unit/4")]);
    let time = db.cut().system_time;
    db.purge(time).unwrap();
    assert_eq!((entries(&db, b"holder"), entries(&db, b"other")), (3, 0));
}

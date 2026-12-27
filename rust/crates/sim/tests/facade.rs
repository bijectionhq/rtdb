//! What a suite that has only `rtdb-sim` and `rtdb-client-api` can rely on.
use std::{sync::Arc, time::Duration};

use rtdb_client_api::{
    Database, Decision, Feed, Follow, ReadAt, ReadPage, ReadRequest, Schema, SchemaError, Settlement, SubmitError, TableSchema,
    archive::{Advance, ArchiveError, ArchiveHandle, ArchiveScope},
};
use rtdb_sim::{Call, CallEnd, DiskFaults, EffectKind, EffectTrace, FaultProfile, LinkFaults, PerMille, SimConfig, SimDatabase, SimError, SimHandle};
use rtdb_typed::{
    filter::{Predicate, ValidSelect}, interest::{ChangeProjection, Selection},
    model::{ColumnDef, ColumnType, TableDef, TableName, Value},
    query::{Answer, Projection, Query, Shape}, submit::{EraseUnits, Mutation, PutRow, Submit, Term},
};
use rtdb_value::{coord::{LogId, Version}, retry_identity::RetryIdentity};

const PLACE: &[u8] = b"one";

fn table() -> TableName { TableName::new("app", "notes").unwrap() }

fn define() -> Mutation {
    Mutation::Define(TableDef {
        table: table(), columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
    })
}

fn put(id: u8, text: &str) -> Mutation {
    Mutation::Put { table: table(), row: PutRow {
        id: vec![id], place: PLACE.to_vec(), units: [vec![id]].into(), valid_from: None, valid_to: None, expires: None,
        columns: [("text".into(), Term::Value(Value::Utf8(text.into())))].into(), bound_debits: Default::default(),
    } }
}

fn request(database: &SimHandle, tag: u8, ops: Vec<Mutation>) -> Submit {
    let mut token = [1; 16];
    token[1] = tag;
    Submit {
        database_id: LogId::of(database.id()).bytes(), retry_key: RetryIdentity::perpetual(token).unwrap(),
        guards: vec![], alternative: None, within: None, ops, fence_lineage: None, blinding: None,
    }
}

async fn submit(database: &SimHandle, tag: u8, ops: Vec<Mutation>) -> Result<Version, SubmitError> {
    match database.submit(&request(database, tag, ops)).await? {
        Decision::Applied(applied) => Ok(applied.head.cut.through),
        other => panic!("{other:?}"),
    }
}

fn texts(page: &ReadPage) -> Vec<String> {
    let Answer::Rows { rows, .. } = &page.answers[0].answer else { panic!("rows") };
    rows.iter().map(|(row, _)| match &row.columns["text"] {
        Value::Utf8(text) => text.clone(),
        other => panic!("{other:?}"),
    }).collect()
}

fn notes() -> ReadRequest {
    let query = Query {
        predicate: Predicate {
            table: table(), places: [PLACE.to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
        },
        shape: Shape::Rows { project: Projection::All, order: vec![], limit: 100, after: None },
        staged: Default::default(), section_after: None,
    };
    ReadRequest { at: ReadAt::Head, asks: vec![query.into()], ..Default::default() }
}

fn selection() -> Selection {
    Selection {
        table: table(), places: [PLACE.to_vec()].into(), families: Default::default(), filter: None, projection: ChangeProjection::Full,
    }
}

fn with_link(link: LinkFaults) -> FaultProfile { FaultProfile { link, ..FaultProfile::calm() } }

/// A run under every fault. The database is restarted after every submission that failed.
async fn rough_run(seed: u64) -> EffectTrace {
    let simulation = SimDatabase::open(SimConfig::new(seed)).unwrap();
    let (database, faults) = (simulation.handle(), simulation.faults());
    submit(&database, 0, vec![define()]).await.unwrap();
    faults.set_profile(FaultProfile::rough());
    let mut kept = Vec::new();
    for tag in 1..40 {
        let decided = submit(&database, tag, vec![put(tag, &tag.to_string())]).await.is_ok();
        if decided { kept.push(tag.to_string()); }
        if tag % 13 == 0 { faults.crash(); }
        if !decided || !faults.is_running() { faults.restart().unwrap(); }
        faults.advance(Duration::from_secs(u64::from(tag)));
    }
    faults.calm();
    faults.restart().unwrap();
    let held = texts(&database.read(&notes()).await.unwrap());
    assert!(kept.iter().all(|text| held.contains(text)), "seed {seed}: {kept:?} in {held:?}");
    simulation.trace()
}

#[tokio::test]
async fn one_seed_has_one_trace_and_no_decided_write_is_lost() {
    for seed in 0..4 {
        let (first, second) = (rough_run(seed).await, rough_run(seed).await);
        let at = first.divergence(&second);
        assert_eq!(at, None, "seed {seed}: {:?}", at.map(|at| (first.effects().get(at), second.effects().get(at))));
    }
    assert!(rough_run(0).await.divergence(&rough_run(1).await).is_some());
}

#[tokio::test]
async fn a_crash_keeps_what_was_decided_and_takes_the_database_down() {
    let simulation = SimDatabase::open(SimConfig::new(7)).unwrap();
    let (database, faults) = (simulation.handle(), simulation.faults());
    let version = submit(&database, 1, vec![define(), put(1, "a")]).await.unwrap();
    faults.crash();
    assert!(!faults.is_running() && faults.head().is_none());
    assert!(matches!(submit(&database, 2, vec![put(2, "b")]).await, Err(SubmitError::NotApplied(_))));
    assert!(matches!(simulation.tend(), Err(SimError::Down)));
    faults.restart().unwrap();
    assert_eq!(faults.head(), Some(version));
    assert_eq!(texts(&database.read(&notes()).await.unwrap()), ["a"]);
    simulation.tend().unwrap();
}

#[tokio::test]
async fn a_disk_that_loses_power_stops_the_database_and_the_key_still_settles() {
    let simulation = SimDatabase::open(SimConfig::new(3)).unwrap();
    let (database, faults) = (simulation.handle(), simulation.faults());
    submit(&database, 1, vec![define()]).await.unwrap();
    faults.set_profile(FaultProfile { disk: DiskFaults { power_loss: PerMille::ALWAYS, ..DiskFaults::default() }, ..FaultProfile::calm() });
    let lost = request(&database, 2, vec![put(1, "a")]);
    assert!(database.submit(&lost).await.is_err());
    assert!(!faults.is_running());
    assert!(simulation.trace().effects().iter().any(|effect| effect.kind == EffectKind::LostPower));
    faults.calm();
    faults.restart().unwrap();
    let decided = matches!(database.settle(&lost).await.unwrap(), Settlement::Decided(Decision::Applied(_)));
    assert_eq!(texts(&database.read(&notes()).await.unwrap()).len(), usize::from(decided));
}

#[tokio::test]
async fn a_lost_answer_is_unknown_and_a_cut_link_applies_nothing() {
    let simulation = SimDatabase::open(SimConfig::new(5)).unwrap();
    let (database, faults) = (simulation.handle(), simulation.faults());
    submit(&database, 1, vec![define()]).await.unwrap();
    faults.set_profile(with_link(LinkFaults { lost_answer: PerMille::ALWAYS, ..LinkFaults::default() }));
    let applied = request(&database, 2, vec![put(1, "a")]);
    assert!(matches!(database.submit(&applied).await, Err(SubmitError::Unknown(_))));
    faults.set_profile(with_link(LinkFaults { lost_request: PerMille::ALWAYS, ..LinkFaults::default() }));
    let absent = request(&database, 3, vec![put(2, "b")]);
    assert!(matches!(database.submit(&absent).await, Err(SubmitError::Unknown(_))));
    faults.calm();
    faults.cut_link();
    assert!(matches!(submit(&database, 4, vec![put(3, "c")]).await, Err(SubmitError::NotApplied(_))));
    faults.heal_link();
    assert!(matches!(database.settle(&applied).await.unwrap(), Settlement::Decided(Decision::Applied(_))));
    assert_eq!(database.settle(&absent).await.unwrap(), Settlement::Excluded);
    assert_eq!(texts(&database.read(&notes()).await.unwrap()), ["a"]);
    let ends = simulation.trace().effects().iter().filter_map(|effect| match effect.kind {
        EffectKind::Called { call: Call::Submit, end, .. } if end != CallEnd::Answered => Some(end),
        _ => None,
    }).collect::<Vec<_>>();
    assert_eq!(ends, [CallEnd::LostAnswer, CallEnd::LostRequest, CallEnd::Unreachable]);
}

#[tokio::test]
async fn a_follower_hears_of_a_commit_and_of_a_crash() {
    let simulation = SimDatabase::open(SimConfig::new(9)).unwrap();
    let database = simulation.handle();
    let start = submit(&database, 1, vec![define()]).await.unwrap();
    let follow = |after| Follow { selection: selection(), after, limit_commits: 0 };
    let (told, written) = tokio::join!(
        async { database.changes(&follow(start)).await },
        async { submit(&database, 2, vec![put(1, "a")]).await.unwrap() },
    );
    let Ok(Feed::Page(page)) = told else { panic!("a page") };
    assert_eq!(page.through.basis.version(), written);
    let (told, ()) = tokio::join!(async { database.changes(&follow(written)).await }, async { simulation.faults().crash() });
    assert!(told.is_err());
}

#[tokio::test]
async fn an_archive_is_followed_through_a_crash_and_an_erasure() {
    let simulation = SimDatabase::open(SimConfig::new(11)).unwrap();
    let (database, faults) = (simulation.handle(), simulation.faults());
    submit(&database, 1, vec![define(), put(1, "a")]).await.unwrap();
    let archive = ArchiveHandle::new(Arc::new(database.clone()));
    let scope = ArchiveScope::of([(&table(), PLACE)]);
    let (cursor, rows) = archive.snapshot(&scope, |copy| (copy.cursor, copy.rows.len())).await.unwrap();
    assert_eq!(rows, 1);

    faults.set_profile(with_link(LinkFaults { lost_answer: PerMille::ALWAYS, ..LinkFaults::default() }));
    let mut delivered = false;
    assert_eq!(archive.snapshot(&scope, |_| delivered = true).await, Err(ArchiveError::Unavailable));
    assert!(!delivered);
    faults.calm();

    faults.crash();
    faults.restart().unwrap();
    let next = submit(&database, 2, vec![put(2, "b")]).await.unwrap();
    let Advance::Changes { cursor, turns } = archive.advance(&cursor, None, |told| told).await.unwrap() else { panic!("changes") };
    assert_eq!((cursor.version(), turns.len()), (next, 1));
    let erase = Mutation::Erase(EraseUnits { units: [vec![1]].into(), permit: [1; 32], hold: None, requested_at: None });
    submit(&database, 3, vec![erase]).await.unwrap();
    assert!(matches!(archive.advance(&cursor, None, |told| told).await.unwrap(), Advance::Erased(units) if units.len() == 1));
}

#[tokio::test]
async fn a_schema_is_applied_over_a_link_that_loses_calls() {
    let simulation = SimDatabase::open(SimConfig::new(12)).unwrap();
    let (database, faults) = (simulation.handle(), simulation.faults());
    let Mutation::Define(def) = define() else { panic!("a definition") };
    let schema = Schema::new(vec![TableSchema { def, visibility: None }]).unwrap();
    faults.cut_link();
    assert!(matches!(database.apply_schema(&schema).await, Err(SchemaError::Database(_))));
    faults.heal_link();
    let half = PerMille::new(500).unwrap();
    faults.set_profile(with_link(LinkFaults { lost_answer: half, ..LinkFaults::default() }));
    while !database.apply_schema(&schema).await.is_ok_and(|status| status.stands()) {}
    faults.calm();
    assert!(database.schema_status(&schema).await.unwrap().stands());
}

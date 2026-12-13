//! A typed write to a table with an ordered index on a shard (wave 46 I1): the entries are derived where the write
//! applies, from the history of each row it writes, and nothing derived is logged. A leader reads that history in its
//! decision; every other path that applies a decided write (an exact read folding a frame or a cross-shard share, a
//! replay) prefetches it at the head the write applies to ([`TransactState::apply_prefetched`]), and a pinned cut reads
//! the entries through the one read path ([`PinnedShard::index`]).

use crate::HeadPlacement as _;
use std::collections::BTreeSet;

use rtdb_shard_proof::record::CopyKind;
use rtdb_index::derive::entry_row;
use rtdb_value::coord::SpaceId;
use rtdb_typed::{submit as adapter, index_projection::section_key, seek::ordered_prefix, model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TableName, Value}};

use super::*;
use crate::{SectionSource, fold_exact, CommittedFrame};

const PRINCIPAL: [u8; 32] = [4; 32];

fn parts_table() -> TableName { TableName::new("app", "parts").unwrap() }

fn parts_definition() -> TableDef {
    TableDef {
        table: parts_table(),
        columns: vec![ColumnDef { name: "part".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: vec![IndexDef { name: "by_part".to_owned(), kind: IndexKind::Ordered { columns: vec!["part".to_owned()] } }],
        valid_time: false,
        expires: false,
        place_by: None,
    }
}

fn put_part(id: &[u8], part: &[u8]) -> adapter::Mutation {
    adapter::Mutation::Put {
        table: parts_table(),
        row: adapter::PutRow {
            bound_debits: Default::default(),
            id: id.to_vec(),
            place: b"home".to_vec(),
            units: Default::default(),
            valid_from: None,
            valid_to: None,
            expires: None,
            columns: [("part".to_owned(), adapter::Term::Value(Value::Binary(part.to_vec())))].into(),
        },
    }
}

/// A typed submission of `ops` the writer decides as any other request.
fn typed(writer: &ShardWriter, retry: u8, ops: Vec<adapter::Mutation>) -> ShardRequest {
    ShardRequest::Plain(GuardedWrite::adapter(PRINCIPAL, adapter::Submit {
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.head().cut().basis.database_id())).bytes(),
        retry_key: vec![retry; 16],
        guards: Vec::new(),
        ops,
        alternative: None,
        within: None,
    }))
}

/// Defines the indexed table and writes row `r1` under part `a`, then rewrites it under part `b`: the second version
/// retracts the entry of the first, which only the first's history lets staging derive.
async fn write_parts(writer: &mut ShardWriter) -> Version {
    let define = typed(writer, 1, vec![adapter::Mutation::Define(parts_definition())]);
    let first = typed(writer, 2, vec![put_part(b"r1", b"a")]);
    let second = typed(writer, 3, vec![put_part(b"r1", b"b")]);
    let mut last = Version(0);
    for request in [define, first, second] {
        let reply = writer.run(std::slice::from_ref(&request)).await;
        last = Version(version(&reply[0]));
    }
    last
}

fn reads_of(database: &Database, readers: impl IntoIterator<Item = ShardReader>) -> ShardReads {
    ShardReads {
        readers: readers.into_iter().map(|reader| (reader.shard(), reader)).collect(),
        placement: database.home.placement(),
        born: std::collections::BTreeMap::new(),
        certificate_logs: None,
        reaction_deadlines: None,
        family: crate::FamilyClosure::alone(),
    }
}

fn buffers_of(database: &Database) -> Arc<rtdb_unit_store::cache::BufferPool> {
    Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic()))
}

fn rows_at(sections: &rtdb_fold_persisted::index::IndexSections, part: &[u8]) -> Vec<Vec<u8>> {
    let range = ordered_prefix(b"home", &[Value::Binary(part.to_vec())]).unwrap();
    sections.read().scan(&range).into_iter().map(|entry| entry_row(&entry.key, 1).unwrap()).collect()
}

fn generation_of(head: &HeadState) -> u64 {
    head.meta.definition_at(&parts_table().table_ref(), head.cut().system_time).map_or(0, |definition| definition.generation)
}

#[tokio::test]
async fn a_typed_write_to_an_indexed_table_commits_and_its_entries_are_read_through_a_pinned_cut() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let at = write_parts(&mut home).await;

    let reads = reads_of(&database, [home.reader()]);
    let cut = reads.pin_cut_for(&BTreeSet::from([Place::Home]), at).await.unwrap();
    let part = cut.part(ShardId::HOME).unwrap();
    let key = section_key(&parts_definition(), "by_part", generation_of(part.head())).unwrap();
    let source = SectionSource::new(buffers_of(&database), MemoryBudget::new(1 << 24));
    let sections = part.index(&source, &key, &(Vec::new(), Vec::new())).await.unwrap();
    let row = rtdb_value::place::row_key(b"home", b"r1");
    assert_eq!(rows_at(&sections, b"b"), [row], "the row's newest version asserts its entry");
    assert!(rows_at(&sections, b"a").is_empty(), "the version it replaced retracted its own");
}

/// The typed frames home appended, as a shard's exact read folds them.
fn committed_frames(database: &Database) -> Vec<CommittedFrame> {
    database.log.frames().into_iter().filter_map(|(lsn, frame)| {
        let version = frame.version(lsn).ok()?;
        rtdb_tx::transact::TransactionRecord::from_entry(&frame.sections, &rtdb_shard_proof::PlacedRecordFacts).ok().flatten()?;
        Some(CommittedFrame { version, lsn, record: frame.record.clone(), sections: frame.sections.clone() })
    }).collect()
}

fn empty_state(database: &Database) -> TransactState {
    let head = HeadState::empty(SpaceId([3; 32]), DbHead::genesis([1; 16]), &database.store, PageCache::new(MemoryBudget::new(1 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    crate::write::receipt::placed_state(head, MemoryBudget::new(1 << 24))
}

fn entries_of(state: &TransactState) -> usize {
    let head = state.head();
    let key = section_key(&parts_definition(), "by_part", generation_of(head)).unwrap();
    head.snapshot().live().head_sections(&key).map(rtdb_fold_persisted::index::HeadSection::len).sum()
}

#[tokio::test]
async fn an_exact_read_folds_a_typed_write_to_an_indexed_table_with_its_entries() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let at = write_parts(&mut home).await;
    let frames = committed_frames(&database);
    let leader = entries_of(&crate::write::receipt::placed_state(home.head().clone(), MemoryBudget::new(1 << 24)));
    assert!(leader > 0, "the writer's own head holds the entries it derived");

    let mut state = empty_state(&database);
    fold_exact(&mut state, &buffers_of(&database), &frames, &[], at, ShardId::HOME).await.unwrap();
    assert_eq!(entries_of(&state), leader, "a fold of the same frames derives the entries the leader did");
}

#[tokio::test]
async fn an_xact_copy_applying_a_typed_write_to_an_indexed_table_derives_its_entries() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let at = write_parts(&mut home).await;
    let mut frames = committed_frames(&database);
    let leader = entries_of(&crate::write::receipt::placed_state(home.head().clone(), MemoryBudget::new(1 << 24)));

    // The last transaction travels as a participant's copy of a cross-shard share, at the decision's version.
    let shared = frames.pop().unwrap();
    let payload = rtdb_tx::transact::TransactionRecord::from_entry(&shared.sections, &rtdb_shard_proof::PlacedRecordFacts).unwrap().unwrap().encode().unwrap().to_vec();
    let copy = Record::Shard(ShardRecord::Copy { v: shared.version.0, kind: CopyKind::Xact { share: payload, sections: Vec::new() } });
    frames.push(CommittedFrame::record(Version(shared.version.0 + 1), shared.lsn, copy));

    let mut state = empty_state(&database);
    fold_exact(&mut state, &buffers_of(&database), &frames, &[], Version(at.0 + 1), ShardId::HOME).await.unwrap();
    assert_eq!(entries_of(&state), leader, "the copy's write derives the entries its transaction's own frame does");
}

#[tokio::test]
async fn a_decided_typed_write_applied_without_its_index_reads_is_refused_read_set_miss() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    write_parts(&mut home).await;
    let frames = committed_frames(&database);
    let mut state = empty_state(&database);
    let mut applied = 0;
    for frame in &frames {
        let record = rtdb_tx::transact::TransactionRecord::from_entry(&frame.sections, &rtdb_shard_proof::PlacedRecordFacts).unwrap().unwrap();
        match state.apply(frame.version.0, record) {
            Ok(_) => applied += 1,
            Err(error) => {
                assert_eq!(error.code.name, "rtdb/read-set-miss", "a write that derives entries reads the history it derives from");
                return;
            }
        }
    }
    panic!("a typed write to an indexed table applied with no index reads ({applied} frames)");
}

/// What repairs a visible file's section in a pinned shard cut: the derivation `SectionSource` hands the one read path
/// is the typed store's over the head's own definitions. A file's section derived again holds the entries its rows
/// wrote; a key naming no index of the head (a generation never staged) is refused `section-missing`, so a repair
/// that cannot happen never answers an empty set. (The end-to-end read over a flushed file whose section object is
/// deleted needs a flushing shard harness; the one read path itself is `repaired_sections_at`.)
#[tokio::test]
async fn a_pinned_shard_derives_a_section_again_through_the_head_s_definitions_and_refuses_an_unknown_index() {
    use rtdb_fold_persisted::index::Projections;

    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let at = write_parts(&mut home).await;
    let reads = reads_of(&database, [home.reader()]);
    let cut = reads.pin_cut_for(&BTreeSet::from([Place::Home]), at).await.unwrap();
    let head = cut.part(ShardId::HOME).unwrap().head();
    let maintained = rtdb_tx::typed::derive::TypedProjections
        .maintained(head, &buffers_of(&database), head.cut().system_time, &parts_definition().table.table_ref()).await.unwrap();

    let key = section_key(&parts_definition(), "by_part", generation_of(head)).unwrap();
    assert!(maintained.keys.contains(&key), "the head's definitions maintain the index the cut reads");
    let empty = maintained.derivation.derive(&key, &[], &Default::default()).unwrap();
    assert!(empty.entries().is_empty(), "a file holding no rows derives a section holding no entries");

    let unknown = section_key(&parts_definition(), "by_part", generation_of(head) + 7).unwrap();
    let refused = maintained.derivation.derive(&unknown, &[], &Default::default()).unwrap_err();
    assert_eq!(refused.code.name, rtdb_index::errors::SECTION_MISSING.name, "an index no definition maintains is not repaired as empty");
}

fn ranked_places(_: &TableRef, name: &[u8]) -> Place {
    if name == b"alpha" { ONE } else { Place::Home }
}

/// The places each shard of a ranked cut serves through the views both phases rank through.
fn served(cut: &crate::RankedCut) -> Vec<(ShardId, Vec<u8>)> {
    let admitted = std::collections::BTreeMap::new();
    let places = cut.sources(&admitted).iter().map(|(shard, source)| (*shard, source.place.to_vec())).collect();
    places
}

#[tokio::test]
async fn a_ranked_read_routes_each_place_to_its_owner_at_the_cut_and_keeps_that_cut_through_a_split() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let at = write_parts(&mut home).await;
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let places = BTreeSet::from([b"alpha".to_vec(), b"home".to_vec()]);
    let key = section_key(&parts_definition(), "by_part", generation_of(home.head())).unwrap();
    let source = SectionSource::new(buffers_of(&database), MemoryBudget::new(1 << 24));
    let everything = (Vec::new(), Vec::new());

    let reads = reads_of(&database, [home.reader(), one.reader()]);
    let cut = reads.ranked_cut(&places, &ranked_places, at, &source, &key, &everything).await.unwrap();
    assert_eq!(cut.version(), at);
    assert_eq!(cut.shards().collect::<Vec<_>>(), [ShardId::HOME, ShardId(1)], "each place routes to the shard that owns it at the cut");
    assert_eq!(cut.places_of(ShardId(1)), Some(&BTreeSet::from([b"alpha".to_vec()])));
    let statistics = served(&cut);
    assert_eq!(statistics, [(ShardId::HOME, b"home".to_vec()), (ShardId(1), b"alpha".to_vec())]);
    assert!(one.reader().pinned(), "the cut holds every owning shard's retention until the read ends");

    // A split between the statistics phase and the scoring phase moves the place from the cut's owner.
    let split = database.home.place(
        vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }], ShardId(3), 1,
    ).await.unwrap().through;
    let after = reads_of(&database, [home.reader(), one.reader()]);
    assert_eq!(after.owner_at(ONE.anchor_cell(), split).unwrap().shard, ShardId(3), "from the Place on, alpha is the receiver's");
    assert_eq!(served(&cut), statistics, "the scoring phase reads the owners the cut was opened at");
    let again = after.ranked_cut(&places, &ranked_places, at, &source, &key, &everything).await.unwrap();
    assert_eq!(served(&again), statistics, "a read at the same cut still routes to that cut's owners, not the current ones");
    drop((cut, again));
    assert!(!one.reader().pinned(), "the pins release once the read has delivered");
}

/// SHARD-v2 ix-cut: the derivation a pinned cut repairs sections with is the one the definitions at the cut give. A
/// table defined after the cut is not maintained at it, and the head, which holds the definition, is not the cut's source.
#[tokio::test]
async fn a_definition_changed_after_the_cut_does_not_reach_section_repair_at_the_cut() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let other = TableDef { table: TableName::new("app", "other").unwrap(), indexes: Vec::new(), ..parts_definition() };
    let mut before = Version(0);
    for (retry, request) in [(1, adapter::Mutation::Define(other)), (2, adapter::Mutation::Define(parts_definition()))] {
        let request = typed(&home, retry, vec![request]);
        let reply = home.run(std::slice::from_ref(&request)).await;
        if retry == 1 { before = Version(version(&reply[0])); }
    }
    let after = home.head().cut().basis.position();
    let source = SectionSource::new(buffers_of(&database), MemoryBudget::new(1 << 24));
    let generation = generation_of(home.head());
    let key = section_key(&parts_definition(), "by_part", generation).unwrap();

    let at_head = source.maintained_at(home.head(), Version(after)).await.unwrap();
    assert!(at_head.keys.contains(&key), "at the version that defined the table, its index is maintained");
    at_head.derivation.derive(&key, &[], &Default::default()).unwrap();

    let at_cut = source.maintained_at(home.head(), before).await.unwrap();
    assert!(!at_cut.keys.contains(&key), "the head's definition does not leak into the cut before it");
    let refused = at_cut.derivation.derive(&key, &[], &Default::default()).unwrap_err();
    assert_eq!(refused.code.name, rtdb_index::errors::SECTION_MISSING.name, "repair at the cut has no definition to derive from");
}

/// At N = 1 the same handle is a single-database cut: one part, home's, whose index reads through the same source.
#[tokio::test]
async fn at_one_shard_the_retained_cut_is_home_s_single_part() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let at = write_parts(&mut home).await;
    let reads = reads_of(&database, [home.reader()]);
    let places = BTreeSet::from([b"home".to_vec()]);
    let key = section_key(&parts_definition(), "by_part", generation_of(home.head())).unwrap();
    let source = SectionSource::new(buffers_of(&database), MemoryBudget::new(1 << 24));
    let cut = reads.ranked_cut(&places, &ranked_places, at, &source, &key, &(Vec::new(), Vec::new())).await.unwrap();
    assert_eq!(cut.pinned().shards().collect::<Vec<_>>(), [ShardId::HOME]);
    assert_eq!(cut.pinned().part(ShardId::HOME).unwrap().version(), at);
}

/// A put of row `id` at `place` under part `part`.
fn put_at(place: &[u8], id: &[u8], part: &[u8]) -> adapter::Mutation {
    let adapter::Mutation::Put { table, mut row } = put_part(id, part) else { unreachable!() };
    row.place = place.to_vec();
    adapter::Mutation::Put { table, row }
}

/// Every place of the read is shard 1's at the cut.
fn all_on_one(_: &TableRef, _: &[u8]) -> Place { ONE }

/// SHARD-v2 ix-guard (R26): a sealed read witness over places on two shards is judged under one pinned cut. A commit on a
/// place a part owns at the cut invalidates the witness, and a cut below it reads only what the cut reads, whatever the
/// parts hold above it. A commit on a place another shard owns at the cut is that owner's to report: where the witness's
/// places belong to shard 1, home's head holding a later commit on them does not invalidate it.
#[tokio::test]
async fn a_witness_over_places_on_two_shards_is_judged_under_one_cut_and_each_owner_reports_its_own_places() {
    use rtdb_tx::transact::LiveWitness;
    use rtdb_index::{footprint::Footprint, witness::{DerivedFootprint, WitnessEvidence}};
    use rtdb_typed::filter::{ValidSelect, WitnessSelection};
    use rtdb_value::{index_key::{ordered_place, prefix_range}, labels::ReaderScope};

    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let minted = write_parts(&mut home).await;
    let cut = home.head().cut();
    let key = section_key(&parts_definition(), "by_part", generation_of(home.head())).unwrap();
    let (alpha, here) = (b"alpha".to_vec(), b"home".to_vec());
    let footprint = DerivedFootprint::new(
        std::collections::BTreeMap::from([(key.clone(), BTreeSet::from([alpha.clone(), here.clone()]))]),
        Footprint::keys(vec![prefix_range(ordered_place(&alpha)), prefix_range(ordered_place(&here))]),
    );
    let selection = WitnessSelection {
        table: parts_table(), places: BTreeSet::from([alpha.clone(), here.clone()]), families: BTreeSet::new(), valid: ValidSelect::All,
    };
    let incarnation = home.head().meta.incarnation_at(cut.basis.position());
    let witness = WitnessEvidence::new(cut, incarnation, &ReaderScope::Unrestricted, selection, footprint, Timestamp(1));
    assert_eq!(cut.basis.position(), minted.0, "the witness is minted at the cut the last write left");

    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let source = SectionSource::new(buffers_of(&database), MemoryBudget::new(1 << 24));
    let places = BTreeSet::from([ONE, Place::Home]);
    let reads = reads_of(&database, [home.reader(), one.reader()]);
    let (reads, places, source, witness) = (&reads, &places, &source, &witness);
    let judge = |at: Version, locate: fn(&TableRef, &[u8]) -> Place| async move {
        let pinned = reads.pin_cut_for(places, at).await.unwrap();
        assert_eq!(pinned.shards().collect::<Vec<_>>(), [ShardId::HOME, ShardId(1)], "both owners are parts of the one cut");
        reads.live_witness(&pinned, source, witness, &ReaderScope::Unrestricted, &locate).await.unwrap()
    };
    assert!(matches!(judge(minted, ranked_places).await, LiveWitness::Stable { expiry: None }), "nothing changed on either owner");

    // A commit on home's own place invalidates the witness from its version on, and no cut below it.
    let request = typed(&home, 4, vec![put_at(b"home", b"r1", b"c")]);
    let reply = home.run(std::slice::from_ref(&request)).await;
    let on_home = Version(version(&reply[0]));
    one.catch_up().await.unwrap();
    assert!(matches!(judge(on_home, ranked_places).await, LiveWitness::Invalidated), "a change on an owner's place invalidates it");
    assert!(matches!(judge(minted, ranked_places).await, LiveWitness::Stable { .. }),
        "a cut below the change reads what the cut reads, whatever the parts hold above it");

    // Where shard 1 owns every place of the witness at the cut, home's later commit on them is not home's to report.
    assert!(matches!(judge(on_home, all_on_one).await, LiveWitness::Stable { .. }),
        "a part reports only the places its shard owns at the cut");
}

// ---- SHARD-v2 ix-stats (R36): label epochs are published by their owner and summed across owners under one cut ----

fn docs_table() -> TableName { TableName::new("app", "docs").unwrap() }

fn docs_definition() -> TableDef {
    TableDef {
        table: docs_table(),
        columns: vec![ColumnDef { name: "text".to_owned(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: vec![IndexDef {
            name: "text".to_owned(),
            kind: IndexKind::Text { column: "text".to_owned(), analyzer: Default::default(), filter_fields: Vec::new() },
        }],
        valid_time: false,
        expires: false,
        place_by: None,
    }
}

fn put_doc(place: &[u8], id: &[u8], text: &str) -> adapter::Mutation {
    adapter::Mutation::Put {
        table: docs_table(),
        row: adapter::PutRow {
            bound_debits: Default::default(),
            id: id.to_vec(), place: place.to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: [("text".to_owned(), adapter::Term::Value(Value::Utf8(text.to_owned())))].into(),
        },
    }
}

fn generation_in(head: &HeadState, table: &TableName) -> u64 {
    head.meta.definition_at(&table.table_ref(), head.cut().system_time).map_or(0, |definition| definition.generation)
}

/// A placed owner applying a typed text write publishes, in its own head, the label epochs of the place the write changed, on
/// every apply, and a fold of the same frames (an exact read, a follower, a replay) derives the epochs the leader did. Before
/// R36 a placed database published none, so every ranked read across owners summed exact sections. (A typed row lies at home
/// until typed places are placed, so the owner applying here is home; the derive is the one every owner applies through.)
#[tokio::test]
async fn an_apply_on_a_placed_owner_publishes_its_place_s_label_epochs_and_a_fold_derives_the_same() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    home.catch_up().await.unwrap();
    assert!(!home.head().meta.shard_placement().is_absent(), "the database is placed");

    let define = typed(&home, 1, vec![adapter::Mutation::Define(docs_definition())]);
    let reply = home.run(std::slice::from_ref(&define)).await;
    let _ = version(&reply[0]);
    let key = section_key(&docs_definition(), "text", generation_in(home.head(), &docs_table())).unwrap();
    assert!(home.head().meta.text_epochs(&key, b"home").is_none(), "no document, no epoch");

    let mut through = Vec::new();
    for (retry, text) in [(2u8, "fox"), (3u8, "red fox")] {
        let request = typed(&home, retry, vec![put_doc(b"home", &[retry], text)]);
        let reply = home.run(std::slice::from_ref(&request)).await;
        let at = Version(version(&reply[0]));
        let epochs = home.head().meta.text_epochs(&key, b"home").expect("the owner publishes the place's epochs on apply");
        assert_eq!(epochs.through(), at, "each apply advances the place's epochs to its own version");
        assert!(epochs.select(at, 0, Some([None]), &[], 1).unwrap().is_some(), "the unlabelled partition is admitted at the cut");
        through.push(at);
    }
    assert!(through[0] < through[1]);

    let frames = committed_frames(&database);
    let mut state = empty_state(&database);
    fold_exact(&mut state, &buffers_of(&database), &frames, &[], through[1], ShardId::HOME).await.unwrap();
    let folded = state.head().meta.text_epochs(&key, b"home").expect("a fold derives the same epochs");
    assert_eq!(folded.through(), through[1]);
}

/// The owners' label epochs of one two-owner database: home owns `home`, shard 1 owns `alpha`, and each holds the epochs of
/// its own place under the labels `1` (the reader's), `2` and the hidden label `9`.
struct Owners {
    database: Database,
    home: ShardWriter,
    one: ShardWriter,
    at: Version,
    key: rtdb_index::section::SectionKey,
}

fn label_of(head: &HeadState, label: u8) -> [u8; 32] { head.snapshot().lineage_keys().text_statistics_label(&[label]) }

/// A place's epoch set at version 1 holding `held` (label, documents), then, where `changed` names a version and a label, the
/// next epoch that label publishes at that version, outside its drift box.
fn epochs_of(head: &HeadState, held: &[(u8, i128)], changed: Option<(Version, u8)>) -> rtdb_index::text::epochs::PlaceEpochs {
    use rtdb_index::text::epochs::{CorpusDelta, PartitionDelta, PlaceEpochs};

    let corpora = held.iter().map(|(label, documents)| (
        Some(label_of(head, *label)), CorpusDelta { documents: *documents, length: documents * 10, frequencies: Default::default() },
    )).collect();
    let epochs = PlaceEpochs::from_corpora(Version(1), None, corpora).unwrap();
    let Some((at, label)) = changed else { return epochs };
    let delta = PartitionDelta {
        corpus: CorpusDelta { documents: 1_000, length: 10_000, frequencies: Default::default() }, expiries: Default::default(),
    };
    epochs.apply(at, 0, std::collections::BTreeMap::from([(Some(label_of(head, label)), delta)]), Version(0)).unwrap()
}

fn install(writer: &mut ShardWriter, key: &rtdb_index::section::SectionKey, place: &[u8], epochs: rtdb_index::text::epochs::PlaceEpochs) {
    let head = writer.head().clone();
    let mut meta = head.meta.as_ref().clone();
    meta.install_text_epochs(key.clone(), place.to_vec(), epochs);
    writer.rebase(head.with_meta(Arc::new(meta))).unwrap();
}

impl Owners {
    async fn open() -> Self {
        let database = Database::new();
        database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
        let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
        let at = write_parts(&mut home).await;
        let mut one = database.writer(ShardId(1), 1).await;
        one.catch_up().await.unwrap();
        let key = section_key(&parts_definition(), "by_part", generation_of(home.head())).unwrap();
        let held = epochs_of(home.head(), &[(1, 40), (9, 100)], None);
        install(&mut home, &key, b"home", held);
        let held = epochs_of(one.head(), &[(1, 30), (2, 20), (9, 50)], None);
        install(&mut one, &key, b"alpha", held);
        Self { database, home, one, at, key }
    }

    async fn cut(&self, at: Version) -> crate::RankedCut {
        let places = BTreeSet::from([b"alpha".to_vec(), b"home".to_vec()]);
        let source = SectionSource::new(buffers_of(&self.database), MemoryBudget::new(1 << 24));
        let reads = reads_of(&self.database, [self.home.reader(), self.one.reader()]);
        reads.ranked_cut(&places, &ranked_places, at, &source, &self.key, &(Vec::new(), Vec::new())).await.unwrap()
    }
}

fn labels(held: impl IntoIterator<Item = u8>) -> BTreeSet<Vec<u8>> { held.into_iter().map(|label| vec![label]).collect() }

/// SHARD-v2 ix-stats (R36): under one pinned cut a read sums the admitted label partitions of every owner of its places,
/// each from its owner's pinned head, and never a label the reader is not cleared for. The 64 place-label epochs a read may
/// admit are counted across owners: 32 admitted labels over two places is within the cap whichever owner holds which place,
/// and 33 is past it though neither owner alone holds more than 33.
#[tokio::test]
async fn a_read_across_two_owners_sums_the_admitted_label_epochs_under_one_cut_and_the_cap_counts_across_owners() {
    use rtdb_value::labels::RowAccess;

    let owners = Owners::open().await;
    let cut = owners.cut(owners.at).await;
    let documents = |published: &[crate::OwnerStatistics]| -> i128 {
        published.iter().map(|owner| owner.published.statistics.documents).sum()
    };

    let admitted = labels([1, 2]);
    let published = cut.published_statistics(&owners.key, &[], RowAccess::Labels(&admitted)).unwrap().unwrap();
    assert_eq!(published.iter().map(|owner| (owner.shard, owner.place.clone())).collect::<Vec<_>>(),
        [(ShardId::HOME, b"home".to_vec()), (ShardId(1), b"alpha".to_vec())], "each place's statistics come from its owner at the cut");
    assert_eq!(documents(&published), 40 + 30 + 20, "the admitted labels of both owners sum, and the hidden label of neither does");
    assert_eq!(published.iter().map(|owner| owner.published.epochs.len()).sum::<usize>(), 4, "two admitted labels at each of two places");

    let everything = cut.published_statistics(&owners.key, &[], RowAccess::All).unwrap().unwrap();
    assert_eq!(documents(&everything), 40 + 100 + 30 + 20 + 50, "an ungoverned reader sums every label");
    assert!(cut.published_statistics(&owners.key, &[], RowAccess::Hidden).unwrap().is_none(), "a hidden table has no published sum");

    let within = labels(1..=32);
    let at_the_cap = cut.published_statistics(&owners.key, &[], RowAccess::Labels(&within)).unwrap().unwrap();
    assert_eq!(at_the_cap.iter().map(|owner| owner.published.epochs.len()).sum::<usize>(), 64, "32 labels at each of two owners fill the cap exactly");
    let past = labels(1..=33);
    assert!(cut.published_statistics(&owners.key, &[], RowAccess::Labels(&past)).is_err(),
        "33 labels over two places is past the cap, though neither owner alone holds more than 33");
    assert!(cut.text_statistics(&owners.key, b"alpha", &[], RowAccess::Labels(&within), 31).is_err(),
        "an owner admits only what the whole read has left of its cap");
    assert!(cut.text_statistics(&owners.key, b"alpha", &[], RowAccess::Labels(&within), 32).unwrap().is_some());
}

/// SHARD-v2 ix-guard (R26) with ix-stats (R36): a sealed witness records the label-epoch observation of each owner part, and
/// is invalidated when an admitted label's epoch changes on either owner, or an admitted label first publishes there; a
/// label the reader is not admitted to changes nothing.
#[tokio::test]
async fn a_witness_is_invalidated_by_an_admitted_label_epoch_change_on_either_owner() {
    use rtdb_tx::transact::LiveWitness;
    use rtdb_index::{footprint::Footprint, witness::{DerivedFootprint, WitnessEvidence}};
    use rtdb_typed::filter::{ValidSelect, WitnessSelection};
    use rtdb_value::labels::{ReaderScope, RowAccess};

    async fn judged(changes: &[(&str, u8)]) -> LiveWitness {
        let mut owners = Owners::open().await;
        let cut = owners.home.head().cut();
        let (alpha, here) = (b"alpha".to_vec(), b"home".to_vec());
        let admitted = labels([1, 2]);
        let observed = {
            let ranked = owners.cut(owners.at).await;
            let published = ranked.published_statistics(&owners.key, &[], RowAccess::Labels(&admitted)).unwrap().unwrap();
            let observed = crate::observed_epochs(&published);
            assert_eq!(observed.len(), 2, "one observation per owner's place");
            observed
        };
        let footprint = DerivedFootprint::new(
            std::collections::BTreeMap::from([(owners.key.clone(), BTreeSet::from([alpha.clone(), here.clone()]))]),
            Footprint::keys(Vec::new()),
        ).with_text_epochs(observed);
        let selection = WitnessSelection {
            table: parts_table(), places: BTreeSet::from([alpha, here]), families: BTreeSet::new(), valid: ValidSelect::All,
        };
        let incarnation = owners.home.head().meta.incarnation_at(cut.basis.position());
        let witness = WitnessEvidence::new(cut, incarnation, &ReaderScope::Unrestricted, selection, footprint, Timestamp(1));

        // A later commit, at which the owners publish the changed epochs.
        let request = typed(&owners.home, 4, vec![put_at(b"home", b"r1", b"c")]);
        let reply = owners.home.run(std::slice::from_ref(&request)).await;
        let later = Version(version(&reply[0]));
        owners.one.catch_up().await.unwrap();
        for (place, label) in changes {
            let at_home = *place == "home";
            let held: &[(u8, i128)] = if at_home { &[(1, 40), (9, 100)] } else { &[(1, 30), (2, 20), (9, 50)] };
            let writer = if at_home { &mut owners.home } else { &mut owners.one };
            let next = epochs_of(writer.head(), held, Some((later, *label)));
            install(writer, &owners.key, place.as_bytes(), next);
        }
        let places = BTreeSet::from([ONE, Place::Home]);
        let source = SectionSource::new(buffers_of(&owners.database), MemoryBudget::new(1 << 24));
        let reads = reads_of(&owners.database, [owners.home.reader(), owners.one.reader()]);
        let pinned = reads.pin_cut_for(&places, later).await.unwrap();
        reads.live_witness(&pinned, &source, &witness, &ReaderScope::Unrestricted, &ranked_places).await.unwrap()
    }

    assert!(matches!(judged(&[]).await, LiveWitness::Stable { .. }), "no label epoch changed on either owner");
    assert!(matches!(judged(&[("alpha", 1)]).await, LiveWitness::Invalidated), "an admitted label changed on shard 1");
    assert!(matches!(judged(&[("home", 1)]).await, LiveWitness::Invalidated), "an admitted label changed on home");
    assert!(matches!(judged(&[("home", 2)]).await, LiveWitness::Invalidated), "an admitted label first published on home");
    assert!(matches!(judged(&[("alpha", 9)]).await, LiveWitness::Stable { .. }), "a hidden label changed on shard 1");
    assert!(matches!(judged(&[("home", 9)]).await, LiveWitness::Stable { .. }), "a hidden label changed on home");
}

/// SHARD-v2 ix-stats (R36): a pinned read depends on the cut alone. A document of home's place expires after the cut but
/// before home's head: the read at the cut judges expiry at the cut's system time, so the document still counts as live,
/// and every owner answers the same whichever is read first.
#[tokio::test]
async fn a_pinned_read_judges_expiry_at_the_cut_whatever_time_an_owner_head_has_reached() {
    use rtdb_index::text::epochs::{CorpusDelta, PartitionDelta, PlaceEpochs};
    use rtdb_value::labels::RowAccess;

    let mut owners = Owners::open().await;
    let cut_time = owners.home.head().cut().system_time;
    let expires = cut_time.0 + 1;
    let label = Some(label_of(owners.home.head(), 1));
    let corpus = CorpusDelta { documents: 40, length: 400, frequencies: Default::default() };
    let held = PlaceEpochs::from_partitions(
        Version(1), None, std::collections::BTreeMap::from([(label, PartitionDelta { corpus, expiries: [(expires, 1)].into() })]),
    ).unwrap();
    install(&mut owners.home, &owners.key, b"home", held);
    let request = typed(&owners.home, 4, vec![put_at(b"home", b"r1", b"c")]);
    owners.home.run(std::slice::from_ref(&request)).await;
    owners.one.catch_up().await.unwrap();
    assert!(owners.home.head().cut().system_time.0 >= expires, "home's head is past the expiry; the cut is not");

    let cut = owners.cut(owners.at).await;
    let admitted = labels([1]);
    let access = RowAccess::Labels(&admitted);
    let documents = |place: &[u8]| cut.text_statistics(&owners.key, place, &[], access, 64).unwrap()
        .map(|(shard, published)| (shard, published.statistics.documents));
    let (alpha_first, home_second) = (documents(b"alpha"), documents(b"home"));
    let (home_first, alpha_second) = (documents(b"home"), documents(b"alpha"));
    assert_eq!(home_first, Some((ShardId::HOME, 40)), "the document is live at the cut, though home's head is past its expiry");
    assert_eq!(alpha_first, Some((ShardId(1), 30)));
    assert_eq!((alpha_first, home_second), (alpha_second, home_first), "the answer does not depend on which owner is read first");
}

/// SHARD-v2 R57 §3.1 (#5): a read of a place several shards own takes the statistic its anchor published at the read's cut,
/// from the owner of its anchor cell then, and never sums the owners' sections or partials. GUESSED fixtures (unrun): home
/// gives the upper half of `alpha`'s place to shard 2 before any read, so shard 1 keeps its anchor cell; shard 1 holds the
/// published history (40) and shard 2 a partial that is never read as a statistic.
#[tokio::test]
async fn a_read_of_a_split_place_returns_its_anchor_s_published_value() {
    use rtdb_index::text::epochs::{CorpusDelta, PlaceEpochs};
    use rtdb_value::labels::RowAccess;

    let mut owners = Owners::open().await;
    let upper = PlaceRange::Cells { start: (0x5000_0000_8000_0000u64).to_be_bytes(), end: Some((0x5100_0000_0000_0000u64).to_be_bytes()) };
    owners.database.home.place(vec![upper], ShardId(2), 1).await.unwrap();
    let mut two = owners.database.writer(ShardId(2), 1).await;
    two.catch_up().await.unwrap();
    owners.one.catch_up().await.unwrap();
    let corpus = CorpusDelta { documents: 40, length: 400, frequencies: Default::default() };
    let history = PlaceEpochs::from_corpus(Version(1), corpus).unwrap().history();
    install(&mut owners.one, &owners.key, b"alpha", history);
    let mut partial = two.head().meta.as_ref().clone();
    let moved = rtdb_index::projection::VersionId { iid: [0x50; 16], system_from: 1, version: 1, ordinal: 1 };
    let retracted = (None, rtdb_index::text::epochs::PartitionDelta {
        corpus: CorpusDelta { documents: -1, length: -10, frequencies: Default::default() }, ..Default::default()
    });
    partial.fold_text_partial(&owners.key, b"alpha", Version(2), &std::collections::BTreeMap::from([(moved, retracted)])).unwrap();
    let head = two.head().clone();
    two.rebase(head.with_meta(Arc::new(partial))).unwrap();

    let at = owners.database.home.placement().version();
    let places = BTreeSet::from([b"alpha".to_vec()]);
    let source = SectionSource::new(buffers_of(&owners.database), MemoryBudget::new(1 << 24));
    let reads = reads_of(&owners.database, [owners.home.reader(), owners.one.reader(), two.reader()]);
    let cut = reads.ranked_cut(&places, &ranked_places, Version(at), &source, &owners.key, &(Vec::new(), Vec::new())).await.unwrap();
    assert_eq!(cut.owners_of(b"alpha"), [ShardId(1), ShardId(2)], "the place is split at the cut");
    assert_eq!(cut.anchor_of(b"alpha"), Some(ShardId(1)), "shard 1 owns the anchor cell");
    let read = cut.text_statistics(&owners.key, b"alpha", &[], RowAccess::All, 64).unwrap()
        .map(|(shard, published)| (shard, published.statistics.documents));
    assert_eq!(read, Some((ShardId(1), 40)), "the published value at the cut, not the owners' sum (39)");
    let all = cut.published_statistics(&owners.key, &[], RowAccess::All).unwrap().expect("a split place has a published value");
    assert_eq!(all.iter().map(|owner| (owner.shard, owner.place.clone())).collect::<Vec<_>>(), [(ShardId(1), b"alpha".to_vec())],
        "a split place is read once, at its anchor");
}

/// SHARD-v2 ix-interface 2, R36: the cut's system time is home's time of the version line at the cut, so two reads at one cut over
/// different owner subsets get the same time (the fixture is a guess, written unrun: every batch is home's, so shard 1's own head
/// records none at the cut and used to answer a lower time than home's).
#[tokio::test]
async fn two_reads_at_one_cut_over_different_owners_get_the_same_time() {
    let owners = Owners::open().await;
    let source = SectionSource::new(buffers_of(&owners.database), MemoryBudget::new(1 << 24));
    let reads = reads_of(&owners.database, [owners.home.reader(), owners.one.reader()]);
    let time_of = |places: &[&[u8]]| {
        let (reads, source, key) = (&reads, &source, &owners.key);
        let places: BTreeSet<Vec<u8>> = places.iter().map(|place| place.to_vec()).collect();
        async move {
            reads.ranked_cut(&places, &ranked_places, owners.at, source, key, &(Vec::new(), Vec::new())).await.unwrap().time()
        }
    };
    let (home_only, alpha_only, both) = (time_of(&[b"home"]).await, time_of(&[b"alpha"]).await, time_of(&[b"alpha", b"home"]).await);
    assert_eq!(home_only, alpha_only, "the time of the cut does not depend on the owners the read touches");
    assert_eq!(alpha_only, both);
    assert_eq!(Some(both), owners.database.home.cut_time(owners.at), "it is the time home granted the version line there");
    let pinned = reads.pin_cut(&BTreeSet::from([ShardId(1)]), owners.at).await.unwrap();
    assert_eq!(pinned.time(&source).await.unwrap(), both, "a pinned cut over shard 1 alone takes the same time");
}

/// SHARD-v2 ix-interface 2 (R36), durable: after a home restart (its ledger empty, as `Home::resuming` leaves it) two reads at one
/// cut over different owner subsets still get the identical time, read from every stream's recorded batch times and not from the
/// owners the read touches (the fixture is a guess, written unrun: home's frames hold the batch at the cut).
#[tokio::test]
async fn two_reads_at_one_cut_over_different_owners_get_the_same_time_after_a_home_restart() {
    let owners = Owners::open().await;
    let source = SectionSource::new(buffers_of(&owners.database), MemoryBudget::new(1 << 24));
    let reads = reads_of(&owners.database, [owners.home.reader(), owners.one.reader()]);
    let granted = owners.database.home.cut_time(owners.at).expect("home granted the version line a time at the cut");
    owners.database.home.forget_times();
    assert_eq!(owners.database.home.cut_time(owners.at), None, "a restarted home holds no time for the cut");
    let time_of = |shards: &[ShardId]| {
        let (reads, source) = (&reads, &source);
        let shards: BTreeSet<ShardId> = shards.iter().copied().collect();
        async move { reads.pin_cut(&shards, owners.at).await.unwrap().time(source).await.unwrap() }
    };
    let (home_only, one_only, both) = (time_of(&[ShardId::HOME]).await, time_of(&[ShardId(1)]).await, time_of(&[ShardId::HOME, ShardId(1)]).await);
    assert_eq!(home_only, one_only, "the time of the cut does not depend on the owners the read touches, after a restart");
    assert_eq!(one_only, both);
    assert_eq!(both, granted, "and it is the time home granted the version line there");
}

/// SHARD-v2 ix-guard: coverage is read from the sections an unflushed segment carries, not from its rows. The segment
/// the writes of `write_parts` left holds rows of the table and the head section of the index its definition
/// maintains, so that index is covered; an index of the same generation the segment carries no section of is not,
/// whatever the segment's row count. (Unrun: the fixture follows `write_parts`; the identity `[0xee; 32]` is a guess
/// at a projection no definition maintains.)
#[tokio::test]
async fn coverage_is_read_from_the_sections_a_live_segment_carries_and_not_from_its_rows() {
    use rtdb_fold_persisted::{catalog::Admission, persisted::{ReadKey, prefetch}};

    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    write_parts(&mut home).await;
    let generation = generation_of(home.head());
    let key = section_key(&parts_definition(), "by_part", generation).unwrap();
    let table = parts_table().table_ref();
    let storage = buffers_of(&database);
    let budget = MemoryBudget::new(1 << 24);
    let head = home.head();
    let read = |identity: [u8; 32]| {
        let (table, storage, budget) = (table.clone(), Arc::clone(&storage), Arc::clone(&budget));
        async move {
            let mut admission = Admission::read(&budget).unwrap();
            let asked = ReadKey::Coverage { table: table.clone(), identity, generation };
            let set = prefetch(head, &storage, &BTreeSet::from([asked]), head.cut(), &mut admission).await.unwrap();
            set.coverage(&table, &identity, generation).unwrap()
        }
    };
    let maintained = read(key.identity).await;
    assert!(maintained.complete() && maintained.held >= 1, "the live segment carries the head section of the maintained index: {maintained:?}");
    let unmaintained = read([0xee; 32]).await;
    assert!(!unmaintained.complete() && unmaintained.missing >= 1, "a segment of rows with no section of the index does not cover it: {unmaintained:?}");
}

/// SHARD-v2 ix-cut: the SQL declarations a pinned cut reads are the ones in force at the cut, resolved by the one path
/// the typed definitions are. A declaration made after the cut is the head's, and never the cut's. (Unrun guess: a side
/// index may be declared on a table with no typed definition, which the candidate's `Declare` creates.)
#[tokio::test]
async fn a_sql_index_read_at_a_cut_uses_the_cut_s_declaration_and_not_the_head_s() {
    use rtdb_tx::transact::{CatalogEffect, Declaration, SideIndexDeclaration};

    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let docs = TableRef::new("public", "docs");
    let declare = |key: &[u8], name: &str| GuardedWrite {
        then: vec![CatalogEffect::Declare {
            table: docs.clone(),
            change: Declaration::SideIndex(SideIndexDeclaration {
                prepare: None,
                name: name.to_owned(), kind: rtdb_format::derived::KindId::literal("search"), columns: vec!["body".to_owned()],
                partition_columns: Vec::new(), spec: vec![1],
            }),
        }].into(),
        ..delete(key, Place::Home)
    };
    let first = home.transact(&[declare(b"sql-first", "docs_body")]).await.remove(0).unwrap();
    let cut = Version(first.basis.position());
    home.transact(&[declare(b"sql-second", "docs_title")]).await.remove(0).unwrap();

    let source = SectionSource::new(buffers_of(&database), MemoryBudget::new(1 << 24));
    let names = |declarations: Vec<rtdb_format::derived::IndexDeclaration>| -> Vec<String> {
        declarations.into_iter().filter(|declaration| declaration.table == docs).map(|declaration| declaration.name).collect()
    };
    let head = Version(home.head().cut().basis.position());
    assert_eq!(names(source.declarations_at(home.head(), cut).await.unwrap()), ["docs_body"], "the cut sees the declaration in force then");
    let mut at_head = names(source.declarations_at(home.head(), head).await.unwrap());
    at_head.sort();
    assert_eq!(at_head, ["docs_body", "docs_title"], "the head sees both; the cut's read is not the head's");
}

// ---- SHARD-v2 R41/R43 (needs-reads): one cut for a witness's data and membership owners, the ordered guard's parts ----

/// A witness over places `alpha` (shard 1's) and `home`, minted at `cut`. Fixtures are guesses (unrun).
fn witness_over_both(
    home: &ShardWriter, cut: rtdb_value::coord::TimedCut,
) -> rtdb_index::witness::WitnessEvidence<rtdb_typed::filter::WitnessSelection, rtdb_typed::summary_witness::SummaryWitness> {
    use rtdb_index::{footprint::Footprint, witness::{DerivedFootprint, WitnessEvidence}};
    use rtdb_typed::filter::{ValidSelect, WitnessSelection};
    use rtdb_value::{index_key::{ordered_place, prefix_range}, labels::ReaderScope};
    let key = section_key(&parts_definition(), "by_part", generation_of(home.head())).unwrap();
    let (alpha, here) = (b"alpha".to_vec(), b"home".to_vec());
    let footprint = DerivedFootprint::new(
        std::collections::BTreeMap::from([(key, BTreeSet::from([alpha.clone(), here.clone()]))]),
        Footprint::keys(vec![prefix_range(ordered_place(&alpha)), prefix_range(ordered_place(&here))]),
    );
    let selection = WitnessSelection {
        table: parts_table(), places: BTreeSet::from([alpha, here]), families: BTreeSet::new(), valid: ValidSelect::All,
    };
    let incarnation = home.head().meta.incarnation_at(cut.basis.position());
    WitnessEvidence::new(cut, incarnation, &ReaderScope::Unrestricted, selection, footprint, Timestamp(1))
}

/// R41: the witness's own cut is checked against the retention floor and the line's time before any owner is read, and the cut it
/// is judged at holds every owner of the places it names (R57 §4 tiling), so no owner is left out silently.
#[tokio::test]
async fn a_witness_is_judged_on_a_cut_holding_every_owner_of_its_places_and_one_minted_in_the_lines_future_is_refused() {
    use rtdb_value::labels::ReaderScope;
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let minted = write_parts(&mut home).await;
    let cut = home.head().cut();
    let witness = witness_over_both(&home, cut);
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let source = SectionSource::new(buffers_of(&database), MemoryBudget::new(1 << 24));
    let reads = reads_of(&database, [home.reader(), one.reader()]);

    let pinned = reads.pin_cut_for_witness(&source, &witness, &ranked_places, &mut EveryRow, minted, &Default::default()).await.unwrap();
    assert_eq!(pinned.shards().collect::<Vec<_>>(), [ShardId::HOME, ShardId(1)], "the witness's places hold both owners on the one cut");
    assert!(reads.live_witness(&pinned, &source, &witness, &ReaderScope::Unrestricted, &ranked_places).await.is_ok());

    // A cut that leaves shard 1 out leaves a gap in the cells of `alpha`'s place: refused incomplete, never answered short.
    let home_only = reads.pin_cut(&BTreeSet::from([ShardId::HOME]), minted).await.unwrap();
    let short = reads.live_witness(&home_only, &source, &witness, &ReaderScope::Unrestricted, &ranked_places).await.err().expect("the live witness is refused");
    assert_eq!(short.code, rtdb_writer::errors::INCOMPLETE);

    // A witness minted after the line's time at the cut is not this line's.
    let future = rtdb_value::coord::TimedCut { basis: cut.basis, system_time: Timestamp(cut.system_time.0 + 1_000_000_000) };
    let witness = witness_over_both(&home, future);
    let refused = reads.live_witness(&pinned, &source, &witness, &ReaderScope::Unrestricted, &ranked_places).await.err().expect("the live witness is refused");
    assert!(refused.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness)));
}

/// R43: every owner's ordered part is collected through the predecessor in `Use::Unchanged` and all parts are judged once.
#[tokio::test]
async fn an_ordered_witnessed_guard_judges_every_owners_part_once_and_names_the_first_change() {
    use rtdb_tx::transact::judge_unchanged_witness_parts;
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let minted = write_parts(&mut home).await;
    let witness = witness_over_both(&home, home.head().cut());
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let buffers = buffers_of(&database);
    let placement = database.home.placement();
    let scope = rtdb_value::labels::ReaderScope::Unrestricted;

    async fn parts(
        placement: &crate::shard_placement::ShardPlacement, home: &ShardWriter, one: &ShardWriter,
        buffers: &Arc<rtdb_unit_store::cache::BufferPool>,
        witness: &rtdb_index::witness::WitnessEvidence<rtdb_typed::filter::WitnessSelection, rtdb_typed::summary_witness::SummaryWitness>,
        scope: &rtdb_value::labels::ReaderScope, before: Version,
    ) -> Vec<rtdb_tx::transact::WitnessPart> {
        let mut parts = Vec::new();
        for (shard, head) in [(ShardId::HOME, home.head()), (ShardId(1), one.head())] {
            parts.push(crate::owner::reads::witness::ordered_witness_part(placement, shard, head, buffers, witness, scope, before, &ranked_places).await.unwrap());
        }
        parts
    }

    let before = parts(&placement, &home, &one, &buffers, &witness, &scope, minted).await;
    assert_eq!(judge_unchanged_witness_parts(&witness, before, minted).unwrap(), None, "nothing changed since the witness on either owner");

    let request = typed(&home, 4, vec![put_at(b"home", b"r1", b"c")]);
    let reply = home.run(std::slice::from_ref(&request)).await;
    let on_home = Version(version(&reply[0]));
    one.catch_up().await.unwrap();
    let after = parts(&placement, &home, &one, &buffers, &witness, &scope, on_home).await;
    assert_eq!(judge_unchanged_witness_parts(&witness, after, on_home).unwrap(), Some(on_home), "the first change of any owner's part is the guard's conflict");
}

/// SHARD-v2 R57 §3.1: the anchor's sample sums every owner's partial at one pinned cut, and a sum that is not complete there
/// is refused retryably, never used: a cut that does not pin the place's owner yields no sum, and a shard that does not own
/// the anchor cell advances no history. GUESSED fixtures (unrun): `Owners` places `alpha` at shard 1 and `home` at home.
#[tokio::test]
async fn an_incomplete_owner_sum_is_refused_and_only_the_anchor_publishes() {
    use rtdb_index::text::epochs::{CorpusDelta, PlaceEpochs};
    let owners = Owners::open().await;
    let reads = reads_of(&owners.database, [owners.home.reader(), owners.one.reader()]);
    let place = ranked_places(&owners.key.table, b"alpha");
    let home_only = reads.pin_cut(&BTreeSet::from([ShardId::HOME]), owners.at).await.unwrap();
    let refused = crate::owner_text_sum(&reads.placement, &home_only, &owners.key, b"alpha", place).unwrap_err();
    assert_eq!(refused.code.name, rtdb_writer::errors::INCOMPLETE.name, "the owner's partial is missing from the sum");

    let pinned = reads.pin_cut(&BTreeSet::from([ShardId(1)]), owners.at).await.unwrap();
    let sum = crate::owner_text_sum(&reads.placement, &pinned, &owners.key, b"alpha", place).unwrap();
    let held = owners.one.head().meta.text_partials(&owners.key, b"alpha").unwrap().len();
    assert_eq!(sum.is_empty(), held == 0, "a complete sum is every owner's partial at the cut");

    let history = PlaceEpochs::from_corpus(Version(0), CorpusDelta::default()).unwrap();
    let sample = || rtdb_value::coord::TimedCut {
        basis: rtdb_value::coord::Cut::new(owners.one.head().cut().basis.database_id(), owners.at.0),
        system_time: owners.database.home.cut_time(owners.at).unwrap(),
    };
    let mut meta = owners.one.head().meta.as_ref().clone();
    meta.install_text_epochs(owners.key.clone(), b"alpha".to_vec(), history.history());
    let publish = |own| crate::anchor_sample(&reads.placement, own, &pinned, sample(), &meta, &owners.key, b"alpha", place);
    let stale = |result: rtdb_value::error::Result<rtdb_fold_persisted::history::TextSamplePublished>| {
        result.err().is_some_and(|error| error.code.name == crate::errors::SHARD_STALE.name)
    };
    assert!(stale(publish(ShardId::HOME)), "only the anchor cell's owner advances the history");
    assert!(!stale(publish(ShardId(1))), "the anchor cell's owner samples the complete sum");
}

/// SHARD-v2 R57 §3.1: the anchor's tick samples a place only where it is due. A sample whose sum equals the live counts of the
/// published history, and applies no owed correction, appends nothing; once the owner's partial drifted from the history, the
/// sample is due. GUESSED fixtures (unrun): `Owners` places `alpha` at shard 1, whose set is replaced by a published history
/// (no sources), the state of a shared place at the owner of its anchor cell.
#[tokio::test]
async fn an_anchor_s_tick_samples_a_place_only_where_the_sum_drifted_from_the_published_history() {
    use rtdb_index::{projection::VersionId, text::epochs::{CorpusDelta, PartitionDelta, PlaceEpochs}};
    let mut owners = Owners::open().await;
    let key = owners.key.clone();
    let history = PlaceEpochs::from_corpus(Version(0), CorpusDelta::default()).unwrap().history();
    install(&mut owners.one, &key, b"alpha", history);
    let place = ranked_places(&key.table, b"alpha");
    async fn due(owners: &Owners, key: &rtdb_index::section::SectionKey, place: rtdb_value::id::Place) -> bool {
        let sample = rtdb_value::coord::TimedCut {
            basis: rtdb_value::coord::Cut::new(owners.one.head().cut().basis.database_id(), owners.at.0),
            system_time: owners.database.home.cut_time(owners.at).unwrap(),
        };
        let reads = reads_of(&owners.database, [owners.home.reader(), owners.one.reader()]);
        let pinned = reads.pin_cut(&BTreeSet::from([ShardId(1)]), owners.at).await.unwrap();
        let record = crate::anchor_sample(&reads.placement, ShardId(1), &pinned, sample, &owners.one.head().meta, key, b"alpha", place).unwrap();
        crate::sample_due(&owners.one.head().meta, &record)
    }
    assert!(!due(&owners, &key, place).await, "an idle place: its sum is the history's live counts, and nothing is owed");

    let head = owners.one.head().clone();
    let mut meta = head.meta.as_ref().clone();
    let row = VersionId { iid: [7; 16], system_from: 1, version: 1, ordinal: 1 };
    let document = (None, PartitionDelta { corpus: CorpusDelta { documents: 1, length: 10, frequencies: Default::default() }, expiries: Default::default() });
    meta.fold_text_partial(&key, b"alpha", owners.at, &std::collections::BTreeMap::from([(row, document)])).unwrap();
    owners.one.rebase(head.with_meta(Arc::new(meta))).unwrap();
    assert!(due(&owners, &key, place).await, "the owner's partial drifted from the history: the sample is due");
}

// ---- SHARD-v2 R41/R43 (needs-placeset-cursor): membership is read through the pinned iterator across owners ----

/// The membership of `parts_table`'s `by_part` index over place `home`: the registry's row `r1` nominates the member its declared
/// member column (`part`, column 0 of the entry) holds, `b`, which is no registry row id.
/// Fixture guesses (unrun): the index entry is `place, part, id`, so the arity is one column and the member is that column.
fn parts_membership(home: &ShardWriter) -> rtdb_index::witness::MembershipRange {
    use rtdb_value::index_key::{ordered_place, prefix_range};
    rtdb_index::witness::MembershipRange {
        section: section_key(&parts_definition(), "by_part", generation_of(home.head())).unwrap(),
        range: prefix_range(ordered_place(b"home")),
        place: b"home".to_vec(),
        family: b"b".to_vec(),
        arity: 1,
        member_column: 0,
        valid: None,
    }
}

/// Members are located under the data table, the group under the table of its section.
/// A reader that sees every registry row (`ReaderScope::Unrestricted`): every grant the signed sections hold nominates its member.
struct EveryRow;

#[async_trait::async_trait]
impl crate::RegistryAdmission for EveryRow {
    async fn admitted(
        &mut self, _: &crate::PinnedShard, _: &std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>, _: &TableRef,
        _: BTreeSet<Vec<u8>>,
    ) -> rtdb_value::error::Result<Option<BTreeSet<rtdb_index::projection::VersionId>>> {
        Ok(None)
    }
}

/// A reader the registry's rows are hidden from (a labelled registry under a narrower `ReaderScope`): it is admitted to no grant.
struct NoRow(usize);

#[async_trait::async_trait]
impl crate::RegistryAdmission for NoRow {
    async fn admitted(
        &mut self, _: &crate::PinnedShard, _: &std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>, _: &TableRef,
        rows: BTreeSet<Vec<u8>>,
    ) -> rtdb_value::error::Result<Option<BTreeSet<rtdb_index::projection::VersionId>>> {
        self.0 += rows.len();
        Ok(Some(BTreeSet::new()))
    }
}

fn member_places(table: &TableRef, name: &[u8]) -> Place {
    if *table == parts_table().table_ref() && name == b"b" { ONE } else { Place::Home }
}

#[tokio::test]
async fn a_discovery_section_refusal_keeps_the_examined_owners_edep() {
    use rtdb_fold_persisted::history::custody_edep::{CustodyEdep};
    use rtdb_typed::read::ReadReport;

    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let at = write_parts(&mut home).await;
    let head = home.head().clone();
    let cover = 41;
    let meta = head.meta.with_custody_edep(&CustodyEdep(cover.clone())).unwrap();
    home.rebase(head.with_meta(std::sync::Arc::new(meta))).unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let reads = reads_of(&database, [home.reader(), one.reader()]);
    let source = SectionSource::new(buffers_of(&database), MemoryBudget::new(0));
    let membership = parts_membership(&home);
    let report = ReadReport::default();

    let error = reads.pin_cut_for_membership(
        &source, &parts_table().table_ref(), &BTreeSet::from([b"b".to_vec()]), Some(&membership),
        &member_places, &mut EveryRow, at.0, at, &report,
    ).await.unwrap_err();
    let refusal = report.refusal(error);
    assert_eq!(refusal.reason.code, rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED);
    assert_eq!(refusal.cover, Some(cover.clone()));
    assert_eq!(refusal.registry_covers, std::collections::BTreeMap::from([(ShardId::HOME.0, Some(cover))]));
}

#[tokio::test]
async fn a_family_and_a_membership_group_share_one_witness_cut() {
    use rtdb_index::witness::{DerivedFootprint, WitnessEvidence};
    use rtdb_typed::filter::{ValidSelect, WitnessSelection};
    use rtdb_value::labels::ReaderScope;

    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let at = write_parts(&mut home).await;
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();

    let membership = parts_membership(&home);
    let footprint = DerivedFootprint::ranges(membership.section.clone(), Vec::new()).with_membership(membership);
    let selection = WitnessSelection {
        table: parts_table(), places: BTreeSet::new(), families: BTreeSet::from([b"dynamic".to_vec()]), valid: ValidSelect::All,
    };
    let cut = home.head().cut();
    let witness = WitnessEvidence::new(cut, home.head().meta.incarnation_at(at.0), &ReaderScope::Unrestricted, selection, footprint, cut.system_time);
    let source = SectionSource::new(buffers_of(&database), MemoryBudget::new(1 << 24));
    let reads = reads_of(&database, [home.reader(), one.reader()]);

    let pin = reads.pin_cut_for_witness(&source, &witness, &member_places, &mut EveryRow, at, &Default::default()).await.unwrap();
    assert_eq!(pin.version(), at);
    assert_eq!(pin.time(&source).await.unwrap(), cut.system_time);
    assert_eq!(pin.shards().collect::<Vec<_>>(), [ShardId::HOME, ShardId(1)]);
}

/// R43: a member the group names at the cut holds its data owner in the one cut, found through `MembershipRange::members_at` over
/// the group owner's admitted sections; and an empty member set still holds the membership owner.
#[tokio::test]
async fn a_pinned_membership_cut_holds_the_group_owner_and_the_owners_of_the_members_it_names() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let at = write_parts(&mut home).await;
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let source = SectionSource::new(buffers_of(&database), MemoryBudget::new(1 << 24));
    let reads = reads_of(&database, [home.reader(), one.reader()]);
    let data = parts_table().table_ref();
    let membership = parts_membership(&home);

    // The request-time route: the owners of a place are taken from the frame cut itself (`since == at`).
    let cut = reads.pin_cut_for_membership(&source, &data, &BTreeSet::from([b"home".to_vec()]), Some(&membership), &member_places, &mut EveryRow, at.0, at, &Default::default()).await.unwrap();
    assert_eq!(cut.shards().collect::<Vec<_>>(), [ShardId::HOME, ShardId(1)],
        "the member b that the group names has shard 1 as its data owner, though the named places are home's alone");

    // No member in the selected range: the group's owner alone, which an empty result still holds.
    let empty = rtdb_index::witness::MembershipRange { range: rtdb_value::index_key::prefix_range(rtdb_value::index_key::ordered_place(b"nowhere")), ..membership };
    let held = reads.pin_cut_for_membership(&source, &data, &BTreeSet::from([b"home".to_vec()]), Some(&empty), &member_places, &mut EveryRow, at.0, at, &Default::default()).await.unwrap();
    assert_eq!(held.shards().collect::<Vec<_>>(), [ShardId::HOME], "an empty member set still holds the membership owner");
    assert_eq!(held.time(&source).await.unwrap(), cut.time(&source).await.unwrap(), "both cuts take the one line time");
}

/// ix-placeset a88ca2c04f (unrun; fixtures guessed): an indexed selector with no explicit places opens only the group's owners and
/// the owners of the members the group admits at the cut, never every shard; the empty member set holds the group's owner alone;
/// a selector with neither places nor a group still reads the whole data table.
#[tokio::test]
async fn an_indexed_selector_without_places_opens_only_the_owners_its_membership_nominates() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let at = write_parts(&mut home).await;
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let mut two = database.writer(ShardId(2), 1).await;
    two.catch_up().await.unwrap();
    let source = SectionSource::new(buffers_of(&database), MemoryBudget::new(1 << 24));
    let reads = reads_of(&database, [home.reader(), one.reader(), two.reader()]);
    let data = parts_table().table_ref();
    let membership = parts_membership(&home);
    let no_places = BTreeSet::new();

    let narrowed = reads.pin_cut_for_membership(&source, &data, &no_places, Some(&membership), &member_places, &mut EveryRow, at.0, at, &Default::default()).await.unwrap();
    assert_eq!(narrowed.shards().collect::<Vec<_>>(), [ShardId::HOME, ShardId(1)],
        "the group's owner and the owner of its one member, and not shard 2, which owns no member");

    let empty = rtdb_index::witness::MembershipRange { range: rtdb_value::index_key::prefix_range(rtdb_value::index_key::ordered_place(b"nowhere")), ..membership };
    let held = reads.pin_cut_for_membership(&source, &data, &no_places, Some(&empty), &member_places, &mut EveryRow, at.0, at, &Default::default()).await.unwrap();
    assert_eq!(held.shards().collect::<Vec<_>>(), [ShardId::HOME], "an empty member set holds the group's owner alone");

    let whole = reads.pin_cut_for_membership(&source, &data, &no_places, None, &member_places, &mut EveryRow, at.0, at, &Default::default()).await.unwrap();
    assert_eq!(whole.shards().collect::<Vec<_>>(), [ShardId::HOME, ShardId(1), ShardId(2)], "no places and no group reads the whole table");
}

/// ix-placeset SHARD handoff (unrun; fixtures guessed as above): discovery applies the registry's reader scope before a grant
/// nominates a destination, so a grant hidden from the reader never opens its member's owner; the group's owner is still held.
#[tokio::test]
async fn a_hidden_grant_never_nominates_a_destination_owner() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let at = write_parts(&mut home).await;
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let source = SectionSource::new(buffers_of(&database), MemoryBudget::new(1 << 24));
    let reads = reads_of(&database, [home.reader(), one.reader()]);
    let data = parts_table().table_ref();
    let membership = parts_membership(&home);
    let mut hidden = NoRow(0);
    let cut = reads.pin_cut_for_membership(&source, &data, &BTreeSet::new(), Some(&membership), &member_places, &mut hidden, at.0, at, &Default::default())
        .await.unwrap();
    assert!(hidden.0 > 0, "the grants the group holds are offered to the reader's admission");
    assert_eq!(cut.shards().collect::<Vec<_>>(), [ShardId::HOME], "the hidden grant of b never opens shard 1");
}

/// SHARD-v2 R57 §3.1: a place born split, whose anchor holds no set, is found by its owners' partials and its anchor's first
/// sample is due and publishes the history. GUESSED fixtures (unrun): `Owners` places `alpha` at shard 1, whose set is dropped
/// and replaced by one one-document partial, the state of a place born split at the owner of its anchor cell.
#[tokio::test]
async fn a_place_born_split_with_no_set_is_found_by_its_partials_and_publishes_on_its_first_sample() {
    use rtdb_index::{projection::VersionId, text::epochs::{CorpusDelta, PartitionDelta}};
    let mut owners = Owners::open().await;
    let key = owners.key.clone();
    let place = ranked_places(&key.table, b"alpha");
    let head = owners.one.head().clone();
    let mut meta = head.meta.with_handed_text_epochs(
        |table, name| *table == key.table && name == b"alpha", &Vec::new(), &Vec::new(),
    );
    let row = VersionId { iid: [7; 16], system_from: 1, version: 1, ordinal: 1 };
    let document = (None, PartitionDelta { corpus: CorpusDelta { documents: 1, length: 10, frequencies: Default::default() }, expiries: Default::default() });
    meta.fold_text_partial(&key, b"alpha", owners.at, &std::collections::BTreeMap::from([(row, document)])).unwrap();
    owners.one.rebase(head.with_meta(Arc::new(meta))).unwrap();
    assert!(owners.one.head().meta.text_epochs(&key, b"alpha").is_none(), "no set and no history");
    assert!(owners.one.head().meta.text_history_places().iter().all(|(_, name)| name != b"alpha"), "the history walk finds nothing");
    let shared = owners.one.shared_text_places().unwrap();
    assert!(shared.iter().any(|(held, name, _, anchor)| *held == key && name == b"alpha" && *anchor == ShardId(1)),
        "the partials name the place and the shard that owns its anchor cell");

    let sample = rtdb_value::coord::TimedCut {
        basis: rtdb_value::coord::Cut::new(owners.one.head().cut().basis.database_id(), owners.at.0),
        system_time: owners.database.home.cut_time(owners.at).unwrap(),
    };
    let reads = reads_of(&owners.database, [owners.home.reader(), owners.one.reader()]);
    let pinned = reads.pin_cut(&BTreeSet::from([ShardId(1)]), owners.at).await.unwrap();
    let record = crate::anchor_sample(&reads.placement, ShardId(1), &pinned, sample, &owners.one.head().meta, &key, b"alpha", place).unwrap();
    assert!(crate::sample_due(&owners.one.head().meta, &record), "a born place's first sample is due once the partials sum to anything");
    owners.one.publish_text_record(&record).await.unwrap();
    let history = owners.one.head().meta.text_epochs(&key, b"alpha").expect("the first sample published the history");
    assert!(history.is_history());
    assert_eq!(history.statistics(owners.at, &[]).unwrap().1.documents, 1);
    let due_again = crate::anchor_sample(&reads.placement, ShardId(1), &pinned, sample, &owners.one.head().meta, &key, b"alpha", place);
    assert!(due_again.map_or(true, |record| !crate::sample_due(&owners.one.head().meta, &record)), "the next tick finds the place idle");
}

/// SHARD-v2 R57 §3.1, R51: an inherited mask of a sharded database corrects the text statistics at the owner, at a place it keeps
/// whole (its set: df and length) and at a place it shares (its own partial), by the rows the record names, **exactly once**: the
/// record folded again changes nothing, and an owner that holds none of the rows keeps every statistic it holds. GUESSED
/// fixtures (unrun): `Owners` shard 1 holds the rows (`whole` a set of rows 1 and 2, `shared` a partial of rows 3 and 4), the
/// mask names rows 1 and 3 through a mark above them, and both owners have admitted the evidence schema.
#[tokio::test]
async fn a_sharded_inherited_mask_corrects_df_and_length_at_whole_and_split_places_exactly_once() {
    use rtdb_fold_core::erasure::ErasedSubjects;
    use rtdb_fold_persisted::{history::masked_text_subjects, sections::{LineageMask, TextEraseCorrections}};
    use rtdb_index::{projection::VersionId, text::epochs::{CorpusDelta, PartitionDelta, PlaceEpochs}};
    use rtdb_value::{coord::{Cut, DatabaseId, TimedCut}, id::Iid, schema::Schema, timestamp::Timestamp};
    use std::collections::BTreeMap;

    let owners = Owners::open().await;
    let key = owners.key.clone();
    let term = [7u8; 32];
    let row = |id: u8| VersionId { iid: [id; 16], system_from: 50, version: 1, ordinal: 1 };
    let document = |length: i128| (None, PartitionDelta {
        corpus: CorpusDelta { documents: 1, length, frequencies: BTreeMap::from([(term.to_vec(), 1)]) }, expiries: Default::default(),
    });
    let admit = |meta: &rtdb_fold_persisted::history::DbHead| meta.admit_schemas(
        rtdb_history::admission::SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID),
        &crate::PlacedHead::schemas().unwrap(),
    ).unwrap();
    let one = owners.one.head().clone();
    let at_set = TimedCut { basis: Cut::new(one.cut().basis.database_id(), 1), system_time: Timestamp(1) };
    let mut meta = admit(one.meta.as_ref());
    meta.install_text_epochs(key.clone(), b"whole".to_vec(),
        PlaceEpochs::from_sources(at_set, None, BTreeMap::from([(row(1), document(3)), (row(2), document(4))])).unwrap());
    meta.fold_text_partial(&key, b"shared", Version(2), &BTreeMap::from([(row(3), document(5)), (row(4), document(6))])).unwrap();
    let one = one.with_meta(Arc::new(meta));
    let home = owners.home.head().clone().with_meta(Arc::new(admit(owners.home.head().meta.as_ref())));
    let at = one.cut().basis.position().max(home.cut().basis.position()) + 1;

    let subjects = masked_text_subjects(&[ErasedSubjects {
        t_e: Timestamp(110), version: 7,
        tables: BTreeMap::from([(key.table.clone(), BTreeMap::from([(Iid(row(1).iid), 2), (Iid(row(3).iid), 2)]))]),
        versions: BTreeMap::new(),
    }]);
    let mask = LineageMask { erases: vec![(DatabaseId([9; 16]), Version(7))], rows: Vec::new(), subjects };
    let fold = |head: &rtdb_fold_persisted::head::HeadState, shard| {
        crate::owner::reads::text_sum::fold_lineage_mask(head, shard, Version(at), &mask, head.meta.census_fold().clone()).unwrap()
    };

    let folded = fold(&one, ShardId(1));
    let whole = folded.meta.text_epochs(&key, b"whole").expect("the whole place keeps its set").statistics(Version(at), &[term]).unwrap().1;
    assert_eq!((whole.documents, whole.length), (1, 4), "row 1 left the set: df and length corrected");
    let shared = folded.meta.text_partials(&key, b"shared").unwrap()[0].1.label(None);
    assert_eq!((shared.documents, shared.length, shared.terms[&term.to_vec()]), (1, 6, 1), "row 3 left the owner's own partial");

    let again = fold(&folded, ShardId(1));
    let whole_again = again.meta.text_epochs(&key, b"whole").unwrap().statistics(Version(at), &[term]).unwrap().1;
    assert_eq!(whole_again, whole, "the same record applies once per (decision, owner)");
    assert_eq!(again.meta.text_partials(&key, b"shared").unwrap()[0].1.label(None), shared);

    let bystander = fold(&home, ShardId::HOME);
    assert!(bystander.meta.text_epochs(&key, b"home").is_some(), "an owner of none of the rows keeps what it holds");
}

// ---- R77 at N > 1: the place census of a placed database certifies every owner and merges occupancy by cell custody ----

/// R77, SHARD-v2 R57 §4: a placed census pins every owner of the database and certifies that their cells tile the whole cell
/// space at the cut; the owners' retained postings, each kept to the cells it holds there, are read together, so a place is
/// listed once. An inventory an owner is missing from is refused incomplete, never answered short.
/// GUESSED fixtures (unrun): `write_parts` writes place `home`, whose cells home owns while shard 1 owns quarter `0x40`.
#[tokio::test]
async fn a_placed_census_pins_every_owner_and_refuses_an_inventory_an_owner_is_missing_from() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let at = write_parts(&mut home).await;
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let reads = reads_of(&database, [home.reader(), one.reader()]);

    let cut = reads.census_cut(at).await.unwrap();
    assert_eq!(cut.shards().collect::<Vec<_>>(), [ShardId::HOME, ShardId(1)], "every owner of the database is a part");
    let parts: Vec<(ShardId, HeadState)> = cut.parts().map(|part| (part.shard(), part.head().clone())).collect();
    let buffers = buffers_of(&database);
    let (table, range) = (parts_table().table_ref(), rtdb_index::occupancy::after(None));
    let merged = crate::merged_occupancy(&parts, &reads.placement, &buffers, buffers.read_memory(), &table, &range, at).await.unwrap();
    let read = merged.read();
    let places: Vec<Vec<u8>> = rtdb_index::occupancy::extents(&read, &range, 0).map(|extent| extent.unwrap().place).collect();
    assert_eq!(places, [b"home".to_vec()], "the place is listed once across its owners");

    let home_only = cut.parts().filter(|part| part.shard() == ShardId::HOME).map(|part| (part.shard(), part.head()));
    let short = crate::placement::custody::certify_inventory(&reads.placement, home_only, at).unwrap_err();
    assert_eq!(short.code, rtdb_writer::errors::INCOMPLETE, "the cells shard 1 owns are left uncovered");
}

/// R77, SHARD-v2 R43: the ordered guard of a placed census holds every owner at the predecessor and judges the premise once over
/// their merged postings: a rewrite of a place the census listed is no new place, a first put of a place above the census cut
/// conflicts at the predecessor, and a changed erasure binding is an invalid read witness.
/// GUESSED fixtures (unrun): place `fresh` lies in home's cells, outside shard 1's quarter `0x40`.
#[tokio::test]
async fn a_placed_census_guard_merges_every_owner_at_the_predecessor_and_conflicts_on_a_new_place() {
    use rtdb_index::witness::{DerivedFootprint, WitnessEvidence};
    use rtdb_tx::transact::OwnerJudgment;
    use rtdb_typed::filter::{ValidSelect, WitnessSelection};
    use rtdb_value::labels::ReaderScope;
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let minted = write_parts(&mut home).await;
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let family = Arc::clone(home.head().snapshot().lineage_erasures());
    let heads = |home: &ShardWriter, one: &ShardWriter| vec![(ShardId::HOME, home.head().clone()), (ShardId(1), one.head().clone())];
    let admitted: Vec<(ShardId, HeadState)> =
        heads(&home, &one).into_iter().map(|(shard, head)| (shard, head.admit_lineage_erasures(&family))).collect();
    let census = |home: &ShardWriter, erasure: [u8; 32]| {
        let cut = home.head().cut();
        let selection = WitnessSelection { table: parts_table(), places: Default::default(), families: Default::default(), valid: ValidSelect::All };
        let footprint = DerivedFootprint::place_census(parts_table().table_ref(), generation_of(home.head()), erasure);
        WitnessEvidence::new(cut, home.head().meta.incarnation_at(cut.basis.position()), &ReaderScope::Unrestricted, selection, footprint, cut.system_time)
    };
    let witness = census(&home, crate::census_erasure(&family, &admitted, minted));
    let stale = census(&home, [9; 32]);
    let premise = witness.footprint().place_census_premise().unwrap().clone();
    let (buffers, placement, scope) = (buffers_of(&database), database.home.placement(), ReaderScope::Unrestricted);

    let judged = crate::owner::reads::census::judge_placed_census(&heads(&home, &one), &placement, &buffers, &witness, &premise, &scope, &family, minted)
        .await.unwrap();
    assert!(matches!(judged, OwnerJudgment::Checked { first: None, .. }), "nothing changed since the census");

    let request = typed(&home, 4, vec![put_at(b"home", b"r1", b"c")]);
    let reply = home.run(std::slice::from_ref(&request)).await;
    let rewritten = Version(version(&reply[0]));
    one.catch_up().await.unwrap();
    let judged = crate::owner::reads::census::judge_placed_census(&heads(&home, &one), &placement, &buffers, &witness, &premise, &scope, &family, rewritten)
        .await.unwrap();
    assert!(matches!(judged, OwnerJudgment::Checked { first: None, .. }), "a later put of a listed place is no new place");

    let request = typed(&home, 5, vec![put_at(b"fresh", b"r2", b"c")]);
    let reply = home.run(std::slice::from_ref(&request)).await;
    let created = Version(version(&reply[0]));
    one.catch_up().await.unwrap();
    let judged = crate::owner::reads::census::judge_placed_census(&heads(&home, &one), &placement, &buffers, &witness, &premise, &scope, &family, created)
        .await.unwrap();
    assert!(matches!(judged, OwnerJudgment::Checked { first: Some(first), .. } if first == created), "a new place conflicts at the predecessor");

    let stale_premise = stale.footprint().place_census_premise().unwrap().clone();
    let judged = crate::owner::reads::census::judge_placed_census(&heads(&home, &one), &placement, &buffers, &stale, &stale_premise, &scope, &family, created)
        .await.unwrap();
    assert!(matches!(judged, OwnerJudgment::Invalid), "evidence under another erasure state is never judged");
}

// ---- R81 at N > 1: a census under a named hold pages every owner at fresh cuts, and its range witness is judged over every owner ----
//
// Unrun, GUESSED fixtures: the hold `feed` (cursor 1, recorded at 2) as `named_floors::feed` builds it, the cells places hash to (the
// places below lie in home's cells, outside shard 1's quarter `0x40`), and that an owner's head keeps a hold when its pin register
// folds the `HistoryPin` as home recorded it.

/// The hold `feed` as the pins of `named_floors::feed(1, 2)` name it.
fn feed_hold() -> rtdb_index::witness::PlaceCensusHold {
    rtdb_index::witness::PlaceCensusHold { name: "feed".into(), opened: Version(2), from: Version(1) }
}

/// `head` keeping the named hold `pin` in its own pin register, as an owner's head folds the floor home's mail hands it (R76).
fn keeping(head: &HeadState, pin: rtdb_fold_persisted::sections::HistoryPin) -> HeadState {
    let section = rtdb_value::schema::Framed::encode(&pin).unwrap().into_untyped();
    let meta = head.meta.fold_control(&section, head.cut().basis.position()).unwrap();
    head.clone().with_meta(Arc::new(meta))
}

/// Writes `place`'s row `id` at home and answers the version it landed at.
async fn put_place(home: &mut ShardWriter, retry: u8, place: &[u8], id: &[u8]) -> Version {
    let request = typed(home, retry, vec![put_at(place, id, b"c")]);
    let reply = home.run(std::slice::from_ref(&request)).await;
    Version(version(&reply[0]))
}

/// The ordered judgment of `page`'s range witness over `heads` at the predecessor `before`, under the unrestricted reader.
async fn judge_range(
    heads: Vec<(ShardId, HeadState)>, database: &Database, family: &Arc<rtdb_fold_core::erasure::LineageErasures>,
    witness: &rtdb_index::witness::WitnessEvidence<rtdb_typed::filter::WitnessSelection, rtdb_typed::summary_witness::SummaryWitness>,
    page: &rtdb_index::witness::PlaceCensusRangePremise, before: Version,
) -> rtdb_tx::transact::OwnerJudgment {
    let scope = rtdb_value::labels::ReaderScope::Unrestricted;
    crate::owner::reads::census::judge_placed_census_range(&heads, &database.home.placement(), &buffers_of(database), witness, page, &scope, family, before)
        .await.unwrap()
}

/// One page of a census of `parts` under the hold `feed`, as the hosted reader reads it: a fresh cut at `at`, every owner's admitted
/// runs filtered to its cells and merged into the one frontier, sealed as the reader seals it, `resume` the previous page's cursor.
async fn held_page(
    database: &Database, reads: &ShardReads, at: Version, resume: Option<&rtdb_typed::place_census::Cursor>, limit: usize,
) -> rtdb_typed::place_census::Page {
    use rtdb_typed::place_census::Census;
    use rtdb_value::{coord::{Cut, TimedCut}, labels::ReaderScope};
    let pinned = reads.census_cut(at).await.unwrap();
    let parts: Vec<(ShardId, HeadState)> = pinned.parts().map(|part| (part.shard(), part.head().clone())).collect();
    let home = &parts[0].1;
    let (table, scope, buffers, hold) = (parts_table(), ReaderScope::Unrestricted, buffers_of(database), feed_hold());
    let generation = generation_of(home);
    let cut = TimedCut { basis: Cut::new(home.cut().basis.database_id(), at.0), system_time: home.cut().system_time };
    let census = Census {
        table: &table, generation, cut, incarnation: home.meta.incarnation_at(home.cut().basis.position()), scope: &scope,
        erasure: crate::census_erasure(pinned.family(), &parts, at),
    };
    let window = census.held_window(resume, &hold, std::num::NonZeroUsize::new(limit).unwrap()).unwrap();
    let mut frontier = window.frontier();
    crate::offer_owner_occupancy(
        &mut frontier, generation, &parts, &reads.placement, &buffers, buffers.read_memory(), &table.table_ref(), window.range(), at,
    ).await.unwrap();
    window.finish(frontier.extents()).unwrap()
        .seal(|cursor| async move { Ok(cursor.encode()) }, |_| async move { Ok(Vec::new()) }).await.unwrap()
}

/// R81 at N > 1: each page of a census under a hold reads both owners at a cut fresher than the last, each owner's runs filtered to
/// its cells and merged into one frontier, resuming exclusively by the last place; a place written between two pages that lies past
/// the cursor is listed, and no place is listed twice or lost.
#[tokio::test]
async fn a_held_placed_census_pages_both_owners_at_fresh_cuts_and_lists_each_place_once() {
    use rtdb_typed::place_census::{Cursor, Next};
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut at = write_parts(&mut home).await;
    let places: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
    for (retry, place) in (4u8..).zip(places) {
        at = put_place(&mut home, retry, place, &[retry]).await;
    }
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let reads = reads_of(&database, [home.reader(), one.reader()]);

    let first = held_page(&database, &reads, at, None, 2).await;
    assert_eq!(first.places, [b"alpha".to_vec(), b"bravo".to_vec()]);
    let Next::HeldRange { continuation: Some(cursor), .. } = first.next else { panic!("a full page carries its continuation and its range witness") };

    let later = put_place(&mut home, 7, b"delta", b"d").await;
    one.catch_up().await.unwrap();
    let second = held_page(&database, &reads, later, Some(&Cursor::decode(&cursor).unwrap()), 2).await;
    assert!(second.cut.basis.version() > first.cut.basis.version(), "each continuation is read at a fresh cut");
    assert_eq!(second.places, [b"charlie".to_vec(), b"delta".to_vec()], "a place first put between the pages and past the cursor is listed");
    let Next::HeldRange { continuation: Some(cursor), .. } = second.next else { panic!("a full page carries its continuation") };

    let third = held_page(&database, &reads, later, Some(&Cursor::decode(&cursor).unwrap()), 2).await;
    assert_eq!(third.places, [b"home".to_vec()], "the rest, each place once across both owners");
    assert!(matches!(third.next, Next::HeldRange { continuation: None, .. }), "the final page ends the traversal and still carries its witness");
}

/// R81, SHARD-v2 R76: a held page's cut refuses an owner whose own head keeps no hold, or another enrollment of the name, retryably;
/// only owners that all keep the hold exactly as home recorded it certify.
#[tokio::test]
async fn every_owner_must_keep_the_named_hold_exactly_as_home_recorded_it() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let home = database.writer(ShardId::HOME, HOME_EPOCH.0).await.head().clone();
    let one = database.writer(ShardId(1), 1).await.head().clone();
    let hold = feed_hold();
    let certify = |owners: &[(ShardId, HeadState)]| {
        crate::owner::reads::census::certify_holds(owners.iter().map(|(shard, head)| (*shard, head)), &hold)
    };
    let kept = keeping(&home, super::named_floors::feed(1, 2));
    let other = keeping(&one, rtdb_fold_persisted::sections::HistoryPin { original_at: Some(Version(3)), ..super::named_floors::feed(1, 2) });
    certify(&[(ShardId::HOME, kept.clone()), (ShardId(1), keeping(&one, super::named_floors::feed(1, 2)))]).expect("every owner keeps it");
    let missing = certify(&[(ShardId::HOME, kept.clone()), (ShardId(1), one.clone())]).unwrap_err();
    assert_eq!(missing.code, rtdb_writer::errors::INCOMPLETE, "an owner the floor mail has not reached refuses the page");
    let renewed = certify(&[(ShardId::HOME, kept), (ShardId(1), other)]).unwrap_err();
    assert_eq!(renewed.code, rtdb_writer::errors::INCOMPLETE, "another enrollment of the name is not the hold home recorded");
}

/// R81, SHARD-v2 R43: the range witness of a page is judged over every owner at the ordered predecessor, under the hold it was issued
/// under, over its passed range alone. A first put of a place past the range is no conflict; one inside it conflicts at the
/// predecessor; an owner that keeps no hold, another enrollment of it, or another erasure state judges nothing.
#[tokio::test]
async fn a_held_range_witness_is_judged_over_every_owner_and_only_in_its_passed_range() {
    use rtdb_index::witness::{DerivedFootprint, WitnessEvidence};
    use rtdb_tx::transact::OwnerJudgment;
    use rtdb_typed::filter::{ValidSelect, WitnessSelection};
    use rtdb_value::labels::ReaderScope;
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let minted = write_parts(&mut home).await;
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let family = Arc::clone(home.head().snapshot().lineage_erasures());
    let feed = super::named_floors::feed;
    let holding = |home: &ShardWriter, one: &ShardWriter| {
        vec![(ShardId::HOME, keeping(home.head(), feed(1, 2))), (ShardId(1), keeping(one.head(), feed(1, 2)))]
    };
    let admitted: Vec<(ShardId, HeadState)> =
        holding(&home, &one).into_iter().map(|(shard, head)| (shard, head.admit_lineage_erasures(&family))).collect();
    // The page passed every key through `m`: `home` lies inside it, `fresh` is inside it too, `zeta` lies past it.
    let passed = (rtdb_index::occupancy::after(None).0, rtdb_index::occupancy::after(Some(b"m")).0);
    let witness = |home: &ShardWriter, erasure: [u8; 32]| {
        let cut = home.head().cut();
        let selection = WitnessSelection { table: parts_table(), places: Default::default(), families: Default::default(), valid: ValidSelect::All };
        let footprint = DerivedFootprint::place_census_range(
            parts_table().table_ref(), generation_of(home.head()), erasure, passed.clone(), feed_hold(),
        );
        WitnessEvidence::new(cut, home.head().meta.incarnation_at(cut.basis.position()), &ReaderScope::Unrestricted, selection, footprint, cut.system_time)
    };
    let witness_now = witness(&home, crate::census_erasure(&family, &admitted, minted));
    let page = witness_now.footprint().place_census_range_premise().unwrap().clone();
    let stale = witness(&home, [9; 32]);
    let stale_page = stale.footprint().place_census_range_premise().unwrap().clone();

    let judged = judge_range(holding(&home, &one), &database, &family, &witness_now, &page, minted).await;
    assert!(matches!(judged, OwnerJudgment::Checked { first: None, .. }), "nothing changed since the page");

    let outside = put_place(&mut home, 4, b"zeta", b"r2").await;
    one.catch_up().await.unwrap();
    let judged = judge_range(holding(&home, &one), &database, &family, &witness_now, &page, outside).await;
    assert!(matches!(judged, OwnerJudgment::Checked { first: None, .. }), "a new place past the passed range is no conflict");

    let inside = put_place(&mut home, 5, b"fresh", b"r3").await;
    one.catch_up().await.unwrap();
    let judged = judge_range(holding(&home, &one), &database, &family, &witness_now, &page, inside).await;
    assert!(matches!(judged, OwnerJudgment::Checked { first: Some(first), .. } if first == inside), "a new place in the range conflicts at the predecessor");

    let unheld = vec![(ShardId::HOME, keeping(home.head(), feed(1, 2))), (ShardId(1), one.head().clone())];
    let judged = judge_range(unheld, &database, &family, &witness_now, &page, inside).await;
    assert!(matches!(judged, OwnerJudgment::Invalid), "an owner that keeps no hold judges nothing");
    let renewed = vec![
        (ShardId::HOME, keeping(home.head(), feed(1, 2))),
        (ShardId(1), keeping(one.head(), rtdb_fold_persisted::sections::HistoryPin { original_at: Some(Version(3)), ..feed(1, 2) })),
    ];
    let judged = judge_range(renewed, &database, &family, &witness_now, &page, inside).await;
    assert!(matches!(judged, OwnerJudgment::Invalid), "another enrollment of the name judges nothing");
    let judged = judge_range(holding(&home, &one), &database, &family, &stale, &stale_page, inside).await;
    assert!(matches!(judged, OwnerJudgment::Invalid), "another erasure state judges nothing");
}

// ---- ix-placeset SHARD handoff (needs-batch-i): placed indexed Submit and Publish guards ----
//
// Unrun, GUESSED fixtures: the registry `app.grants` is a valid-time table ordered by `rank, member` (as the typed place-set test
// declares it), its rows lie at place `registry`, and the destinations `team\0a` and `team\0b` are compound places of family `team`.
// Which owner holds which cell is left to the placement: the assertions hold wherever the cells lie, because every owner is asked.

fn grants_table() -> TableName { TableName::new("app", "grants").unwrap() }

fn grants_definition() -> TableDef {
    TableDef {
        table: grants_table(),
        columns: vec![
            ColumnDef { name: "rank".to_owned(), ty: ColumnType::Int64, nullable: false, backfill: None },
            ColumnDef { name: "member".to_owned(), ty: ColumnType::Id, nullable: false, backfill: None },
        ],
        indexes: vec![IndexDef { name: "by_rank".to_owned(), kind: IndexKind::Ordered { columns: vec!["rank".to_owned(), "member".to_owned()] } }],
        valid_time: true,
        expires: false,
        place_by: None,
    }
}

fn grant(id: u8, member: &[u8], rank: i64) -> adapter::Mutation {
    adapter::Mutation::Put {
        table: grants_table(),
        row: adapter::PutRow {
            bound_debits: Default::default(),
            id: vec![id],
            place: b"registry".to_vec(),
            units: Default::default(),
            valid_from: Some(adapter::Instant::At(0)),
            valid_to: None,
            expires: None,
            columns: [
                ("rank".to_owned(), adapter::Term::Value(Value::Int64(rank))),
                ("member".to_owned(), adapter::Term::Value(Value::Id(member.to_vec()))),
            ].into(),
        },
    }
}

/// The parts at the places the registry's ranks 1 to 5 of family `team` name, under the registry's own valid instant.
fn granted_parts() -> rtdb_typed::filter::Predicate {
    use rtdb_typed::filter::{Filter, MembershipInterval, MembershipIntervalSet, MembershipRegistry, PlaceSetSelector, PlaceSetUnion, ValidSelect};
    let selector = PlaceSetSelector::IndexedIntervals {
        registry: MembershipRegistry {
            table: grants_table(), index: "by_rank".into(), place: b"registry".to_vec(), valid: Some(ValidSelect::At(1)),
            member_column: "member".into(),
        },
        intervals: MembershipIntervalSet::new(vec![MembershipInterval {
            family: b"team".to_vec(), lower: Some(vec![Value::Int64(1)]), upper: Some(vec![Value::Int64(5)]),
        }]).unwrap(),
    };
    rtdb_typed::filter::Predicate {
        table: parts_table(), places: BTreeSet::new(), families: BTreeSet::new(), valid: ValidSelect::All,
        filter: Some(Filter::PlaceSetUnion { union: PlaceSetUnion::new([selector]).unwrap(), residual: None }),
    }
}

/// ix-placeset SHARD handoff (R43, R57 §3): a placed indexed guard is selected over every owner at the ordered predecessor. Absent
/// takes the registry at the predecessor itself; each owner replays only the registry cells it owns, and the destinations are one
/// deduplicated union. Unchanged judges the registry once over every owner's part and names the first grant written since its
/// basis; a basis the owners cannot judge is never read as an unchanged registry.
#[tokio::test]
async fn a_placed_indexed_guard_unions_every_registry_owner_and_judges_the_registry_once() {
    use rtdb_value::labels::ReaderScope;
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let define = typed(&home, 1, vec![adapter::Mutation::Define(parts_definition()), adapter::Mutation::Define(grants_definition())]);
    let granted = typed(&home, 2, vec![
        put_at(b"team\0a", b"r1", b"a"), put_at(b"team\0b", b"r2", b"b"),
        grant(1, b"team\0a", 1), grant(2, b"team\0b", 2), grant(3, b"team\0a", 3),
    ]);
    let mut minted = Version(0);
    for request in [define, granted] {
        let reply = home.run(std::slice::from_ref(&request)).await;
        minted = Version(version(&reply[0]));
    }
    let mut one = database.writer(ShardId(1), 1).await;
    one.catch_up().await.unwrap();
    let buffers = buffers_of(&database);
    let placement = database.home.placement();
    let scope = ReaderScope::Unrestricted;
    let heads = |home: &ShardWriter, one: &ShardWriter| vec![(ShardId::HOME, home.head().clone()), (ShardId(1), one.head().clone())];
    let basis = |at: Version, home: &ShardWriter| rtdb_value::coord::TimedCut {
        basis: rtdb_value::coord::Cut::new(home.head().cut().basis.database_id(), at.0), system_time: home.head().cut().system_time,
    };
    let predicate = granted_parts();

    let absent = crate::owner::writer::select_indexed_guard(&predicate, None, basis(minted, &home), &heads(&home, &one), &placement, &buffers,
        &scope, minted, &ranked_places).await.unwrap().ok().expect("every owner answers at the predecessor");
    assert_eq!(absent.data.expect("the registry names destinations").places,
        BTreeSet::from([b"team\0a".to_vec(), b"team\0b".to_vec()]), "two grants of one member are one destination");
    assert_eq!(absent.registry_changed, None, "Absent judges no registry history");

    let request = typed(&home, 3, vec![grant(4, b"team\0c", 4)]);
    let reply = home.run(std::slice::from_ref(&request)).await;
    let regranted = Version(version(&reply[0]));
    one.catch_up().await.unwrap();
    let unchanged = crate::owner::writer::select_indexed_guard(&predicate, Some(minted), basis(minted, &home), &heads(&home, &one), &placement,
        &buffers, &scope, regranted, &ranked_places).await.unwrap().ok().expect("the basis is retained");
    assert_eq!(unchanged.registry_changed, Some(regranted), "a new grant since the basis is the guard's first registry change");
    assert_eq!(unchanged.data.expect("the basis names destinations").places.len(), 2, "the destinations are the basis's, not the head's");

    // A basis before the registry was defined is never judged unchanged: it refuses or names a change.
    let early = crate::owner::writer::select_indexed_guard(&predicate, Some(Version(0)), basis(Version(0), &home), &heads(&home, &one),
        &placement, &buffers, &scope, regranted, &ranked_places).await.unwrap();
    assert!(!matches!(early, Ok(ref selection) if selection.registry_changed.is_none()),
        "a basis before the registry existed never reads as an unchanged registry");
}


#[tokio::test]
async fn an_unselected_shard_arm_reads_no_remote_observation_and_names_no_participant() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use rtdb_typed::{filter::{Predicate, ValidSelect}, submit::{Alternative, AssertionGroup, Branch, Condition, Evidence, Guard}};
    use crate::owner::actor::peers::PeerReads;

    #[derive(Default)]
    struct UnavailableOwner(AtomicUsize);

    impl PeerReads for UnavailableOwner {
        fn peer(&self, shard: ShardId) -> Option<ShardReader> {
            assert_eq!(shard, ShardId(1));
            self.0.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    write_parts(&mut home).await;
    let peers = Arc::new(UnavailableOwner::default());
    home.read_peers(peers.clone());

    let submit = |writer: &ShardWriter, retry, place: &[u8]| {
        let local = Guard::Absent {
            predicate: Predicate {
                table: parts_table(), places: BTreeSet::from([place.to_vec()]), families: BTreeSet::new(),
                valid: ValidSelect::All, filter: None,
            },
        };
        let request = typed(writer, retry, vec![put_part(&[retry], b"new")]);
        let (_, submit) = request.transact().adapter_submit().unwrap();
        GuardedWrite::adapter(PRINCIPAL, adapter::Submit {
            alternative: Some(Alternative {
                condition: Condition::Guards(AssertionGroup::new(vec![local]).unwrap()),
                on_false: vec![adapter::Mutation::Observe(Guard::Absent { predicate: granted_parts() })],
            }),
            ..submit.clone()
        })
    };

    let primary = submit(&home, 4, b"empty");
    let receipt = home.transact(&[primary]).await.remove(0).unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { branch: Branch::Primary, .. })));
    assert!(receipt.extension.is_none());
    assert_eq!(peers.0.load(Ordering::Relaxed), 0);

    let fallback = submit(&home, 5, b"home");
    let error = home.transact(&[fallback]).await.remove(0).unwrap_err();
    assert_eq!(error.code, rtdb_writer::errors::INCOMPLETE);
    assert_eq!(peers.0.load(Ordering::Relaxed), 1);
}

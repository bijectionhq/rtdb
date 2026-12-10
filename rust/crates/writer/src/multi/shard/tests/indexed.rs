//! A typed write to a table with an ordered index on a shard (wave 46 I1): the entries are derived where the write
//! applies, from the history of each row it writes, and nothing derived is logged. A leader reads that history in its
//! decision; every other path that applies a decided write (an exact read folding a frame or a cross-shard share, a
//! replay) prefetches it at the head the write applies to ([`TransactState::apply_prefetched`]), and a pinned cut reads
//! the entries through the one read path ([`PinnedShard::index`]).

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::CopyKind;
use rtdb_typed::{submit as adapter, derive::{entry_row, section_key}, seek::ordered_prefix, model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TableName, Value}};

use super::*;
use crate::multi::shard::{SectionSource, fold_exact, port::CommittedFrame};

const PRINCIPAL: [u8; 32] = [4; 32];

fn parts_table() -> TableName { TableName::new("app", "parts").unwrap() }

fn parts_definition() -> TableDef {
    TableDef {
        table: parts_table(),
        columns: vec![ColumnDef { name: "part".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: vec![IndexDef { name: "by_part".to_owned(), kind: IndexKind::Ordered { columns: vec!["part".to_owned()] } }],
        valid_time: false,
        expires: false,
    }
}

fn put_part(id: &[u8], part: &[u8]) -> adapter::Mutation {
    adapter::Mutation::Put {
        table: parts_table(),
        row: adapter::PutRow {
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
        rtdb_tx::transact::TransactionRecord::from_entry(&frame.sections).ok().flatten()?;
        Some(CommittedFrame { version, lsn, record: frame.record.clone(), sections: frame.sections.clone() })
    }).collect()
}

fn empty_state(database: &Database) -> TransactState {
    let head = HeadState::empty(DatabaseId([3; 32]), DbHead::genesis([1; 16]), &database.store, PageCache::new(MemoryBudget::new(1 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    TransactState::new(head, MemoryBudget::new(1 << 24))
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
    let leader = entries_of(&TransactState::new(home.head().clone(), MemoryBudget::new(1 << 24)));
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
    let leader = entries_of(&TransactState::new(home.head().clone(), MemoryBudget::new(1 << 24)));

    // The last transaction travels as a participant's copy of a cross-shard share, at the decision's version.
    let shared = frames.pop().unwrap();
    let payload = rtdb_tx::transact::TransactionRecord::from_entry(&shared.sections).unwrap().unwrap().encode().unwrap().to_vec();
    let copy = Record::Shard(ShardRecord::Copy { v: shared.version.0, kind: CopyKind::Xact { share: payload } });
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
        let record = rtdb_tx::transact::TransactionRecord::from_entry(&frame.sections).unwrap().unwrap();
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
    let maintained = rtdb_tx::typed::derive::TypedProjections.maintained(head, &buffers_of(&database)).await.unwrap();

    let key = section_key(&parts_definition(), "by_part", generation_of(head)).unwrap();
    assert!(maintained.keys.contains(&key), "the head's definitions maintain the index the cut reads");
    let empty = maintained.derivation.derive(&key, &[], &Default::default()).unwrap();
    assert!(empty.entries().is_empty(), "a file holding no rows derives a section holding no entries");

    let unknown = section_key(&parts_definition(), "by_part", generation_of(head) + 7).unwrap();
    let refused = maintained.derivation.derive(&unknown, &[], &Default::default()).unwrap_err();
    assert_eq!(refused.code.name, rtdb_typed::errors::SECTION_MISSING.name, "an index no definition maintains is not repaired as empty");
}

fn ranked_places(name: &[u8]) -> Place {
    if name == b"alpha" { ONE } else { Place::Home }
}

/// The places each shard of a ranked cut serves through the views both phases rank through.
fn served(cut: &crate::multi::shard::RankedCut) -> Vec<(ShardId, Vec<u8>)> {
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
    let cut = reads.ranked_cut(&places, ranked_places, at, &source, &key, &everything).await.unwrap();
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
    assert_eq!(after.owner_at(ONE, split).unwrap().shard, ShardId(3), "from the Place on, alpha is the receiver's");
    assert_eq!(served(&cut), statistics, "the scoring phase reads the owners the cut was opened at");
    let again = after.ranked_cut(&places, ranked_places, at, &source, &key, &everything).await.unwrap();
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
    assert_eq!(refused.code.name, rtdb_typed::errors::SECTION_MISSING.name, "repair at the cut has no definition to derive from");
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
    let cut = reads.ranked_cut(&places, ranked_places, at, &source, &key, &(Vec::new(), Vec::new())).await.unwrap();
    assert_eq!(cut.pinned().shards().collect::<Vec<_>>(), [ShardId::HOME]);
    assert_eq!(cut.pinned().part(ShardId::HOME).unwrap().version(), at);
}

/// A put of row `id` at `place` under part `part`.
fn put_at(place: &[u8], id: &[u8], part: &[u8]) -> adapter::Mutation {
    let adapter::Mutation::Put { table, mut row } = put_part(id, part) else { unreachable!() };
    row.place = place.to_vec();
    adapter::Mutation::Put { table, row }
}

/// SHARD-v2 ix-guard (R26): a sealed read witness over places on two shards is judged under one pinned cut. Each place is
/// the part of the shard that owns it at the cut, so a commit on a place another shard owns is that owner's to report; a
/// commit on a place a part owns invalidates the witness; and a part that holds frames above the cut reads only what the
/// cut reads, so a later commit leaves a cut below it stable.
#[tokio::test]
async fn a_witness_over_places_on_two_shards_is_judged_under_one_cut_and_each_owner_reports_its_own_places() {
    use rtdb_tx::transact::LiveWitness;
    use rtdb_typed::{filter::ValidSelect, index::witness::Footprint, witness::{DerivedFootprint, WitnessEvidence, WitnessSelection}};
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
    let judge = |at: Version| async move {
        let pinned = reads.pin_cut_for(&places, at).await.unwrap();
        assert_eq!(pinned.shards().collect::<Vec<_>>(), [ShardId::HOME, ShardId(1)], "both owners are parts of the one cut");
        reads.live_witness(&pinned, &source, &witness, &ReaderScope::Unrestricted, Timestamp(1), ranked_places).await.unwrap()
    };
    assert!(matches!(judge(minted).await, LiveWitness::Stable { expiry: None }), "nothing changed on either owner");

    // A commit on `alpha`, which shard 1 owns at the cut, is shard 1's to report: home's part does not take it.
    let request = typed(&home, 4, vec![put_at(b"alpha", b"r2", b"a")]);
    let reply = home.run(std::slice::from_ref(&request)).await;
    let on_alpha = Version(version(&reply[0]));
    one.catch_up().await.unwrap();
    assert!(matches!(judge(on_alpha).await, LiveWitness::Stable { .. }), "home's part leaves out the place shard 1 owns at the cut");

    // A commit on home's own place invalidates the witness from its version on, and no cut below it.
    let request = typed(&home, 5, vec![put_at(b"home", b"r1", b"c")]);
    let reply = home.run(std::slice::from_ref(&request)).await;
    let on_home = Version(version(&reply[0]));
    one.catch_up().await.unwrap();
    assert!(matches!(judge(on_home).await, LiveWitness::Invalidated), "a change on either owner's place invalidates it");
    assert!(matches!(judge(on_alpha).await, LiveWitness::Stable { .. }), "a cut below the change reads what the cut reads, whatever the parts hold above it");
}

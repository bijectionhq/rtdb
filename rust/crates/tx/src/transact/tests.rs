use rtdb_value::error::public;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_fold_core::temporal::time_map::{RECEIPT_BODY, RECEIPT_KEY, RECEIPT_NAMESPACE, RECEIPT_UNITS, receipt_id, receipts_columns};

use prost::Message as _;

use super::db_writer::{ReceiptRow, Version, visible};
use crate::family::request::ANCHOR_CANONICAL;
use crate::typed::derive::RowHistories;
use rtdb_tx_contract::{receipt_status::optional_receipt, reservation::reservation_refused, valid_time::ValidTimeBound};

use super::*;

mod basis_reads;
mod pairs;
mod series_limit;
mod text_definitions;

fn test_key(bytes: &[u8]) -> RetryIdentity {
    if let Ok(key) = RetryIdentity::decode_ledger_bytes(bytes) {
        return key;
    }
    let mut payload = bytes.to_vec();
    if payload.len() < 16 {
        payload.resize(16, b'_');
    }
    RetryIdentity::perpetual(payload).unwrap()
}

fn receipt(key: &[u8]) -> Receipt {
    Receipt {
        key: test_key(key), basis: Basis::new([7; 16], 3), system_time: Timestamp(30), outcome: Outcome::Then,
        replayed: false, erasure: rtdb_domain::erasure_time::legal_erase_by(Timestamp(30)),
        adapter: None, reservation_guard: None, decision: None,
    }
}

/// A refusal that a typed submission records.
const CLOCK_REFUSED: rtdb_submit::submit::Evidence = rtdb_submit::submit::Evidence::Refused(rtdb_submit::submit::Refusal::ClockExhausted);

fn clock_refused() -> Outcome {
    Outcome::Refused { error: super::adapter_resolve::recorded_refusal(&rtdb_submit::submit::Refusal::ClockExhausted) }
}

fn stored(key: &[u8]) -> StoredReceipt {
    StoredReceipt {
        receipt: receipt(key), fingerprint: [9; 32], receipt_namespace: Some([1; 32]), publication_intent: None,
        anchor: Default::default(),
    }
}

fn applied_row(key: &[u8]) -> StoredReceipt {
    use rtdb_submit::submit::Evidence;

    let mut row = stored(key);
    row.receipt.adapter = Some(Evidence::Applied {
        head: super::outcome::evidence_head(row.receipt.timed_cut()),
        batch_digest: [3; 32],
        adds: Vec::new(),
        erasures: Vec::new(),
    });
    row
}

/// What the record of an ordinary transaction under `key` keeps of its request.
fn native_request(key: &[u8]) -> GuardedWrite {
    GuardedWrite {
        key: test_key(key), require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(),
        otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None,
        anchor: Place::Home,
    }
}

fn request(key: &[u8]) -> RecordedRequest { RecordedRequest::refused(&native_request(key)).unwrap() }

fn hex_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len()).step_by(2).map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap()).collect()
}

fn request_value(key: Vec<u8>) -> GuardedWrite {
    use rtdb_submit::submit::{Mutation, Submit};
    use rtdb_schema::model::TableName;
    let table = TableRef::new("public", "docs");
    let cells = StructFields::from([
        ("z".to_owned(), Cell::TxTime),
        ("_id".to_owned(), Cell::Value(Value::Utf8("a".into()))),
        ("a".to_owned(), Cell::Value(Value::F64(-0.0))),
    ]);
    GuardedWrite {
        key: rtdb_domain::retry_identity::RetryIdentity::perpetual(key).unwrap(),
        require: vec![LINEARIZABLE.into(), RELATIVE_VALID_TIME.into(), LINEARIZABLE.into()],
        window: Window { not_before: Some(Timestamp(1)), before: None },
        guards: vec![
            Guard::Unchanged(rtdb_domain::claim::evidence::Claim::from_bytes(vec![1, 2])),
            Guard::Version { table: table.clone(), id: EntityId::Integer(-3), valid_at: Some(Timestamp(4)), expect: super::Version::Written(Basis::new([7; 16], 3)) },
        ],
        then: Effects {
            catalog: vec![
                CatalogEffect::Declare { table: table.clone(), change: Declaration::Schema(StructFields::from([("a".to_owned(), LogicalType::Null)]), Vec::new()) },
                CatalogEffect::Declare { table: table.clone(), change: Declaration::GroupedConstraint {
                    name: "one".into(),
                    rule: GroupedCount { column: "g".into(), prefix_bytes: Some(4), equals: [("k".to_owned(), vec![1])].into(), valid_at: None, n: 1 },
                } },
                CatalogEffect::Declare { table: table.clone(), change: Declaration::History(rtdb_fold_persisted::meta::HistoryAccess::Archive) },
            ],
            rows: vec![
                RowEffect::Put { table: table.clone(), rows: vec![Row {
                    id: EntityId::String("a".into()),
                    valid: Some(ValidTime::Relative { from: ValidTimeBound::TransactionMicros(-5), to: ValidTimeBound::Instant(Timestamp::MAX) }),
                    cells,
                }], if_absent: true },
                RowEffect::ErasePlaced { table: table.clone(), rows: vec![PlacedEntity { id: EntityId::Uuid([2; 16]), locality: EntityId::Binary(vec![3]) }] },
            ],
        },
        otherwise: Effects::rows(vec![RowEffect::Delete { table, ids: vec![EntityId::String("b".into())], valid: Some(Interval::new(Timestamp(1), Timestamp(2)).unwrap().into()) }]),
        requires: Vec::new(),
        adapter: GuardedWrite::adapter([6; 32], Submit {
            blinding: None,
            database_id: [3; 32], retry_key: test_key(&[5; 16]), guards: Vec::new(),
            ops: vec![Mutation::Delete { table: TableName::new("app", "notes").unwrap(), key: rtdb_schema::model::PrimaryKey { prefix: b"p".to_vec(), suffix: b"a".to_vec() }, units: Default::default() }],
            within: None,
        }).adapter,
        request_digest: None, request_memory: None, anchor: Place::Home,
    }
}

/// Holds one row at cut 10 and asserts [`decide::claim_unchanged`] for every footprint naming it. Each case is the
/// instants the statements judged the row's lifetime and its valid time at (`None` for the claim's cut), the commit time, and
/// whether the claim holds.
async fn assert_claims_over_one_row(expires: Option<i64>, valid: Interval, cases: &[((Option<i64>, Option<i64>), i64, bool)]) -> Result<()> {
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_domain::claim::footprint::{ClaimFootprint, ClaimRegion};

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let table = TableRef::new("public", "docs");
    let at = Cut { basis: Basis::new([1; 16], 1), system_time: Timestamp(10) };
    let mut tx = TransactionBuffer::new(head.snapshot().clone(), db_writer::tx_key(at)?, Arc::clone(&budget))?;
    let mut row = StructFields::from([("_id".into(), Value::I64(1))]);
    if let Some(value) = expires {
        row.insert("_expires".into(), Value::instant(value, TimeUnit::Microsecond, "UTC"));
    }
    tx.put(table.clone(), row, valid)?;
    let live = head.live().apply(&tx.stage()?)?;
    let head = HeadState::from_parts((**head.catalog()).clone(), Arc::new(head.meta.advance(at)?), live, head.snapshot().lineage_keys().clone())?;
    let iid = head.snapshot().lineage_keys().table(&table).of(&EntityId::Integer(1));
    let keys = [
        ReadKey::Point { table: table.clone(), iid }, ReadKey::BatchTime { pos: 1 },
        ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() },
    ].into();
    let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let mut admission = rtdb_catalog::Admission::read(&budget)?;
    let prefetched = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, at, &mut admission).await?;
    let reads = db_writer::Reads::new(&prefetched, &head);
    let view = state::View { head: &head, cut: at, reads: &reads };
    for footprint in [
        ClaimFootprint::from_regions([ClaimRegion::Row { table: table.clone(), iid, standing: true }]),
        ClaimFootprint::from_regions([ClaimRegion::Row { table: table.clone(), iid, standing: false }]),
        ClaimFootprint::from_regions([ClaimRegion::Table(table.clone())]),
        ClaimFootprint::default(),
    ] {
        for &((live_at, valid_at), now, holds) in cases {
            let claim = ClaimEvidence {
                basis: at.basis, footprint: footprint.clone(), binding: Default::default(),
                live_at: live_at.map(Timestamp), valid_at: valid_at.map(Timestamp),
            };
            let unchanged = decide::claim_unchanged(&view, &claim, Timestamp(now), &DecisionScope::unrestricted(), &decide::WrittenRows::default())?;
            assert_eq!(unchanged, holds, "lifetime judged at {live_at:?}, valid time at {valid_at:?}, decided at {now}");
        }
    }
    Ok(())
}

fn ordered_erase_replay(
    table: TableRef, place: Vec<u8>, id: EntityId, locality: Option<(rtdb_storage_encoding::id::PlacementClass, StructFields<Value>)>,
) -> Result<()> {
    use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
    use rtdb_fold_persisted::{persisted::ReadSet, sections::{TextEraseCorrections, TextWriteUpdates}};
    use rtdb_history::admission::SchemaAdmitted;
    use rtdb_index::{projection::VersionId, section::SectionKey};
    use rtdb_text_epochs::epochs::{CorpusDelta, PartitionDelta, PlaceEpochs};
    use rtdb_storage_encoding::{coord::Version, schema::Schema};

    let idempotency_key = b"ordered-erase-replay";
    let receipt = receipt(idempotency_key);
    let erase = Cut { basis: receipt.basis, system_time: receipt.system_time };
    let before = Cut { basis: Basis::new(receipt.basis.database_id(), 2), system_time: Timestamp(20) };
    let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
    let mut meta = DbHead::genesis(receipt.basis.database_id()).advance(before)?
        .admit_schemas(SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID), &inventory)?
        .admit_schemas(SchemaAdmitted::from_single(TextWriteUpdates::NAME, TextWriteUpdates::ID), &inventory)?;
    if locality.is_some() {
        let declaration = rtdb_schema_vocab::index_declaration::IndexDeclaration {
            table: table.clone(), name: "by_body".into(), kind: rtdb_schema_vocab::index_declaration::SEARCH_KIND,
            columns: vec!["body".into()], partition_columns: vec![], generation: 1,
            spec: b"\x01\x01\x06simple\x00".to_vec(),
        };
        meta = meta.define(table.clone(), rtdb_fold_persisted::meta::BranchTable {
            side_indexes: BTreeMap::from([(declaration.name.clone(), declaration)]), generation: 1,
            ..rtdb_fold_persisted::meta::BranchTable::default()
        }, Timestamp::MIN)?;
    }
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let class = locality.as_ref().map(|(class, _)| class.clone()).unwrap_or_default();
    let head = HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), meta, &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    ).with_declared_placements(&BTreeMap::from([(table.clone(), class)]))?;
    let catalog = head.catalog().with_table_catalog(Arc::new(head.snapshot().table_catalog().clone())).unwrap();
    let head = head.with_catalog(Arc::new(catalog));
    let key = SectionKey { table: table.clone(), identity: [2; 32], generation: 1 };
    let iid = head.snapshot().row_iid(&table, &id, locality.as_ref().map(|(_, cells)| cells))?;
    let mark = EraseMark { time: Timestamp(19), version: 0, ordinal: 1 };
    let source = VersionId { iid: iid.0, system_from: mark.time.0, version: mark.version, ordinal: mark.ordinal };
    let kept = VersionId { iid: [9; 16], ..source };
    let sources = [source, kept].into_iter().map(|version| (version, (None, PartitionDelta {
        corpus: CorpusDelta { documents: 1, length: 3, frequencies: BTreeMap::new() },
        ..PartitionDelta::default()
    }))).collect();
    let mut meta = (**head.meta).clone();
    meta.install_text_epochs(key.clone(), place.clone(), PlaceEpochs::from_sources(before, None, sources)?);
    let head = head.with_meta(Arc::new(meta));
    let record = ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), dated_units: Vec::new(),
        fingerprint: [9; 32], receipt, metadata: Metadata::default(), receipt_namespace: None,
        effects: vec![Effect::EraseVersions {
            table: table.clone(), id, iid, versions: vec![mark], ends_visible: false, kept_counts: Default::default(),
        }],
        admitted_at: erase.system_time, census_moment: erase.system_time, request: Some(request(idempotency_key)), adapter_frame: None,
        opened: Default::default(), appended: None,
    };
    struct Recorded(ResolvedTransact);
    impl super::state::Decide for Recorded {
        fn decide<'v>(self, view: &super::state::View<'v>) -> Result<super::decide::Decision<'v>> {
            let author = super::decide::author::ClearedArm::of(&Effects::default())?.author();
            let vacant = Vacant::assumed(&self.0);
            let time = GrantedTime::at_head(view.cut, self.0.receipt.system_time, None)?;
            Ok(super::decide::Decision::Append { tx: Box::new(self.0), typed: None, author, time, vacant })
        }
    }
    let resolved = super::state::prepare(&head, &memory, &ReadSet::empty(before), Recorded(record))?;
    let Resolved::Decided(append) = resolved else { panic!("erase should need no row reads") };
    let encoded = append.entry()?;
    let evidence = encoded.decode_section::<TextEraseCorrections>()?.unwrap();
    assert_eq!(evidence.source_transitions()[&(key.clone(), place.clone())].retired, BTreeSet::from([source]));
    let Some(EntryBatch::Application(decoded)) = EntryBatch::read(&encoded)? else {
        panic!("expected an application batch");
    };
    let record = TransactionRecord::Tx(decoded);
    if locality.is_some() {
        let mut legacy = (**head.meta).clone();
        legacy.install_text_epochs(key.clone(), b"legacy".to_vec(), PlaceEpochs::from_corpus(Version(2),
            CorpusDelta { documents: 1, length: 1, frequencies: BTreeMap::new() })?);
        let legacy = TransactState::new(head.clone().with_meta(Arc::new(legacy)), Arc::clone(&memory));
        assert!(legacy.index_reads(&record).is_empty(),
            "A numeric history at another place does not require the erased row");
    }
    let mut masks = LineageErasures::default();
    masks.erase_version(&table, iid, mark, (erase.system_time, erase.basis.position()));
    let mut replay = TransactState::new(head.with_lineage_erasures(Arc::new(masks)), memory);
    assert!(replay.index_reads(&record).is_empty());
    replay.apply(erase.basis.position(), record)?;
    let totals = |head: &DbHead, at| {
        let (_, stats) = head.text_epochs(&key, &place).unwrap().statistics(at, &[]).unwrap();
        (stats.documents, stats.length)
    };
    assert_eq!(totals(append.meta(), Version(2)), (1, 3));
    assert_eq!(totals(&replay.head().meta, Version(2)), (1, 3));
    assert_eq!(totals(&replay.head().meta, Version(3)), (1, 3));
    assert!(replay.head().meta.text_locations_of(&table, iid).next().is_none());
    Ok(())
}

/// trust.allium `DecisionScopeSupport`: a restricted condition may inspect only the rows the request puts with a
/// label of its own cells the caller may write; every other row it names is refused before any version is read. (Unrun.)

pub(super) async fn prepare_typed(
    state: &TransactState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, request: &GuardedWrite, position: u64,
    authority: Option<WriteAuthority>,
) -> Result<PreparedAppend> {
    match resolve_typed(state, buffers, request, position, authority).await? {
        Resolved::Decided(append) => Ok(append),
        Resolved::Answered(receipt) => panic!("expected an append, got {receipt:?}"),
        Resolved::NeedReads(_) | Resolved::NotYet { .. } => panic!("the request has its reads and no lower time bound"),
    }
}

/// Decides `request` with every read that it needs.
pub(super) async fn resolve_typed(
    state: &TransactState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, request: &GuardedWrite, position: u64,
    authority: Option<WriteAuthority>,
) -> Result<Resolved> {
    use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};

    let predecessor = state.cut();
    let mut reads = ReadSet::empty(predecessor);
    let mut budget = read_admission(4 << 20)?;
    let claims = rtdb_token_issuer::VerifiedClaims::default();
    loop {
        let now = Timestamp(20 * position as i64);
        let resolved = match authority {
            Some(authority) => state.resolve_scoped(request, &reads, position, now, &[], &claims, authority),
            None => state.resolve(request, &reads, position, now, &[], &claims),
        }?;
        match resolved {
            Resolved::NeedReads(keys) => reads.merge(prefetch(state.head(), buffers, &keys, predecessor, &mut budget).await?)?,
            resolved => return Ok(resolved),
        }
    }
}

/// Two stagings of one record over one predecessor wrote the same rows in every table they name, the receipt ledger and the
/// erased rows included.
fn assert_same_rows(
    author: &rtdb_fold_persisted::live::StagedWrite, replay: &rtdb_fold_persisted::live::StagedWrite,
) -> Result<()> {
    assert_eq!((author.predecessor(), author.tx_key()), (replay.predecessor(), replay.tx_key()));
    assert_eq!(author.tables().keys().collect::<Vec<_>>(), replay.tables().keys().collect::<Vec<_>>());
    assert!(author.tables().contains_key(&receipts_table()), "every record writes its receipt row");
    for (table, left) in author.tables() {
        let right = &replay.tables()[table];
        assert_eq!(left.row_count(), right.row_count(), "{table:?}");
        assert_eq!(left.column_types(), right.column_types(), "{table:?}");
        assert_eq!(left.declared_columns(), right.declared_columns(), "{table:?}");
        assert_eq!(left.placement(), right.placement(), "{table:?}");
        let (Some(left), Some(right)) = (left.batch(), right.batch()) else { continue };
        assert_eq!(left.headers(), right.headers(), "{table:?}");
        for row in 0..left.len() {
            assert_eq!(left.view().read_event(row)?, right.view().read_event(row)?, "{table:?} row {row}");
        }
    }
    assert_eq!(author.erases()?, replay.erases()?);
    Ok(())
}

/// The reads of a build that takes every version of each written row.
struct WholeHistories<'a>(&'a ReadSet);

impl RowHistories for WholeHistories<'_> {
    fn believed(&self, table: &TableRef, iid: rtdb_storage_encoding::id::Iid, _: Timestamp) -> Result<&[rtdb_format::event::StoredEvent]> { self.0.point(table, iid) }

    fn history(&self, table: &TableRef, iid: rtdb_storage_encoding::id::Iid) -> Result<&[rtdb_format::event::StoredEvent]> { self.0.point(table, iid) }

    fn shown(&self, read: &rtdb_fold_persisted::persisted::ShownRead) -> Result<&rtdb_fold_persisted::persisted::Shown> { self.0.shown(read) }

    fn place_rows(&self, table: &TableRef, place: &[u8]) -> Result<Vec<&[rtdb_format::event::StoredEvent]>> { RowHistories::place_rows(self.0, table, place) }

    fn catalog_rows(&self, table: &TableRef) -> Result<Vec<&[rtdb_format::event::StoredEvent]>> { RowHistories::catalog_rows(self.0, table) }
}

/// `record` stages the same rows, index entries and sections at `state` from the versions that stand as from every
/// version. So a record that a build with the whole histories ordered replays to what that build derived.
async fn assert_whole_histories_derive_the_same(
    state: &TransactState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, record: &ResolvedTransact,
) -> Result<()> {
    use rtdb_fold_persisted::persisted::{prefetch, replay_admission};

    let ordered = TransactionRecord::Tx(record.clone());
    let Some((standing, _funded)) = state.derivation_reads(buffers, &ordered).await? else { return Ok(()) };
    let rows: BTreeSet<ReadKey> = state.index_reads(&ordered).into_iter().filter_map(|key| match key {
        ReadKey::Believed { table, iid, .. } => Some(ReadKey::Point { table, iid }),
        _ => None,
    }).collect();
    let whole = prefetch(state.head(), buffers, &rows, standing.clone(), &mut replay_admission()?).await?;
    let new = state::stage_record(state.head(), record, state::Route::Replay, state.memory(), &standing)?;
    let old = state::stage_record(state.head(), record, state::Route::Replay, state.memory(), &WholeHistories(&whole))?;
    assert_same_rows(&old.write, &new.write)?;
    assert_eq!(old.write.index(), new.write.index());
    assert_eq!(old.sections, new.sections);
    assert_eq!(old.meta.snapshots()?, new.meta.snapshots()?);
    Ok(())
}

/// A typed database whose `app.seats` total `charges` bounds `amount` at 5, its define adopted at position 1, and a follower
/// holding the same head.
struct BoundedSeats {
    author: TransactState,
    follower: TransactState,
    buffers: Arc<rtdb_unit_store::cache::BufferPool>,
}

impl BoundedSeats {
    const DATABASE: rtdb_storage_encoding::coord::DatabaseId = rtdb_storage_encoding::coord::DatabaseId([7; 16]);

    fn table() -> rtdb_schema::model::TableName { rtdb_schema::model::TableName::new("app", "seats").unwrap() }

    async fn new() -> Result<Self> { Self::over(false).await }

    /// Seats whose rows hold over valid time where `period` is set.
    async fn over(period: bool) -> Result<Self> { Self::opened(DbHead::genesis(Self::DATABASE.0), period).await }

    /// Seats whose first submission follows `meta`.
    async fn opened(meta: DbHead, period: bool) -> Result<Self> {
        use rtdb_schema::model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TotalBound};
        use rtdb_submit::submit::Mutation;

        let store = rtdb_unit_store::memory::writer();
        let memory = rtdb_budget::memory::MemoryBudget::new(4 << 20);
        let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
        let head = HeadState::empty(rtdb_storage_encoding::coord::SpaceId([3; 32]), meta, &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
        let mut author = TransactState::new(head, Arc::clone(&memory));
        let column = |name: &str| ColumnDef { name: name.into(), ty: ColumnType::Int64, nullable: true, backfill: None };
        let define = Mutation::Define(TableDef {
            table: Self::table(),
            columns: vec![column("amount"), column("note")],
            indexes: vec![IndexDef {
                name: "charges".into(),
                kind: IndexKind::Total {
                    group_by: Vec::new(), sums: vec!["amount".into()], keeps_erased: false,
                    overflow: Default::default(), on_expire: Default::default(),
                    bound: Some(TotalBound::new("amount".into(), 5, Vec::new())),
                },
            }],
            valid_mode: period.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        });
        let append = prepare_typed(&author, &buffers, &Self::request(1, vec![define], DecisionScope::unrestricted()), 1, None).await?;
        assert_eq!(author.adopt_prepared(&append)?.outcome, Outcome::Then);
        let follower = TransactState::new(author.head().clone(), memory);
        Ok(Self { author, follower, buffers })
    }

    /// A put of seat `id`, debiting `amount` against the bound where it is present and refusing a crossing.
    fn put(id: u8, amount: Option<i64>, note: i64) -> rtdb_submit::submit::Mutation {
        use rtdb_schema::model::Value;
        use rtdb_submit::submit::{Mutation, PutRow, Term};

        let cell = |value: Option<i64>| Term::Value(value.map_or(Value::Null, Value::Int64));
        Mutation::Put {
            table: Self::table(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: vec![id] }, units: Default::default(),
                valid_from: None, valid_to: None, expires: None,
                columns: [("amount".into(), cell(amount)), ("note".into(), cell(Some(note)))].into(),
            },
        }
    }

    /// A put of `amount` that holds over `valid`, with the units it carries.
    fn put_over(id: u8, amount: i64, valid: std::ops::Range<i64>, units: &[&[u8]]) -> rtdb_submit::submit::Mutation {
        use rtdb_submit::submit::{Instant, Mutation};
        let Mutation::Put { table, mut row } = Self::put(id, Some(amount), 0) else { unreachable!("a put") };
        row.units = units.iter().map(|unit| unit.to_vec()).collect();
        (row.valid_from, row.valid_to) = (Some(Instant::At(valid.start)), Some(Instant::At(valid.end)));
        Mutation::Put { table, row }
    }

    fn request(key: u8, ops: Vec<rtdb_submit::submit::Mutation>, visibility: DecisionScope) -> GuardedWrite {
        GuardedWrite::adapter_admitted([8; 32], rtdb_submit::submit::Submit {
            blinding: None,
            database_id: rtdb_storage_encoding::coord::LogId::of(Self::DATABASE).bytes(), retry_key: test_key(&[key.max(1); 16]), guards: Vec::new(),
            ops, within: None,
        }, visibility)
    }

    /// `owner` once its ledger retired every erase through `through`.
    fn retired(owner: &TransactState, through: u64) -> TransactState {
        let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
        masks.retire_through(Self::DATABASE.0, through);
        TransactState::new(owner.head().with_lineage_erasures(Arc::new(masks)), Arc::clone(owner.memory()))
    }

    /// Decides `request` at `position` and has the author adopt it and the follower replay the entry it appends.
    async fn adopt_and_replay(&mut self, request: &GuardedWrite, position: u64) -> Result<Receipt> {
        let append = prepare_typed(&self.author, &self.buffers, request, position, None).await?;
        self.adopt_and_replay_prepared(append, position).await
    }

    /// The author installs the rows its decision staged, and the follower those it stages from the decoded entry.
    async fn adopt_and_replay_prepared(&mut self, append: PreparedAppend, position: u64) -> Result<Receipt> {
        let Some(EntryBatch::Application(record)) = EntryBatch::read(&append.entry()?)?
            else { panic!("expected an application entry at {position}") };
        assert_whole_histories_derive_the_same(&self.follower, &self.buffers, &record).await?;
        let adopted = self.author.adopt_prepared(&append)?;
        let replayed = self.follower.apply_prefetched_staged(&self.buffers, position, TransactionRecord::Tx(record)).await?;
        assert_eq!(replayed.receipt.as_ref(), Some(&adopted));
        assert_same_rows(append.write(), &replayed.staged.unwrap())?;
        assert_eq!(self.follower.cut(), self.author.cut());
        assert_eq!(self.follower.head().meta.snapshots()?, self.author.head().meta.snapshots()?, "a replay reaches the author's head");
        Ok(adopted)
    }

    /// Dispatches a family erase resolution at `position`, under a witness whose ceiling is the time it asks for.
    async fn resolve(&self, erase: &rtdb_fold_core::erasure::FamilyErase, position: u64) -> Result<crate::decide::Dispatched> {
        self.resolve_after(self.author.cut().predecessor_time(), erase, position).await
    }

    /// The same under a grant whose predecessor is `granted_after`.
    async fn resolve_after(
        &self, granted_after: Option<Timestamp>, erase: &rtdb_fold_core::erasure::FamilyErase, position: u64,
    ) -> Result<crate::decide::Dispatched> {
        let member = self.author.cut().basis.database_id();
        self.resolve_part(granted_after, crate::request::FamilyResolution::new(member, erase.clone(), 0), position).await
    }

    /// Decides one part of a resolution.
    async fn resolve_part(
        &self, granted_after: Option<Timestamp>, resolution: crate::request::FamilyResolution, position: u64,
    ) -> Result<crate::decide::Dispatched> {
        self.dispatch(granted_after, crate::request::Request::Resolve(resolution), position).await
    }

    /// Decides a request of the writer's own.
    async fn dispatch(
        &self, granted_after: Option<Timestamp>, request: crate::request::Request, position: u64,
    ) -> Result<crate::decide::Dispatched> {
        use crate::{decide::{DecisionContext, Dispatched, dispatch_request}, model::Frame};
        use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};

        let head = self.author.head();
        let now = Timestamp(20 * position as i64);
        let time = GrantedTime { predecessor: granted_after, request: crate::system_time::TimeReq::Observed(now.0), lead: None };
        let frame = Frame::at(rtdb_storage_encoding::coord::Version(position)).granted(time).with_census_moment(now).with_witnessed_upper(now);
        let claims = rtdb_token_issuer::VerifiedClaims::default();
        let mut reads = ReadSet::empty(head.cut());
        let mut budget = read_admission(4 << 20)?;
        loop {
            let context = DecisionContext::for_kernel(frame, now, Timestamp::MIN, &claims);
            match dispatch_request(head, self.author.memory(), &reads, &request, context)? {
                Dispatched::NeedReads(keys) => reads.merge(prefetch(head, &self.buffers, &keys, head.cut(), &mut budget).await?)?,
                decided => return Ok(decided),
            }
        }
    }
}

mod receipt_wire_tests;
mod request_wire_tests;
mod claims_tests;
mod erase_and_reservation_tests;
mod capacity_tests;
mod replay_and_status_tests;

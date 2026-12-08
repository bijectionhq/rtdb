use rtdb_fold_core::temporal::time_map::{RECEIPT_BODY, RECEIPT_KEY, RECEIPT_NAMESPACE, receipt_id, receipts_columns};

use super::db_writer::{ReceiptRow, Version, visible};
use super::*;

fn receipt(key: &[u8]) -> Receipt {
    Receipt {
        key: key.to_vec(), basis: Basis::new([7; 16], 3), system_time: Timestamp(30), outcome: Outcome::Then,
        replayed: false, erasure: Some(rtdb_fold_core::erasure::legal_erase_by(Timestamp(30))), adapter: None, not_after: None,
    }
}

fn stored(key: &[u8]) -> StoredReceipt {
    StoredReceipt {
        receipt: receipt(key), fingerprint: [9; 32].into(), receipt_namespace: Some([1; 32]),
        anchor: Default::default(),
    }
}

#[test]
fn a_stored_receipt_survives_its_row_encoding() {
    let original = stored(&[4; 16]);
    let decoded = StoredReceipt::decode(&original.encode().unwrap()).unwrap();
    assert_eq!(decoded.receipt, original.receipt);
    assert!(decoded.fingerprint == [9; 32]);
    assert_eq!(decoded.receipt_namespace, Some([1; 32]));
}

#[test]
fn a_receipt_row_fills_every_declared_receipts_column_under_its_lookup_id() {
    let row = stored(&[4; 16]).row(Some([1; 32])).unwrap();
    let id = row.id();
    assert_eq!(id, receipt_id(Some([1; 32]), &[4; 16]));
    let cells = row.cells();
    assert_eq!(cells.get("_id"), Some(&id.as_value()));
    for column in receipts_columns().keys() {
        assert!(cells.contains_key(column), "missing {column}");
    }
    assert_eq!(cells.get(RECEIPT_NAMESPACE), Some(&Value::FixedSizeBinary(vec![1; 32])));
    assert_eq!(cells.get(RECEIPT_KEY), Some(&Value::Binary(vec![4; 16])));
    assert!(matches!(cells.get(RECEIPT_BODY), Some(Value::Binary(_))));
}

#[test]
fn an_unscoped_receipt_row_has_a_null_namespace() {
    let row = ReceiptRow { namespace: None, key: vec![4; 16], encoded: vec![1], anchor: rtdb_value::id::Place::Home };
    assert_eq!(row.cells().get(RECEIPT_NAMESPACE), Some(&Value::Null));
}

/// SHARD-v1 §11 F8 vectors: the lineage secret is `0x5a` × 32, the namespace `[1; 32]`, the key `attempt`, and the
/// anchor `place("", "acme")`.
#[test]
fn a_receipt_anchored_at_a_place_takes_that_place_s_id_and_iid_and_a_home_receipt_keeps_its_own() {
    use rtdb_value::id::Place;
    let hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    let keys = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap();
    let anchor = Place::At(keys.place("", &EntityId::String("acme".into())));
    assert_eq!(anchor, Place::At([0x15, 0xb7, 0x45, 0x9a]));
    let row = |anchor| ReceiptRow { namespace: Some([1; 32]), key: b"attempt".to_vec(), encoded: vec![1], anchor };
    let table = keys.table(&rtdb_fold_core::temporal::time_map::receipts_table());

    let home = row(Place::Home);
    assert_eq!(home.id(), receipt_id(Some([1; 32]), b"attempt"), "a home receipt keeps today's id");
    assert_eq!(home.id(), EntityId::Binary(hex_bytes("74e028198f06e88021d28ad647cbaec8")));
    assert_eq!(hex(&table.at(Place::Home, &home.id()).0), "efe9e50224e952ffd7133032632018de");
    assert_eq!(table.at(Place::Home, &home.id()), table.of(&home.id()));

    let anchored = row(anchor);
    assert_eq!(anchored.id(), EntityId::Binary(hex_bytes("15b7459a74e028198f06e88021d28ad6")));
    assert_eq!(hex(&table.at(anchor, &anchored.id()).0), "15b7459ae8705bab445cb756a4612b4d");

    for row in [home, anchored] {
        let anchor = row.anchor;
        let cells = row.cells();
        let Some(Value::Binary(id)) = cells.get("_id") else { panic!("a binary _id") };
        assert_eq!(rtdb_fold_core::temporal::time_map::receipt_anchor(&EntityId::Binary(id.clone()), Some([1; 32]), b"attempt"),
            Some(anchor), "staging reads the anchor back from the row's _id");
    }
    assert_eq!(rtdb_fold_core::temporal::time_map::receipt_anchor(&EntityId::Binary(vec![0; 16]), Some([1; 32]), b"attempt"), None);
}

/// The canonical request of an ordinary transaction under `key`, which an admitted record must carry.
fn request(key: &[u8]) -> CanonicalRequest {
    GuardedWrite {
        key: key.to_vec(), require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(),
        otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None,
        anchor: Place::Home,
    }.canonical_request().unwrap()
}

fn hex_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len()).step_by(2).map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap()).collect()
}

#[test]
fn an_anchored_request_carries_its_anchor_in_its_canonical_encoding_and_a_home_request_keeps_its_bytes() {
    use rtdb_value::id::Place;
    let home = GuardedWrite {
        key: vec![4; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(), otherwise: Effects::default(),
        requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, anchor: Place::Home,
    };
    let bytes = home.canonical_request().unwrap();
    assert_eq!(bytes.as_bytes(), encoding::encode(&home).unwrap().as_slice(), "a home request's canonical bytes are its payload");
    assert_eq!(bytes.anchor(), Place::Home);

    let anchored = GuardedWrite { anchor: Place::At([0x15, 0xb7, 0x45, 0x9a]), ..home.clone() };
    let canonical = anchored.canonical_request().unwrap();
    assert!(canonical.as_bytes().ends_with(bytes.as_bytes()));
    assert_ne!(canonical, bytes, "the anchor is part of what the request's digest covers");
    assert_ne!(anchored.logical_sha256().unwrap(), home.logical_sha256().unwrap());
    assert_eq!(canonical.anchor(), anchored.anchor);
    let decoded = canonical.decode().unwrap();
    assert_eq!(decoded.anchor, anchored.anchor);
    assert_eq!(decoded.key, anchored.key);
    assert_eq!(bytes.decode().unwrap().anchor, Place::Home);

    let truncated = &canonical.as_bytes()[..canonical.as_bytes().len() - bytes.as_bytes().len() - 1];
    assert!(GuardedWrite::decode_canonical_request(truncated).is_err());
}

#[test]
fn an_expired_interval_reads_as_absent_while_the_put_interval_is_visible() {
    let put = Version {
        system_from: Timestamp(10), valid: Interval::new(Timestamp(10), Timestamp(20)).unwrap(),
        cells: Some(StructFields::from([("_id".into(), Value::Utf8("a".into()))])),
    };
    let expired = Version { system_from: Timestamp(10), valid: Interval::new(Timestamp(20), Timestamp::MAX).unwrap(), cells: None };
    let history = [expired, put];
    assert!(visible(&history, Timestamp(15)).is_some());
    assert!(visible(&history, Timestamp(25)).is_none());
}

/// An erase under a hold copies each erased version into `sys.held`, and every typed erase writes its rows' change
/// entries: puts, which a suspended database's backstop and scan refused as commits. They are classified by their
/// origin, the record's own erase-only submit, so the erase records while suspended; a client's put never is.
#[test]
fn an_erase_only_submit_s_own_change_entries_and_held_copies_leave_a_suspension_unbroken() {
    use crate::adapter_request::{EraseUnits, Hold, Mutation as AdapterMutation, Submit};
    use crate::typed::{index::{self, Index}, model::{TableName, held_table}};
    let notes = TableName { schema: "public".into(), name: "notes".into() };
    let held = held_table();
    let typed = |ops: Vec<AdapterMutation>| GuardedWrite::adapter([4; 32], Submit {
        database_id: [1; 32], retry_key: vec![9; 16], guards: Vec::new(), ops, alternative: None, within: None,
    });
    let erase = |hold: bool| AdapterMutation::Erase(EraseUnits {
        units: [b"subject".to_vec()].into(), permit: [7; 32],
        hold: hold.then(|| Hold { id: b"hold".to_vec(), place: b"home".to_vec() }),
    });
    let put = |table: TableRef| Effect::Put {
        table, valid: Interval::ALL, cells: StructFields::from([("_id".into(), Value::Utf8("a".into()))]),
    };
    let erased = Effect::EraseVersions {
        table: notes.table_ref(), id: EntityId::Binary(vec![1]), iid: rtdb_value::id::Iid::default(), versions: Vec::new(),
    };
    let copies = || vec![
        erased.clone(), put(Index::Changes.of(&notes)), put(held.table.table_ref()), put(Index::Units.of(&held.table)),
        put(Index::Changes.of(&held.table)), put(index::ordered_of(&held.table, "by_hold")),
    ];
    let beyond = crate::log_entry::effects_commit_beyond_erasure;
    assert!(!beyond(Some(&typed(vec![erase(false)])), &[erased.clone(), put(Index::Changes.of(&notes))]),
        "an erase's own change entry");
    assert!(!beyond(Some(&typed(vec![erase(true)])), &copies()), "an erase under a hold and its sys.held copies");
    assert!(beyond(Some(&typed(vec![erase(false)])), &copies()), "no hold, so no held copy is the erase's");
    assert!(beyond(Some(&typed(vec![erase(true)])), &[erased.clone(), put(notes.table_ref())]), "a put of the erased table");
    assert!(beyond(Some(&typed(vec![erase(true)])), &[erased.clone(), put(TableRef::new("public", "other$changes"))]),
        "the change entry of a table the record does not erase");
    let client = AdapterMutation::Put { table: held.table.clone(), row: crate::adapter_request::PutRow {
        id: b"a".to_vec(), place: b"home".to_vec(), units: Default::default(),
        valid_from: None, valid_to: None, expires: None, columns: Default::default(),
    } };
    assert!(beyond(Some(&typed(vec![erase(true), client])), &copies()), "a client's put beside an erase is never derived");
    assert!(beyond(None, &copies()), "a record without its request derives nothing");
}

#[test]
fn only_erasure_effects_leave_a_suspension_unbroken() {
    let table = || TableRef::new("public", "notes");
    assert!(!crate::log_entry::effect_commits_beyond_erasure(&Effect::Erase {
        table: table(),
        id: EntityId::Binary(vec![1]),
    }));
    assert!(!crate::log_entry::effect_commits_beyond_erasure(&Effect::EraseVersions {
        table: table(),
        id: EntityId::Binary(vec![1]),
        iid: rtdb_value::id::Iid([1; 16]),
        versions: Vec::new(),
    }));
    assert!(crate::log_entry::effect_commits_beyond_erasure(&Effect::Delete {
        table: table(),
        id: EntityId::Binary(vec![1]),
        valid: Interval::ALL,
    }));
    assert!(crate::log_entry::effect_commits_beyond_erasure(&Effect::DeletePlaced {
        table: table(),
        id: EntityId::Binary(vec![1]),
        iid: rtdb_value::id::Iid::default(),
        valid: Interval::ALL,
    }));
}

/// SHARD-v1 §13 A4: a claim's basis above the head is refused unless the reads span shards, and then only at or below
/// the version below the decision's, of this database. `exact` itself still refuses every basis above the head, though
/// the batch-time lookup would answer one with the head's time. A basis an in-place restore undid is refused on every
/// path, a shard that restored only its global replica included (review counterexample 2).
#[tokio::test]
async fn a_claim_basis_above_the_head_needs_reads_across_shards_below_the_decision() -> Result<()> {
    use std::collections::BTreeSet;
    use rtdb_fold_persisted::{history::RestoreRecord, persisted::ReadKey};

    let store: Arc<dyn rtdb_unit_store::ObjectStore> = Arc::new(rtdb_store::memory::MemoryStore::default());
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let mut head = HeadState::empty(
        rtdb_budget::kernel::DatabaseId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let database_id = head.cut().basis.database_id();
    let basis = |position| Basis::new(database_id, position);
    for (position, time) in [(5, 10), (9, 20)] {
        let cut = Cut { basis: basis(position), system_time: Timestamp(time) };
        let write = rtdb_fold_persisted::live::TransactionBuffer::new(head.snapshot().clone(), db_writer::tx_key(cut)?, Arc::clone(&budget))?
            .stage()?;
        let live = head.live().apply(&write)?;
        let meta = Arc::new(head.meta.advance(cut)?);
        head = HeadState::from_parts((**head.catalog()).clone(), meta, live, head.snapshot().lineage_keys().clone())?;
    }
    let cut = head.cut();
    let future = [10, 12, u64::MAX];
    let keys: BTreeSet<ReadKey> = [7].into_iter().chain(future).map(|pos| ReadKey::BatchTime { pos })
        .chain([5, 7, 10].map(|pos| ReadKey::CutTime { pos })).collect();
    let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let mut admission = rtdb_fold_persisted::catalog::Admission::read(&budget).unwrap();
    let mut prefetched = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, cut, &mut admission).await?;
    {
        // N = 1: one shard's reads. The lookup answers every future position with the head's time; no claim takes it.
        let reads = db_writer::Reads::new(&prefetched, &head);
        assert_eq!(reads.batch_time(u64::MAX)?, Some(Timestamp(20)));
        for position in future {
            assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(position)).unwrap_err().code, "rtdb/unknown-basis", "{position}");
            assert_eq!(state::exact(&reads, cut, basis(position)).unwrap_err().code, "rtdb/unknown-basis", "{position}");
        }
        assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(7))?.system_time, Timestamp(10));
    }
    // Read across shards for a decision at 12: a basis at 10 is below it, at the newest batch time of every shard
    // read; 12 and above are not yet decided.
    prefetched.read_across(11);
    let reads = db_writer::Reads::new(&prefetched, &head);
    assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(10))?, Cut { basis: basis(10), system_time: Timestamp(20) });
    for position in [12, u64::MAX] {
        assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(position)).unwrap_err().code, "rtdb/unknown-basis", "{position}");
    }
    let mut other = database_id;
    other[0] ^= 0xff;
    assert_eq!(state::claim_cut(&head.meta, &reads, cut, Basis::new(other, 10)).unwrap_err().code, "rtdb/unknown-basis");
    // `exact` and every caller of it but a claim refuse a basis above the head as before.
    assert_eq!(state::exact(&reads, cut, basis(10)).unwrap_err().code, "rtdb/unknown-basis");

    // Home's restore to 5 at 11, folded as a replica restore: a basis in `(5, 11)` is refused before any lookup, on the
    // path across shards and on one shard's; 5 itself is not undone.
    let restored = head.meta.restored_global_replica(RestoreRecord {
        position: 5, cap: Timestamp(20), at: 11, through: 11, root: [0; 32], kept: None, scope_change: None, previous_marker: None,
    });
    for position in [7, 10] {
        assert_eq!(state::claim_cut(&restored, &reads, cut, basis(position)).unwrap_err().code, rtdb_value::error::CUT_UNDONE, "{position}");
    }
    assert_eq!(state::claim_cut(&restored, &reads, cut, basis(5))?.basis, basis(5), "5 itself is not undone");
    Ok(())
}

/// `retaining_places` marks a share's receipt elsewhere exactly when the applying shard does not own the transaction's
/// anchor, and never otherwise: on every effect path it keeps (a placement declaration, a row erase, an erase scope, a
/// census index over a home table) the flag is false while the anchor is owned, whatever else the share drops; a mark the
/// transaction already carried survives; and the flag is not encoded, so a decoded record holds it clear.
#[test]
fn retaining_places_marks_the_receipt_elsewhere_only_where_the_anchor_is_not_owned() -> Result<()> {
    let store: Arc<dyn rtdb_unit_store::ObjectStore> = Arc::new(rtdb_store::memory::MemoryStore::default());
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_budget::kernel::DatabaseId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let table = TableRef::new("public", "docs");
    let tx = |effects: Vec<Effect>| ResolvedTransact {
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects, receipt_namespace: None, admitted_at: Timestamp(30),
        commit_ts: Timestamp(30), request: Some(request(b"key")), adapter_frame: None, receipt_elsewhere: false, appended: None,
    };
    let paths = [
        Effect::Place { table: table.clone(), placement: rtdb_value::id::PlacementClass::default() },
        Effect::Erase { table: table.clone(), id: EntityId::String("a".into()) },
        Effect::CensusIndex { table: table.clone(), rows: Vec::new() },
    ];
    assert_eq!(tx(Vec::new()).anchor(), Place::Home);
    for effect in paths {
        let whole = tx(vec![effect.clone()]);
        assert!(!whole.receipt_elsewhere(), "a record as a log holds it carries no mark: {effect:?}");
        // Owning everything, and owning the anchor but nothing else the effect names: the receipt stays here.
        assert!(!whole.retaining_places(&head, |_| true)?.receipt_elsewhere(), "owns all: {effect:?}");
        assert!(!whole.retaining_places(&head, |place| place == Place::Home)?.receipt_elsewhere(), "owns the anchor: {effect:?}");
        // Owning nothing, the anchor included, moves the receipt with it; an earlier mark is never cleared.
        assert!(whole.retaining_places(&head, |_| false)?.receipt_elsewhere(), "owns none: {effect:?}");
        let marked = whole.clone().with_receipt_elsewhere(true);
        assert!(marked.retaining_places(&head, |_| true)?.receipt_elsewhere(), "an earlier mark survives: {effect:?}");
    }
    // The flag is not encoded: a decoded record holds it clear.
    let marked = tx(Vec::new()).with_receipt_elsewhere(true);
    assert!(marked.receipt_elsewhere());
    let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&TransactionRecord::Tx(marked).encode()?)?;
    assert!(!decoded.receipt_elsewhere());
    Ok(())
}

/// SHARD-v1 V6: a transaction whose only global change is metadata that names no row, a source step standing for a
/// retention-class change, gates no shard grant, yet a shard's replay and a live shard fold it, so home ships it to
/// every shard (`folds_on_shards`); a transaction with no such effect ships nothing.
#[test]
fn a_retention_only_record_gates_no_grant_and_is_folded_on_shards() -> Result<()> {
    let store: Arc<dyn rtdb_unit_store::ObjectStore> = Arc::new(rtdb_store::memory::MemoryStore::default());
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_budget::kernel::DatabaseId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let entry_of = |metadata: Metadata| -> Result<rtdb_log::segment_log::Entry<rtdb_format::log_record::Record>> {
        let sections = metadata.sections(Timestamp(0), &head.snapshot().addresses())?;
        let tx = ResolvedTransact {
            fingerprint: [9; 32], receipt: receipt(b"key"), metadata, effects: Vec::new(), receipt_namespace: None, admitted_at: Timestamp(30),
            commit_ts: Timestamp(30), request: Some(request(b"key")), adapter_frame: None, receipt_elsewhere: false, appended: None,
        };
        Ok(rtdb_log::segment_log::Entry {
            epoch: rtdb_value::coord::WriterEpoch(1), record: rtdb_format::log_record::Record::Beacon, fork: None,
            sections: TransactionRecord::Tx(tx).entry(&sections)?, witnessed: Vec::new(),
            coordinates: rtdb_log::frame_header::FrameCoordinates::default(),
        })
    };

    let mut unbind = Metadata::default();
    unbind.step_source(rtdb_source_state::register::SourceSection::Unbind)?;
    assert!(unbind.folds_globally());
    let retention = entry_of(unbind)?;
    assert!(!crate::log_entry::gates_shard_grants(&retention)?, "a retention-only record gates no grant");
    assert!(crate::log_entry::folds_on_shards(&retention)?, "a shard's replay folds it, so home ships it");

    let empty = entry_of(Metadata::default())?;
    assert!(!crate::log_entry::gates_shard_grants(&empty)?);
    assert!(!crate::log_entry::folds_on_shards(&empty)?, "a transaction with no global effect ships nothing");
    Ok(())
}

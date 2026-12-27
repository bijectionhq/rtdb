use rtdb_value::scope::DecisionScope;
use rtdb_trust::rights::{Right, RightSet};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use logkeeper::{Condition, KeeperSet, Log, LogConfig, MemoryRegisters, Objects};
use logkeeper::locator::head_key;
use logkeeper_contract::{
    DbRef, EMPTY_CHAIN, Ending, FetchedRoot, Head, Lsn, Next, NodeId, Refusal, RootBasis, Scope, chain_base, root_digest,
};
use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};
use prost::Message as _;
use crate::protocol::seal_evidence::decode;
use rtdb_history::writer_evidence::VerifiedSeal;
use rtdb_auth::{AuthConfig, Authenticator};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_records::records::NamedRecord;
use rtdb_cell_records::records::NameRecord;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_cell_due::due_store::DueStore;
use rtdb_log::{PoolLog, append_capacity::AppendKind, seat::Seat, scoped_head::{RecordedCut, ScopedHeadRegisters}};
use rtdb_log::writer_seal::WriterSeal;
use uuid::Uuid;

use rtdb_adapter_api::evidence::database_end::{EndStatedByPool, StatedCause};
use crate::protocol::decode::cell::DecodedDatabaseEnd;

use super::*;
use super::test_fixtures::{
    EmptyAdvanceSource, Fixture, Q, SeedCustody, address, cell_id, configured_reader, empty_root, evidence_record,
    evidence_record_at, evidence_record_with_birth, footprint_query, footprint_reader, pool_id, query,
    reader, restored_evidence_record, chains_within, route_feed_chains, sealed_restore_from_singleton,
};

#[tokio::test]
async fn a_mixed_directory_batch_releases_only_the_successful_entries() {
    let fixture = Fixture::new();
    let first = fixture.create("orders", 1).await;
    let second = fixture.create("other", 2).await;
    let bound = fixture.heads.clone().bind(reader(&["orders"]).await, None);
    let databases = vec![query(first), query(second)];
    let scopes = crate::verbs::confirm_scopes(&bound, proto::ConfirmScopesRequest {
        database_ids: databases.iter().map(|q| q.database_id.clone()).collect(), writer_epoch: None,
    }, None).await.unwrap();
    let (reply, release) = scopes.into_parts();
    assert!(release.unwrap().windows().is_empty());
    assert!(matches!(reply.scopes[0].outcome, Some(proto::serving_scope_reply::Outcome::Scope(_))));
    assert!(matches!(reply.scopes[1].outcome, Some(proto::serving_scope_reply::Outcome::Refusal(_))));

    let answer = crate::verbs::heads(&bound, proto::HeadsRequest { databases, writer_epoch: None, challenge: None }).await.unwrap();
    let (reply, release) = answer.into_parts();
    assert!(release.unwrap().windows().is_empty());
    let Some(proto::heads_reply::Outcome::Read(read)) = reply.outcome else { panic!("expected head evidence") };
    assert!(matches!(read.heads[0].head, Some(Kind::Parked(_))));
    assert!(matches!(read.heads[1].head, Some(Kind::Refusal(_))));
    let empty = bound.heads(DecodedHeadsRequest::unchallenged(Vec::new())).await;
    assert!(empty.into_parts().1.is_none());
}

#[tokio::test]
async fn confirm_scopes_refuses_every_scope_of_a_cell_whose_region_no_longer_answers() {
    use rtdb_log::{database_scope::CellWriteFence, region_answer::RegionAnswer};

    struct Region(std::sync::Mutex<RegionAnswer>);

    impl CellWriteFence for Region {
        fn check(&self, _: &logkeeper_contract::CellId) -> logkeeper_contract::BoxFuture<'_, logkeeper_contract::ReadResult<()>> {
            Box::pin(async { Ok(()) })
        }

        fn region(&self) -> Option<RegionAnswer> { Some(*self.0.lock().unwrap()) }
    }

    let fixture = Fixture::new();
    let database = fixture.create("orders", 1).await;
    let region = Arc::new(Region(std::sync::Mutex::new(RegionAnswer::Served)));
    assert!(fixture.cell_fence.set(region.clone()).is_ok());
    let bound = fixture.heads.clone().bind(reader(&["orders"]).await, None);
    for (answer, confirmed) in [
        (RegionAnswer::Served, true), (RegionAnswer::Unwitnessed, false), (RegionAnswer::Served, true), (RegionAnswer::Replaced, false),
    ] {
        *region.0.lock().unwrap() = answer;
        let request = proto::ConfirmScopesRequest { database_ids: vec![query(database).database_id], writer_epoch: None };
        let (reply, release) = crate::verbs::confirm_scopes(&bound, request, None).await.unwrap().into_parts();
        assert_eq!(matches!(reply.scopes[0].outcome, Some(proto::serving_scope_reply::Outcome::Scope(_))), confirmed, "{answer:?}");
        assert_eq!(release.is_some(), confirmed, "a refusal releases nothing");
    }
}

#[tokio::test]
async fn a_watch_page_waiting_past_its_signed_expiry_cannot_enter_the_session() {
    use crate::{cell::service::watch_reply, verbs::WatchFrame};
    use rtdb_trust::capability::Coverage;
    use rtdb_value::key_range::KeyRange;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let issue = route_feed_chains(&fixture, store).await;
    let ranges = vec![KeyRange::bounded(vec![1], vec![3]).unwrap()];
    let principal = issue(Coverage::KeyRanges { ranges: ranges.clone() }, RightSet::only(Right::Read).with(Right::ReadProtected));
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    let capability = principal.capability().unwrap();
    let renewed = || fixture.heads.renewed(&principal);
    for (births, admitted) in [(vec![], true), (vec![([1; 16], vec![1]), ([2; 16], vec![3])], false)] {
        let page = DirectoryRead::Deadlines { pool: "pool", births: &births };
        assert_eq!(watch.release_directory(&fixture.heads, renewed().await.unwrap(), page).is_ok(), admitted);
    }
    let release = watch.release_directory(&fixture.heads, renewed().await.unwrap(), DirectoryRead::Feed { pool: "pool", ranges: &ranges }).unwrap();
    let expired = rtdb_effects::manual::FixedWall::at_micros(capability.expires_at().as_micros());
    let frame = WatchFrame::Page(Cleared::fixture(proto::PoolWatchPage::default()), release);
    assert!(watch_reply(1, frame, Arc::clone(&watch.monotonic), Arc::clone(&expired)).is_err());
    assert!(watch_reply(1, WatchFrame::Unsubscribed, Arc::clone(&watch.monotonic), expired).is_ok());
}

#[tokio::test]
async fn pool_feed_is_scoped_to_its_configured_pool() {
    let fixture = Fixture::new();
    let access = &fixture.heads.access;
    assert!(access.feed_verifier("pool").await.unwrap().is_some());
    assert!(access.feed_verifier("another").await.unwrap().is_none());
    assert!(access.pool_feed("another").is_none());
}

#[tokio::test]
async fn default_closed_heads_hide_unprovisioned_databases_from_routes_and_sealed_reads() {
    let fixture = Fixture::with_root_fetch(DueStore::in_memory(), None, Default::default());
    let database = DatabaseId::from(fixture.bind_with_birth_access("orders", 1, None).await.0);
    let access = rtdb_database::attached::TenantAccess::for_local(
        rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap(), "other", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]),
    ).unwrap();
    let denied = DatabaseId::from(fixture.bind_with_birth_access("other", 3, Some(access)).await.0);
    let absent = DatabaseId::from(Uuid::from_u128(2));
    let bound = fixture.heads.clone().bind(reader(&["orders", "other"]).await, None);
    let hidden = gone(GoneCause::Unspecified);
    assert_eq!(bound.database_route(database).await.map(|(page, _)| page).unwrap_err(), hidden);
    assert_eq!(bound.database_route(absent).await.map(|(page, _)| page).unwrap_err(), hidden);
    assert_eq!(bound.database_route(denied).await.map(|(page, _)| page).unwrap_err(), hidden);
    assert_eq!(bound.sealed_read_scope(database.uuid()).await.unwrap_err(), hidden);
    assert_eq!(bound.sealed_read_scope(absent.uuid()).await.unwrap_err(), hidden);
    assert_eq!(bound.sealed_read_scope(denied.uuid()).await.unwrap_err(), hidden);
}

#[tokio::test]
async fn database_routes_refuse_public_and_label_scoped_grants_with_the_same_typed_feature() {
    let fixture = Fixture::new();
    let database = DatabaseId::from(fixture.bind("orders", 1).await.0);
    let read = RightSet::only(Right::Read);
    let labels = rtdb_value::scope::ScopeGrant { read: [b"private".to_vec()].into(), ..Default::default() };
    for grant in [
        rtdb_auth::PolicyGrant::rights(read),
        rtdb_auth::PolicyGrant::scoped(read.with(Right::ReadProtected), labels),
    ] {
        let bound = fixture.heads.clone().bind(configured_reader(&["orders"], grant).await, None);
        assert_eq!(bound.database_route(database).await.map(|(page, _)| page).unwrap_err(),
            Reason::Unsupported(proto::refusal::Unsupported { feature: rtdb_principal::ROW_VISIBILITY.into() }));
        assert_ne!(bound.sealed_read_scope(database.uuid()).await.unwrap().2, rtdb_value::scope::ScopeFilter::Unrestricted);
    }
}

#[tokio::test]
async fn an_account_without_a_grant_hears_of_a_database_as_of_an_unknown_id() {
    let fixture = Fixture::new();
    let foreign = DatabaseId::from(fixture.create("orders", 1).await.0);
    let unknown = DatabaseId::from(Uuid::from_u128(2));
    let bound = fixture.heads.clone().bind(reader(&["other"]).await, None);
    let hidden = gone(GoneCause::Unspecified);
    for asked in [foreign, unknown] {
        assert_eq!(bound.serving_scope(asked).await.unwrap_err(), hidden);
        assert_eq!(bound.database_route(asked).await.map(|(page, _)| page).unwrap_err(), hidden);
        assert_eq!(directory_refusals(&bound, asked).await, [(); 4].map(|()| hidden.clone()));
    }
}

#[tokio::test]
async fn a_parent_read_grant_cannot_open_the_childs_fork_filter() {
    let fixture = Fixture::new();
    fixture.bind("parent", 1).await;
    let child = fixture.bind("child", 2).await;
    let backend = BoundHeads { heads: fixture.heads.clone(), principal: reader(&["parent"]).await, writer_epoch: None };
    let child = DatabaseId(child.0.into_bytes());
    assert_eq!(backend.fork_filter_opening(child).await.map(|(page, _)| page), Err(gone(GoneCause::Unspecified)));
}

#[tokio::test]
async fn the_fork_filter_exchange_opens_a_signed_birth_then_refuses_after_erasure() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, persisted::history::ForkFrom, durable_roots::{ColdImage, put_birth_root}};
    use rtdb_writer::recovery::Won;
    use crate::cell::test_support::hosted_cell::HostedCell;
    use {rtdb_history::fork_scope::ForkScopeFilter, rtdb_value::{coord::TimedCut as Cut, timestamp::Timestamp}};

    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let storage = cell.storage();
    let registers = DueStore::in_memory();
    let fixture = Fixture::with_root_fetch(registers, Some(storage.parent_roots()), CellHeadsCollaborators {
        fork_filter_reader: Some(ForkFilterReader::new(Pool::new("pool"), storage.clone())),
        ..Default::default()
    });
    let parent = fixture.bind("parent", 1).await.0;
    let child = fixture.bind("child", 2).await.0;
    let mut pool = fixture.logs.of(&Pool::new("pool")).await.unwrap();
    pool.set_fixture_limits(rtdb_log::CellLimits::from_quiet_ms(Q.as_millis() as u64, 64 << 20, 1 << 20));
    let log = pool.database(parent);
    let root = ColdImage::empty(DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    put_birth_root(storage.buffers().object_store().as_ref(), parent, &root, None).await.unwrap();
    let created = log.heads().birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, root.root.clone())).await.unwrap();
    let (head, writer) = log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.db, created.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let database = storage.writer_database(parent).await.unwrap();
    database.open_writer(Won {
        log, writer: writer.unwrap(), version: head.version, root, tail: Vec::new(),
    }).await.unwrap();
    let epoch = database.adapter_writer().await.unwrap().epoch;
    let table = rtdb_typed::model::TableName::new("app", "rows").unwrap();
    let (submitted, _) = database.adapter_submit(epoch, [1; 32], rtdb_typed::submit::Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(parent.into_bytes())).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), guards: Vec::new(),
        ops: vec![
            rtdb_typed::submit::Mutation::Define(rtdb_typed::model::TableDef {
                table: table.clone(),
                columns: vec![rtdb_typed::model::ColumnDef {
                    name: "v".to_owned(), ty: rtdb_typed::model::ColumnType::Utf8, nullable: true, backfill: None,
                }],
                indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None,
                domain: None,
            }),
            rtdb_typed::submit::Mutation::Put {
                table,
                row: rtdb_typed::submit::PutRow {
                    bound_debits: Default::default(),
                    id: b"k".to_vec(), place: b"public".to_vec(), units: Default::default(),
                    valid_from: None, valid_to: None, expires: None,
                    columns: [("v".to_owned(), rtdb_typed::submit::Term::Value(rtdb_typed::model::Value::Utf8("value".to_owned())))].into(),
                },
            },
        ],
        alternative: None,
        within: None,
    }, None, DecisionScope::unrestricted()).await.unwrap();
    let cut = Cut { basis: submitted.basis, system_time: submitted.system_time };
    let parked = database.park_cold().await.unwrap();
    database.seal_parked(parked).await.unwrap();
    let parent_reader = storage.reader_database(parent).await.unwrap();
    parent_reader.load_newest_root().await.unwrap();
    let origin = parent_reader.cold_fork_point(child, ForkFrom::Position(cut.basis.position())).await.unwrap();
    let filter = ForkScopeFilter::builder()
        .select(rtdb_value::id::TableRef::new("app", "rows"), rtdb_value::place::Selector::Family(b"private account".to_vec())).unwrap()
        .select_ids(
            rtdb_value::id::TableRef::new("app", "rows"), rtdb_value::place::Selector::Places([b"public".to_vec()].into()), b"/".to_vec(), None,
        ).unwrap()
        .build().unwrap();
    let root = parent_reader.filtered_birth(child, &origin, DEFAULT_HISTORY_WINDOW, &filter, cut, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    put_birth_root(storage.buffers().object_store().as_ref(), child, &root, None).await.unwrap();
    let log = pool.database(child);
    let created = log.adopt_fork(root.root.clone(), root.basis.clone()).await.unwrap();
    let (head, writer) = log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.db, created.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let database = storage.writer_database(child).await.unwrap();
    database.open_writer(Won {
        log: log.clone(), writer: writer.unwrap(), version: head.version, root, tail: Vec::new(),
    }).await.unwrap();
    let signed = log.scoped_heads().unwrap().fork_birth(&log.db).await.unwrap().unwrap();
    let birth = crate::protocol::seal_evidence::fork_birth(&signed).unwrap();
    let backend = BoundHeads { heads: fixture.heads, principal: reader(&["child"]).await, writer_epoch: None };
    let child_id = DatabaseId(child.into_bytes());
    let opening = backend.fork_filter_opening(child_id).await.unwrap().0;
    assert_eq!(crate::protocol::seal_evidence::verify_fork_filter_opening(&birth, &opening).unwrap(), filter);

    let (_, ciphertext) = log.fork_birth_ciphertext().await.unwrap().unwrap();
    let keys = rtdb_unit_store::record_payload::RecordKeys::new(
        storage.units().keys().clone(), rtdb_keys::names::LineageId(parent.into_bytes()), child,
    );
    keys.puncture(rtdb_history::frame_header::FrameAddress::birth(signed.witness.genesis.base), &ciphertext).await.unwrap();
    assert!(log.fork_birth_ciphertext().await.unwrap().is_some());
    assert_eq!(backend.fork_filter_opening(child_id).await.map(|(page, _)| page),
        Err(Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: None, inherited_through: None })));
}

#[test]
fn a_split_feed_head_carries_only_the_ordered_child_digests() {
    use prost::Message;
    use rtdb_log::scoped_head::HeadObservation;
    use rtdb_history::lineage::{fork_filter_digest};
    use rtdb_history::fork_scope::ForkScopeFilter;
    use super::pool_watch::wire_head;

    let parent = address(Db(Uuid::from_u128(1)));
    let child = address(Db(Uuid::from_u128(2)));
    let filter = ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"private split filter").unwrap();
    let digest = fork_filter_digest(&[4; 32], &filter).unwrap();
    let observed = HeadObservation::from_parts(logkeeper_contract::Versioned {
        version: logkeeper_contract::HeadVersion(3),
        pool: parent.pool.clone(),
        value: Head::End {
            end: Lsn(4), root: None, chain: [0; 32], basis: RootBasis::Empty, last_masking: Lsn(0),
            cause: logkeeper_contract::EndCause::Split { successors: vec![(child, digest)] },
        },
        annex: Bytes::new(),
    }, rtdb_value::coord::WriterEpoch(2), logkeeper_contract::HeadVersion(3), RecordedCut::parked(Some(40), [7; 32]));
    let entry = wire_head(&observed, &parent, &Bytes::copy_from_slice(&parent.db.0.to_be_bytes())).unwrap();
    let encoded = entry.encode_to_vec();
    let clear = b"private split filter";
    assert!(!encoded.windows(clear.len()).any(|window| window == clear));
    let Some(proto::pool_watch_head::Head::Ended(ended)) = entry.head else { panic!("expected an ended head") };
    let Some(proto::pool_watch_ended::Cause::Split(split)) = ended.cause else { panic!("expected a split end") };
    assert_eq!(split.successors[0].child.as_ref().unwrap().filter_digest.as_ref(), digest.as_slice());
}

#[tokio::test]
async fn pool_watch_round_trips_a_terminal_head_with_its_segment_genesis() {
    use super::pool_watch::{cursor_head, wire_head};
    use logkeeper_contract::{EndCause, Ending, HeadVersion};
    use rtdb_log::scoped_head::HeadObservation;

    let fixture = Fixture::new();
    let database = fixture.create("orders", 1).await;
    let db = address(database);
    let head = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db, HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_head();
    let end = Next::End(Ending::Terminal { expected_end: Lsn(0), memo: Bytes::new() });
    let read_log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(database.0);
    let ended = read_log.seal_terminal_at(head.version, end, Bytes::from(serde_json::json!({"predecessor": head.version.0}).to_string())).await.unwrap().into_head();
    let expected = ended.value.clone();
    let observation = HeadObservation::from_parts(ended.clone(), rtdb_value::coord::WriterEpoch(head.version.0), ended.version, RecordedCut::default());
    let id = Bytes::copy_from_slice(database.0.as_bytes());
    let cursor = proto::PoolWatchDatabaseCursor {
        database_id: id.clone(), head: Some(wire_head(&observation, &db, &id).unwrap()), ..Default::default()
    };
    let verifier = fixture.heads.access.feed_verifier("pool").await.unwrap().unwrap();
    assert_eq!(cursor_head(&verifier, &db, &cursor).unwrap(), Some(expected));
}

#[tokio::test]
async fn pool_watch_preserves_the_selected_held_batch_and_refuses_a_missing_exact_seal() {
    use super::pool_watch::{cursor_head, wire_head};
    use logkeeper_contract::{HeadVersion, SealEnvelope};
    use rtdb_log::scoped_head::HeadObservation;

    let fixture = Fixture::new();
    let database = fixture.create("orders", 1).await;
    let db = address(database);
    let (hot, writer) = fixture.log.seal(SealEnvelope::new(
        &db, HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None },
    )).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let record = evidence_record(writer.segment().id, &35i64.to_be_bytes());
    writer.send(Lsn(1), vec![record]).unwrap().await.unwrap();
    let batch = writer.committed_seal(Lsn(1)).unwrap();
    let mut held = Vec::new();
    batch.put(&mut held);
    let selected = Bytes::from(serde_json::json!({"predecessor": hot.version.0, "held": held}).to_string());
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(database.0);
    let ended = log.seal_held_terminal_at(hot.version, batch, selected).await.unwrap().into_head();
    let observed = HeadObservation::from_parts(ended.clone(), rtdb_value::coord::WriterEpoch(hot.version.0), ended.version, RecordedCut::default());
    let id = Bytes::copy_from_slice(database.0.as_bytes());
    let mut cursor = proto::PoolWatchDatabaseCursor {
        database_id: id.clone(), head: Some(wire_head(&observed, &db, &id).unwrap()), ..Default::default()
    };
    let verifier = fixture.heads.access.feed_verifier("pool").await.unwrap().unwrap();
    assert_eq!(cursor_head(&verifier, &db, &cursor).unwrap(), Some(ended.value));
    for kind in [proto::SealKind::Covering as i32, i32::MAX] {
        let mut changed = cursor.clone();
        let Some(proto::pool_watch_head::Head::Ended(end)) = &mut changed.head.as_mut().unwrap().head else { panic!() };
        let Some(proto::pool_watch_ended::Cause::Terminal(terminal)) = &mut end.cause else { panic!() };
        terminal.last_segment.as_mut().unwrap().kind = kind;
        assert!(cursor_head(&verifier, &db, &changed).is_err());
    }
    let Some(proto::pool_watch_head::Head::Ended(end)) = &mut cursor.head.as_mut().unwrap().head else { panic!() };
    let Some(proto::pool_watch_ended::Cause::Terminal(terminal)) = &mut end.cause else { panic!() };
    let evidence = terminal.last_segment.as_mut().unwrap();
    assert_eq!(evidence.kind(), proto::SealKind::Exact);
    evidence.seal = Bytes::new();
    assert!(cursor_head(&verifier, &db, &cursor).is_err());
}

#[tokio::test]
async fn the_root_set_is_answered_to_any_caller_and_carries_only_public_verification_material() {
    use rtdb_cell_records::grant_roots::GrantRoots;
    use rtdb_trust::access::{ASSIGNMENT_ROOT, AssignmentRoot};
    use rtdb_trust::capability::{PoolSigner, RootCeiling, RootRule, RootVersions};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let grants = GrantRoots::new(store, Cell::new("cell"));
    grants.install_test_epoch().await.unwrap();
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    let signer = PoolSigner::new(1, &[1; 32]);
    let assignment = AssignmentRoot::new(PoolSigner::new(1, &[9; 32]).slot().key().clone());
    grants.activate_signer(&Pool::new("pool"), 1, &SeedCustody(1), std::future::ready(Ok(()))).await.unwrap();
    grants.genesis(&assignment).await.unwrap();
    watch.roots.roots_rotated(RootVersions { cell: 1, signer: 1 });
    watch.roots.for_version(RootVersions { cell: 1, signer: 1 }).await.unwrap();

    let pool = Pool::new("pool");
    let set = fixture.heads.grant_roots(&pool).unwrap();
    assert_eq!(set.version, 1, "the cell root set version a chain under the assignment root names");
    let ids: Vec<_> = set.roots.iter().map(|root| root.root_id.as_str()).collect();
    assert_eq!(ids, ["pool-signer", ASSIGNMENT_ROOT]);
    assert_eq!(set.roots[0].version, 1);
    assert_eq!(serde_json::from_slice::<RootRule>(&set.roots[0].rule).unwrap(), signer.slot().rule());
    let signer_ceiling = RootCeiling {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::only(rtdb_domain::names::PoolName::try_from(pool.as_str().to_owned()).unwrap()),
        coverage: rtdb_trust::capability::Coverage::Cell,
        rights: PoolSigner::RIGHTS,
    };
    assert_eq!(serde_json::from_slice::<RootCeiling>(&set.roots[0].maximum_scope).unwrap(), signer_ceiling);
    assert_eq!(set.roots[1].version, 1);
    assert_eq!(serde_json::from_slice::<RootRule>(&set.roots[1].rule).unwrap(), RootRule::Single { key: assignment.key().clone() });
    assert_eq!(serde_json::from_slice::<RootCeiling>(&set.roots[1].maximum_scope).unwrap(), AssignmentRoot::ceiling());

    for root in &set.roots {
        let rule: serde_json::Value = serde_json::from_slice(&root.rule).unwrap();
        assert!(rule.as_object().unwrap().keys().all(|field| ["kind", "key", "k", "keys"].contains(&field.as_str())), "{rule}");
        let scope: serde_json::Value = serde_json::from_slice(&root.maximum_scope).unwrap();
        assert!(scope.as_object().unwrap().keys().all(|field| ["pool_ceiling", "coverage", "rights"].contains(&field.as_str())), "{scope}");
    }
    let encoded = set.encode_to_vec();
    for seed in [[1u8; 32], [9u8; 32]] {
        assert!(!encoded.windows(32).any(|window| window == seed), "no signing seed is answered");
    }

    assert_eq!(fixture.heads.grant_roots(&Pool::new("elsewhere")), Err(Reason::Forbidden(Empty {})),
        "a node answers its own pool's set only");
    watch.roots.roots_rotated(RootVersions { cell: 2, signer: 1 });
    assert!(fixture.heads.grant_roots(&pool).is_err(), "a superseded set is never answered");
}

#[tokio::test]
async fn a_crash_after_recording_the_restore_releases_only_the_saved_successor_on_retry() {
    private_restore_retry().await;
}


async fn private_restore_retry() {
    use logkeeper::{Condition, RegisterError, Objects, Tag};
    use logkeeper_contract::{BoxFuture, HeadVersion, Refusal};
    use rtdb_fold_persisted::durable_roots::ColdImage;
    use rtdb_writer::recovery::Won;
    use rtdb_log::{DatabaseLog, scoped_head::decode_head_record};
    use rtdb_value::coord::TerminalCut;
    use crate::cell::test_support::hosted_cell::HostedCell;
    use rtdb_history::lineage::restore::RestoreScopeChange;
    use rtdb_value::timestamp::Timestamp;
    use std::sync::{Mutex, atomic::{AtomicI64, Ordering}};

    #[derive(Default)]
    struct PausePublication {
        inner: MemoryRegisters,
        after: Mutex<Option<HeadVersion>>,
    }

    impl Objects for PausePublication {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
            self.inner.get(key)
        }

        fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
            Box::pin(async move {
                if let Some(head) = decode_head_record(&bytes).filter(|head| matches!(head.head, Head::Cold(..))) {
                    let mut after = self.after.lock().unwrap();
                    if after.is_some_and(|predecessor| head.version > predecessor) {
                        after.take();
                        return Err(RegisterError::Busy);
                    }
                }
                self.inner.put_if(key, bytes, condition).await
            })
        }
    }

    let store = Arc::new(PausePublication::default());
    let db = Uuid::from_u128(42);
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(db).await;
    let storage = cell.storage().clone();
    let memory = MemoryKeepers::new(3, 3, Q.as_millis() as u64).in_cell(cell_id()).unwrap();
    let scope = Scope { cell: cell_id(), pool: pool_id() };
    let keys = Arc::new(MemorySegmentKeys::new());
    memory.read_keys(keys.copies());
    let connect = |node| {
        let registers = Arc::new(ScopedHeadRegisters::new(store.clone()).with_frame_facts(&rtdb_history::frame_facts::AlignedFacts));
        let roots = storage.parent_roots();
        let log = Arc::new(Log::new(
            memory.port([node; 32], NodeId(u128::from(node)), cell_id(), pool_id()),
            registers.clone(), keys.clone(), KeeperSet::new(memory.members()), cell_id(), pool_id(),
            LogConfig::new(Q), memory.identities(), roots,
            rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap());
        registers.bind_log(&log, scope.clone(), None).unwrap();
        let limits = rtdb_log::CellLimits::from_quiet_ms(Q.as_millis() as u64, 64 << 20, 1 << 20);
        PoolLog::new(log, memory.identities(), limits, scope.clone()).with_scoped_heads(registers).database(db)
    };
    let log: DatabaseLog = connect(1);
    let registers = log.scoped_heads().unwrap();
    let birth = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    let cold = log.heads().birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, birth.root.clone())).await.unwrap();
    let (hot, writer) = log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.db, cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let database = storage.writer_database(db).await.unwrap();
    database.open_writer(Won {
        log: log.clone(), writer: writer.unwrap(), version: hot.version, root: birth, tail: Vec::new(),
    }).await.unwrap();
    let scope_epoch = database.adapter_writer().await.unwrap().epoch;
    let table = rtdb_typed::model::TableName::new("app", "rows").unwrap();
    let order = |key: u8, mutation| rtdb_typed::submit::Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(db.into_bytes())).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([key.max(1); 16]).unwrap(), guards: Vec::new(), ops: vec![mutation], alternative: None, within: None,
    };
    let define = rtdb_typed::submit::Mutation::Define(rtdb_typed::model::TableDef {
        table: table.clone(),
        columns: vec![rtdb_typed::model::ColumnDef {
            name: "v".to_owned(), ty: rtdb_typed::model::ColumnType::Utf8, nullable: true, backfill: None,
        }],
        indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None,
        domain: None,
    });
    let (retained, _) = database.adapter_submit(scope_epoch, [1; 32], order(1, define),
        None, DecisionScope::unrestricted()).await.unwrap();
    assert!(matches!(retained.adapter, Some(rtdb_typed::submit::Evidence::Applied { .. })));
    let (covered, _) = database.retained_root(None).await.unwrap();
    assert!(covered >= retained.basis.position());
    let put = rtdb_typed::submit::Mutation::Put {
        table,
        row: rtdb_typed::submit::PutRow {
            bound_debits: Default::default(),
            id: b"k".to_vec(), place: b"public".to_vec(), units: Default::default(),
            valid_from: None, valid_to: None, expires: None,
            columns: [("v".to_owned(), rtdb_typed::submit::Term::Value(rtdb_typed::model::Value::Utf8("undone".to_owned())))].into(),
        },
    };
    let (undone, _) = database.adapter_submit(scope_epoch, [1; 32], order(2, put),
        None, DecisionScope::unrestricted()).await.unwrap();
    assert!(matches!(undone.adapter, Some(rtdb_typed::submit::Evidence::Applied { .. })));
    assert!(undone.basis.position() > retained.basis.position());
    let to = TerminalCut { position: retained.basis.position(), time_micros: Some(retained.system_time.0) };
    let parked = database.park_cold().await.unwrap();
    let predecessor = database.seal_parked(parked).await.unwrap();
    let observed = log.observe_head().await.unwrap();
    assert_eq!(observed.head, predecessor);
    let retry = [7; 32];
    let change = RestoreScopeChange {
        database: db.into_bytes(), retry_digest: retry, kept_database: None,
        predecessor_epoch: observed.writer_epoch.0, successor_epoch: predecessor.version.0 + 1,
        pool: pool_id().name.as_str().into(), cell: cell_id().as_str().into(), cut_time_micros: to.time_micros, proof: None,
    };
    *store.after.lock().unwrap() = Some(predecessor.version);
    let restorer = storage.reader_database(db).await.unwrap();
    let failed = restorer.restore_cold_cut(&log, to, predecessor.version, change.clone(), None, None).await.unwrap_err();
    assert!(store.after.lock().unwrap().is_none(), "the restore failed before publication: {failed:?}");
    drop(restorer);
    assert_eq!(log.head_with_epoch().await, Err(Refusal::Busy));
    let (_, prepared, _) = registers.restore_state(&log.db, retry, change.predecessor_epoch).await.unwrap().unwrap();
    assert!(prepared.version > predecessor.version && matches!(prepared.value, Head::Cold(_)));

    let other = connect(2);
    let restarted = storage.reader_database(db).await.unwrap();
    // The receipt is stored already. No head shows the restore yet, so the receipt alone answers nothing.
    let hidden = restarted.recorded_restore(other.clone(), retry).await.unwrap_err();
    assert!(hidden.prior_use_unknown());
    let (published, replayed) = restarted.restore_cold_cut(&other, to, predecessor.version, change.clone(), None, None).await.unwrap();
    let saved = restarted.recorded_restore(other.clone(), retry).await.unwrap().expect("the head shows the restore");
    assert_eq!(replayed, Some(saved.clone()));
    assert_eq!(saved.restore.at, prepared.value.recorded().0);
    assert_eq!(published, prepared);
    let observed = other.observe_head().await.unwrap();
    assert_eq!((observed.head, observed.writer_epoch.0), (published, change.successor_epoch));
    assert_eq!(observed.cut, RecordedCut::parked(to.time_micros, saved.marker.frame_digest));
    let marker = WriterSeal::decode(&saved.marker.sealed).unwrap();
    assert_eq!(marker.genesis.base.0, saved.restore.at);
    assert!(VerifiedSeal::verify(&marker.genesis, &marker.seal.unwrap()).unwrap().holds(Lsn(saved.restore.at)));
    assert_eq!(saved.restore.position, to.position);
    assert_eq!(marker.seal.unwrap().previous_last, predecessor.value.recorded());

}

#[tokio::test]
async fn pool_watch_checks_each_entries_signature_against_the_returned_genesis() {
    use rtdb_pool_feed::SealStep;
    use super::pool_watch::{seal_step, wire_head};

    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let address = address(db);
    let sealed = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap();
    let (versioned, writer) = sealed.into_parts();
    let genesis = Arc::new(versioned.value.segment().unwrap().genesis);
    let writer = writer.unwrap();
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &35i64.to_be_bytes())]).unwrap().await.unwrap();
    let segment = logkeeper_contract::SegmentRef::new(genesis.as_ref().clone());
    let seal = fixture.log.seal_holding(&segment, Lsn(1)).await.unwrap();
    let pool = Pool::new("pool");
    let verifier = fixture.heads.access.feed_verifier(pool.as_str()).await.unwrap().unwrap();
    let observed = verifier.current_head(&address).await.unwrap();
    let id = Bytes::copy_from_slice(db.0.as_bytes());
    let cursor = proto::PoolWatchDatabaseCursor {
        database_id: id.clone(), head: Some(wire_head(&observed, &address, &id).unwrap()), ..Default::default()
    };
    let feed_key: Bytes = genesis.feed_key.clone().into();
    assert_eq!(seal_step(&verifier, &cursor, &feed_key, &genesis, &seal).await, Ok(SealStep::Advance));
    let consumed = proto::PoolWatchDatabaseCursor {
        last: Some(crate::protocol::seal_evidence::seal_evidence(&genesis, Some(&seal), proto::SealKind::Covering)),
        ..cursor.clone()
    };
    assert_eq!(seal_step(&verifier, &consumed, &feed_key, &genesis, &seal).await, Ok(SealStep::Duplicate));
    let mut bad_seal = seal;
    bad_seal.chain[3] ^= 1;
    let bad_cursor = proto::PoolWatchDatabaseCursor {
        last: Some(crate::protocol::seal_evidence::seal_evidence(&genesis, Some(&bad_seal), proto::SealKind::Covering)),
        ..cursor.clone()
    };
    assert_eq!(seal_step(&verifier, &bad_cursor, &feed_key, &genesis, &seal).await, Err(Reason::IncompleteHistory(Empty {})));
    assert_eq!(seal_step(&verifier, &cursor, &feed_key, &genesis, &bad_seal).await, Err(Reason::IncompleteHistory(Empty {})));
    assert_eq!(seal_step(&verifier, &cursor, b"elsewhere", &genesis, &seal).await, Err(Reason::IncompleteHistory(Empty {})));
}

#[tokio::test]
async fn pool_watch_waits_for_the_fenced_end_of_a_roll() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let address = address(db);
    let (previous, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = previous.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=2 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let before = fixture.log.seal_holding(&segment, Lsn(1)).await.unwrap();
    let final_seal = fixture.log.seal_holding(&segment, Lsn(2)).await.unwrap();
    let (next, _) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, previous.version, Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();

    let verifier = fixture.heads.access.feed_verifier("pool").await.unwrap().unwrap();
    let held = |seal| Some(VerifiedSeal::verify(&segment.genesis, &seal).unwrap());
    assert!(!verifier.links_head(Some(previous.value.clone()), None, &next.value, false).unwrap());
    assert!(!verifier.links_head(Some(previous.value.clone()), held(before), &next.value, false).unwrap());
    assert!(verifier.links_head(Some(previous.value), held(final_seal), &next.value, false).unwrap());
}

#[tokio::test]
async fn seals_after_pages_from_the_archive_into_the_live_segment_and_refuses_a_retired_anchor() {
    use rtdb_cell_records::seal_history::{HistoryStart, SealHistory};
    use rtdb_reclaim_ledger::{seal_archive::Archive, seal_archive::SegmentRange};
    use rtdb_log::restorable_floor::RestorableFloor;

    let store = rtdb_unit_store::memory::writer_for(Uuid::from_u128(1));
    let fixture = Fixture::with_collaborators(CellHeadsCollaborators {
        seal_history: Some(SealHistory::new(store.clone(), "domain".into())), ..Default::default()
    });
    let db = fixture.create("orders", 1).await;
    let db_address = address(db);
    let pool = Pool::new("pool");
    let archive = Archive::new(store.as_ref(), "domain", db.0, logkeeper_contract::Replication::Standard);

    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let first = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1..=2 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let old = fixture.log.seals_after(&first, Lsn(0), first.genesis.last_allowed, 2).await.unwrap();
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, hot.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let second = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 3_u64..=4 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }

    let openings = (1_u64..=2).map(|at| {
        let record = evidence_record(first.id, &at.to_be_bytes());
        rtdb_log::segment_log::commitment::StoredFrame::decode(&record.bytes).unwrap().opening
    }).collect::<Vec<_>>();
    let packed = rtdb_log::seal_pack::encode(&first.genesis, &old, &openings, logkeeper_contract::Replication::Standard).unwrap();
    assert!(!packed.windows(32).any(|window| window == [6; 32]));
    assert!(!packed.windows(b"fixture ciphertext".len()).any(|window| window == b"fixture ciphertext"));
    let packed = archive.keep(store.as_ref(), SegmentRange { first: Lsn(1), last: Lsn(2), segment: first.id.0 }, packed).await.unwrap();
    assert!(archive.cut(Lsn(1)).await.unwrap().is_none());
    archive.publish(packed).await.unwrap();
    let log = fixture.logs.of(&pool).await.unwrap().database(db.0);
    let history = SealHistory::new(store.clone(), "domain".into());
    let anchor = WriterSeal { genesis: first.genesis, seal: Some(old[0]) };
    let page = history.page(&log, HistoryStart::After(anchor.clone()), Lsn(4), 2).await.unwrap();
    assert_eq!(page.iter().map(|entry| entry.witness().seal.unwrap().last).collect::<Vec<_>>(), [Lsn(2), Lsn(3)]);
    assert_eq!(page[1].witness().genesis, second.genesis);
    let end = history.page(&log, HistoryStart::After(page[1].witness().clone()), Lsn(4), 2).await.unwrap();
    assert_eq!(end[0].witness().seal.unwrap().last, Lsn(4));

    let mut bad = anchor.clone();
    bad.seal.as_mut().unwrap().chain[0] ^= 1;
    assert!(matches!(history.page(&log, HistoryStart::After(bad), Lsn(4), 2).await, Err(rtdb_cell_records::seal_history::HistoryError::Discontinuous)));

    use proto::seals_after_request::Start;
    let id = query(db).database_id;
    let request = proto::SealsAfterRequest {
        database_id: id.clone(), start: Some(Start::After(seal_evidence(&anchor.genesis, anchor.seal.as_ref(), proto::SealKind::Exact))),
        through: Some(proto::Cut { database_id: id.clone(), position: Some(4), time_micros: None }),
        writer_epoch: None,
    };
    let denied = fixture.heads.clone().bind(reader(&["other"]).await, None);
    assert_eq!(denied.seals_after(request.clone().try_into().unwrap()).await.map(|(page, _)| page), Err(gone(GoneCause::Unspecified)));
    let reader = fixture.heads.clone().bind(reader(&["orders"]).await, None);
    let reply = reader.seals_after(request.clone().try_into().unwrap()).await.unwrap().0;
    assert_eq!(reply.entries.len(), 3);
    assert!(reply.continuation.is_none());
    for (at, entry) in (2..=4).zip(reply.entries.iter()) {
        let header = crate::protocol::seal_evidence::verify_frame(
            &entry.frames[0], entry.sealed.as_ref().unwrap(), Lsn(at),
        ).unwrap();
        let rtdb_history::frame_header::FrameHeader::Continuing(header) = &header.opening().header else { panic!("continuing frame") };
        assert_eq!(header.system_time(), Some(rtdb_value::timestamp::Timestamp(at as i64)));
    }

    let from_genesis = |genesis: &logkeeper_contract::SegmentGenesis| proto::SealsAfterRequest {
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::copy_from_slice(&genesis.id().0.to_be_bytes()),
            chain_base: Bytes::copy_from_slice(&chain_base(genesis.id())),
            position: genesis.predecessor_end().0,
        })),
        ..request.clone()
    };
    for (genesis, first, len) in [(&anchor.genesis, Lsn(1), 4), (&second.genesis, Lsn(3), 2)] {
        let page = reader.seals_after(from_genesis(genesis).try_into().unwrap()).await.unwrap().0;
        assert_eq!(page.entries.len(), len);
        let (held, seal) = decode(page.entries[0].sealed.as_ref().unwrap(), None).unwrap();
        let seal = seal.unwrap();
        assert_eq!(&held, genesis);
        assert_eq!(seal.last, first);
        assert_eq!(seal.previous_last, genesis.predecessor_end());
        assert_eq!(seal.previous, chain_base(genesis.id()));
    }

    let foreign = fixture.create("foreign", 8).await;
    let (other, _) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address(foreign), logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let foreign = other.value.segment().unwrap().genesis;
    assert_eq!(reader.seals_after(from_genesis(&foreign).try_into().unwrap()).await.map(|(page, _)| page), Err(Reason::IncompleteHistory(Empty {})));
    let mut wrong_base = from_genesis(&anchor.genesis);
    if let Some(Start::Genesis(genesis)) = &mut wrong_base.start {
        genesis.chain_base = Bytes::from_static(&[0; 32]);
    }
    assert_eq!(reader.seals_after(wrong_base.try_into().unwrap()).await.map(|(page, _)| page), Err(Reason::IncompleteHistory(Empty {})));

    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 2, time_micros: Some(2) }, logkeeper_contract::Lsn(2)).await.unwrap();
    assert_eq!(reader.seals_after(from_genesis(&anchor.genesis).try_into().unwrap()).await.map(|(page, _)| page), Err(Reason::CutRetired(proto::refusal::CutRetired {
        cut: Some(proto::Cut { database_id: id.clone(), position: Some(2), time_micros: None }),
    })));
    assert_eq!(reader.seals_after(request.try_into().unwrap()).await.map(|(page, _)| page), Err(Reason::CutRetired(proto::refusal::CutRetired {
        cut: Some(proto::Cut { database_id: id, position: Some(2), time_micros: None }),
    })));
}

/// A reader the pool's signer admits on `db` alone.
async fn database_reader(fixture: &Fixture, store: rtdb_blob::RegisterSpace, db: Db) -> Arc<Principal> {
    database_reader_as(fixture, store, db, rtdb_auth::ChainBearer::KeyOnly).await
}

/// [`database_reader`] with `bearer` behind its chain.
async fn database_reader_as(
    fixture: &Fixture, store: rtdb_blob::RegisterSpace, db: Db, bearer: rtdb_auth::ChainBearer,
) -> Arc<Principal> {
    use rtdb_domain::names::{CellName, PoolName};

    let signer = rtdb_trust::capability::PoolSigner::new(1, &[1; 32]);
    rtdb_cell_records::grant_roots::GrantRoots::new(store, Cell::new("cell")).activate_signer(&Pool::new("pool"), 1, &SeedCustody(1), std::future::ready(Ok(()))).await.unwrap();
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 0, signer: 1 }).await.unwrap();
    let birth_key = fixture.heads.access.birth_feed_key(db.0).await.unwrap().unwrap();
    let chain = signer.issue(
        &CellName::try_from("cell".to_owned()).unwrap(),
        &PoolName::try_from("pool".to_owned()).unwrap(),
        *db.0.as_bytes(),
        birth_key,
        rtdb_crypto::KeyDigest::from([7; 32]),
        rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros()),
    ).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    auth.admit_capability_chain(
        &chain.encode_cbor(),
        rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        bearer,
        &watch.roots,
        watch.wall.now(),
    ).unwrap()
}

/// What a cursor that fits nothing here answers.
fn start_again() -> Reason {
    use proto::refusal::{InvalidRequest, Remedy, remedy::{Cause, Repeat}};

    Reason::InvalidRequest(InvalidRequest { remedy: Some(Remedy {
        repeat: Repeat::WithOtherValues.into(), cause: Cause::CursorUnusable.into(), ..Default::default()
    }), ..Default::default() })
}

fn subscribe_after(db: Db, position: u64, resume_cursor: Bytes) -> proto::SubscribeRequest {
    let database_id = Bytes::copy_from_slice(db.0.as_bytes());
    proto::SubscribeRequest {
        database_id: database_id.clone(), from: Some(proto::Cut { database_id, position: Some(position), time_micros: None }),
        resume_cursor, ..Default::default()
    }
}

#[tokio::test]
async fn a_subscription_reports_a_commit_made_between_its_starting_cut_and_its_first_feed_read() {
    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(EmptyAdvanceSource::default());
    let fixture = Fixture::with_advance_source(DueStore::new(store.clone()), None, source.clone());
    let db = fixture.create("orders", 29).await;
    let writer = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address(db), logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts().1.unwrap();
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &1u64.to_be_bytes())]).unwrap().await.unwrap();
    let backend = Arc::clone(&fixture.heads).bind(database_reader(&fixture, store, db).await, None);

    let mut subscription = backend.subscribe(subscribe_after(db, 0, Bytes::new()), MemoryBudget::new(32 << 20)).await.unwrap();
    let (event, _) = subscription.next().await.unwrap().unwrap();
    let Some(proto::subscription_event::Event::Changed(changed)) = event.event else { panic!("expected a change") };
    assert_eq!(changed.through.unwrap().position.unwrap(), 1);
    assert!(!event.resume_cursor.is_empty());

    for (cut, cursor) in [(0, event.resume_cursor.clone()), (1, Bytes::from_static(&[0xff]))] {
        let Err(refused) = backend.subscribe(subscribe_after(db, cut, cursor), MemoryBudget::new(32 << 20)).await else {
            panic!("the cursor does not fit the cut")
        };
        assert_eq!(crate::protocol::watch_subscription_refusal(&refused), start_again());
    }
    let mut resumed = backend.subscribe(subscribe_after(db, 1, event.resume_cursor), MemoryBudget::new(32 << 20)).await.unwrap();
    let mut caught_up = backend.subscribe(subscribe_after(db, 1, Bytes::new()), MemoryBudget::new(32 << 20)).await.unwrap();
    for quiet in [&mut subscription, &mut resumed, &mut caught_up] {
        assert!(tokio::time::timeout(std::time::Duration::from_millis(200), quiet.next()).await.is_err());
    }
}

#[tokio::test]
async fn an_account_withdrawn_during_a_subscription_gets_no_further_page() {
    use rtdb_auth::test_issuer::{IssuerAnswer, TestIssuer};

    for (then, released) in [(IssuerAnswer::Vouches, true), (IssuerAnswer::Refuses, false)] {
        let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
        let source = Arc::new(EmptyAdvanceSource::default());
        let fixture = Fixture::with_advance_source(DueStore::new(store.clone()), None, source);
        let db = fixture.create("orders", 29).await;
        let writer = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address(db), logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
            .await.unwrap().into_parts().1.unwrap();
        writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &1u64.to_be_bytes())]).unwrap().await.unwrap();
        let age = Duration::from_secs(1);
        let (issuer, account) = TestIssuer::login(rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), age).await;
        let bearer = rtdb_auth::ChainBearer::Account(account.proved_account().unwrap());
        let backend = Arc::clone(&fixture.heads).bind(database_reader_as(&fixture, store, db, bearer).await, None);
        let mut subscription = backend.subscribe(subscribe_after(db, 0, Bytes::new()), MemoryBudget::new(32 << 20)).await.unwrap();

        issuer.answers(IssuerAnswer::Silent);
        tokio::time::sleep(age + Duration::from_millis(100)).await;
        assert!(tokio::time::timeout(Duration::from_millis(500), subscription.next()).await.is_err(), "the ready page stays here");
        issuer.answers(then);
        let told = tokio::time::timeout(Duration::from_secs(10), subscription.next()).await.unwrap().unwrap();
        if released {
            assert!(matches!(told.unwrap().0.event, Some(proto::subscription_event::Event::Changed(_))));
        } else {
            assert_eq!(told.err(), Some(Reason::Forbidden(Empty {})));
        }
    }
}

#[tokio::test]
async fn a_subscription_to_a_database_that_already_ended_reports_the_end() {
    use logkeeper_contract::{Ending, HeadVersion, SealEnvelope};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(EmptyAdvanceSource::default());
    let fixture = Fixture::with_advance_source(DueStore::new(store.clone()), None, source);
    let db = fixture.create("orders", 29).await;
    let head = fixture.log.seal(SealEnvelope::new(&address(db), HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_head();
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    log.seal_terminal_at(
        head.version, Next::End(Ending::Terminal { expected_end: Lsn(0), memo: Bytes::new() }),
        Bytes::from(serde_json::json!({"predecessor": head.version.0}).to_string()),
    ).await.unwrap();
    let backend = Arc::clone(&fixture.heads).bind(database_reader(&fixture, store, db).await, None);

    let mut subscription = backend.subscribe(subscribe_after(db, 0, Bytes::new()), MemoryBudget::new(32 << 20)).await.unwrap();
    let (event, _) = subscription.next().await.unwrap().unwrap();
    assert!(matches!(event.event, Some(proto::subscription_event::Event::Ended(_))));
    assert!(subscription.next().await.is_none());
}

#[test]
fn a_subscription_reads_the_feed_after_every_wait_including_one_that_elapsed() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    det.block_on(async move {
    use std::sync::atomic::Ordering;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(EmptyAdvanceSource::default());
    let fixture = Fixture::with_advance_source(DueStore::new(store.clone()), None, source.clone());
    let db = fixture.create("idle", 29).await;
    let backend = Arc::clone(&fixture.heads).bind(database_reader(&fixture, store, db).await, None);
    let mut subscription = backend.subscribe(subscribe_after(db, 0, Bytes::new()), MemoryBudget::new(32 << 20)).await.unwrap();
    let next = subscription.next();
    tokio::pin!(next);
    assert!(futures::poll!(&mut next).is_pending());
    assert_eq!(source.reads.load(Ordering::Relaxed), 1);
    assert_eq!(source.waits.load(Ordering::Relaxed), 1);

    source.elapsed.notify_one();
    assert!(futures::poll!(&mut next).is_pending());
    assert_eq!(source.reads.load(Ordering::Relaxed), 2);
    assert_eq!(source.waits.load(Ordering::Relaxed), 2);

    source.advance.notify_one();
    assert!(futures::poll!(&mut next).is_pending());
    assert_eq!(source.reads.load(Ordering::Relaxed), 3);
    assert_eq!(source.waits.load(Ordering::Relaxed), 3);
    });
}

#[tokio::test]
async fn pool_watch_refuses_a_database_reader_before_any_log_reads() {
    let fixture = Fixture::new();
    fixture.create("idle", 28).await;
    fixture.take();
    let principal = reader(&["idle"]).await;

    let backend = fixture.heads.clone().bind(principal, None);
    let selection = proto::PoolWatchRequest {
        owner_counters: false,
        pool: "pool".into(), intervals: vec![proto::FeedKeyInterval { start: Bytes::new(), end: None }],
        ..Default::default()
    };
    let answer = backend.pool_watch(selection.clone().try_into().unwrap()).await.map(|(page, _)| page.split().0);
    assert_eq!(answer, Err(Reason::Forbidden(Empty {})));
    let sampled = proto::PoolWatchPosition {
        cell: "cell".into(), pool: selection.pool.clone(), intervals: selection.intervals.clone(),
        feed_position: rtdb_pool_feed::FeedPosition::default().encode().unwrap().into(), ..Default::default()
    };
    let replay = proto::PoolHeadReplayRequest {
        pool: selection.pool.clone(),
        interval: selection.intervals.first().cloned(),
        after: Some(sampled.clone()),
        through: Some(sampled),
        ..Default::default()
    };
    assert_eq!(backend.pool_head_replay(replay.try_into().unwrap()).await.map(|(page, _)| page), Err(Reason::Forbidden(Empty {})));
    assert!(matches!(backend.subscribe_feed(selection.try_into().unwrap(), MemoryBudget::new(32 << 20)).await, Err(Reason::Forbidden(_))));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::new()));
}

#[test]
fn pool_feed_resumes_a_sampled_position_and_reads_on_a_range_signal() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    det.block_on(async move {
    use rtdb_cell_records::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_trust::{
        capability::{Chain, Coverage, DUE_TICKET_MICROS, Leaf, RootCeiling, RootRef, RootRule, RootTransition},
        rights::{Right, RightSet},
    };
    use rtdb_value::{key_range::KeyRange};
    use rtdb_domain::{names::{CellName, RootId}};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let roots = GrantRoots::new(store, Cell::new("cell"));
    roots.install_test_epoch().await.unwrap();
    let pool = Pool::new("pool");
    let key = NodeKey::generate().unwrap();
    let coverage = Coverage::KeyRanges { ranges: vec![KeyRange::bounded(b"a".to_vec(), b"b".to_vec()).unwrap()] };
    let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
    let root_id = RootId::try_from("range-reader".to_owned()).unwrap();
    roots.apply(1, RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: coverage.clone(), rights },
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap() },
    }).await.unwrap();
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 0 }).await.unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let leaf = Leaf {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: cell.clone(),
        root: RootRef::Operator(root_id),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: KeyDigest::from([7; 32]),
        coverage,
        rights,
        expires_at: rtdb_value::timestamp::Timestamp(now.0 + DUE_TICKET_MICROS),
        access: None,
    };
    let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
    let chain = Chain::single_leaf(cell, leaf.root.clone(), 1, signed).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    let principal = auth.admit_capability_chain(
        &chain.encode_cbor(),
        rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        rtdb_auth::ChainBearer::KeyOnly,
        &watch.roots,
        watch.wall.now(),
    ).unwrap();
    let backend = Arc::clone(&fixture.heads).bind(principal, None);
    let intervals = vec![proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) }];
    let position = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: intervals.clone(),
        writer_epoch: None,
    }.try_into().unwrap()).await.unwrap().0;
    let replay = proto::PoolHeadReplayRequest {
        pool: "pool".into(), interval: intervals.first().cloned(), through: Some(position.clone()), ..Default::default()
    };
    assert!(DecodedPoolHeadReplay::try_from(replay.clone()).is_err(), "a replay without a start answers nothing, never an empty page");
    let replay = proto::PoolHeadReplayRequest { after: Some(position.clone()), ..replay };
    let (empty, release) = backend.pool_head_replay(replay.clone().try_into().unwrap()).await.unwrap();
    let [window, _] = release.windows() else { panic!("empty replay must carry the selection window and its root freshness") };
    assert!(window.allowance <= Duration::from_micros(DUE_TICKET_MICROS as u64));
    assert_eq!(empty.from, replay.after);
    assert!(empty.changes.is_empty());
    assert_eq!(empty.remainder, Some(proto::pool_head_replay_page::Remainder::Complete(Empty {})));
    let outside = proto::FeedKeyInterval { start: Bytes::from_static(b"b"), end: Some(Bytes::from_static(b"c")) };
    assert!(DecodedPoolHeadReplay::try_from(proto::PoolHeadReplayRequest { interval: Some(outside), ..replay }).is_err());
    let mut subscription = backend.subscribe_feed(proto::PoolWatchRequest {
        owner_counters: false,
        pool: "pool".into(), intervals, position: Some(position), databases: Vec::new(),
        writer_epoch: None, follow: Vec::new(),
    }.try_into().unwrap(), MemoryBudget::new(32 << 20)).await.unwrap();
    let next = subscription.next();
    tokio::pin!(next);
    assert!(futures::poll!(&mut next).is_pending());

    roots.activate_signer(&pool, 1, &SeedCustody(1), std::future::ready(Ok(()))).await.unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 1 }).await.unwrap();
    assert_eq!(watch.roots.versions(), rtdb_trust::capability::RootVersions { cell: 1, signer: 1 });
    });
}

#[tokio::test]
async fn pool_feed_repairs_expired_keeper_range_inline_and_reports_refused_gap_as_cursor_expired() {
    use rtdb_cell_records::grant_roots::GrantRoots;
    use rtdb_pool_feed::{
        KeeperAdvance, KeeperAdvanceSource, RangeCursor, RangeId, RangePage, RangePageEnd,
        RangeRef, ReadRangeError, ReplayGap, ReplayOutcome, ReplaySpan,
    };
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_trust::{
        capability::{Chain, Coverage, DUE_TICKET_MICROS, Leaf, RootCeiling, RootRef, RootRule, RootTransition},
        rights::{Right, RightSet},
    };
    use rtdb_value::{key_range::KeyRange};
    use rtdb_domain::{names::{CellName, RootId}};
    use std::sync::{OnceLock, atomic::{AtomicBool, Ordering}};

    struct RepairSource {
        range_id: RangeId,
        refuse_replay: AtomicBool,
        live: OnceLock<KeeperAdvance>,
    }

    #[async_trait::async_trait]
    impl KeeperAdvanceSource for RepairSource {
        fn admits_replay_bounds(&self, after: &RangeCursor, through: &RangeCursor) -> bool {
            after.range_id == through.range_id && after.at <= through.at
        }

        async fn lookup(&self, _selection: &[rtdb_log::feed_key::FeedInterval]) -> std::result::Result<Vec<RangeRef>, Refusal> {
            Ok(vec![RangeRef {
                range_id: self.range_id.clone(),
                start_cursor: RangeCursor {
                    range_id: self.range_id.clone(),
                    at: 1u64.to_be_bytes().to_vec(),
                },
            }])
        }

        async fn read(&self, cursor: &RangeCursor, _limit: usize) -> std::result::Result<RangePage, ReadRangeError> {
            let seq = u64::from_be_bytes(cursor.at.as_slice().try_into().unwrap());
            if seq < 5 {
                return Err(ReadRangeError::CursorExpired {
                    keeper_floor: 5u64.to_be_bytes().to_vec(),
                });
            }
            Ok(RangePage {
                complete_through_us: Some(456),
                entries: Vec::new(),
                end: RangePageEnd::More { next_cursor: cursor.clone() },
            })
        }

        async fn replay(&self, cursor: &RangeCursor, _span: &ReplaySpan<'_>) -> std::result::Result<ReplayOutcome, ReadRangeError> {
            if self.refuse_replay.load(Ordering::Relaxed) {
                return Ok(ReplayOutcome::ReplayRefused {
                    gap: ReplayGap {
                        range: cursor.range_id.clone(),
                        from: cursor.at.clone(),
                        to: 5u64.to_be_bytes().to_vec(),
                    },
                });
            }
            let live = self.live.get().unwrap().clone();
            Ok(ReplayOutcome::Page {
                examined: 1,
                page: RangePage {
                    complete_through_us: None,
                    entries: vec![live],
                    end: RangePageEnd::More {
                        next_cursor: RangeCursor {
                            range_id: cursor.range_id.clone(),
                            at: 5u64.to_be_bytes().to_vec(),
                        },
                    },
                },
            })
        }

        async fn await_advance(&self, _cursor: &RangeCursor, bound: std::time::Duration) -> std::result::Result<rtdb_pool_feed::AdvanceWait, ReadRangeError> {
            tokio::time::sleep(bound).await;
            Ok(rtdb_pool_feed::AdvanceWait::Elapsed)
        }
    }

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let range_id = RangeId {
        interval: rtdb_log::feed_key::FeedInterval { start: b"a".to_vec(), end: Some(b"b".to_vec()) },
        birth_view: 3,
    };
    let source = Arc::new(RepairSource {
        range_id,
        refuse_replay: AtomicBool::new(false),
        live: OnceLock::new(),
    });
    let fixture = Fixture::with_advance_source(DueStore::new(store.clone()), None, source.clone());
    let db = fixture.create("orders", u128::from(b'a') << 120).await;
    let db_address = address(db);
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=4 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let held_seal = writer.committed_seal_holding(Lsn(1)).unwrap();
    let live_seal = writer.committed_seal_holding(Lsn(4)).unwrap();
    let verifier = fixture.heads.access.feed_verifier("pool").await.unwrap().unwrap();
    let observed = verifier.current_head(&db_address).await.unwrap();
    assert!(source.live.set(KeeperAdvance {
        db: db_address.clone(),
        feed_key: segment.genesis.feed_key.clone().into(),
        head_version: observed.head.version.0,
        head: observed.head.value.clone(),
        annex_bytes: observed.head.annex.clone(),
        standing: Ok(rtdb_pool_feed::FeedStanding::Serving),
        previous_fired_root: None,
        source_id: 29,
        source_seq: 5,
        seal: Some((Arc::new(segment.genesis.clone()), live_seal)),
        birth: Ok(None),
    }).is_ok());

    let database_id = query(db).database_id;
    let db_cursor = proto::PoolWatchDatabaseCursor {
        database_id: database_id.clone(),
        head: Some(super::pool_watch::wire_head(&observed, &db_address, &database_id).unwrap()),
        committed: Some(proto::Cut { database_id: database_id.clone(), position: Some(1), time_micros: Some(1) }),
        last: Some(seal_evidence(&segment.genesis, Some(&held_seal), proto::SealKind::Covering)),
    };

    let roots = GrantRoots::new(store, Cell::new("cell"));
    roots.install_test_epoch().await.unwrap();
    let pool = Pool::new("pool");
    let key = NodeKey::generate().unwrap();
    let coverage = Coverage::KeyRanges { ranges: vec![KeyRange::bounded(b"a".to_vec(), b"b".to_vec()).unwrap()] };
    let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
    let root_id = RootId::try_from("range-reader".to_owned()).unwrap();
    roots.apply(1, RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: coverage.clone(), rights },
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap() },
    }).await.unwrap();
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 0 }).await.unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let leaf = Leaf {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: cell.clone(),
        root: RootRef::Operator(root_id),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: KeyDigest::from([7; 32]),
        coverage,
        rights,
        expires_at: rtdb_value::timestamp::Timestamp(now.0 + DUE_TICKET_MICROS),
        access: None,
    };
    let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
    let chain = Chain::single_leaf(cell, leaf.root.clone(), 1, signed).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    let principal = auth.admit_capability_chain(
        &chain.encode_cbor(),
        rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        rtdb_auth::ChainBearer::KeyOnly,
        &watch.roots,
        watch.wall.now(),
    ).unwrap();
    let backend = Arc::clone(&fixture.heads).bind(principal, None);
    let interval = proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) };
    let initial = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], ..Default::default()
    }.try_into().unwrap()).await.unwrap().0;

    let watch_req = |position| proto::PoolWatchRequest {
        owner_counters: false,
        pool: "pool".into(), intervals: vec![interval.clone()], position,
        databases: vec![db_cursor.clone()], ..Default::default()
    };
    let repaired = backend.pool_watch(watch_req(Some(initial.clone())).try_into().unwrap()).await.unwrap().0.split().0;
    assert_eq!(repaired.from_feed_position, initial.feed_position, "a repaired page still starts where the reader stood");
    let [change] = repaired.changes.as_slice() else { panic!("expected inline repaired advance") };
    assert_eq!(change.database_id, database_id);
    assert_eq!(change.committed.as_ref().unwrap().position.unwrap(), 4);
    let [horizon] = repaired.shard_horizons.as_slice() else { panic!("expected one feed shard") };
    assert_eq!(horizon.complete_through_us, None, "a poll reads no head, so it passes no owner's completeness on");
    let live = change.cursor.as_ref().unwrap().last.as_ref().unwrap();
    assert!(decode(live, None).unwrap().1.unwrap().reseals(&live_seal));

    source.refuse_replay.store(true, Ordering::Relaxed);
    assert_eq!(
        backend.pool_watch(watch_req(Some(initial)).try_into().unwrap()).await.map(|(page, _)| page.split().0),
        Err(Reason::CursorExpired(proto::refusal::CursorExpired::default())),
    );
}

/// A caller told `Unauthorized` gives the database up. A read that failed must not tell it that.
#[test]
fn only_a_refusal_says_that_a_pool_does_not_admit_the_caller() {
    assert_eq!(admitted_here(Ok(7)).unwrap(), Some(7));
    assert_eq!(admitted_here::<()>(Err(Anomaly::from_code(rtdb_trust::errors::WORKLOAD_GRANT, "denied"))).unwrap(), None);
    for code in [rtdb_log::errors::REFUSED_UNAVAILABLE, rtdb_log::errors::REFUSED_BUSY, rtdb_store::errors::CODEC] {
        assert_eq!(admitted_here::<()>(Err(Anomaly::from_code(code.clone(), "unread"))).unwrap_err().code, code);
    }
}

#[tokio::test]
async fn serving_scope_reads_only_the_head_register_of_the_authorized_database() {
    let fixture = Fixture::new();
    let db = fixture.create("parked", 1).await;
    let id = query(db).database_id;
    let before = fixture.log.head(&address(db)).await.unwrap().unwrap();
    fixture.take();

    let route = Arc::clone(&fixture.heads);
    let denied = route.bind(reader(&["other"]).await, None).serving_scope(DatabaseId::from_slice(&id).unwrap()).await;
    assert_eq!(denied, Err(gone(GoneCause::Unspecified)));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::new()));

    let scope = route.bind(reader(&["parked"]).await, None).serving_scope(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    assert_eq!(scope, proto::ServingScope::placed(
        proto::ScopeRef { database_id: id, writer_epoch: before.version.0 }, "pool", "cell",
    ));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));
    let after = fixture.log.head(&address(db)).await.unwrap().unwrap();
    assert_eq!(after.version, before.version);
    assert!(matches!(after.value, Head::Cold(..)));
}

/// A caller finds an immutable lineage by id, so the directory's lineage policy must be the recorded one wherever the database serves.
#[tokio::test]
async fn the_directory_answers_the_recorded_class_across_writer_and_pool_moves() {
    let fixture = Fixture::new();
    let records = fixture.registers.control_records();
    let (cell, source, dest) = (Cell::new("cell"), Pool::new("pool"), Pool::new("dest"));
    let ledger = Db(Uuid::from_u128(52));
    records.create_named(&cell, ledger, &NamedRecord {
        birth_access: Some(rtdb_database::attached::TenantAccess::Open),
        lineage_policy: rtdb_history::lineage::LineagePolicy::Immutable, ..NamedRecord::new("journal", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    records.claim_route(&cell, "journal", &source, ledger, true).await.unwrap();
    records.put_name(&source, "journal", None, &NameRecord::bound(ledger)).await.unwrap();
    let image = rtdb_fold_persisted::durable_roots::ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    fixture.log.birth(&address(ledger), logkeeper_contract::Birth::empty(address(ledger).db, image.root)).await.unwrap();
    let data = fixture.create("orders", 51).await;
    let destinations = fixture.add_destination(&dest);
    let principal = reader(&["orders", "journal"]).await;
    let route = Arc::clone(&fixture.heads);

    for (db, name, expected) in [
        (data, "orders", proto::LineagePolicy::Mutable), (ledger, "journal", proto::LineagePolicy::Immutable),
    ] {
        let id = DatabaseId(*db.0.as_bytes());
        let answer = || async {
            let bound = Arc::clone(&route).bind(Arc::clone(&principal), None);
            let (scope, lineage_policy) = bound.scope_with_policy(id).await.unwrap();
            let opened = bound.opened_scope(id).await.unwrap();
            assert_eq!((&opened.scope, opened.lineage_policy, &opened.birth), (&scope, lineage_policy, &None));
            assert_eq!(lineage_policy, expected, "{name}");
            scope
        };
        let parked = answer().await;
        let source_log = fixture.logs.of(&source).await.unwrap().database(db.0);
        let move_id = Uuid::from_u128(53);
        source_log.fence_parked_for_move(&source_log.observe_head().await.unwrap(), move_id, Bytes::from_static(b"class move")).await.unwrap();
        let destination = destinations.database(db.0);
        destination.adopt_move_at(&source_log.observe_head().await.unwrap(), move_id).await.unwrap();
        records.put_name(&dest, name, None, &NameRecord::bound(db)).await.unwrap();
        let bound = records.name(&source, name).await.unwrap().unwrap();
        records.put_name(&source, name, Some(&bound), &NameRecord::Moved { db, pool: dest.clone() }).await.unwrap();
        records.move_route(&cell, name, &source, &dest, db).await.unwrap();
        destination.finish_move(&destination.observe_head().await.unwrap(), move_id, Bytes::new()).await.unwrap();
        let moved = answer().await;
        assert_eq!((parked.pool.as_str(), moved.pool.as_str()), ("pool", "dest"));

        let cold = destination.head().await.unwrap();
        let _writer = destination.seal(cold.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap();
        assert!(answer().await.r#ref.unwrap().writer_epoch > moved.r#ref.unwrap().writer_epoch);
    }
}

#[tokio::test]
async fn the_route_read_after_a_pool_move_shows_the_destination_and_the_next_route_generation() {
    let fixture = Fixture::new();
    let db = fixture.create("moving", 41).await;
    let id = Bytes::copy_from_slice(db.0.as_bytes());
    let (cell, source, dest) = (Cell::new("cell"), Pool::new("pool"), Pool::new("dest"));
    let destination = fixture.add_destination(&dest).database(db.0);
    let source_log = fixture.logs.of(&source).await.unwrap().database(db.0);
    let route = Arc::clone(&fixture.heads);

    assert_eq!(
        route.bind(reader(&["other"]).await, None).database_route(DatabaseId::from_slice(&id).unwrap()).await.map(|(page, _)| page),
        Err(gone(GoneCause::Unspecified)),
    );
    let before = route.bind(reader(&["moving"]).await, None).database_route(DatabaseId::from_slice(&id).unwrap()).await.unwrap().0;
    assert_eq!(before, proto::DatabaseRoute { pool: "pool".into(), route_generation: 1 });

    let move_id = Uuid::from_u128(42);
    let opened = source_log.observe_head().await.unwrap();
    source_log.fence_parked_for_move(&opened, move_id, Bytes::from_static(b"route fixture move")).await.unwrap();
    let fenced = source_log.observe_head().await.unwrap();
    destination.adopt_move_at(&fenced, move_id).await.unwrap();

    let records = fixture.registers.control_records();
    records.put_name(&dest, "moving", None, &NameRecord::bound(db)).await.unwrap();
    let bound = records.name(&source, "moving").await.unwrap().unwrap();
    records.put_name(&source, "moving", Some(&bound), &NameRecord::Moved { db, pool: dest.clone() }).await.unwrap();
    assert_eq!(
        route.bind(reader(&["moving"]).await, None).database_route(DatabaseId::from_slice(&id).unwrap()).await.map(|(page, _)| page),
        Err(Reason::Unavailable(Empty {})),
    );

    records.move_route(&cell, "moving", &source, &dest, db).await.unwrap();
    let adopted = destination.observe_head().await.unwrap();
    destination.finish_move(&adopted, move_id, Bytes::new()).await.unwrap();
    let after = route.bind(reader(&["moving"]).await, None).database_route(DatabaseId::from_slice(&id).unwrap()).await.unwrap().0;
    assert_eq!(after, proto::DatabaseRoute { pool: "dest".into(), route_generation: before.route_generation + 1 });
}

#[tokio::test]
async fn footprint_binding_storage_failure_is_unavailable_for_both_authorities() {
    use proto::retained_footprint_entry::Outcome;
    use rtdb_trust::capability::Coverage;

    let store = rtdb_store::register::RegisterStore::in_memory();
    let fixture = Fixture::with_registers(DueStore::new(store.space().clone()));
    let cell = Cell::new("cell");
    let pool = Pool::new("pool");
    let database = Db(Uuid::from_u128(60));
    let move_candidate = Db(Uuid::from_u128(61));
    let records = fixture.registers.control_records();
    records.create_named(&cell, move_candidate, &NamedRecord {
        birth_access: Some(rtdb_database::attached::TenantAccess::Open),
        ..NamedRecord::new("moving", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    records.claim_route(&cell, "moving", &pool, move_candidate, true).await.unwrap();
    for key in [records.named_key(&cell, database).unwrap(), records.name_key(&pool, "moving").unwrap()] {
        store.create(key.as_str(), Bytes::from_static(b"invalid register envelope")).await.unwrap();
    }
    let issue = route_feed_chains(&fixture, store.space().clone()).await;
    let capable = issue(Coverage::Cell, RightSet::only(Right::ReadFootprint));
    let expected = Outcome::Refusal(proto::Refusal::new(
        Reason::Unavailable(Empty {}), crate::protocol::RefusalEffect::NotApplied,
    ));
    let configured = Arc::clone(&fixture.heads).bind(footprint_reader(&["moving"]).await, None);
    let entries = configured.retained_footprint(vec![footprint_query(database)]).await.into_parts().0;
    assert_eq!(entries[0].outcome.as_ref(), Some(&expected));

    let bound = Arc::clone(&fixture.heads).bind(capable, None);
    let entries = bound.retained_footprint(vec![footprint_query(database), footprint_query(move_candidate)]).await.into_parts().0;
    assert_eq!(entries.len(), 2);
    assert!(entries.iter().all(|entry| entry.outcome.as_ref() == Some(&expected)));
}

/// What the reads of a head, of its seals, of its restores and of a sealed database refuse `bound` for `database`.
async fn directory_refusals(bound: &BoundHeads, database: DatabaseId) -> [Reason; 4] {
    let [head, seals, restores] = history_refusals(bound, database).await;
    [head, seals, restores, bound.sealed_read_scope(database.uuid()).await.map(drop).unwrap_err()]
}

/// What the reads of a head, of its seals and of its restores refuse `bound` for `database`.
async fn history_refusals(bound: &BoundHeads, database: DatabaseId) -> [Reason; 3] {
    use proto::seals_after_request::Start;

    let Some(Kind::Refusal(refusal)) = bound.heads(DecodedHeadsRequest::unchallenged(vec![database.into()])).await.into_parts().0.remove(0).head else { panic!("a refused head") };
    let id = Bytes::copy_from_slice(&database.0);
    let seals = proto::SealsAfterRequest {
        database_id: id.clone(), through: Some(proto::Cut { database_id: id.clone(), position: Some(0), time_micros: None }), writer_epoch: None,
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::from_static(&[7; 16]), chain_base: Bytes::from_static(&[0; 32]), position: 0,
        })),
    };
    [
        refusal.reason.unwrap(),
        bound.seals_after(seals.try_into().unwrap()).await.map(drop).unwrap_err(),
        bound.restore_chain(proto::RestoreChainRequest { database_id: id, from_marker: None, writer_epoch: None }.try_into().unwrap())
            .await.map(drop).unwrap_err(),
    ]
}

#[tokio::test]
async fn the_end_of_a_disposed_database_is_told_only_to_its_audience_under_a_grant_that_names_its_birth() {
    use rtdb_cell_records::records::{DatabaseEnd, EndedAccess, EndedAt, EndedDatabase};
    use rtdb_database::serving::AttachmentAccess;
    use rtdb_history::lineage::BirthStatement;
    use rtdb_trust::capability::{Coverage, LabelCoverage};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let registers = DueStore::new(store.clone());
    let fixture = Fixture::with_registers(registers.clone());
    let issue = route_feed_chains(&fixture, store).await;
    let gone_db = Db(Uuid::from_u128(77));
    let birth = NamedRecord { feed_key: b"birth-key".to_vec(), ..NamedRecord::new("orders", BirthStatement::new([0x5a; 32]).unwrap()) };
    let cell = Cell::new(fixture.heads.access.cell());
    let end = async |db: Db, admitted: Option<AttachmentAccess>| {
        let access = EndedAccess::of(db, &Pool::new("pool"), &admitted.clone().unwrap_or_default());
        let mut ended = EndedDatabase::of(db, &birth, DatabaseEnd::Dropped, EndedAt::default(), access);
        if admitted.is_none() { ended.access = None; }
        registers.control_records().record_end(&cell, db, &ended).await.unwrap();
    };
    end(gone_db, Some(AttachmentAccess::Open)).await;

    let named = |id: [u8; 16], birth_key: &[u8]| Coverage::Database { id, birth_key: birth_key.to_vec(), labels: LabelCoverage::All };
    let asked = DatabaseId(gone_db.0.into_bytes());
    let own = Arc::clone(&fixture.heads).bind(issue(named(asked.0, b"birth-key"), RightSet::only(Right::Read)), None);
    assert_eq!(own.serving_scope(asked).await, Err(gone(GoneCause::Dropped)));
    assert_eq!(own.database_route(asked).await.map(|(page, _)| page), Err(gone(GoneCause::Dropped)));
    assert_eq!(directory_refusals(&own, asked).await, [(); 4].map(|()| gone(GoneCause::Dropped)));
    for (coverage, rights) in [
        (named(asked.0, b"other"), RightSet::only(Right::Read)),
        (named([9; 16], b"birth-key"), RightSet::only(Right::Read)),
        (named(asked.0, b"birth-key"), RightSet::only(Right::ReadFootprint)),
        (Coverage::Cell, RightSet::only(Right::Read)),
    ] {
        let other = Arc::clone(&fixture.heads).bind(issue(coverage, rights), None);
        assert_eq!(other.serving_scope(asked).await, Err(Reason::Unauthorized(Default::default())), "it learns nothing of another's database");
        assert_eq!(other.database_route(asked).await.map(|(page, _)| page), Err(Reason::Unauthorized(Default::default())));
        assert_eq!(directory_refusals(&other, asked).await, [(); 4].map(|()| Reason::Unauthorized(Default::default())));
    }
    // The birth key alone admits nobody: neither to a database that was closed to the caller, nor to one whose record keeps
    // no audience.
    for (n, admitted) in [(78, Some(AttachmentAccess::Closed)), (79, None)] {
        let db = Db(Uuid::from_u128(n));
        end(db, admitted).await;
        let asked = DatabaseId(db.0.into_bytes());
        let guessed = Arc::clone(&fixture.heads).bind(issue(named(asked.0, b"birth-key"), RightSet::only(Right::Read)), None);
        assert_eq!(guessed.serving_scope(asked).await, Err(Reason::Unauthorized(Default::default())));
        assert_eq!(guessed.database_route(asked).await.map(|(page, _)| page), Err(Reason::Unauthorized(Default::default())));
        assert_eq!(directory_refusals(&guessed, asked).await, [(); 4].map(|()| Reason::Unauthorized(Default::default())));
    }
}

#[tokio::test]
async fn an_armed_deadline_page_says_nothing_of_the_database_of_another_tenant() {
    use rtdb_cell_due::{database_dues::DatabaseDue, due_queue::DueMarker};
    use rtdb_database::attached::TenantAccess;
    use rtdb_row_deadlines::{DueTarget, EventTimer, TimerId};
    use rtdb_trust::capability::{Coverage, LabelCoverage};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let storage = crate::cell::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(0)));
    let fixture = Fixture::with_sealed_changes(DueStore::new(store.clone()), storage.storage().clone());
    let access = TenantAccess::for_local(
        rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap(), "other", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]),
    ).unwrap();
    let db = fixture.bind_with_birth_access("other", 63, Some(access)).await;
    let (cell, pool) = (Cell::new("cell"), Pool::new("pool"));
    let dues: Vec<_> = (0..3_u128).map(|n| {
        let timer = EventTimer {
            target: DueTarget::Unsharded, id: TimerId::of_test(64 + n), table: rtdb_value::id::TableRef::new("app", "leases"),
            role: "owner".into(), at_micros: 1_000_000,
        };
        DatabaseDue::named(DueMarker::of_row_deadline(pool.clone(), db, &timer), "n", serde_json::to_string(&timer).unwrap())
    }).collect();
    fixture.registers.arm_database_dues(&cell, db, Some(&pool), &dues).await.unwrap();
    let issue = route_feed_chains(&fixture, store).await;
    let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
    let narrowed = Coverage::Database { id: db.0.into_bytes(), birth_key: db.0.as_bytes().to_vec(), labels: LabelCoverage::All };
    for coverage in [Coverage::Cell, narrowed] {
        let page = Arc::clone(&fixture.heads).bind(issue(coverage, rights), None).armed_deadlines(proto::ArmedDeadlinesRequest {
            pool: "pool".into(), table: Some(proto::Table { schema: "app".into(), name: "leases".into() }),
            not_before_micros: Some(0), through_micros: Some(2_000_000), limit: 1, ..Default::default()
        }.try_into().unwrap()).await.unwrap().0.split().0;
        assert_eq!(page, proto::ArmedDeadlinesPage {
            deadlines: Vec::new(), remainder: Some(proto::armed_deadlines_page::Remainder::Complete(Empty {})),
            unjudged_databases: Vec::new(), unjudged_databases_count: Some(0), unnamed_entries: Some(0),
        });
    }
}

#[tokio::test]
async fn a_reader_of_a_reserved_fork_hears_whether_an_attach_can_still_take_it() {
    use proto::ForkAttachState as State;
    use rtdb_cell_records::records::{ForkDisposition, ForkSource};
    use rtdb_database::attached::TenantAccess;
    use rtdb_trust::capability::{Coverage, LabelCoverage};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let issue = route_feed_chains(&fixture, store).await;
    let open = fixture.bind_with_birth_access("open", 91, Some(TenantAccess::Open)).await;
    let closed = fixture.bind_with_birth_access("closed", 92, Some(TenantAccess::Hidden)).await;
    let (cell, pool) = (Cell::new("cell"), Pool::new("pool"));
    let records = fixture.registers.control_records();
    let prepared = async |n: u128, parent: Db, born: bool| {
        let child = Db(Uuid::from_u128(n));
        let cut = rtdb_value::coord::TerminalCut { position: 0, time_micros: None };
        let birth = NamedRecord {
            fork_source: Some(ForkSource { parent, cut }), fork_reservation_pool: Some(pool.clone()),
            ..NamedRecord::at_birth(None, Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()))
        };
        records.create_named(&cell, child, &birth).await.unwrap();
        if born { fixture.log.birth(&address(child), logkeeper_contract::Birth::empty(address(child).db, empty_root())).await.unwrap(); }
        child
    };
    let ask = async |db: Db, coverage: Coverage, right: Right| {
        let asked = crate::protocol::decode::cell::DecodedForkAttachable { database: DatabaseId::from(db.0), birth_key: db.0.as_bytes().to_vec() };
        Arc::clone(&fixture.heads).bind(issue(coverage, RightSet::only(right)), None).fork_attachable(asked).await.map(|(state, _)| state)
    };
    let unknown = || Err(Reason::Unauthorized(Default::default()));

    let fork = prepared(93, open, true).await;
    assert_eq!(ask(fork, Coverage::Cell, Right::Read).await, Ok(State::Attachable));
    let own = |birth_key: &[u8]| Coverage::Database { id: fork.0.into_bytes(), birth_key: birth_key.to_vec(), labels: LabelCoverage::All };
    assert_eq!(ask(fork, own(fork.0.as_bytes()), Right::Read).await, Ok(State::Attachable));
    assert_eq!(ask(fork, own(b"other"), Right::Read).await, unknown());
    assert_eq!(ask(fork, Coverage::Cell, Right::ReadFootprint).await, unknown());
    assert_eq!(ask(prepared(94, closed, true).await, Coverage::Cell, Right::Read).await, unknown());
    assert_eq!(ask(Db(Uuid::from_u128(95)), Coverage::Cell, Right::Read).await, unknown());
    assert_eq!(ask(prepared(96, open, false).await, Coverage::Cell, Right::Read).await, Err(Reason::Unavailable(Empty {})));

    records.put_fork_disposition(&pool, fork, None, &ForkDisposition::Expired).await.unwrap();
    assert_eq!(ask(fork, Coverage::Cell, Right::Read).await, Ok(State::Expired));

    let ended = prepared(97, open, true).await;
    let log = fixture.logs.of(&pool).await.unwrap().database(ended.0);
    let hot = log.seal(log.head().await.unwrap().version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_head();
    log.seal_terminal_at(hot.version, Next::End(Ending::Terminal { expected_end: Lsn(0), memo: Bytes::new() }), Bytes::from_static(b"{}")).await.unwrap();
    assert_eq!(ask(ended, Coverage::Cell, Right::Read).await, Ok(State::Ended));

    assert_eq!(ask(fixture.create("plain", 98).await, Coverage::Cell, Right::Read).await, Ok(State::NotReserved));
}

#[tokio::test]
async fn a_fork_filter_opens_only_for_the_audience_of_the_child_or_of_its_parent_before_the_attach() {
    use rtdb_cell_records::records::ForkSource;
    use rtdb_database::attached::TenantAccess;
    use rtdb_trust::capability::{Coverage, LabelCoverage};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let issue = route_feed_chains(&fixture, store).await;
    let open = fixture.bind_with_birth_access("open", 91, Some(TenantAccess::Open)).await;
    let closed = fixture.bind_with_birth_access("closed", 92, Some(TenantAccess::Hidden)).await;
    let cell = Cell::new(fixture.heads.access.cell());
    let forked = async |n: u128, parent: Db, reserved: bool| {
        let child = Db(Uuid::from_u128(n));
        let cut = rtdb_value::coord::TerminalCut { position: 0, time_micros: None };
        let birth = NamedRecord {
            fork_source: Some(ForkSource { parent, cut }), fork_reservation_pool: reserved.then(|| Pool::new("pool")),
            ..NamedRecord::at_birth(None, Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()))
        };
        fixture.registers.control_records().create_named(&cell, child, &birth).await.unwrap();
        child
    };
    // This node opens no filter, so an admitted caller gets past the check and hears that.
    let (waits, of_closed, closed_fork) = (forked(93, open, true).await, forked(94, closed, true).await, forked(95, open, false).await);
    for (db, admitted) in [(open, true), (closed, false), (waits, true), (of_closed, false), (closed_fork, false)] {
        let named = Coverage::Database { id: db.0.into_bytes(), birth_key: db.0.as_bytes().to_vec(), labels: LabelCoverage::All };
        for coverage in [named, Coverage::Cell] {
            let bound = Arc::clone(&fixture.heads).bind(issue(coverage, RightSet::only(Right::Read)), None);
            let expected = if admitted { Reason::Unavailable(Empty {}) } else { Reason::Forbidden(Empty {}) };
            assert_eq!(bound.fork_filter_opening(DatabaseId::from(db.0)).await.map(|_| ()), Err(expected), "{db}");
        }
    }
}

fn end_asked(db: Uuid, birth_key: &[u8]) -> DecodedDatabaseEnd {
    DecodedDatabaseEnd { database: DatabaseId::from(db), birth_key: birth_key.to_vec(), challenge: [5; 32] }
}

/// `signed` as the asker of [`end_asked`] checks it.
fn verified_end(signed: &[u8], db: Uuid, birth_key: &[u8]) -> EndStatedByPool {
    use rtdb_adapter_api::evidence::{database_end::{AskedDatabase, verify_end_stated_by_pool}, observation::Asked};
    use rtdb_trust::capability::PoolSigner;

    let signer = PoolSigner::new(1, &[1; 32]).slot();
    let asked = Asked {
        challenge: [5; 32], now: Timestamp(rtdb_effects::system::wall().now().as_micros()), max_age_micros: 60_000_000, max_ahead_micros: 60_000_000,
    };
    verify_end_stated_by_pool(signed, "cell", "pool", &signer, AskedDatabase { database: db, birth_key }, &asked).unwrap()
}

#[tokio::test]
async fn a_signed_drop_carries_the_facts_of_its_order_and_a_record_that_contradicts_the_head_signs_nothing() {
    use rtdb_cell_records::records::{
        DatabaseEnd, DropHolds, DropOrigin, DropRecord, EndedAccess, EndedAt, EndedDatabase, HoldDecision, HoldStatement,
    };
    use rtdb_database::serving::AttachmentAccess;
    use rtdb_trust::capability::{Coverage, LabelCoverage};
    use rtdb_value::end_order::{DropOrdered, EndOrder};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
    let fixture = Fixture::with_root_fetch(DueStore::new(store.clone()), None, CellHeadsCollaborators {
        incidents: Some(incidents.clone()), ..Default::default()
    });
    let issue = route_feed_chains(&fixture, store).await;
    let (cell, pool) = (Cell::new("cell"), Pool::new("pool"));
    let db = fixture.create("orders", 81).await;
    let log = fixture.logs.of(&pool).await.unwrap().database(db.0);
    let hot = log.seal(log.head().await.unwrap().version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_head();
    let holds = HoldStatement { dropped: db, listed: db, restore: None, decision: HoldDecision::Released { statement: [3; 32], fence_version: None } };
    let made_by = EndOrder::on_release(&[3; 32], None, None);
    let record = DropRecord {
        unreadable_by_micros: 9_000_000, admitted_at_micros: Some(2_000_000), counters: Default::default(), origin: DropOrigin::default(),
        holds: DropHolds::Ordered(holds),
    };
    let order = serde_json::json!({
        "predecessor": hot.version.0, "database": db, "cut": 0, "over_restore": null,
        "evidence": { "Named": { "name": "orders", "record": &record, "scope": "Ordinary" } },
    });
    log.seal_terminal_at(hot.version, Next::End(Ending::Terminal { expected_end: Lsn(0), memo: Bytes::new() }), Bytes::from(order.to_string())).await.unwrap();

    let own = |birth_key: &[u8]| Coverage::Database { id: db.0.into_bytes(), birth_key: birth_key.to_vec(), labels: LabelCoverage::All };
    let ask = async |coverage: Coverage, rights: Right, asked: DecodedDatabaseEnd| {
        Arc::clone(&fixture.heads).bind(issue(coverage, RightSet::only(rights)), None).database_end(asked).await.map(|(end, _)| end.map(|end| end.statement))
    };
    let mut expected = EndStatedByPool {
        cell: "cell".into(), pool: "pool".into(), database: db.0,
        birth_key_digest: rtdb_adapter_api::evidence::database_end::birth_key_digest(db.0, db.0.as_bytes()),
        cause: StatedCause::Dropped { unreadable_by: Some(Timestamp(9_000_000)), dropped_at: Some(Timestamp(2_000_000)), ordered: Some(DropOrdered::By(made_by)) },
        head_version: hot.version.0 + 1, position: 0, recorded_at: None, challenge: [5; 32], observed_at: Timestamp(0),
    };
    let told = async |coverage: Coverage| {
        let signed = ask(coverage, Right::Read, end_asked(db.0, db.0.as_bytes())).await.unwrap().unwrap();
        let stated = verified_end(&signed, db.0, db.0.as_bytes());
        EndStatedByPool { observed_at: Timestamp(0), ..stated }
    };
    assert_eq!(told(Coverage::Cell).await, expected);
    // The asker's own look finds the End where the statement puts it, and asks no node.
    let head = rtdb_head_look::AskedHead::new("cell", pool_id().domain.as_str(), DatabaseId::from(db.0)).unwrap();
    let look = async |head_version: u64| {
        let named = rtdb_head_look::told_end::NamedPlace { head_version: Some(head_version), position: Some(expected.position) };
        rtdb_head_look::look(fixture.changing.as_ref(), &head, named).await
    };
    let found = look(expected.head_version).await;
    assert_eq!((found.exit_code, look(expected.head_version + 1).await.exit_code), (0, 12));
    // It shows the order that the pool states.
    assert!(matches!(&found.report, rtdb_head_look::HeadReport::Ended { order: Some(shown), .. }
        if *shown == rtdb_value::ordered_hex::hex_bytes(made_by.bytes())), "{:?}", found.report);
    assert_eq!(told(own(db.0.as_bytes())).await, expected);

    let unknown = || Err(Reason::Unauthorized(Default::default()));
    let refused = async |asked: Uuid| {
        for (coverage, rights, birth_key) in [
            (own(b"other"), Right::Read, asked.as_bytes().to_vec()), (Coverage::Cell, Right::Read, b"other".to_vec()),
            (Coverage::Cell, Right::ReadFootprint, asked.as_bytes().to_vec()),
        ] {
            assert_eq!(ask(coverage, rights, end_asked(asked, &birth_key)).await, unknown());
        }
    };
    refused(db.0).await;
    let configured = Arc::clone(&fixture.heads).bind(reader(&["orders"]).await, None);
    assert_eq!(configured.database_end(end_asked(db.0, db.0.as_bytes())).await.map(|(end, _)| end.map(|end| end.statement)), unknown());

    // The record of the disposal adds its time, and from then on only a grant that names the birth is told.
    let records = fixture.registers.control_records();
    let birth = records.named(&cell, db).await.unwrap().unwrap().value;
    let kept = |database: Db, kind: DatabaseEnd| EndedDatabase::of(
        database, &birth, kind, EndedAt::of(hot.version.0 + 1, 0, Some(&record), 7), EndedAccess::of(database, &pool, &AttachmentAccess::Open),
    );
    records.record_end(&cell, db, &kept(db, DatabaseEnd::Dropped)).await.unwrap();
    records.forget_named(&cell, db).await.unwrap();
    expected.recorded_at = Some(Timestamp(7_000));
    assert_eq!(told(own(db.0.as_bytes())).await, expected);
    assert_eq!(ask(Coverage::Cell, Right::Read, end_asked(db.0, db.0.as_bytes())).await, unknown());
    refused(db.0).await;
    assert!(incidents.take().is_empty());

    // The record says dropped, and the head lives.
    let live = fixture.create("live", 82).await;
    records.record_end(&cell, live, &kept(live, DatabaseEnd::Dropped)).await.unwrap();
    assert_eq!(ask(Coverage::Cell, Right::Read, end_asked(live.0, live.0.as_bytes())).await, Err(Reason::Unavailable(Empty {})));
    let raised = incidents.take();
    assert_eq!(raised.iter().map(|incident| (incident.kind, incident.database.clone())).collect::<Vec<_>>(),
        [(rtdb_cell::head_access::ended::END_DISAGREES_TOTAL, Some(live.0.to_string()))]);
}

#[tokio::test]
async fn a_node_that_cannot_report_a_contradiction_signs_no_end() {
    use rtdb_trust::capability::Coverage;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let issue = route_feed_chains(&fixture, store).await;
    let live = fixture.create("live", 82).await;
    let bound = Arc::clone(&fixture.heads).bind(issue(Coverage::Cell, RightSet::only(Right::Read)), None);
    assert_eq!(bound.database_end(end_asked(live.0, live.0.as_bytes())).await.map(|(end, _)| end.map(|end| end.statement)), Err(Reason::Unavailable(Empty {})));
}

#[tokio::test]
async fn while_the_birth_record_stands_every_grant_that_could_read_a_database_hears_how_it_ended() {
    use logkeeper_contract::{Ending, LossEvidence};
    use rtdb_cell_records::records::{DatabaseEnd, EndedAccess, EndedAt, EndedDatabase};
    use rtdb_trust::capability::{Coverage, LabelCoverage};
    use rtdb_value::key_range::KeyRange;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
    let storage = crate::cell::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(1)));
    let fixture = Fixture::with_root_fetch(DueStore::new(store.clone()), None, CellHeadsCollaborators {
        incidents: Some(incidents.clone()),
        footprint_inventory: Some(rtdb_cell::head_access::FootprintInventory::new(storage.storage().clone())), ..Default::default()
    });
    let issue = route_feed_chains(&fixture, store).await;
    let (pool, successor) = (Pool::new("pool"), Uuid::from_u128(90));
    let logs = fixture.logs.of(&pool).await.unwrap();
    let dropped = fixture.create("orders", 81).await;
    let lost = fixture.create("lost", 82).await;
    let closed = fixture.bind_with_birth_access("closed", 83, None).await;
    fixture.log.birth(&address(closed), logkeeper_contract::Birth::empty(address(closed).db, empty_root())).await.unwrap();
    let live = fixture.create("live", 84).await;
    let act = |version: logkeeper_contract::HeadVersion| Bytes::from(serde_json::json!({"predecessor": version.0}).to_string());
    for db in [dropped, closed] {
        let log = logs.database(db.0);
        let hot = log.seal(log.head().await.unwrap().version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_head();
        log.seal_terminal_at(hot.version, Next::End(Ending::Terminal { expected_end: Lsn(0), memo: Bytes::new() }), act(hot.version)).await.unwrap();
    }
    let log = logs.database(lost.0);
    let (hot, writer) = log.seal(log.head().await.unwrap().version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &5i64.to_be_bytes())]).unwrap().await.unwrap();
    let root = Bytes::from_static(b"surviving catalog");
    let checkpoint = writer.checkpoint(Lsn(1), root_digest(&root), Lsn(0)).unwrap();
    fixture.roots.0.lock().unwrap().push(FetchedRoot {
        bytes: root, db: address(lost), through: checkpoint.through, chain: checkpoint.chain,
        basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
    });
    let keepers: Vec<_> = writer.segment().genesis.members[..2].iter().map(|member| member.keeper).collect();
    for keeper in &keepers { fixture.memory.stop(*keeper); }
    log.seal_terminal_at(hot.version, Next::End(Ending::Lost {
        evidence: LossEvidence { keepers: keepers.clone(), statement: Bytes::from_static(b"terminated") },
        durable: Some(checkpoint), successor: Some((pool_id(), address(Db(successor)).db)),
    }), act(hot.version)).await.unwrap();
    for keeper in keepers { fixture.memory.replace_store(keeper); }

    let read = RightSet::only(Right::Read);
    let named = |id: Uuid, birth_key: &[u8]| Coverage::Database { id: id.into_bytes(), birth_key: birth_key.to_vec(), labels: LabelCoverage::All };
    let ask = async |coverage: Coverage, rights: RightSet, db: Uuid| {
        let bound = Arc::clone(&fixture.heads).bind(issue(coverage, rights), None);
        let database = DatabaseId::from(db);
        (bound.database_route(database).await.map(|_| ()), bound.serving_scope(database).await.map(|_| ()))
    };
    let lost_to = Reason::Gone(proto::refusal::Gone {
        cause: GoneCause::Lost.into(), current_scope: None,
        rescope: Some(proto::refusal::Rescope { database_id: Some(Bytes::copy_from_slice(successor.as_bytes())), surviving_prefix: None, certificate: None }),
    });
    let unknown = Reason::Unauthorized(Default::default());
    let names = fixture.registers.control_records();
    // First the name still names the dropped database, then it says that the database was dropped.
    for renamed in [false, true] {
        if renamed {
            let bound = names.name(&pool, "orders").await.unwrap().unwrap();
            names.put_name(&pool, "orders", Some(&bound), &NameRecord::Dropped { db: dropped }).await.unwrap();
        }
        for (db, end) in [(dropped.0, &gone(GoneCause::Dropped)), (lost.0, &lost_to)] {
            for coverage in [
                named(db, db.as_bytes()), Coverage::Cell,
                Coverage::KeyRanges { ranges: vec![KeyRange::bounded(Vec::new(), vec![0xff; 32]).unwrap()] },
            ] {
                assert_eq!(ask(coverage, read, db).await, (Err(end.clone()), Err(end.clone())));
            }
            for (coverage, rights) in [
                (named(db, b"other"), read), (named(live.0, live.0.as_bytes()), read),
                (named(db, db.as_bytes()), RightSet::only(Right::ReadFootprint)),
                (Coverage::KeyRanges { ranges: vec![KeyRange::bounded(vec![0xf0], vec![0xff]).unwrap()] }, read),
            ] {
                assert_eq!(ask(coverage, rights, db).await, (Err(unknown.clone()), Err(unknown.clone())));
            }
        }
    }
    // The name of a lost database passes on to its successor, and its route goes. Its head still tells the loss.
    let cell = Cell::new(fixture.heads.access.cell());
    let heir = fixture.bind("heir", 90).await;
    assert_eq!(heir.0, successor);
    names.record_loss_cut(&cell, lost, rtdb_cell_records::records::LossRecord::decided(heir, None)).await.unwrap();
    let route = names.read_route(&cell, lost).await.unwrap().unwrap().value;
    names.forget_route(&cell, &pool, lost, route.stamp()).await.unwrap();
    assert!(names.read_route(&cell, lost).await.unwrap().is_none());
    for coverage in [named(lost.0, lost.0.as_bytes()), Coverage::Cell] {
        assert_eq!(ask(coverage, read, lost.0).await, (Err(lost_to.clone()), Err(lost_to.clone())));
    }
    for (coverage, rights) in [(named(lost.0, b"other"), read), (Coverage::Cell, RightSet::only(Right::ReadFootprint))] {
        assert_eq!(ask(coverage, rights, lost.0).await, (Err(unknown.clone()), Err(unknown.clone())));
    }

    // The pool signs the loss with the successor that the head names. A living database gets no statement, and one whose drop
    // order cannot be read has to be asked for again.
    let signed = async |coverage: Coverage, db: Uuid| {
        Arc::clone(&fixture.heads).bind(issue(coverage, read), None).database_end(end_asked(db, db.as_bytes())).await.map(|(end, _)| end.map(|end| end.statement))
    };
    let statement = verified_end(&signed(Coverage::Cell, lost.0).await.unwrap().unwrap(), lost.0, lost.0.as_bytes());
    assert_eq!(statement.cause, StatedCause::Lost { successor, shared: None });
    assert_eq!((statement.head_version, statement.recorded_at), (hot.version.0 + 1, None));
    // Nothing says which pins were lost until a pass recorded it.
    let lost_cut = async || {
        let bound = Arc::clone(&fixture.heads).bind(issue(Coverage::Cell, read), None);
        bound.database_end(end_asked(lost.0, lost.0.as_bytes())).await.map(|(end, _)| end.unwrap().lost_cut)
    };
    assert_eq!(lost_cut().await, Ok(None));
    let recorded = |successor: Uuid| Bytes::from(serde_json::json!({
        "format": 1, "successor": successor, "end_at": 1, "end_version": 101, "sealed_at_end": false,
        "pins_lost": { "pin_ids": [[7u8; 32], [8u8; 32]], "complete": true },
    }).to_string());
    let at = |db: Uuid| rtdb_blob::key::ObjectKey::new(format!("collection/lost-cut/{}", db.simple())).unwrap();
    let units = storage.storage().store();
    units.create(&at(lost.0), recorded(successor)).await.unwrap();
    assert_eq!(lost_cut().await, Ok(Some(proto::LostCut {
        successor_database_id: Bytes::copy_from_slice(successor.as_bytes()), end_version: Some(101), sealed_at_end: false,
        pins_lost: Some(proto::PinsLost { pin_ids: vec![Bytes::from(vec![7; 32]), Bytes::from(vec![8; 32])], complete: true }),
    })));
    assert_eq!(signed(Coverage::Cell, live.0).await, Ok(None));
    assert_eq!(signed(Coverage::Cell, dropped.0).await, Err(Reason::Unavailable(Empty {})));
    for db in [closed.0, Uuid::from_u128(85)] {
        assert_eq!(signed(named(db, db.as_bytes()), db).await, Err(unknown.clone()));
    }
    assert!(incidents.take().is_empty());

    // While its birth record stands, a database that is closed to the caller answers as one that was never born, also to a
    // grant that names it.
    let unborn = Uuid::from_u128(85);
    for db in [closed.0, unborn] {
        assert_eq!(ask(named(db, db.as_bytes()), read, db).await, (Err(unknown.clone()), Err(unknown.clone())));
        assert_eq!(ask(Coverage::Cell, read, db).await, (Err(unknown.clone()), Err(unknown.clone())));
    }
    assert!(ask(named(live.0, live.0.as_bytes()), read, live.0).await.0.is_ok());

    // While a database moves, only a grant that covers it is told to ask again.
    let bound = names.name(&pool, "live").await.unwrap().unwrap();
    names.put_name(&pool, "live", Some(&bound), &NameRecord::Moved { db: live, pool: Pool::new("dest") }).await.unwrap();
    assert_eq!(ask(Coverage::Cell, read, live.0).await.0, Err(Reason::Unavailable(Empty {})));
    for (coverage, rights) in [
        (named(live.0, b"other"), read), (named(dropped.0, dropped.0.as_bytes()), read),
        (Coverage::Cell, RightSet::only(Right::ReadFootprint)),
        (Coverage::KeyRanges { ranges: vec![KeyRange::bounded(vec![0xf0], vec![0xff]).unwrap()] }, read),
    ] {
        assert_eq!(ask(coverage, rights, live.0).await.0, Err(unknown.clone()));
    }

    // Disposal opens no database: the grant that names the closed one and its birth key still hears nothing.
    let birth = names.named(&cell, closed).await.unwrap().unwrap().value;
    let access = EndedAccess::of(closed, &pool, &names.ended_audience(&cell, closed).await.unwrap().unwrap());
    names.record_end(&cell, closed, &EndedDatabase::of(closed, &birth, DatabaseEnd::Dropped, EndedAt::default(), access)).await.unwrap();
    names.forget_named(&cell, closed).await.unwrap();
    assert_eq!(ask(named(closed.0, closed.0.as_bytes()), read, closed.0).await, (Err(unknown.clone()), Err(unknown.clone())));
    assert_eq!(ask(Coverage::Cell, read, closed.0).await, (Err(unknown.clone()), Err(unknown)));
}

#[tokio::test]
async fn the_route_feed_and_listing_admit_only_read_on_the_whole_cell() {
    use crate::protocol::decode::cell::{DecodedRouteChanges, DecodedRouteSnapshot};
    use rtdb_trust::capability::{Coverage, LabelCoverage};
    use rtdb_value::key_range::KeyRange;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let first = fixture.bind("first", 61).await;
    fixture.bind("second", 62).await;
    let issue = route_feed_chains(&fixture, store).await;
    let first_key = rtdb_log::feed_key::at_birth(&[], first.0);
    let refused = [
        issue(Coverage::Cell, RightSet::only(Right::ReadFootprint)),
        issue(Coverage::KeyRanges { ranges: vec![KeyRange::bounded(Vec::new(), vec![0xff; 32]).unwrap()] }, RightSet::only(Right::Read)),
        issue(Coverage::Database { id: *first.0.as_bytes(), birth_key: first_key, labels: LabelCoverage::All }, RightSet::only(Right::Read)),
        reader(&["first", "second"]).await,
    ];
    let pool = Some("pool".to_owned());
    let decode_changes = |request| DecodedRouteChanges::try_from(request).unwrap();
    let decode_snapshot = |request| DecodedRouteSnapshot::try_from(request).unwrap();
    for principal in refused {
        let backend = Arc::clone(&fixture.heads).bind(principal, None);
        assert_eq!(backend.route_changes(decode_changes(proto::RouteChangesRequest { pool: pool.clone(), ..Default::default() })).await.map(|(page, _)| page), Err(Reason::Unauthorized(Default::default())));
        assert_eq!(backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest { pool: pool.clone(), ..Default::default() })).await.map(|(page, _)| page), Err(Reason::Unauthorized(Default::default())));
    }

    let backend = Arc::clone(&fixture.heads).bind(issue(Coverage::Cell, RightSet::only(Right::Read)), None);
    assert!(matches!(DecodedRouteChanges::try_from(proto::RouteChangesRequest::default()), Err(status)
        if status.code() == tonic::Code::InvalidArgument));
    assert!(matches!(DecodedRouteSnapshot::try_from(proto::RouteSnapshotRequest::default()), Err(status)
        if status.code() == tonic::Code::InvalidArgument));
    let Ok((proto::route_changes_reply::Outcome::Page(page), release)) = backend.route_changes(decode_changes(proto::RouteChangesRequest { after: 0, limit: 0, wait_millis: 0, pool: pool.clone() })).await else {
        panic!("Read on the cell reads the route feed");
    };
    assert_eq!(release.windows().len(), 2);
    assert_eq!(page.pool, "pool");
    assert_eq!(page.changes.iter().map(|change| change.position).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(page.changes[0].database_id, Bytes::copy_from_slice(first.0.as_bytes()));
    assert_eq!(page.changes[0].route_generation, 1);
    assert_eq!(page.changes[0].change, Some(proto::route_change::Change::Claimed(proto::RouteClaimed { to_pool: "pool".into() })));

    let snapshot = backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest {
        pool: pool.clone(), ..Default::default()
    })).await.unwrap().0;
    assert_eq!(snapshot.pool, "pool");
    assert_eq!(snapshot.position, 2);
    assert_eq!(snapshot.routes.len(), 2);
    assert_eq!(snapshot.remainder, Some(proto::route_snapshot_page::Remainder::Complete(Empty {})));

    assert_eq!(backend.route_changes(decode_changes(proto::RouteChangesRequest { after: 3, limit: 0, wait_millis: 0, pool: pool.clone() })).await.map(|(page, _)| page), Err(start_again()));
    let partial = backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest {
        pool: pool.clone(), limit: 1, continuation: None,
    })).await.unwrap().0;
    let Some(proto::route_snapshot_page::Remainder::Continuation(continuation)) = partial.remainder else {
        panic!("one route fits on the first page");
    };
    assert_eq!(backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest {
        pool: Some("other".into()), limit: 1, continuation: Some(continuation.clone()),
    })).await.map(|(page, _)| page), Err(Reason::InvalidRequest(Default::default())));
    let resumed = backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest {
        pool: pool.clone(), limit: 1, continuation: Some(continuation),
    })).await.unwrap().0;
    assert_eq!(resumed.position, partial.position);

    let records = fixture.registers.control_records();
    let key = records.route_bounds_key(&Cell::new("cell"), &Pool::new("pool")).unwrap();
    let bounds = records.route_journal_bounds().read(&key).await.unwrap().unwrap();
    let raised = rtdb_cell_records::records::RouteJournalBounds { floor: rtdb_cell_records::records::RoutePosition(2), ..bounds.value };
    records.route_journal_bounds().cas(rtdb_store::register::Expected::held(&bounds.tag), &raised).await.unwrap().applied().unwrap();
    assert_eq!(
        backend.route_changes(decode_changes(proto::RouteChangesRequest { after: 0, limit: 0, wait_millis: 0, pool: pool.clone() })).await.map(|(page, _)| page),
        Ok(proto::route_changes_reply::Outcome::CursorExpired(proto::RouteCursorExpired { floor: 2, pool: "pool".into() })),
    );
}

#[tokio::test]
async fn the_pool_envelope_publishes_limits_headroom_and_writer_capacity_from_membership() {
    use rtdb_cell_membership::membership::{Membership, MembershipClient};
    use rtdb_cell_membership::pool_envelope::{PoolEnvelopeSource, PoolLimits};
    use rtdb_cell_records::records::{MemberRecord, MemberRole, WriterAppendCapacity, WriterSubmitGrouping};

    let fixture = Fixture::new();
    let principal = reader(&["anything"]).await;
    let envelope = || Arc::clone(&fixture.heads).bind(Arc::clone(&principal), None);
    assert_eq!(envelope().pool_envelope().await, Err(Reason::Unavailable(Empty {})));

    let time = Arc::new(std::sync::atomic::AtomicI64::new(rtdb_effects::system::wall().now().as_micros()));
    let wall = rtdb_effects::manual::SharedWall::over(Arc::clone(&time));
    let pool = Pool::new("pool");
    let membership = Arc::new(Membership::default());
    let limits = PoolLimits {
        max_nodes: std::num::NonZeroU32::new(12), max_open_per_node: 400, quota_bytes: 1 << 30, max_record_bytes: 1 << 20,
    };
    let fixture = Fixture::with_collaborators(CellHeadsCollaborators {
        pool_envelope: Some(PoolEnvelopeSource::new(pool.clone(), limits, Arc::clone(&membership), Arc::clone(&wall))), ..Default::default()
    });
    let envelope = || Arc::clone(&fixture.heads).bind(Arc::clone(&principal), None);
    assert_eq!(envelope().pool_envelope().await, Err(Reason::Unavailable(Empty {})));

    let now = wall.now().as_millis().max(0);
    let node = MemberRecord {
        node: rtdb_store::register::NodeId::new("node-1"),
        instance: Uuid::nil(),
        revision: None,
        zone: "a".into(),
        role: MemberRole::Node {
            writer_key: [7; 32], addr: "[::1]:1".into(), client: None, serves_cache: false, cache: None,
            schemas: Default::default(), draining: false,
        },
        expires_at_millis: now + 60_000,
        utilization: 0.25,
        writer_append_capacity: Some(WriterAppendCapacity {
            appends_per_second: 240,
            valid_until_millis: now + 60_000,
            grouping: Some(WriterSubmitGrouping { submits_per_batch_milli: 2_500, valid_until_millis: now + 45_000 }),
        }),
        placement_load: None,
        evidence: None,
    };
    let records = fixture.registers.control_records();
    let key = records.member_key(&pool, &node.node).unwrap();
    records.members().create(&key, &node).await.unwrap().applied().unwrap();
    let authority = rtdb_identity::local::LocalAuthority::new(
        Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::logkeeper(),
    ).unwrap();
    let client = MembershipClient::new(Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic())), rtdb_identity::NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(98)).unwrap(), rtdb_identity::PoolAddress::new("cell", "observer").unwrap()), authority.trust(), &wall).unwrap();
    membership.refresh_node(fixture.registers.directory(), &client, &pool, &node.node, wall.as_ref(), Duration::from_secs(10), false)
        .await.unwrap();
    assert_eq!(envelope().pool_envelope().await, Err(Reason::Unavailable(Empty {})));
    time.fetch_add(10_000_000, std::sync::atomic::Ordering::SeqCst);
    membership.refresh_node(fixture.registers.directory(), &client, &pool, &node.node, wall.as_ref(), Duration::from_secs(10), false)
        .await.unwrap();

    fixture.take();
    let published = envelope().pool_envelope().await.unwrap();
    assert_eq!(published.pool, "pool");
    assert_eq!(published.limits, Some(proto::PoolLimits {
        max_nodes: Some(12), max_open_per_node: 400, quota_bytes: 1 << 30, max_record_bytes: 1 << 20,
        writer_appends_per_second: Some(240),
        writer_submits_per_batch: Some(2_500),
        writer_submits_per_second: Some(600),
    }));
    let headroom = published.headroom.unwrap();
    assert_eq!((headroom.live_nodes, headroom.draining_nodes, headroom.free_node_capacity), (1, 0, 0.75));
    assert_eq!(headroom.summary_version, membership.pool(&pool).unwrap().version);
    assert!(headroom.refresh_by_millis > headroom.updated_at_millis);
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::new()));
}

#[tokio::test]
async fn serving_scope_tracks_a_wake_without_waking_the_parked_database() {
    let fixture = Fixture::new();
    let db = fixture.create("parked", 19).await;
    let id = Bytes::copy_from_slice(db.0.as_bytes());
    let principal = reader(&["parked"]).await;
    let other = reader(&["other"]).await;
    let before = fixture.log.head(&address(db)).await.unwrap().unwrap();
    fixture.take();

    let route = Arc::clone(&fixture.heads);
    let parked = route.bind(Arc::clone(&principal), None).serving_scope(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    let parked_ref = parked.r#ref.as_ref().unwrap();
    assert_eq!((parked.pool.as_str(), parked_ref.database_id.as_ref(), parked_ref.writer_epoch), ("pool", db.0.as_bytes().as_slice(), before.version.0));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));
    assert!(matches!(fixture.log.head(&address(db)).await.unwrap().unwrap().value, Head::Cold(..)));
    assert!(route.bind(other, None).serving_scope(DatabaseId::from_slice(&id).unwrap()).await.is_err());

    let (_, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address(db), before.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let _writer = writer.expect("the wake installed a writer");
    let awake = route.bind(principal, None).serving_scope(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    assert!(awake.r#ref.unwrap().writer_epoch > parked_ref.writer_epoch);
}

/// A caller that knew an earlier writer learns from one read of the head whether it may go on under the later one.
#[tokio::test]
async fn a_later_writer_continues_an_earlier_one_from_one_read_of_the_head() {
    use rtdb_cell_records::records::ScopeRef;
    use rtdb_history::continuation::Break;

    let fixture = Fixture::new();
    let db = fixture.create("parked", 23).await;
    let parked = fixture.log.head(&address(db)).await.unwrap().unwrap();
    let principal = reader(&["parked"]).await;
    let ask = |principal: &Arc<Principal>, writer_epoch, restored_at| {
        let bound = Arc::clone(&fixture.heads).bind(Arc::clone(principal), None);
        async move { bound.writer_continuation(DecodedWriterContinuation { scope: ScopeRef { database_id: db, writer_epoch }, restored_at }).await }
    };
    let first = parked.version.0;
    fixture.take();
    assert_eq!(ask(&principal, first, None).await.unwrap().1, Continuation::Current);
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));
    assert!(matches!(fixture.log.head(&address(db)).await.unwrap().unwrap().value, Head::Cold(..)), "still parked");
    let other = reader(&["other"]).await;
    assert_eq!(ask(&other, first, None).await, Err(gone(GoneCause::Unspecified)));

    let (_, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address(db), parked.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let _writer = writer.expect("the wake installed a writer");
    let (scope, continued) = ask(&principal, first, None).await.unwrap();
    assert_eq!(continued, Continuation::Continued);
    let later = scope.r#ref.unwrap().writer_epoch;
    assert!(later > first);
    assert_eq!(ask(&principal, first, Some(7)).await.unwrap().1, Continuation::Broken(Break::Restored));
    assert_eq!(ask(&principal, later + 1, None).await.unwrap().1, Continuation::Ahead);
}

#[tokio::test]
async fn a_heads_read_of_parked_databases_wakes_none() {
    let fixture = Fixture::new();
    let mut queries = Vec::new();
    for n in 1..=3 {
        queries.push(query(fixture.create(&format!("parked{n}"), n).await));
    }
    fixture.take();
    let heads = fixture.read(reader(&["parked1", "parked2", "parked3"]).await, &queries).await;
    let (keepers, registers) = fixture.take();
    assert!(heads.iter().all(|head| matches!(&head.head, Some(Kind::Parked(parked)) if parked.through == 0)), "{heads:?}");
    assert!(keepers.is_empty(), "no keeper is asked, so no segment is made: {keepers:?}");
    assert_eq!(registers.get("put"), None, "no head is sealed");
    assert_eq!(registers.get("get"), Some(&queries.len()), "one head register read per database");
    for query in &queries {
        let db = Db(Uuid::from_slice(&query.database_id).unwrap());
        assert!(matches!(fixture.log.head(&address(db)).await.unwrap().unwrap().value, Head::Cold(..)), "still parked");
    }
}

#[tokio::test]
async fn heads_refuses_a_retired_head_without_refusing_other_databases() {

    let fixture = Fixture::new();
    let awake = fixture.create("awake", 1).await;
    let cold = fixture.log.head(&address(awake)).await.unwrap().unwrap();
    let (_, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address(awake), cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let writer = writer.expect("a hot seal");
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, b"one")]).unwrap().await.unwrap();
    let parked = fixture.create("parked", 2).await;
    let ended = fixture.create("ended", 3).await;
    let cold = fixture.log.head(&address(ended)).await.unwrap().unwrap();
    let terminal = Ending::Terminal { expected_end: Lsn(0), memo: Bytes::from_static(b"memo") };
    fixture.logs.of(&Pool::new("pool")).await.unwrap().database(ended.0)
        .seal_terminal_at(cold.version, Next::End(terminal), Bytes::from(serde_json::json!({"predecessor": cold.version.0}).to_string())).await.unwrap();
    let hidden = fixture.create("hidden", 4).await;
    let unknown = Db(Uuid::from_u128(5));

    let queries = [query(awake), query(parked), query(ended), query(hidden), query(unknown)];
    let heads = fixture.read(reader(&["awake", "parked", "ended"]).await, &queries).await;

    let Some(Kind::Awake(head)) = &heads[0].head else { panic!("an awake head: {:?}", heads[0]) };
    let evidence = head.sealed.as_ref().unwrap();
    assert_eq!(evidence.kind(), proto::SealKind::Covering);
    let (genesis, seal) = decode(evidence, None).unwrap();
    assert_eq!(genesis.id(), writer.segment().id);
    assert!(seal.is_none());
    assert_eq!(genesis.predecessor_end(), Lsn(0));
    assert_eq!(heads[0].cut.as_ref().unwrap().position.unwrap(), 0);
    assert!(matches!(&heads[1].head, Some(Kind::Parked(head)) if head.through == 0 && head.chain.as_ref() == EMPTY_CHAIN));
    assert_eq!(heads[2].head, Some(refused(Reason::CutRetired(proto::refusal::CutRetired {
        cut: Some(proto::Cut { database_id: queries[2].database_id.clone(), position: Some(0), time_micros: None }),
    }))));
    assert!(matches!(&heads[3].head, Some(Kind::Refusal(refusal)) if refusal.reason == Some(gone(GoneCause::Unspecified))), "one database the principal may not read");
    assert!(matches!(&heads[4].head, Some(Kind::Refusal(refusal)) if matches!(refusal.reason, Some(Reason::Gone(_)))), "an id no name binds");
    assert!(heads[..2].iter().all(|head| head.version > 0));
}

#[tokio::test]
async fn heads_uses_one_observation_across_concurrent_head_replacement() {
    let fixture = Fixture::new();
    let db = fixture.create("awake", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let writer = Seat::new(writer.unwrap(), Vec::new(), std::time::Instant::now);
    let verifier: Arc<dyn logkeeper_contract::EvidenceVerifier> = fixture.memory.identities();
    let first = 9i64.to_be_bytes();
    writer.append(Lsn(1), vec![evidence_record(writer.segment().id, &first)], AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
    writer.roll(writer.segment().id, None).await.unwrap();
    let first_roll = fixture.log.head(&address).await.unwrap().unwrap();
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    writer.append(Lsn(2), vec![evidence_record(writer.segment().id, &19i64.to_be_bytes())], AppendKind::Other, verifier).await.unwrap();
    let replacement = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, first_roll.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_head();
    let (new, tag) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    fixture.changing.inner.put_if(&key, old, Condition::Matches(tag)).await.unwrap();
    *fixture.changing.after_get.lock().unwrap() = Some(new);
    fixture.take();

    let query = query(db);
    let route = fixture.heads.clone();
    let heads = route.bind(reader(&["awake"]).await, Some(hot.version.0)).heads(DecodedHeadsRequest::unchallenged(vec![DatabaseId::from_slice(&query.database_id).unwrap().into()])).await.into_parts().0;
    let answer = &heads[0];
    assert_eq!(answer.version, first_roll.version.0);
    assert_eq!(answer.scope.as_ref().unwrap().r#ref.as_ref().unwrap().writer_epoch, hot.version.0);
    assert_eq!(answer.cut, Some(proto::Cut { database_id: query.database_id, position: Some(1), time_micros: Some(9) }));
    assert_eq!(answer.frame_digest, Some(Bytes::copy_from_slice(&rtdb_log::segment_log::commitment::frame_digest(&evidence_record(writer.segment().id, &first).bytes).unwrap())));
    let Some(Kind::Awake(awake)) = &answer.head else { panic!("expected an awake answer: {answer:?}") };
    assert_eq!(decode(awake.sealed.as_ref().unwrap(), None).unwrap().0.id(), first_roll.value.segment().unwrap().id);
    assert_eq!(fixture.take().1, BTreeMap::from([("get", 1)]));
    assert_eq!(fixture.log.head(&address).await.unwrap().unwrap(), replacement);
}

#[tokio::test]
async fn heads_reads_the_awake_restorable_floor_from_one_register_version() {
    use rtdb_log::restorable_floor::RestorableFloor;
    use proto::restorable_floor::Evidence;

    let fixture = Fixture::new();
    let db = fixture.create("awake", 1).await;
    let address = address(db);
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let cold = log.head().await.unwrap();
    let (hot, writer) = log.seal(cold.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &9i64.to_be_bytes())]).unwrap().await.unwrap();
    let seal = fixture.log.seal_holding(writer.segment(), Lsn(1)).await.unwrap();
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    let raised = log.raise_restorable_floor(log.observe_head().await.unwrap(),
        RestorableFloor { position: 1, time_micros: Some(9) }, logkeeper_contract::Lsn(1)).await.unwrap();
    let (new, tag) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    fixture.changing.inner.put_if(&key, old, Condition::Matches(tag)).await.unwrap();
    *fixture.changing.after_get.lock().unwrap() = Some(new);
    fixture.take();

    let principal = reader(&["awake"]).await;
    let before = fixture.read(principal.clone(), &[query(db)]).await.pop().unwrap();
    assert!(matches!(before.head, Some(Kind::Awake(_))));
    assert_eq!(before.version, hot.version.0);
    let Evidence::Genesis(genesis) = before.restorable_floor.unwrap().evidence.unwrap() else { panic!("expected Genesis") };
    assert_eq!(genesis.segment_id.as_ref(), writer.segment().id.0.to_be_bytes().as_slice());
    assert_eq!(fixture.take().1, BTreeMap::from([("get", 1)]));

    let after = fixture.read(principal, &[query(db)]).await.pop().unwrap();
    assert!(matches!(after.head, Some(Kind::Awake(_))));
    assert_eq!(after.version, raised.version.0);
    assert_eq!(after.scope, before.scope);
    assert_eq!(after.cut, before.cut);
    assert_eq!(after.cut.unwrap().position.unwrap(), 0);
    let floor = after.restorable_floor.unwrap();
    assert_eq!(floor.cut.unwrap().position.unwrap(), 1);
    let Evidence::Exact(exact) = floor.evidence.unwrap() else { panic!("expected Exact") };
    assert_eq!(decode(&exact, None).unwrap(), (writer.segment().genesis.clone(), Some(seal)));
    assert_eq!(fixture.take().1, BTreeMap::from([("get", 1)]));
}

#[tokio::test]
async fn heads_reports_the_fork_cut_until_the_first_own_raise() {
    use crate::protocol::seal_evidence::verify_fork_birth;
    use proto::restorable_floor::Evidence;
    use rtdb_log::restorable_floor::RestorableFloor;
    use rtdb_history::lineage::{Birth, ForkOrigin, ForkPoint, ForkedBirth};
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};
    use rtdb_log::sealed_frame::SealedBirth;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let parent = fixture.create("parent", 1).await;
    let child = fixture.bind("child", 2).await;
    let pool = fixture.logs.of(&Pool::new("pool")).await.unwrap();
    let parent_log = pool.database(parent.0);
    let child_log = pool.database(child.0);
    let cold = parent_log.head().await.unwrap();
    let (_, writer) = parent_log.seal(cold.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &5i64.to_be_bytes())]).unwrap().await.unwrap();
    let root = Bytes::from_static(b"parent catalog");
    let checkpoint = writer.checkpoint(Lsn(1), root_digest(&root), Lsn(0)).unwrap();
    fixture.roots.0.lock().unwrap().push(FetchedRoot {
        bytes: root, db: address(parent), through: checkpoint.through, chain: checkpoint.chain,
        basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
    });
    let cold = child_log.adopt_fork(Bytes::from_static(b"inherited"),
        RootBasis::Fork { parent: Box::new(checkpoint), cap: Lsn(1) }).await.unwrap();
    let principal = reader(&["child"]).await;
    let pending = fixture.read(principal.clone(), &[query(child)]).await.pop().unwrap();
    assert!(matches!(pending.head, Some(Kind::Refusal(proto::Refusal { reason: Some(Reason::Unavailable(_)), .. }))));
    assert_eq!(child_log.head().await.unwrap(), cold);

    let (hot, writer) = child_log.seal(cold.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let at = Lsn(hot.value.recorded().0 + 1);
    let fork = ForkedBirth::new(child.0.into(), ForkOrigin::Branch {
        from: ForkPoint {
            cut: TimedCut { basis: Cut::new(parent.0.into_bytes(), 1), system_time: Timestamp(5) },
            filter: None,
        },
    }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    writer.send(at, vec![evidence_record_with_birth(writer.segment().id, b"birth", Some(Birth::Forked(fork)))]).unwrap().await.unwrap();
    let birth = SealedBirth::from_batch(child_log.frame_batch(writer.segment(), at).await.unwrap()).unwrap();
    child_log.scoped_heads().unwrap().publish_birth(&birth).await.unwrap();
    let awake = fixture.read(principal.clone(), &[query(child)]).await.pop().unwrap();
    assert!(matches!(awake.head, Some(Kind::Awake(_))));
    assert_eq!(capable_head(&fixture, store, child).await, awake, "a grant hears the head of an ordinary fork unsealed");
    let floor = awake.restorable_floor.unwrap();
    assert_eq!(floor.cut, Some(proto::Cut { database_id: query(child).database_id, position: Some(1), time_micros: Some(5) }));
    let Some(Evidence::ForkBirth(proof)) = floor.evidence else { panic!("expected the child's sealed birth") };
    assert_eq!(verify_fork_birth(&proof).unwrap(), fork);
    assert_eq!(awake.birth, Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Forked(proof.clone())) }));

    let at = Lsn(at.0 + 1);
    writer.send(at, vec![evidence_record(writer.segment().id, &9i64.to_be_bytes())]).unwrap().await.unwrap();
    let raised = child_log.raise_restorable_floor(child_log.observe_head().await.unwrap(),
        RestorableFloor { position: at.0, time_micros: Some(9) }, logkeeper_contract::Lsn(at.0)).await.unwrap();
    let own = fixture.read(principal, &[query(child)]).await.pop().unwrap();
    assert!(matches!(own.head, Some(Kind::Awake(_))));
    assert_eq!(own.version, raised.version.0);
    assert_eq!(own.restorable_floor.unwrap().cut.unwrap().position.unwrap(), at.0);
    assert_eq!(own.birth, Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Forked(proof)) }));
}

/// A database of this cell that continues version 4 of a database of another cell, open and with its signed birth.
async fn imported(fixture: &Fixture, name: &str, n: u128) -> Db {
    use rtdb_history::{frame_header::FrameCoordinates, lineage::{Audience, AudienceSalt, Birth, BirthStatement, ForkPoint, ForkedBirth}};
    use rtdb_log::sealed_frame::SealedBirth;
    use rtdb_value::coord::{Cut, TimedCut, Version};

    let db = fixture.create(name, n).await;
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let cold = log.head().await.unwrap();
    let writer = log.seal(cold.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_parts().1.unwrap();
    let lost = [0xee; 16];
    let point = ForkPoint { cut: TimedCut { basis: Cut::new(lost, 4), system_time: Timestamp(5) }, filter: None };
    let terms = BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]));
    let birth = ForkedBirth::imported(db.0.into(), DatabaseId(lost), point, [3; 32], terms).unwrap();
    let coordinates = FrameCoordinates::aligned_at(Lsn(0), Version(4)).unwrap();
    writer.send(Lsn(1), vec![evidence_record_at(writer.segment().id, b"birth", Some(Birth::Forked(birth)), coordinates)]).unwrap().await.unwrap();
    let birth = SealedBirth::from_batch(log.frame_batch(writer.segment(), Lsn(1)).await.unwrap()).unwrap();
    log.scoped_heads().unwrap().publish_birth(&birth).await.unwrap();
    db
}

#[tokio::test]
async fn a_capability_caller_gets_the_sealed_head_of_an_imported_database_with_its_challenge() {
    use rtdb_adapter_api::evidence::{observation::Asked, recovery_certificate::verify_regional_head};
    use rtdb_trust::capability::PoolSigner;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let db = imported(&fixture, "imported", 41).await;
    let bound = Arc::clone(&fixture.heads).bind(database_reader(&fixture, store, db).await, None);
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while watch.roots.signer().is_none() { tokio::task::yield_now().await; }
    }).await.unwrap();
    let ask = async |challenge: Option<[u8; 32]>| {
        let request = proto::HeadsRequest {
            databases: vec![query(db)], writer_epoch: None, challenge: challenge.map(|bytes| Bytes::copy_from_slice(&bytes)),
        };
        let (reply, release) = crate::verbs::heads(&bound, request).await.unwrap().into_parts();
        assert!(release.is_some());
        let Some(proto::heads_reply::Outcome::Read(mut read)) = reply.outcome else { panic!("expected head evidence") };
        let head = read.heads.remove(0);
        assert!(matches!(head.head, Some(Kind::Awake(_))), "{:?}", head.head);
        head
    };
    let signer = PoolSigner::new(1, &[1; 32]).slot();
    let named = proto::HeadsRequest {
        databases: vec![proto::HeadQuery { incarnation_name: Some("imported".into()), ..query(db) }], writer_epoch: None,
        challenge: Some(Bytes::from_static(&[5; 32])),
    };
    let (reply, _) = crate::verbs::heads(&bound, named).await.unwrap().into_parts();
    let Some(proto::heads_reply::Outcome::Read(mut named)) = reply.outcome else { panic!("expected head evidence") };
    let named = named.heads.remove(0);
    let verify = |head: &proto::HeadEvidence, challenge| {
        let asked = Asked { challenge, now: Timestamp(watch.wall.now().as_micros()), max_age_micros: 60_000_000, max_ahead_micros: 60_000_000 };
        verify_regional_head(head, "cell", "pool", &signer, &asked)
    };

    let before = watch.wall.now().as_micros();
    let answered = ask(Some([5; 32])).await;
    assert_eq!(answered.challenge.as_deref(), Some(&[5; 32][..]));
    assert!(answered.observed_at_micros.unwrap() >= before);
    verify(&answered, [5; 32]).unwrap();
    assert!(verify(&answered, [6; 32]).is_err(), "an answer to another request");
    let mut edited = answered;
    edited.version += 1;
    assert!(verify(&edited, [5; 32]).is_err(), "the seal covers the head");

    assert!(named.incarnation_generation.is_some());
    verify(&named, [5; 32]).unwrap();
    assert!(verify(&proto::HeadEvidence { incarnation_generation: None, ..named }, [5; 32]).is_err(), "the seal covers the incarnation");

    let unchallenged = ask(None).await;
    assert!(!unchallenged.regional_seal.is_empty());
    assert_eq!((unchallenged.challenge.as_ref(), unchallenged.observed_at_micros), (None, None));
    assert!(verify(&unchallenged, [5; 32]).is_err());
}

/// The head of `db` as the holder of a grant over `db` hears it for a request with a challenge, past the check of the reply.
async fn capable_head(fixture: &Fixture, store: rtdb_blob::RegisterSpace, db: Db) -> proto::HeadEvidence {
    let bound = Arc::clone(&fixture.heads).bind(database_reader(fixture, store, db).await, None);
    let request = proto::HeadsRequest {
        databases: vec![query(db)], writer_epoch: None, challenge: Some(Bytes::from_static(&[5; 32])),
    };
    let (reply, release) = crate::verbs::heads(&bound, request).await.unwrap().into_parts();
    assert!(release.is_some());
    let Some(proto::heads_reply::Outcome::Read(mut read)) = reply.outcome else { panic!("expected head evidence") };
    read.heads.remove(0)
}

#[tokio::test]
async fn a_grant_that_does_not_cover_a_database_hears_of_it_as_of_an_unknown_id() {
    use rtdb_database::attached::TenantAccess;
    use rtdb_trust::capability::{Coverage, DUE_TICKET_MICROS, LabelCoverage};
    use rtdb_value::scope::ScopeGrant;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let orders = fixture.create("orders", 111).await;
    let other = fixture.create("other", 112).await;
    let hidden = fixture.bind_with_birth_access("hidden", 113, Some(TenantAccess::Hidden)).await;
    let issue = route_feed_chains(&fixture, store).await;
    let read = RightSet::only(Right::Read);
    let over = |db: Db, labels| Coverage::Database {
        id: db.0.into_bytes(), birth_key: rtdb_log::feed_key::at_birth(&[], db.0), labels,
    };
    let (known, unknown) = (DatabaseId(orders.0.into_bytes()), DatabaseId([0x77; 16]));
    let unauthorized = [(); 3].map(|()| Reason::Unauthorized(Default::default()));
    let part = LabelCoverage::Only(ScopeGrant { read: [b"private".to_vec()].into(), ..Default::default() });
    for (coverage, rights) in [
        (over(other, LabelCoverage::All), read),
        (over(orders, part), read.with(Right::ReadProtected)),
        (over(orders, LabelCoverage::All), RightSet::only(Right::ReadFootprint)),
    ] {
        let bound = Arc::clone(&fixture.heads).bind(issue(coverage, rights), None);
        assert_eq!(history_refusals(&bound, known).await, unauthorized);
        assert_eq!(history_refusals(&bound, unknown).await, unauthorized);
    }
    // A stranger holds a grant for the whole cell, and the audience of the database does not hold the stranger.
    let stranger = Arc::clone(&fixture.heads).bind(issue(Coverage::Cell, read), None);
    assert_eq!(history_refusals(&stranger, DatabaseId(hidden.0.into_bytes())).await, unauthorized);
    assert_eq!(history_refusals(&stranger, unknown).await, unauthorized);

    let own = issue(over(orders, LabelCoverage::All), read);
    let bound = Arc::clone(&fixture.heads).bind(Arc::clone(&own), None);
    let head = async || bound.heads(DecodedHeadsRequest::unchallenged(vec![known.into()])).await.into_parts().0.remove(0).head;
    assert!(matches!(head().await, Some(Kind::Parked(_))));
    // The clock of the proofs never goes back, so one check after the last moment of the grant ends it.
    let after = fixture.heads.pool_watch.as_ref().unwrap().wall.now().as_micros() + 2 * DUE_TICKET_MICROS;
    assert!(own.capability().unwrap().check(WallTime::from_micros(after)).is_err());
    let ended = history_refusals(&bound, known).await;
    assert!(ended.iter().all(|reason| matches!(reason, Reason::Unauthorized(_))), "{ended:?}");
    assert_eq!(history_refusals(&bound, unknown).await, ended, "an ended grant does not learn that the id has a database");
}

#[tokio::test]
async fn a_grant_hears_the_incarnation_of_its_own_database_under_the_published_name_or_the_id() {
    use rtdb_trust::capability::{Coverage, LabelCoverage};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let orders = fixture.create("orders", 121).await;
    let other = fixture.create("other", 122).await;
    let issue = route_feed_chains(&fixture, store).await;
    let over = |db: Db| Arc::clone(&fixture.heads).bind(issue(Coverage::Database {
        id: db.0.into_bytes(), birth_key: rtdb_log::feed_key::at_birth(&[], db.0), labels: LabelCoverage::All,
    }, RightSet::only(Right::Read)), None);
    // The answer goes through the check of the reply, as on the wire.
    let ask = async |bound: &BoundHeads, database_id: Bytes, name: &str| {
        let request = proto::HeadsRequest {
            databases: vec![proto::HeadQuery { database_id, incarnation_name: Some(name.into()) }], writer_epoch: None, challenge: None,
        };
        let (reply, _) = crate::verbs::heads(bound, request).await.unwrap().into_parts();
        let Some(proto::heads_reply::Outcome::Read(mut read)) = reply.outcome else { panic!("expected head evidence") };
        read.heads.remove(0)
    };
    let refused = |head: proto::HeadEvidence| match head.head {
        Some(Kind::Refusal(refusal)) => refusal.reason.unwrap(),
        head => panic!("expected a refusal, got {head:?}"),
    };
    let id = query(orders).database_id;
    let account = Arc::clone(&fixture.heads).bind(reader(&["orders"]).await, None);
    let expected = ask(&account, id.clone(), "orders").await;
    assert!(expected.incarnation_generation.is_some());

    let own = over(orders);
    assert_eq!(ask(&own, id.clone(), "orders").await, expected);
    assert_eq!(ask(&own, id.clone(), &orders.0.to_string()).await, expected, "the id stands for the published name");
    // The name of another database, its id and a name that nobody has are one and the same to it.
    for name in ["other".to_owned(), other.0.to_string(), "nobody".to_owned()] {
        assert_eq!(refused(ask(&own, id.clone(), &name).await), gone(GoneCause::Unspecified), "{name}");
    }

    let foreign = over(other);
    for name in ["orders".to_owned(), orders.0.to_string()] {
        assert_eq!(refused(ask(&foreign, id.clone(), &name).await), Reason::Unauthorized(Default::default()));
        assert_eq!(refused(ask(&foreign, Bytes::from_static(&[0x77; 16]), &name).await), Reason::Unauthorized(Default::default()));
    }
}

#[tokio::test]
async fn a_grant_opens_a_fence_ledger_for_a_swap_only_with_write_on_that_database() {
    use rtdb_trust::capability::LabelCoverage;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let ledger = fixture.create("ledger", 131).await;
    let other = fixture.create("other", 132).await;
    let read = RightSet::only(Right::Read);
    let write = read.with(Right::Write);
    let issue = chains_within(&fixture, store, write.with(Right::ReadProtected)).await;
    let over = |db: Db, labels, rights| Arc::clone(&fixture.heads).bind(issue(rtdb_trust::capability::Coverage::Database {
        id: db.0.into_bytes(), birth_key: rtdb_log::feed_key::at_birth(&[], db.0), labels,
    }, rights), None);
    let asked = DatabaseId(ledger.0.into_bytes());
    assert_eq!(over(ledger, LabelCoverage::All, write).fence_ledger_name(asked).await, Ok("ledger".to_owned()));
    let part = LabelCoverage::Only(rtdb_value::scope::ScopeGrant {
        read: [b"team".to_vec()].into(), write: [b"team".to_vec()].into(),
    });
    for refused in [
        over(ledger, LabelCoverage::All, read), over(other, LabelCoverage::All, write), over(ledger, part, write.with(Right::ReadProtected)),
    ] {
        assert_eq!(refused.fence_ledger_name(asked).await, Err(Reason::Unauthorized(Default::default())));
        assert_eq!(refused.fence_ledger_name(DatabaseId([0x77; 16])).await, Err(Reason::Unauthorized(Default::default())));
    }
}

#[tokio::test]
async fn heads_reports_created_birth_before_and_after_restorable_floor_advances() {
    use crate::protocol::seal_evidence::verify_created_birth;
    use proto::restorable_floor::Evidence;
    use rtdb_log::restorable_floor::RestorableFloor;
    use rtdb_history::lineage::Birth;
    use rtdb_log::sealed_frame::SealedBirth;
    use rtdb_value::coord::WriterEpoch;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let db = fixture.create("created", 1).await;
    let pool = fixture.logs.of(&Pool::new("pool")).await.unwrap();
    let log = pool.database(db.0);
    let cold = log.head().await.unwrap();
    let (hot, writer) = log.seal(cold.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let created = Birth::Created { database: db.0.into(), writer_epoch: WriterEpoch(hot.version.0), lineage_policy: rtdb_history::lineage::LineagePolicy::Mutable, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) };
    writer.send(Lsn(1), vec![evidence_record_with_birth(writer.segment().id, b"birth", Some(created))]).unwrap().await.unwrap();
    let birth = SealedBirth::from_batch(log.frame_batch(writer.segment(), Lsn(1)).await.unwrap()).unwrap();
    let asked = rtdb_head_look::AskedHead::new("cell", pool_id().domain.as_str(), DatabaseId::from(db.0)).unwrap();
    assert_eq!(rtdb_head_look::look_at_birth(fixture.changing.as_ref(), &asked).await, rtdb_head_look::BirthLook::Unsigned);
    log.scoped_heads().unwrap().publish_birth(&birth).await.unwrap();
    // An operator of the domain takes the birth from the store as the writer signed it.
    let looked = rtdb_head_look::look_at_birth(fixture.changing.as_ref(), &asked).await;
    assert_eq!(looked, rtdb_head_look::BirthLook::Signed(Box::new(birth.clone())));

    let principal = reader(&["created"]).await;
    let initial = fixture.read(principal.clone(), &[query(db)]).await.pop().unwrap();
    // A grant hears the same head, unsealed and without the challenge that it sent.
    assert_eq!(capable_head(&fixture, store, db).await, initial);
    let Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(proof)) }) = initial.birth else {
        panic!("expected signed created birth evidence");
    };
    let (verified, genesis) = verify_created_birth(&proof).unwrap();
    assert_eq!(verified, created);
    assert_eq!(genesis.id(), writer.segment().id);
    let Some(Evidence::Genesis(start)) = initial.restorable_floor.unwrap().evidence else { panic!("expected Genesis floor") };
    assert_eq!(start.segment_id.as_ref(), writer.segment().id.0.to_be_bytes().as_slice());

    writer.send(Lsn(2), vec![evidence_record(writer.segment().id, &15i64.to_be_bytes())]).unwrap().await.unwrap();
    log.raise_restorable_floor(log.observe_head().await.unwrap(),
        RestorableFloor { position: 2, time_micros: Some(15) }, logkeeper_contract::Lsn(2)).await.unwrap();
    let after = fixture.read(principal, &[query(db)]).await.pop().unwrap();
    let floor = after.restorable_floor.unwrap();
    assert_eq!(floor.cut.unwrap().position.unwrap(), 2);
    assert!(matches!(floor.evidence, Some(Evidence::Exact(_))));
    assert_eq!(after.birth, Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(proof)) }));
}

#[test]
fn heads_reports_the_declared_loss_successors_surviving_basis() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    det.block_on(async move {
    use crate::protocol::seal_evidence::verify_fork_birth;
    use logkeeper_contract::LossEvidence;
    use proto::restorable_floor::Evidence;
    use rtdb_history::lineage::{Birth, ForkOrigin, ForkPoint, ForkedBirth, LossStart};
    use rtdb_log::{sealed_frame::SealedBirth, seat::Seat};
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

    let fixture = Fixture::new();
    let cell = Cell::new("cell");
    let pool = Pool::new("pool");
    let lost = fixture.create("orders", 1).await;
    let successor = Db(Uuid::from_u128(2));
    let log = fixture.logs.of(&pool).await.unwrap().database(lost.0);
    let (hot, writer) = log.seal(log.head().await.unwrap().version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &5i64.to_be_bytes())]).unwrap().await.unwrap();
    let root = Bytes::from_static(b"surviving catalog");
    let checkpoint = writer.checkpoint(Lsn(1), root_digest(&root), Lsn(0)).unwrap();
    fixture.roots.0.lock().unwrap().push(FetchedRoot {
        bytes: root, db: address(lost), through: checkpoint.through, chain: checkpoint.chain,
        basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
    });
    let successor_log = log.sibling(successor.0);
    let cold = successor_log.adopt_fork(Bytes::from_static(b"successor catalog"),
        RootBasis::Fork { parent: Box::new(checkpoint.clone()), cap: Lsn(1) }).await.unwrap();

    let names = fixture.registers.control_records();
    let predecessor = names.named(&cell, lost).await.unwrap().unwrap();
    let birth_access = predecessor.value.birth_access.clone();
    names.create_named(&cell, successor, &NamedRecord { succeeds: Some(lost), birth_access, ..NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()) })
        .await.unwrap().applied().unwrap();
    let keepers: Vec<_> = writer.segment().genesis.members[..2].iter().map(|member| member.keeper).collect();
    for keeper in &keepers { fixture.memory.stop(*keeper); }
    log.seal_terminal_at(hot.version, Next::End(Ending::Lost {
        evidence: LossEvidence { keepers: keepers.clone(), statement: Bytes::from_static(b"terminated") },
        durable: Some(checkpoint.clone()),
        successor: Some((pool_id(), address(successor).db)),
    }), Bytes::from(serde_json::json!({"predecessor": hot.version.0}).to_string())).await.unwrap();
    for keeper in keepers { fixture.memory.replace_store(keeper); }
    names.succeed_name(&cell, &pool, "orders", lost, successor).await.unwrap();
    assert_eq!(names.read_named_route(&cell, "orders").await.unwrap().unwrap().value.database, successor);
    assert_eq!(names.named(&cell, lost).await.unwrap().unwrap().value, predecessor.value);

    let loss_birth = ForkedBirth::new(successor.0.into(), ForkOrigin::SucceedsLoss {
        lost: lost.0.into(),
        start: LossStart::At(ForkPoint {
            cut: TimedCut { basis: Cut::new(lost.0.into_bytes(), 1), system_time: Timestamp(5) },
            filter: None,
        }),
    }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    let (succ_hot, succ_writer) = Seat::seal_hot(&successor_log, &cold, Some(lost.0.into())).await.unwrap().unwrap().into_parts();
    let succ_writer = succ_writer.unwrap();
    let at = Lsn(succ_hot.value.recorded().0 + 1);
    succ_writer.send(at, vec![evidence_record_with_birth(succ_writer.segment().id, b"loss-birth", Some(Birth::Forked(loss_birth)))]).unwrap().await.unwrap();
    let birth = SealedBirth::from_batch(successor_log.frame_batch(succ_writer.segment(), at).await.unwrap()).unwrap();
    successor_log.scoped_heads().unwrap().publish_birth(&birth).await.unwrap();

    let answered = fixture.read(reader(&["orders"]).await, &[query(successor)]).await.pop().unwrap();
    assert!(matches!(answered.head, Some(Kind::Awake(_))), "{:?}", answered.head);
    let floor = answered.restorable_floor.unwrap();
    assert_eq!(floor.cut, Some(proto::Cut { database_id: query(successor).database_id, position: Some(1), time_micros: Some(5) }));
    let Some(Evidence::ForkBirth(evidence)) = floor.evidence else { panic!("expected signed loss birth evidence") };
    assert_eq!(verify_fork_birth(&evidence).unwrap(), loss_birth);
    });
}

#[tokio::test]
async fn heads_reads_the_retained_exact_parked_seal_after_segment_drop() {
    use rtdb_cell_records::seal_history::SealHistory;
    use rtdb_reclaim_ledger::{seal_archive::Archive, seal_archive::SegmentRange};
    use rtdb_log::restorable_floor::RestorableFloor;

    let store = rtdb_unit_store::memory::writer_for(Uuid::from_u128(1));
    let fixture = Fixture::with_collaborators(CellHeadsCollaborators {
        seal_history: Some(SealHistory::new(store.clone(), "domain".into())), ..Default::default()
    });
    let db = fixture.create("parked", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let segment = writer.segment().clone();
    let bytes = 9i64.to_be_bytes();
    let records = vec![evidence_record(segment.id, &bytes)];
    let expected = logkeeper_contract::AppendExpectation::for_records(segment.id, Lsn(1), &records, None).unwrap();
    let end = writer.send(Lsn(1), records).unwrap()
        .resolve_verified(&segment, &expected, &*fixture.memory.identities()).await.unwrap();
    let seal = writer.committed_seal(Lsn(1)).unwrap();
    let root = Bytes::from_static(b"root at 1");
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let digest = rtdb_log::segment_log::commitment::frame_digest(&evidence_record(writer.segment().id, &bytes).bytes).unwrap();
    let parked = log.seal_parked(hot.version, rtdb_log::ParkedRoot::assumed(root.clone(), Lsn(1), end.chain(), Lsn(0)),
        RecordedCut::parked(Some(9), digest)).await.unwrap();
    let checkpoint = parked.value.checkpoint().unwrap();
    let basis = RootBasis::Checkpoint(Box::new(checkpoint.clone()));
    fixture.roots.0.lock().unwrap().push(FetchedRoot { bytes: root.clone(), db: address.clone(), through: Lsn(1), chain: end.chain(), basis: basis.clone() });
    let kept = WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) };
    fixture.registers.control_records().keep_parked_seal(&Cell::new("cell"), db,
        &rtdb_cell_records::records::ParkedSeal::Exact {
            writer_epoch: parked.version.0, sealed: kept.bytes().unwrap(),
        }).await.unwrap();
    let named = log.name_checkpoint(checkpoint, fixture.roots.as_ref()).await.unwrap();
    fixture.log.drop_segment(&segment, &named).await.unwrap();
    log.release_fixture(&segment).await.unwrap();
    let record = evidence_record(writer.segment().id, &bytes);
    let opening = rtdb_log::segment_log::commitment::StoredFrame::decode(&record.bytes).unwrap().opening;
    let pack = rtdb_log::seal_pack::encode(&segment.genesis, &[seal], &[opening], logkeeper_contract::Replication::Standard).unwrap();
    let archive = Archive::new(store.as_ref(), "domain", db.0, logkeeper_contract::Replication::Standard);
    let pack = archive.keep(store.as_ref(), SegmentRange { first: Lsn(1), last: Lsn(1), segment: segment.id.0 }, pack).await.unwrap();
    archive.publish(pack).await.unwrap();
    let observed = log.observe_head().await.unwrap();
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    log.raise_restorable_floor(observed, RestorableFloor { position: 1, time_micros: Some(9) }, logkeeper_contract::Lsn(1)).await.unwrap();
    let (new, tag) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    fixture.changing.inner.put_if(&key, old, Condition::Matches(tag)).await.unwrap();
    *fixture.changing.after_get.lock().unwrap() = Some(new);
    fixture.take();

    let principal = reader(&["parked"]).await;
    let heads = fixture.read(principal.clone(), &[query(db)]).await;
    assert_eq!(heads[0].version, parked.version.0);
    assert_eq!(heads[0].cut.as_ref().unwrap().time_micros, Some(9));
    assert_eq!(heads[0].frame_digest.as_deref(), Some(digest.as_slice()));
    let Some(Kind::Parked(evidence)) = &heads[0].head else { panic!("expected parked evidence: {heads:?}") };
    assert_eq!(evidence.root, root);
    assert_eq!(RootBasis::decode(&evidence.basis), Some(basis));
    let Some(proto::parked_head::Evidence::Exact(exact)) = &evidence.evidence else { panic!("expected Exact evidence") };
    assert_eq!(exact.kind, i32::from(proto::SealKind::Exact));
    assert_eq!(decode(exact, None).unwrap(), (kept.genesis.clone(), kept.seal));
    let floor = heads[0].restorable_floor.as_ref().unwrap();
    assert_eq!(floor.cut.as_ref().unwrap().position.unwrap(), 0);
    let Some(proto::restorable_floor::Evidence::Genesis(genesis)) = &floor.evidence else { panic!("expected Genesis evidence") };
    assert_eq!(genesis.segment_id.as_ref(), segment.id.0.to_be_bytes().as_slice());
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));

    let heads = fixture.read(principal, &[query(db)]).await;
    assert_eq!(heads[0].version, parked.version.0 + 1);
    assert_eq!(heads[0].scope.as_ref().unwrap().r#ref.as_ref().unwrap().writer_epoch, parked.version.0);
    let floor = heads[0].restorable_floor.as_ref().unwrap();
    assert_eq!(floor.cut, heads[0].cut);
    let Some(proto::restorable_floor::Evidence::Exact(exact)) = &floor.evidence else { panic!("expected Exact floor evidence") };
    assert_eq!(decode(exact, None).unwrap(), (kept.genesis, kept.seal));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));
}

#[tokio::test]
async fn heads_returns_fence_backed_evidence_that_cannot_anchor_a_batch() {
    use crate::protocol::seal_evidence::{verify_parked_exact, verify_parked_fence};

    let fixture = Fixture::new();
    let db = fixture.create("parked", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let writer_ref = writer.as_ref().unwrap();
    let writer_segment = writer_ref.segment().clone();
    let records = vec![evidence_record(writer_segment.id, &9i64.to_be_bytes())];
    let expected = logkeeper_contract::AppendExpectation::for_records(writer_segment.id, Lsn(1), &records, None).unwrap();
    let at = writer_ref.send(Lsn(1), records).unwrap()
        .resolve_verified(&writer_segment, &expected, &*fixture.memory.identities()).await.unwrap().end();
    let continuation = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, hot.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_head();
    let segment = continuation.value.segment().unwrap();
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let cut = log.observe_head().await.unwrap().cut;
    let parked = log.seal_parked(continuation.version, rtdb_log::ParkedRoot::assumed(
        Bytes::from_static(b"empty checkpoint"), at, chain_base(segment.id), Lsn(0),
    ), cut).await.unwrap();
    fixture.take();

    let heads = fixture.read(reader(&["parked"]).await, &[query(db)]).await;
    let Some(Kind::Parked(head)) = &heads[0].head else { panic!("expected a parked head: {heads:?}") };
    assert!(matches!(&head.evidence, Some(proto::parked_head::Evidence::FenceBacked(_))));
    assert_eq!(head.through, at.0);
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let checkpoint = verify_parked_fence(&heads[0], log.verifier.as_ref()).unwrap();
    assert_eq!(Some(&checkpoint), parked.value.checkpoint());
    assert!(verify_parked_exact(&heads[0]).is_err());
    assert_eq!(fixture.take().1, BTreeMap::from([("get", 1)]));

    use proto::{retained_footprint::BoundReason, retained_footprint_entry::Outcome, work_bound::Bound};
    let route = fixture.heads.clone();
    let answer = route.bind(footprint_reader(&["parked"]).await, None).retained_footprint(vec![footprint_query(db)]).await.into_parts().0;
    let Some(Outcome::Footprint(footprint)) = &answer[0].outcome else { panic!("{answer:?}") };
    assert_eq!(footprint.head_version, parked.version.0);
    assert_eq!(footprint.cut.as_ref().unwrap().position.unwrap(), at.0);
    assert_eq!(footprint.restorable_floor.as_ref().unwrap().position.unwrap(), 0);
    assert_eq!(footprint.bound_reason, BoundReason::InventoryUnavailable as i32);
    assert_eq!(footprint.retained_bytes.as_ref().unwrap().bound, Some(Bound::Unknown(Empty {})));
    assert!(fixture.take().0.is_empty());
}

#[tokio::test]
async fn footprint_counts_the_birth_root_and_preserves_a_quarantined_entry() {
    use proto::{retained_footprint::BoundReason, retained_footprint_entry::Outcome, work_bound::Bound};
    use rtdb_cell::head_access::FootprintInventory;
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::{ColdImage, put_birth_root}};
    use rtdb_cell_records::records::{QuarantineRecord, QuarantineStatus};

    let cell = crate::cell::test_support::hosted_cell::HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(1)));
    let fixture = Fixture::with_collaborators(CellHeadsCollaborators {
        footprint_inventory: Some(FootprintInventory::new(cell.storage().clone())), ..Default::default()
    });
    let blank = fixture.bind("blank", 1).await;
    let blank_db = blank;
    let birth = ColdImage::empty(DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    put_birth_root(cell.storage().store().as_ref(), blank.0, &birth, None).await.unwrap();
    fixture.log.birth(&address(blank), logkeeper_contract::Birth::empty(address(blank).db, birth.root.clone())).await.unwrap();
    let quarantined = fixture.create("incident", 2).await;
    let incident = QuarantineRecord { genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending };
    fixture.registers.control_records().record_quarantine(&Cell::new("cell"), quarantined, &incident).await.unwrap();
    let denied = fixture.create("private", 3).await;
    fixture.take();

    let route = fixture.heads.clone();
    let answer = route.bind(footprint_reader(&["blank", "incident"]).await, None)
        .retained_footprint(vec![footprint_query(quarantined), footprint_query(denied), footprint_query(blank)]).await.into_parts().0;
    let [incident, private, blank] = answer.as_slice() else { panic!("{answer:?}") };
    let Some(Outcome::Footprint(incident)) = &incident.outcome else { panic!("{incident:?}") };
    assert_eq!(incident.bound_reason, BoundReason::WriterQuarantined as i32);
    assert_eq!(incident.retained_bytes.as_ref().unwrap().bound, Some(Bound::Unknown(Empty {})));
    assert!(matches!(private.outcome.as_ref(), Some(Outcome::Refusal(proto::Refusal { reason: Some(Reason::Unauthorized(_)), .. }))));
    let Some(Outcome::Footprint(blank)) = &blank.outcome else { panic!("{blank:?}") };
    assert_eq!(blank.cut.as_ref().unwrap().position.unwrap(), 0);
    assert_eq!(blank.restorable_floor.as_ref().unwrap().position.unwrap(), 0);
    assert_eq!(blank.retained_bytes.as_ref().unwrap().bound, Some(Bound::Exact(birth.stored_bytes(blank_db.0).unwrap().len() as u64)));
    assert!(fixture.take().0.is_empty());
}

#[tokio::test]
async fn footprint_counts_only_confirmed_catalog_storage_at_a_parked_cut() {
    use proto::{retained_footprint::BoundReason, retained_footprint_entry::Outcome, work_bound::Bound};
    use rtdb_cell::head_access::FootprintInventory;
    use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, RootRef, root_object};
    use rtdb_log::restorable_floor::RestorableFloor;

    let cell = crate::cell::test_support::hosted_cell::HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(1)));
    let fixture = Fixture::with_collaborators(CellHeadsCollaborators {
        footprint_inventory: Some(FootprintInventory::new(cell.storage().clone())), ..Default::default()
    });
    let db = fixture.create("parked", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let segment = writer.segment().clone();
    let bytes = 9i64.to_be_bytes();
    let records = vec![evidence_record(segment.id, &bytes)];
    let expected = logkeeper_contract::AppendExpectation::for_records(segment.id, Lsn(1), &records, None).unwrap();
    let end = writer.send(Lsn(1), records).unwrap()
        .resolve_verified(&segment, &expected, &*fixture.memory.identities()).await.unwrap();
    let root = ColdRoot::Root(RootRef {
        history: Default::default(),
        through: end.end(), last_masking: Lsn(0), depth: 0, owed: Vec::new(),
        root_publish: rtdb_catalog::publish::RootPublish {
            frontier: rtdb_value::coord::Version(1), through: rtdb_value::coord::Lsn(1),
            root: [7; 32], chain: end.chain(), fold: [8; 32],
            t_through: rtdb_value::timestamp::Timestamp(9), reader_lease_floor: rtdb_value::timestamp::Timestamp(0),
            writer_history_floor: 0,
        },
    }).encode().unwrap();
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let frame = evidence_record(segment.id, &bytes);
    let digest = rtdb_log::segment_log::commitment::frame_digest(&frame.bytes).unwrap();
    let parked = log.seal_parked(hot.version, rtdb_log::ParkedRoot::assumed(root, end.end(), end.chain(), Lsn(0)),
        RecordedCut::parked(Some(9), digest)).await.unwrap();
    let image = ColdImage::of_cold_head(&parked.value).unwrap();
    let stored = image.stored_bytes(db.0).unwrap();
    root_object(db.0, image.through, hot.version.0, image.catalog().unwrap(), &stored).unwrap().write(cell.storage().store().as_ref(), stored.clone()).await.unwrap();
    fixture.take();

    let route = fixture.heads.clone();
    let backend = route.bind(footprint_reader(&["parked"]).await, None);
    let answer = backend.retained_footprint(vec![footprint_query(db)]).await.into_parts().0;
    let Some(Outcome::Footprint(footprint)) = &answer[0].outcome else { panic!("{answer:?}") };
    assert_eq!(footprint.head_version, parked.version.0);
    assert_eq!(footprint.cut.as_ref().unwrap().position.unwrap(), 1);
    assert_eq!((footprint.cut.as_ref().unwrap().time_micros, footprint.order_time_micros), (Some(9), Some(9)));
    assert_eq!(footprint.retained_bytes.as_ref().unwrap().bound, Some(Bound::LowerBound(stored.len() as u64)));
    assert!(fixture.take().0.is_empty());

    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 1, time_micros: Some(9) }, logkeeper_contract::Lsn(1))
        .await.unwrap();
    let (new, tag) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    fixture.changing.inner.put_if(&key, old, Condition::Matches(tag)).await.unwrap();
    *fixture.changing.after_get.lock().unwrap() = Some(new);

    let answer = backend.retained_footprint(vec![footprint_query(db)]).await.into_parts().0;
    let Some(Outcome::Footprint(footprint)) = &answer[0].outcome else { panic!("{answer:?}") };
    assert_eq!(footprint.head_version, parked.version.0);
    assert_eq!(footprint.bound_reason, BoundReason::HeadChanged as i32);
    assert_eq!(footprint.retained_bytes.as_ref().unwrap().bound, Some(Bound::Unknown(Empty {})));
}

#[tokio::test]
async fn scoped_head_confirmation_checks_the_writer_epoch() {
    let fixture = Fixture::new();
    let db = fixture.create("awake", 1).await;
    let cold = fixture.log.head(&address(db)).await.unwrap().unwrap();
    let (hot, _) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address(db), cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let epoch = hot.version.0;
    let principal = reader(&["awake"]).await;
    let route = Arc::clone(&fixture.heads);
    let refused = route.bind(Arc::clone(&principal), Some(epoch + 1)).heads(DecodedHeadsRequest::unchallenged(vec![DatabaseId(db.0.into_bytes()).into()])).await.into_parts().0;
    assert_eq!(refused[0].head, Some(refused_scope(db, epoch)));
    let matching = route.bind(principal, Some(epoch)).heads(DecodedHeadsRequest::unchallenged(vec![DatabaseId(db.0.into_bytes()).into()])).await.into_parts().0;
    assert!(matches!(matching[0].head, Some(Kind::Awake(_))));
}

#[tokio::test]
async fn serving_scope_survives_an_in_place_roll_and_changes_at_the_next_installation() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let database = address(db);
    let query = query(db);
    let cold = fixture.log.head(&database).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&database, cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let writer = Seat::new(writer.unwrap(), Vec::new(), std::time::Instant::now);
    writer.append(Lsn(1), vec![evidence_record(writer.segment().id, b"before roll")], AppendKind::Other, fixture.memory.identities()).await.unwrap();
    let principal = reader(&["orders"]).await;
    let route = Arc::clone(&fixture.heads);
    let before = route.bind(Arc::clone(&principal), None).serving_scope(DatabaseId::from_slice(&query.database_id).unwrap()).await.unwrap();

    let from = writer.segment().id;
    writer.roll(from, None).await.unwrap();
    let rolled = fixture.log.head(&database).await.unwrap().unwrap();
    assert!(rolled.version > hot.version);
    assert_ne!(writer.segment().id, from);
    fixture.take();

    let after = route.bind(Arc::clone(&principal), None).serving_scope(DatabaseId::from_slice(&query.database_id).unwrap()).await.unwrap();
    assert_eq!(after, before);
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));

    let current = route.bind(Arc::clone(&principal), Some(before.r#ref.as_ref().unwrap().writer_epoch)).heads(DecodedHeadsRequest::unchallenged(vec![DatabaseId::from_slice(&query.database_id).unwrap().into()])).await.into_parts().0;
    assert!(matches!(current[0].head, Some(Kind::Awake(_))));

    let successor = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&database, rolled.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_head();
    let new_scope = route.bind(Arc::clone(&principal), None).serving_scope(DatabaseId::from_slice(&query.database_id).unwrap()).await.unwrap();
    assert_eq!(new_scope.r#ref.as_ref().unwrap().writer_epoch, successor.version.0);
    assert!(new_scope.r#ref.as_ref().unwrap().writer_epoch > before.r#ref.as_ref().unwrap().writer_epoch);
    let stale = route.bind(principal, Some(before.r#ref.as_ref().unwrap().writer_epoch)).heads(DecodedHeadsRequest::unchallenged(vec![DatabaseId::from_slice(&query.database_id).unwrap().into()])).await.into_parts().0;
    assert_eq!(stale[0].head, Some(refused_scope(db, new_scope.r#ref.as_ref().unwrap().writer_epoch)));
}

fn refused_scope(db: Db, epoch: u64) -> Kind {
    refused(Reason::WriterEpochStale(proto::refusal::WriterEpochStale {
        current_scope: Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: Bytes::copy_from_slice(db.0.as_bytes()), writer_epoch: epoch }, "pool", "cell",
        )),
    }))
}

#[tokio::test]
async fn sealed_fusion_requires_unrestricted_read_for_a_later_every_place_component() {
    use proto::query::{Fuse, Shape, Text, fuse::Component, fuse::component::Rank};

    let fixture = Fixture::new();
    let db = fixture.create("sealed", 9).await;
    let public = configured_reader(&["sealed"], rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read))).await;
    let bound = fixture.heads.clone().bind(public, None);
    let component = |table: &str| Component {
        table: Some(proto::Table { schema: "app".into(), name: table.into() }),
        places: vec![Bytes::from_static(b"home")],
        weight: Some(1.0),
        project: Some(proto::Projection {
            projection: Some(proto::projection::Projection::All(proto::Empty {})),
        }),
        rank: Some(Rank::Text(Text { index: "words".into(), query: "fox".into(), ..Default::default() })),
        ..Default::default()
    };
    let request = |components| proto::SealedReadRequest {
        at: Some(0),
        database_id: Bytes::copy_from_slice(db.0.as_bytes()),
        queries: vec![proto::Query {
            shape: Some(Shape::Fuse(Fuse { components, limit: 1, ..Default::default() })),
            ..Default::default()
        }],
        ..Default::default()
    };
    let explicit = request(vec![component("docs"), component("notes")]);
    assert_eq!(bound.sealed_read(explicit.try_into().unwrap()).await.err(), Some(Reason::Unavailable(Empty {})));

    let every_place = Component { places: Vec::new(), ..component("notes") };
    let wide = request(vec![component("docs"), every_place]);
    assert_eq!(bound.sealed_read(wide.try_into().unwrap()).await.err(), Some(Reason::Unauthorized(Default::default())));
}

#[tokio::test]
async fn moved_at_admission_returns_gone_moved_for_covered_credentials_and_unauthorized_for_uncovered() {
    use proto::{
        logical_census_entry::Outcome as CensusOutcome,
        refusal::{Effect, Gone, GoneCause, Rescope},
        retained_footprint_entry::Outcome as FootprintOutcome,
    };
    use rtdb_cell_records::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_trust::{
        capability::{Chain, Coverage, DUE_TICKET_MICROS, LabelCoverage, Leaf, PoolCeiling, RootCeiling, RootRef, RootRule, RootTransition},
        rights::{Right, RightSet},
    };
    use rtdb_value::{key_range::KeyRange};
    use rtdb_domain::{names::{CellName, RootId}};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let moved = fixture.bind("moved", 101).await;
    let other = fixture.bind("other", 102).await;
    let born_in_dest = Db(Uuid::from_u128(103));
    let cell = Cell::new("cell");
    let source_pool = Pool::new("pool");
    let dest_pool = Pool::new("dest");
    let dest_logs = fixture.add_destination(&dest_pool);
    let dest_born = dest_logs.database(born_in_dest.0);
    fixture.registers.control_records().create_named(&cell, born_in_dest, &NamedRecord {
        birth_access: Some(rtdb_database::attached::TenantAccess::Open), ..NamedRecord::new("born-dest", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    fixture.registers.control_records().claim_route(&cell, "born-dest", &dest_pool, born_in_dest, true).await.unwrap();
    fixture.registers.control_records().put_name(&dest_pool, "born-dest", None, &NameRecord::bound(born_in_dest)).await.unwrap();
    let image = rtdb_fold_persisted::durable_roots::ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    dest_born.heads().birth(&dest_born.db, logkeeper_contract::Birth::empty(dest_born.db.db, image.root)).await.unwrap();

    for db in [moved, other] {
        let image = rtdb_fold_persisted::durable_roots::ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        fixture.log.birth(&address(db), logkeeper_contract::Birth::empty(address(db).db, image.root)).await.unwrap();
    }
    let source = fixture.logs.of(&source_pool).await.unwrap().database(moved.0);
    let destination = dest_logs.database(moved.0);
    let cold = source.observe_head().await.unwrap();
    let expected_version = cold.head.version.0;
    let move_id = Uuid::from_u128(104);
    source.fence_parked_for_move(&cold, move_id, Bytes::from_static(b"covered route fixture move")).await.unwrap();
    destination.adopt_move_at(&source.observe_head().await.unwrap(), move_id).await.unwrap();

    // The route, not the source head, names where the database lives: rebind it to the destination pool first.
    let prior_route = fixture.registers.control_records().read_named_route(&cell, "moved").await.unwrap().unwrap();
    fixture.registers.control_records().put_name(&dest_pool, "moved", None, &NameRecord::bound(moved)).await.unwrap();
    fixture.registers.control_records().move_route(&cell, "moved", &source_pool, &dest_pool, moved).await.unwrap();
    destination.finish_move(&destination.observe_head().await.unwrap(), move_id, Bytes::new()).await.unwrap();

    let expected_moved_refusal = proto::Refusal::new(
        Reason::Moved(proto::refusal::Moved { pool: "dest".into(), route_generation: prior_route.value.generation.0 + 1 }),
        crate::protocol::RefusalEffect::NotApplied,
    );
    assert_eq!(expected_moved_refusal.effect(), Effect::NotApplied);
    let expected_unauth_refusal = proto::Refusal::new(
        Reason::Unauthorized(Default::default()),
        crate::protocol::RefusalEffect::NotApplied,
    );

    let route = fixture.heads.clone();
    let request = DatabaseId(moved.0.into_bytes());
    let configured = route.bind(reader(&["moved"]).await, None);
    let covered_heads = configured.heads(DecodedHeadsRequest::unchallenged(vec![request.into()])).await.into_parts().0;
    let observed = destination.head().await.unwrap();
    let Head::Cold(cold) = observed.value else { panic!("expected a parked destination") };
    assert!(matches!(&covered_heads[0].head, Some(Kind::Parked(parked))
        if parked.through == cold.cut.through.0 && parked.root == cold.root));
    assert_eq!(configured.database_route(request).await.unwrap().0, proto::DatabaseRoute {
        pool: "dest".into(), route_generation: prior_route.value.generation.0 + 1,
    });
    let uncovered_heads = route.bind(reader(&["other"]).await, None).heads(DecodedHeadsRequest::unchallenged(vec![DatabaseId(moved.0.into_bytes()).into()])).await.into_parts().0;
    assert_eq!(uncovered_heads[0].head, Some(Kind::Refusal(expected_unauth_refusal.clone())));


    let key = NodeKey::generate().unwrap();
    let roots = GrantRoots::new(store, Cell::new("cell"));
    roots.install_test_epoch().await.unwrap();
    let root_id = RootId::try_from("billing".to_owned()).unwrap();
    let rights = RightSet::only(Right::ReadFootprint).with(Right::Read);
    roots.apply(1, RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights },
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap() },
    }).await.unwrap();
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 0 }).await.unwrap();
    let wall_now = watch.wall.now();
    let now = rtdb_value::timestamp::Timestamp(wall_now.as_micros());
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    let cell_name = CellName::try_from("cell".to_owned()).unwrap();
    let issue_within = |pool_ceiling: PoolCeiling, coverage: Coverage| {
        let leaf = Leaf {
            pool_ceiling,
            cell: cell_name.clone(),
            root: RootRef::Operator(root_id.clone()),
            root_version: 1,
            parent_digest: [0; 32],
            subject_key: KeyDigest::from([7; 32]),
            coverage,
            rights,
            expires_at: rtdb_value::timestamp::Timestamp(now.0 + DUE_TICKET_MICROS),
            access: None,
        };
        let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
        let chain = Chain::single_leaf(cell_name.clone(), leaf.root.clone(), 1, signed).unwrap();
        auth.admit_capability_chain(
            &chain.encode_cbor(),
            rtdb_crypto::ConnectionProof::Keyed([7; 32]),
            rtdb_auth::ChainBearer::KeyOnly,
            &watch.roots,
            wall_now,
        ).unwrap()
    };
    let issue = |coverage: Coverage| issue_within(PoolCeiling::CellWide, coverage);

    let moved_key = rtdb_log::feed_key::at_birth(&[], moved.0);
    let mut moved_key_end = moved_key.clone();
    moved_key_end.push(0);
    let covered_by_db = issue(Coverage::Database { id: *moved.0.as_bytes(), birth_key: moved_key.clone(), labels: LabelCoverage::All });
    let covered_by_feed = issue(Coverage::KeyRanges { ranges: vec![KeyRange::bounded(moved_key, moved_key_end).unwrap()] });
    let covered_by_cell = issue(Coverage::Cell);
    let uncovered_by_db = issue(Coverage::Database { id: *other.0.as_bytes(), birth_key: rtdb_log::feed_key::at_birth(&[], other.0), labels: LabelCoverage::All });
    let uncovered_by_feed = issue(Coverage::KeyRanges { ranges: vec![KeyRange::bounded(vec![0xff; 16], vec![0xff; 17]).unwrap()] });

    let census_query = |db| CensusQuery {
        database: DatabaseId::from_slice(&query(db).database_id).unwrap(),
        expected_head_version: std::num::NonZeroU64::new(expected_version),
        final_at: None,
    };
    let footprint = configured.retained_footprint(vec![footprint_query(moved)]).await.into_parts().0;
    assert_eq!(footprint[0].outcome, Some(proto::retained_footprint_entry::Outcome::Refusal(expected_unauth_refusal.clone())));
    let census = configured.logical_census(vec![census_query(moved)]).await.into_parts().0;
    assert_eq!(census[0].outcome, Some(proto::logical_census_entry::Outcome::Refusal(expected_unauth_refusal.clone())));
    let moved_id = DatabaseId(moved.0.into_bytes());

    // A child without an Attach route still belongs to the preparation pool.
    // Discovery checks the exact source, the parent's read grant and the ceiling.
    let child = Db(Uuid::from_u128(105));
    let cut = rtdb_value::coord::TerminalCut { position: 7, time_micros: Some(19) };
    let outside = Db(Uuid::from_u128(106));
    for (db, pool) in [(child, source_pool.clone()), (outside, dest_pool.clone())] {
        fixture.registers.control_records().create_named(&cell, db, &NamedRecord {
            fork_source: Some(rtdb_cell_records::records::ForkSource { parent: moved, cut }),
            fork_reservation_pool: Some(pool), feed_key: vec![9],
            ..NamedRecord::at_birth(None, None)
        }).await.unwrap();
    }
    let reservation = |child: Db, position, key: u8| crate::protocol::decode::cell::DecodedRoute::try_from(proto::RouteRequest {
        database_id: Bytes::copy_from_slice(moved.0.as_bytes()),
        fork_reservation: Some(proto::ForkReservationQuery {
            child_database_id: Bytes::copy_from_slice(child.0.as_bytes()), feed_key: vec![key].into(),
            parent_cut: Some(proto::Cut {
                database_id: Bytes::copy_from_slice(moved.0.as_bytes()), position: Some(position), time_micros: cut.time_micros,
            }),
        }),
    }).unwrap();
    let directory = route.bind(Arc::clone(&covered_by_db), None);
    assert!(matches!(directory.route(reservation(child, 7, 9)).await,
        Ok((proto::route_reply::Outcome::ForkReservation(found), _)) if found.pool == "pool"));
    for wrong in [reservation(child, 8, 9), reservation(child, 7, 10)] {
        assert!(matches!(directory.route(wrong).await, Ok((proto::route_reply::Outcome::Route(found), _)) if found.pool == "dest"));
    }
    let uncovered = route.bind(Arc::clone(&uncovered_by_db), None);
    assert!(matches!(uncovered.route(reservation(child, 7, 9)).await, Err(Reason::Unauthorized(_))));
    assert_eq!(configured.retained_floor(moved_id).await.err(), Some(Reason::Unauthorized(Default::default())));
    assert_eq!(configured.restorable_floors(moved_id).await.err(), Some(Reason::Unauthorized(Default::default())));

    for principal in [&covered_by_db, &covered_by_feed, &covered_by_cell] {
        let backend = route.bind(Arc::clone(principal), None);
        let fp = backend.retained_footprint(vec![footprint_query(moved)]).await.into_parts().0;
        assert_eq!(fp[0].outcome, Some(FootprintOutcome::Refusal(expected_moved_refusal.clone())));
        let census = backend.logical_census(vec![census_query(moved)]).await.into_parts().0;
        assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(expected_moved_refusal.clone())));
    }
    let outside_audience = proto::Refusal::new(
        Reason::Unauthorized(proto::refusal::Unauthorized { outside_footprint_audience: true, ..Default::default() }),
        crate::protocol::RefusalEffect::NotApplied,
    );
    for principal in [&uncovered_by_db, &uncovered_by_feed] {
        let backend = route.bind(Arc::clone(principal), None);
        let fp = backend.retained_footprint(vec![footprint_query(moved)]).await.into_parts().0;
        assert_eq!(fp[0].outcome, Some(FootprintOutcome::Refusal(outside_audience.clone())));
        let census = backend.logical_census(vec![census_query(moved)]).await.into_parts().0;
        assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(outside_audience.clone())));
    }
    // A chain of one pool that may read the database learns that a wider ceiling helps, and not where the database is.
    let outside_ceiling = Reason::Unauthorized(proto::refusal::Unauthorized { outside_pool_ceiling: true, ..Default::default() });
    let here = PoolCeiling::only(rtdb_domain::names::PoolName::try_from("pool".to_owned()).unwrap());
    let one_pool = route.bind(issue_within(here, Coverage::Cell), None);
    assert_eq!(one_pool.database_route(moved_id).await.err(), Some(outside_ceiling.clone()));
    assert_eq!(one_pool.route(reservation(outside, 7, 9)).await.err(), Some(outside_ceiling.clone()));
    let outside_ceiling = proto::Refusal::new(outside_ceiling, crate::protocol::RefusalEffect::NotApplied);
    let fp = one_pool.retained_footprint(vec![footprint_query(moved)]).await.into_parts().0;
    assert_eq!(fp[0].outcome, Some(FootprintOutcome::Refusal(outside_ceiling.clone())));
    let census = one_pool.logical_census(vec![census_query(moved)]).await.into_parts().0;
    assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(outside_ceiling)));
    // A credential covering a database born in another pool is sent to the route's pool and generation; one that does
    // not cover it learns nothing.
    let born_moved_refusal = proto::Refusal::new(
        Reason::Moved(proto::refusal::Moved { pool: "dest".into(), route_generation: rtdb_cell_records::records::RouteGeneration::FIRST.0 }),
        crate::protocol::RefusalEffect::NotApplied,
    );
    let cell_backend = route.bind(covered_by_cell, None);
    let fp = cell_backend.retained_footprint(vec![footprint_query(born_in_dest)]).await.into_parts().0;
    assert_eq!(fp[0].outcome, Some(FootprintOutcome::Refusal(born_moved_refusal.clone())));
    let census = cell_backend.logical_census(vec![census_query(born_in_dest)]).await.into_parts().0;
    assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(born_moved_refusal)));
    let uncovered_backend = route.bind(uncovered_by_db, None);
    let fp = uncovered_backend.retained_footprint(vec![footprint_query(born_in_dest)]).await.into_parts().0;
    assert_eq!(fp[0].outcome, Some(FootprintOutcome::Refusal(outside_audience.clone())));
    let census = uncovered_backend.logical_census(vec![census_query(born_in_dest)]).await.into_parts().0;
    assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(outside_audience)));
}

#[tokio::test]
async fn a_footprint_read_asks_the_audience_unless_the_configuration_names_the_root_of_the_chain() {
    use proto::{logical_census_entry::Outcome as CensusOutcome, retained_footprint_entry::Outcome as FootprintOutcome};
    use rtdb_database::attached::TenantAccess;
    use rtdb_domain::{names::CellName, tenant::{TenantSelector, TenantSelectors}};
    use rtdb_trust::capability::{Coverage, LabelCoverage};

    let outside = Reason::Unauthorized(proto::refusal::Unauthorized { outside_footprint_audience: true, ..Default::default() });
    let refusal = proto::Refusal::new(outside.clone(), crate::protocol::RefusalEffect::NotApplied);
    let of = |key: u8| Some(TenantAccess::restricted(TenantSelectors::try_from(BTreeSet::from([TenantSelector::CapabilityKey {
        cell: CellName::try_from("cell".to_owned()).unwrap(), key_digest: [key; 32],
    }])).unwrap(), Default::default()));
    for assigned in [false, true] {
        let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
        let history = rtdb_unit_store::memory::writer_for(Uuid::from_u128(91));
        let fixture = Fixture::with_root_fetch(DueStore::new(store.clone()), None, CellHeadsCollaborators {
            seal_history: Some(rtdb_cell_records::seal_history::SealHistory::new(history, "domain".into())),
            census_client_roots: assigned.then(|| RootId::try_from("routes".to_owned()).unwrap()).into_iter().collect(),
            ..Default::default()
        });
        let own = fixture.bind_with_birth_access("own", 91, of(7)).await;
        let foreign = fixture.bind_with_birth_access("foreign", 92, of(8)).await;
        let absent = Db(Uuid::from_u128(93));
        for db in [own, foreign] {
            let image = rtdb_fold_persisted::durable_roots::ColdImage::empty(
                rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
                rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
            ).unwrap();
            fixture.log.birth(&address(db), logkeeper_contract::Birth::empty(address(db).db, image.root)).await.unwrap();
        }
        let issue = route_feed_chains(&fixture, store).await;
        let database = |db: Db| Coverage::Database {
            id: *db.0.as_bytes(), birth_key: rtdb_log::feed_key::at_birth(&[], db.0), labels: LabelCoverage::All,
        };
        let expected_head_version = std::num::NonZeroU64::new(fixture.log.head(&address(own)).await.unwrap().unwrap().version.0);
        for (asked, coverage, answers) in [
            (own, Coverage::Cell, true),
            (own, database(own), true),
            (foreign, Coverage::Cell, assigned),
            (foreign, database(foreign), assigned),
            (absent, Coverage::Cell, false),
            (absent, database(absent), false),
            (foreign, database(own), false),
        ] {
            let bound = fixture.heads.clone().bind(issue(coverage, RightSet::only(Right::Read).with(Right::ReadFootprint)), None);
            let id = DatabaseId(asked.0.into_bytes());
            let footprints = bound.retained_footprint(vec![footprint_query(asked), footprint_query(own)]).await.into_parts().0;
            let censuses = bound.logical_census(vec![CensusQuery { database: id, expected_head_version, final_at: None }]).await.into_parts().0;
            assert_eq!(footprints.len(), 2, "a refused database has its own entry");
            assert_eq!(matches!(footprints[0].outcome, Some(FootprintOutcome::Footprint(_))), answers, "{asked:?}");
            assert_eq!(matches!(censuses[0].outcome, Some(CensusOutcome::Census(_))), answers, "{asked:?}");
            assert_eq!([
                footprints[0].outcome == Some(FootprintOutcome::Refusal(refusal.clone())),
                censuses[0].outcome == Some(CensusOutcome::Refusal(refusal.clone())),
                bound.retained_floor(id).await.err().as_ref() == Some(&outside),
                bound.restorable_floors(id).await.err().as_ref() == Some(&outside),
            ], [!answers; 4], "{asked:?}");
            if asked == foreign {
                let feed = bound.floors_sealer(&query(asked).database_id).await.map(drop);
                assert_eq!(feed, Err(outside.clone()), "a change feed asks the audience of a census client too");
                let head = bound.heads(DecodedHeadsRequest::unchallenged(vec![id.into()])).await.into_parts().0.remove(0).head;
                assert!(matches!(head, Some(Kind::Refusal(_))), "a census client reads no head");
            }
        }
    }
}

#[tokio::test]
async fn seals_after_refuses_starts_inside_undone_or_retired_history() {
    use proto::seals_after_request::Start;
    use rtdb_cell_records::seal_history::SealHistory;
    use rtdb_history::frame_header::RestoredControlFields;
    use rtdb_log::{restorable_floor::RestorableFloor};

    let store = rtdb_unit_store::memory::writer_for(Uuid::from_u128(42));
    let fixture = Fixture::with_collaborators(CellHeadsCollaborators {
        seal_history: Some(SealHistory::new(store, "domain".into())), ..Default::default()
    });
    let db = fixture.create("orders", 42).await;
    let db_address = address(db);
    let pool = Pool::new("pool");

    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = Seat::new(writer.unwrap(), Vec::new(), std::time::Instant::now);
    let verifier: Arc<dyn logkeeper_contract::EvidenceVerifier> = fixture.memory.identities();
    for at in 1_u64..=3 {
        writer.append(Lsn(at), vec![evidence_record(segment.id, &at.to_be_bytes())], AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
    }
    let seals = fixture.log.seals_after(&segment, Lsn(0), segment.genesis.last_allowed, 3).await.unwrap();
    writer.roll(segment.id, None).await.unwrap();
    let successor = writer.segment();
    assert_eq!(successor.genesis.base, Lsn(4));
    writer.append(Lsn(4), vec![evidence_record(successor.id, &4_u64.to_be_bytes())], AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
    let fields = RestoredControlFields {
        marker_position: Lsn(5),
        marker_version: rtdb_value::coord::Version(5),
        cap_position: rtdb_value::coord::Version(2),
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(502),
    };
    let (restore_record, restore_frame, restore_opening) = restored_evidence_record(writer.segment().id,
        fields,
        [0xb1; 32],
        b"restore payload",
    );
    writer.append(Lsn(5), vec![restore_record], AppendKind::Other, verifier).await.unwrap();
    let restore_seals = fixture.log.seals_after(&successor, Lsn(3), successor.genesis.last_allowed, 2).await.unwrap();
    let log = fixture.logs.of(&pool).await.unwrap().database(db.0);
    let route = fixture.heads.clone().bind(reader(&["orders"]).await, None);
    let id = query(db).database_id;

    let restore = sealed_restore_from_singleton(&successor.genesis, restore_seals[1], restore_frame, restore_opening);
    log.scoped_heads().unwrap().publish_last_restore(&log.db, &restore).await.unwrap();

    let expected_undone = Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: id.clone(), position: Some(5), time_micros: Some(2) }),
        cap: Some(proto::Cut { database_id: id.clone(), position: Some(2), time_micros: Some(2) }),
    });
    let undone_after = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::After(seal_evidence(&segment.genesis, Some(&seals[2]), proto::SealKind::Exact))),
        through: Some(proto::Cut { database_id: id.clone(), position: Some(5), time_micros: None }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(undone_after.try_into().unwrap()).await.map(|(page, _)| page), Err(expected_undone.clone()));
    let undone_genesis = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::copy_from_slice(&successor.id.0.to_be_bytes()),
            chain_base: Bytes::copy_from_slice(&chain_base(successor.id)),
            position: 3,
        })),
        through: Some(proto::Cut { database_id: id.clone(), position: Some(5), time_micros: None }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(undone_genesis.try_into().unwrap()).await.map(|(page, _)| page), Err(expected_undone));

    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 5, time_micros: Some(2) }, logkeeper_contract::Lsn(5)).await.unwrap();
    let expected_retired = Reason::CutRetired(proto::refusal::CutRetired {
        cut: Some(proto::Cut { database_id: id.clone(), position: Some(5), time_micros: None }),
    });
    let retired_after = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::After(seal_evidence(&segment.genesis, Some(&seals[1]), proto::SealKind::Exact))),
        through: Some(proto::Cut { database_id: id.clone(), position: Some(5), time_micros: None }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(retired_after.try_into().unwrap()).await.map(|(page, _)| page), Err(expected_retired.clone()));
    let retired_genesis = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::copy_from_slice(&segment.genesis.id().0.to_be_bytes()),
            chain_base: Bytes::copy_from_slice(&chain_base(segment.genesis.id())),
            position: 0,
        })),
        through: Some(proto::Cut { database_id: id, position: Some(5), time_micros: None }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(retired_genesis.try_into().unwrap()).await.map(|(page, _)| page), Err(expected_retired));
}

/// Two keeper ranges over the reader's interval `[a, b)`: `expiring` (`[a, a\x80)`) whose live
/// reads below `floor` expire, and `steady` (`[a\x80, b)`) that never has an advance.
struct ScriptedRanges {
    expiring: rtdb_pool_feed::RangeId,
    steady: rtdb_pool_feed::RangeId,
    floor: u64,
    sampled_tail: std::sync::atomic::AtomicU64,
    live: std::sync::Mutex<BTreeMap<u64, rtdb_pool_feed::KeeperAdvance>>,
    replayed: std::sync::Mutex<Option<Vec<rtdb_pool_feed::KeeperAdvance>>>,
    replays: std::sync::Mutex<Vec<rtdb_pool_feed::RangeCursor>>,
}

impl ScriptedRanges {
    fn new(floor: u64) -> Self {
        let range = |start: &[u8], end: &[u8]| rtdb_pool_feed::RangeId {
            interval: rtdb_log::feed_key::FeedInterval { start: start.to_vec(), end: Some(end.to_vec()) },
            birth_view: 3,
        };
        Self {
            expiring: range(b"a", b"a\x80"),
            steady: range(b"a\x80", b"b"),
            floor,
            sampled_tail: std::sync::atomic::AtomicU64::new(1),
            live: Default::default(),
            replayed: Default::default(),
            replays: Default::default(),
        }
    }

    fn at(range_id: &rtdb_pool_feed::RangeId, seq: u64) -> rtdb_pool_feed::RangeCursor {
        rtdb_pool_feed::RangeCursor { range_id: range_id.clone(), at: seq.to_be_bytes().to_vec() }
    }
}

#[async_trait::async_trait]
impl rtdb_pool_feed::KeeperAdvanceSource for ScriptedRanges {
    fn admits_replay_bounds(&self, after: &rtdb_pool_feed::RangeCursor, through: &rtdb_pool_feed::RangeCursor) -> bool {
        after.range_id == through.range_id && after.at <= through.at
    }

    async fn lookup(
        &self,
        _selection: &[rtdb_log::feed_key::FeedInterval],
    ) -> std::result::Result<Vec<rtdb_pool_feed::RangeRef>, Refusal> {
        Ok([&self.expiring, &self.steady]
            .into_iter()
            .map(|range_id| {
                let seq = if *range_id == self.expiring { self.sampled_tail.load(Ordering::Relaxed) } else { 1 };
                rtdb_pool_feed::RangeRef { range_id: range_id.clone(), start_cursor: Self::at(range_id, seq) }
            })
            .collect())
    }

    async fn read(
        &self,
        cursor: &rtdb_pool_feed::RangeCursor,
        _limit: usize,
    ) -> std::result::Result<rtdb_pool_feed::RangePage, rtdb_pool_feed::ReadRangeError> {
        use rtdb_pool_feed::{RangePage, RangePageEnd, ReadRangeError};
        let idle = || RangePage { complete_through_us: None, entries: Vec::new(), end: RangePageEnd::More { next_cursor: cursor.clone() } };
        if cursor.range_id == self.steady {
            return Ok(idle());
        }
        assert_eq!(cursor.range_id, self.expiring);
        let seq = u64::from_be_bytes(cursor.at.as_slice().try_into().unwrap());
        if let Some(advance) = self.live.lock().unwrap().get(&seq).cloned() {
            return Ok(RangePage {
                complete_through_us: None,
                entries: vec![advance],
                end: RangePageEnd::More { next_cursor: Self::at(&self.expiring, seq + 1) },
            });
        }
        if seq < self.floor {
            return Err(ReadRangeError::CursorExpired { keeper_floor: self.floor.to_be_bytes().to_vec() });
        }
        Ok(idle())
    }

    async fn replay(
        &self,
        cursor: &rtdb_pool_feed::RangeCursor,
        span: &rtdb_pool_feed::ReplaySpan<'_>,
    ) -> std::result::Result<rtdb_pool_feed::ReplayOutcome, rtdb_pool_feed::ReadRangeError> {
        use rtdb_pool_feed::{RangePage, RangePageEnd, ReplayGap, ReplayOutcome};
        assert_eq!(cursor.range_id, self.expiring, "only the expired range is replayed");
        self.replays.lock().unwrap().push(cursor.clone());
        let seq = u64::from_be_bytes(cursor.at.as_slice().try_into().unwrap());
        let ceiling = u64::from_be_bytes(span.to.as_deref().unwrap().try_into().unwrap());
        assert!(seq < ceiling);
        if let Some(advance) = self.live.lock().unwrap().get(&seq).cloned() {
            return Ok(ReplayOutcome::Page {
                examined: 1,
                page: RangePage {
                    entries: vec![advance], complete_through_us: None,
                    end: RangePageEnd::More { next_cursor: Self::at(&self.expiring, seq + 1) },
                },
            });
        }
        Ok(match self.replayed.lock().unwrap().clone() {
            Some(entries) => ReplayOutcome::Page {
                examined: entries.len(),
                page: RangePage {
                    complete_through_us: None,
                    entries,
                    end: RangePageEnd::More { next_cursor: Self::at(&self.expiring, ceiling) },
                },
            },
            None => ReplayOutcome::ReplayRefused {
                gap: ReplayGap { range: cursor.range_id.clone(), from: cursor.at.clone(), to: ceiling.to_be_bytes().to_vec() },
            },
        })
    }

    async fn await_advance(
        &self,
        _cursor: &rtdb_pool_feed::RangeCursor,
        bound: std::time::Duration,
    ) -> std::result::Result<rtdb_pool_feed::AdvanceWait, rtdb_pool_feed::ReadRangeError> {
        tokio::time::sleep(bound).await;
        Ok(rtdb_pool_feed::AdvanceWait::Elapsed)
    }
}

/// A capability-chain reader of the feed interval `[a, b)` in `pool`.
pub(super) async fn feed_range_reader(fixture: &Fixture, store: rtdb_blob::RegisterSpace) -> Arc<Principal> {
    use rtdb_cell_records::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_trust::capability::{Chain, Coverage, DUE_TICKET_MICROS, Leaf, RootCeiling, RootRef, RootRule, RootTransition};
    use rtdb_value::{key_range::KeyRange};
    use rtdb_domain::{names::{CellName, RootId}};

    let roots = GrantRoots::new(store, Cell::new("cell"));
    roots.install_test_epoch().await.unwrap();
    let key = NodeKey::generate().unwrap();
    let coverage = Coverage::KeyRanges { ranges: vec![KeyRange::bounded(b"a".to_vec(), b"b".to_vec()).unwrap()] };
    let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
    let root_id = RootId::try_from("range-reader".to_owned()).unwrap();
    roots.apply(1, RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: coverage.clone(), rights },
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap() },
    }).await.unwrap();
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 0 }).await.unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let leaf = Leaf {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: cell.clone(),
        root: RootRef::Operator(root_id),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: KeyDigest::from([7; 32]),
        coverage,
        rights,
        expires_at: rtdb_value::timestamp::Timestamp(now.0 + DUE_TICKET_MICROS),
        access: None,
    };
    let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
    let chain = Chain::single_leaf(cell, leaf.root.clone(), 1, signed).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    auth.admit_capability_chain(
        &chain.encode_cbor(),
        rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        rtdb_auth::ChainBearer::KeyOnly,
        &watch.roots,
        watch.wall.now(),
    ).unwrap()
}

#[tokio::test(start_paused = true)]
async fn an_owner_that_never_reports_an_advance_cannot_hide_it() {
    use proto::subscription_event::Event;
    use std::sync::atomic::Ordering;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(EmptyAdvanceSource::default());
    let fixture = Fixture::with_advance_source(DueStore::new(store.clone()), None, source.clone());
    let db = fixture.create("orders", u128::from(b'a') << 120).await;
    let (_, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(
        &address(db), logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None },
    )).await.unwrap().into_parts();
    let writer = writer.unwrap();
    for at in 1_u64..=4 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let backend = Arc::clone(&fixture.heads).bind(feed_range_reader(&fixture, store).await, None);
    let id = query(db).database_id;
    let mut subscription = backend.subscribe(proto::SubscribeRequest {
        database_id: id.clone(), from: Some(proto::Cut { database_id: id, position: Some(0), time_micros: None }),
        ..Default::default()
    }, MemoryBudget::new(32 << 20)).await.unwrap();

    let (opened, _release) = subscription.next().await.unwrap().unwrap();
    let Some(Event::Changed(changed)) = opened.event else { panic!("expected what the opening read found") };
    assert_eq!(changed.through.unwrap().position.unwrap(), 4);
    writer.send(Lsn(5), vec![evidence_record(writer.segment().id, &5_u64.to_be_bytes())]).unwrap().await.unwrap();

    let started = tokio::time::Instant::now();
    let (event, _release) = subscription.next().await.unwrap().unwrap();
    let Some(Event::Changed(changed)) = event.event else { panic!("expected the advance") };
    assert_eq!(changed.through.unwrap().position.unwrap(), 5);
    assert!(started.elapsed() < 2 * rtdb_pool_feed::HEAD_READ_PERIOD);
    assert!(source.reads.load(Ordering::Relaxed) >= 2, "every page the owner answered was empty");
}

/// The range owner names no database at all, as after a restart of the reader. The idle one is told at once.
#[tokio::test(start_paused = true)]
async fn a_pool_feed_tells_the_head_of_an_idle_database_asked_for_by_id_and_no_reason_for_the_others() {
    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(EmptyAdvanceSource::default());
    let fixture = Fixture::with_advance_source(DueStore::new(store.clone()), None, source);
    let within = |ordinal: u128| (u128::from(b'a') << 120) | ordinal;
    let idle = fixture.create("idle", within(1)).await;
    let outside = fixture.create("outside", u128::from(b'c') << 120).await;
    let hidden = fixture.bind_with_birth_access("hidden", within(2), Some(rtdb_database::attached::TenantAccess::Hidden)).await;
    fixture.log.birth(&address(hidden), logkeeper_contract::Birth::empty(address(hidden).db, empty_root())).await.unwrap();
    let late = Db(Uuid::from_u128(within(3)));

    let backend = Arc::clone(&fixture.heads).bind(feed_range_reader(&fixture, store).await, None);
    let intervals = vec![proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) }];
    let request = proto::PoolWatchRequest {
        pool: "pool".into(), intervals, follow: [idle, outside, hidden, late].map(|db| query(db).database_id).into(), ..Default::default()
    };
    assert_eq!(backend.pool_watch(request.clone().try_into().unwrap()).await.err(), Some(Reason::InvalidRequest(Default::default())),
        "a poll reads no head");
    let mut subscription = backend.subscribe_feed(request.try_into().unwrap(), MemoryBudget::new(32 << 20)).await.unwrap();
    let started = tokio::time::Instant::now();
    let (mut told, mut not_covered) = (Vec::new(), BTreeSet::new());
    while told.is_empty() || not_covered.is_empty() {
        let page = subscription.next().await.unwrap().unwrap().0.split().0;
        told.extend(page.changes.into_iter().map(|change| change.database_id));
        not_covered.extend(page.not_covered);
    }
    assert!(started.elapsed() < rtdb_pool_feed::HEAD_READ_PERIOD, "an idle database waits for no period");
    assert_eq!(told, [query(idle).database_id]);
    assert_eq!(not_covered, BTreeSet::from([outside, hidden, late].map(|db| query(db).database_id)), "one answer for all of them");

    fixture.create("late", late.0.as_u128()).await;
    let started = tokio::time::Instant::now();
    loop {
        let page = subscription.next().await.unwrap().unwrap().0.split().0;
        assert!(page.not_covered.is_empty(), "the same statement is made once");
        if let [change] = page.changes.as_slice() {
            assert_eq!(change.database_id, query(late).database_id);
            break;
        }
    }
    assert!(started.elapsed() <= 2 * rtdb_pool_feed::HEAD_READ_PERIOD);
}

#[tokio::test(start_paused = true)]
async fn an_owner_that_hides_an_advance_cannot_have_the_feed_claim_to_be_complete() {
    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(EmptyAdvanceSource { complete_through_us: Some(i64::MAX), ..Default::default() });
    let fixture = Fixture::with_advance_source(DueStore::new(store.clone()), None, source);
    let db = fixture.create("orders", u128::from(b'a') << 120).await;
    let db_address = address(db);
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(
        &db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None },
    )).await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=4 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let held_seal = writer.committed_seal_holding(Lsn(1)).unwrap();
    let verifier = fixture.heads.access.feed_verifier("pool").await.unwrap().unwrap();
    let observed = verifier.current_head(&db_address).await.unwrap();
    let database_id = query(db).database_id;
    let held = proto::PoolWatchDatabaseCursor {
        database_id: database_id.clone(),
        head: Some(super::pool_watch::wire_head(&observed, &db_address, &database_id).unwrap()),
        committed: Some(proto::Cut { database_id: database_id.clone(), position: Some(1), time_micros: Some(1) }),
        last: Some(seal_evidence(&segment.genesis, Some(&held_seal), proto::SealKind::Covering)),
    };
    let backend = Arc::clone(&fixture.heads).bind(feed_range_reader(&fixture, store).await, None);
    let intervals = vec![proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) }];
    let position = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: intervals.clone(), ..Default::default()
    }.try_into().unwrap()).await.unwrap().0;
    let mut subscription = backend.subscribe_feed(proto::PoolWatchRequest {
        owner_counters: false, pool: "pool".into(), intervals, position: Some(position), databases: vec![held],
        ..Default::default()
    }.try_into().unwrap(), MemoryBudget::new(32 << 20)).await.unwrap();

    let (mut told, mut pages) = (false, 0);
    let (claimed, named_in) = loop {
        let page = subscription.next().await.unwrap().unwrap().0.split().0;
        told |= page.changes.iter().any(|change| change.committed.as_ref().is_some_and(|cut| cut.position == Some(4)));
        if let Some(claimed) = page.shard_horizons.iter().find_map(|shard| shard.complete_through_us.zip(shard.named_in_pages)) {
            break claimed;
        }
        pages += 1;
    };
    assert!(named_in <= pages, "a claim speaks for no database that only its own page names");
    assert!(told, "the advance is delivered before the range is said to be complete");
    assert!(claimed <= fixture.heads.pool_watch.as_ref().unwrap().wall.now().as_micros(), "the owner's word alone goes no further");
}

#[tokio::test]
async fn fired_deadline_prefix_pages_skip_unreadable_tables_before_counting_or_resuming() {
    use rtdb_lineage::lineage_secrets::write_birth;
    use proto::fired_deadlines_page::Remainder;
    use rtdb_cell_due::fired_dues::FiredDue;
    use rtdb_cell_records::grant_roots::GrantRoots;
use rtdb_row_deadlines::{DueTarget, RowDeadlineIndex, RowDeadlineTimer};
    use rtdb_history::row_deadline::RowAddress;
    use rtdb_trust::capability::RootVersions;
    use rtdb_history::row_deadline::{Edit, Slots};
    use rtdb_value::id::TableRef;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let pool = Pool::new("pool");
    let purpose = "owner";
    let memory = MemoryBudget::new(1 << 20);
    let storage = crate::cell::test_support::hosted_cell::HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(0)));
    let fixture = Fixture::with_sealed_changes(DueStore::new(store.clone()), storage.storage().clone());
    let deadlines = fixture.registers.deadlines();
    let mut timer_of_b = None;
    let log = fixture.logs.of(&pool).await.unwrap();
    for (name, feed, ordinal) in [
        ("leases_a", b'b', 1_u128),
        ("leases_b", b'a', 2),
        ("leases_c", b'b', 3),
        ("leases_d", b'a', 4),
    ] {
        let db = fixture.create(name, (u128::from(feed) << 120) | ordinal).await;
        write_birth(storage.storage().store(), db.0, db.0).await.unwrap();
        let table = TableRef::new("app", name);
        let row_key = b"lease".to_vec();
        let row = RowAddress { table: table.clone(), row_key: row_key.clone() };
        let event_id = Uuid::from_u128(ordinal);
        let mut slots = Slots::default();
        slots.edit(purpose, Edit::Set { at_micros: 10 }, || event_id).unwrap();
        let index = RowDeadlineIndex::new(deadlines, &memory, "cell", db);
        let armed = index.stage_rows(Default::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        let (fired, _) = index.stage_fire(armed, row, purpose, event_id, 10).await.unwrap().unwrap();
        let timer = deadlines.timer_names("cell", db).await.unwrap().timer(&RowDeadlineTimer {
            table, row_key, role: purpose.into(), at_micros: 10, event_id, target: DueTarget::Unsharded,
        });
        if name == "leases_b" { timer_of_b = Some(timer.id); }
        fixture.registers.fired_dues().record(&pool, &FiredDue { db, timer }).await.unwrap();
        let db_log = log.database(db.0);
        db_log.publish_row_deadline_fire(db_log.head().await.unwrap(), fired).await.unwrap();
    }

    GrantRoots::new(store.clone(), Cell::new("cell")).activate_signer(&pool, 1, &SeedCustody(1), std::future::ready(Ok(()))).await.unwrap();
    let principal = feed_range_reader(&fixture, store).await;
    let roots = &fixture.heads.pool_watch.as_ref().unwrap().roots;
    roots.for_version(RootVersions { cell: 1, signer: 1 }).await.unwrap();
    tokio::time::timeout(Q, async {
        while roots.signer().is_none() {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();

    let backend = Arc::clone(&fixture.heads).bind(principal, None);
    let request = proto::FiredDeadlinesRequest {
        pool: pool.to_string(), table: None, table_prefix: Some(proto::Table { schema: "app".into(), name: "leases_".into() }),
        purpose: purpose.into(), row_key_prefix: Bytes::new(), continuation: None, limit: 1, writer_epoch: None,
        one_per_database: false,
    };
    let (first, release) = backend.fired_deadlines(request.clone().try_into().unwrap()).await.unwrap();
    assert_eq!(release.windows().len(), 2);
    let first = first.split().0;
    let [due] = first.dues.as_slice() else { panic!("expected one readable due on the first page"); };
    assert_eq!(due.address.as_ref().unwrap().table.as_ref().unwrap().name, "leases_b");
    assert_eq!(due.owner, Some(0));
    assert_eq!(due.lineage_id.as_deref(), Some(due.scope.as_ref().unwrap().r#ref.as_ref().unwrap().database_id.as_ref()), "a founder names its own family");
    let Some(Remainder::Continuation(continuation)) = first.remainder else { panic!("expected a continuation"); };
    let cursor = proto::FiredDeadlinesCursor::decode(continuation.clone()).unwrap();
    assert!(cursor.after.ends_with(&timer_of_b.unwrap().to_string()));

    let one_each = proto::FiredDeadlinesRequest { pool: pool.to_string(), one_per_database: true, limit: 1, ..Default::default() };
    assert!(backend.fired_deadlines(proto::FiredDeadlinesRequest {
        continuation: Some(continuation.clone()), ..one_each.clone()
    }.try_into().unwrap()).await.is_err(), "a continuation belongs to its selection");
    let (mut names, mut page) = (Vec::new(), one_each.clone());
    loop {
        let answer = backend.fired_deadlines(page.try_into().unwrap()).await.unwrap().0.split().0;
        names.extend(answer.dues.into_iter().map(|due| due.address.unwrap().table.unwrap().name));
        match answer.remainder.unwrap() {
            Remainder::Continuation(next) => {
                let after = proto::FiredDeadlinesCursor::decode(next.clone()).unwrap().after;
                assert!(after.starts_with("61"), "a token names no database outside the caller's range: {after}");
                page = proto::FiredDeadlinesRequest { continuation: Some(next), ..one_each.clone() };
            }
            Remainder::Complete(_) => break,
        }
    }
    assert_eq!(names, ["leases_b", "leases_d"], "the databases with a fire that the caller reads, without naming a table or purpose");

    let last = backend.fired_deadlines(proto::FiredDeadlinesRequest {
        continuation: Some(continuation), limit: 2, ..request
    }.try_into().unwrap()).await.unwrap().0.split().0;
    let [due] = last.dues.as_slice() else { panic!("expected one readable due on the last page"); };
    assert_eq!(due.address.as_ref().unwrap().table.as_ref().unwrap().name, "leases_d");
    assert_eq!(due.owner, Some(0));
    assert_eq!(due.lineage_id.as_deref(), Some(due.scope.as_ref().unwrap().r#ref.as_ref().unwrap().database_id.as_ref()), "a founder names its own family");
    assert_eq!(last.remainder, Some(Remainder::Complete(Empty {})));
}

/// The hot advance of `db` whose seal covers `at`.
async fn hot_advance(
    fixture: &Fixture,
    db_address: &DbRef,
    writer: &dyn logkeeper_contract::Writer,
    at: u64,
) -> (rtdb_pool_feed::KeeperAdvance, logkeeper_contract::BatchSeal) {
    let segment = writer.segment();
    let seal = writer.committed_seal_holding(Lsn(at)).unwrap();
    let verifier = fixture.heads.access.feed_verifier("pool").await.unwrap().unwrap();
    let observed = verifier.current_head(db_address).await.unwrap();
    let advance = rtdb_pool_feed::KeeperAdvance {
        db: db_address.clone(),
        feed_key: segment.genesis.feed_key.clone().into(),
        head_version: observed.head.version.0,
        head: observed.head.value.clone(),
        annex_bytes: observed.head.annex.clone(),
        standing: Ok(rtdb_pool_feed::FeedStanding::Serving),
        previous_fired_root: None,
        source_id: 29,
        source_seq: at,
        seal: Some((Arc::new(segment.genesis.clone()), seal)),
        birth: Ok(None),
    };
    (advance, seal)
}

#[tokio::test]
async fn pool_head_replay_repairs_only_through_the_sample_then_the_watch_resumes() {
    use proto::pool_head_replay_page::Remainder;
    use rtdb_pool_feed::{FeedPosition, PoolFeedVerifier, SealStep};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(ScriptedRanges::new(5));
    let fixture = Fixture::with_advance_source(DueStore::new(store.clone()), None, source.clone());
    let db = fixture.create("orders", u128::from(b'a') << 120).await;
    let db_address = address(db);
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=4 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let (repaired, repaired_seal) = hot_advance(&fixture, &db_address, writer.as_ref(), 4).await;
    assert_eq!(repaired_seal.previous_last, Lsn(3));
    *source.replayed.lock().unwrap() = Some(vec![repaired]);

    let verifier: PoolFeedVerifier = fixture.heads.access.feed_verifier("pool").await.unwrap().unwrap();
    let observed = verifier.current_head(&db_address).await.unwrap();
    let database_id = query(db).database_id;
    let held_seal = writer.committed_seal_holding(Lsn(1)).unwrap();
    let held = proto::PoolWatchDatabaseCursor {
        database_id: database_id.clone(),
        head: Some(super::pool_watch::wire_head(&observed, &db_address, &database_id).unwrap()),
        committed: Some(proto::Cut { database_id: database_id.clone(), position: Some(1), time_micros: Some(1) }),
        last: Some(seal_evidence(&segment.genesis, Some(&held_seal), proto::SealKind::Covering)),
    };
    let genesis = Arc::new(segment.genesis.clone());
    let feed_key: Bytes = segment.genesis.feed_key.clone().into();
    let inside = writer.committed_seal_holding(Lsn(3)).unwrap();
    assert_eq!(
        super::pool_watch::seal_step(&verifier, &held, &feed_key, &genesis, &inside).await,
        Ok(SealStep::Advance),
        "stop at the exact link even when keeper history already extends beyond the notification",
    );
    assert_eq!(
        super::pool_watch::seal_step(&verifier, &held, &feed_key, &genesis, &repaired_seal).await,
        Ok(SealStep::Advance),
        "the hot writer's seal chain verifies from the held seal through the retained segment after keeper replay",
    );

    let backend = Arc::clone(&fixture.heads).bind(feed_range_reader(&fixture, store).await, None);
    let interval = proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) };
    let after = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], ..Default::default()
    }.try_into().unwrap()).await.unwrap().0;
    source.sampled_tail.store(5, Ordering::Relaxed);
    let through = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], ..Default::default()
    }.try_into().unwrap()).await.unwrap().0;
    writer.send(Lsn(5), vec![evidence_record(writer.segment().id, &5u64.to_be_bytes())]).unwrap().await.unwrap();
    let (next, next_seal) = hot_advance(&fixture, &db_address, writer.as_ref(), 5).await;
    source.live.lock().unwrap().insert(5, next);
    let request = proto::PoolHeadReplayRequest {
        pool: "pool".into(), interval: Some(interval.clone()), after: Some(after.clone()), through: Some(through.clone()),
        continuation: None,
        writer_epoch: None,
    };

    let equal = backend.pool_head_replay(proto::PoolHeadReplayRequest {
        after: Some(through.clone()), ..request.clone()
    }.try_into().unwrap()).await.unwrap().0;
    assert!(equal.changes.is_empty());
    assert_eq!(equal.remainder, Some(Remainder::Complete(Empty {})));
    let inverted = backend.pool_head_replay(proto::PoolHeadReplayRequest {
        after: Some(through), through: Some(after.clone()), ..request.clone()
    }.try_into().unwrap()).await.map(|(page, _)| page);
    assert_eq!(inverted, Err(Reason::InvalidRequest(Default::default())));
    assert!(source.replays.lock().unwrap().is_empty());

    let page = backend.pool_head_replay(request.clone().try_into().unwrap()).await.unwrap().0;
    assert_eq!(page.from, request.after);
    assert_eq!(page.remainder, Some(Remainder::Complete(Empty {})));
    assert_eq!(*source.replays.lock().unwrap(), vec![ScriptedRanges::at(&source.expiring, 1)]);
    let [change] = page.changes.as_slice() else { panic!("expected the repaired advance: {:?}", page.changes) };
    assert_eq!(change.database_id, database_id);
    assert_eq!(change.committed.as_ref().unwrap().position.unwrap(), 4);
    let replayed_cursor = change.cursor.clone().unwrap();
    assert!(decode(replayed_cursor.last.as_ref().unwrap(), None).unwrap().1.unwrap().reseals(&repaired_seal));

    let position = page.position.clone().expect("a replay page carries the repaired position");
    assert_ne!(position.feed_position, after.feed_position);
    assert_eq!(position.intervals, vec![interval.clone()]);
    let repaired_position = FeedPosition::decode(&position.feed_position).unwrap();
    assert_eq!(
        repaired_position.cursors,
        vec![ScriptedRanges::at(&source.expiring, 5), ScriptedRanges::at(&source.steady, 1)],
        "only the expired range moves; the steady range keeps its cursor",
    );

    let resumed = backend.pool_watch(proto::PoolWatchRequest {
        owner_counters: false,
        pool: "pool".into(), intervals: vec![interval.clone()], position: Some(position.clone()),
        databases: vec![replayed_cursor], ..Default::default()
    }.try_into().unwrap()).await.unwrap().0.split().0;
    assert_eq!(resumed.from_feed_position, position.feed_position);
    assert_eq!(source.replays.lock().unwrap().len(), 1, "the repaired position needs no second repair");
    let [change] = resumed.changes.as_slice() else { panic!("expected the next live advance: {:?}", resumed.changes) };
    assert_eq!(change.committed.as_ref().unwrap().position.unwrap(), 5);
    let live = change.cursor.as_ref().unwrap().last.as_ref().unwrap();
    assert!(decode(live, None).unwrap().1.unwrap().reseals(&next_seal));
    assert_eq!(
        FeedPosition::decode(&resumed.position.unwrap().feed_position).unwrap().cursors,
        vec![ScriptedRanges::at(&source.expiring, 6), ScriptedRanges::at(&source.steady, 1)],
    );
}

#[tokio::test]
async fn pool_head_replay_delivers_the_changes_before_a_gap_as_more_then_refuses_only_the_lost_range() {
    use proto::pool_head_replay_page::Remainder;
    use rtdb_pool_feed::FeedPosition;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(ScriptedRanges::new(5));
    let fixture = Fixture::with_advance_source(DueStore::new(store.clone()), None, source.clone());
    let db = fixture.create("orders", u128::from(b'a') << 120).await;
    let db_address = address(db);
    let (_, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let writer = writer.unwrap();
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &1u64.to_be_bytes())]).unwrap().await.unwrap();
    let (first, first_seal) = hot_advance(&fixture, &db_address, writer.as_ref(), 1).await;
    source.live.lock().unwrap().insert(1, first);

    let backend = Arc::clone(&fixture.heads).bind(feed_range_reader(&fixture, store).await, None);
    let interval = proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) };
    let after = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], ..Default::default()
    }.try_into().unwrap()).await.unwrap().0;
    source.sampled_tail.store(5, Ordering::Relaxed);
    let through = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], ..Default::default()
    }.try_into().unwrap()).await.unwrap().0;
    let request = proto::PoolHeadReplayRequest {
        pool: "pool".into(), interval: Some(interval.clone()), after: Some(after), through: Some(through),
        continuation: None,
        writer_epoch: None,
    };

    let page = backend.pool_head_replay(request.clone().try_into().unwrap()).await.unwrap().0;
    let [change] = page.changes.as_slice() else { panic!("expected the change before the gap: {:?}", page.changes) };
    assert_eq!(change.committed.as_ref().unwrap().position.unwrap(), 1);
    assert!(decode(change.cursor.as_ref().unwrap().last.as_ref().unwrap(), None).unwrap().1.unwrap().reseals(&first_seal));
    let Some(Remainder::Continuation(continuation)) = page.remainder.clone() else {
        panic!("a page stopped by a gap is never complete: {:?}", page.remainder)
    };
    assert_eq!(Some(&continuation), page.position.as_ref().map(|position| &position.feed_position));
    assert_eq!(
        FeedPosition::decode(&continuation).unwrap().cursors,
        vec![ScriptedRanges::at(&source.expiring, 2), ScriptedRanges::at(&source.steady, 1)],
    );

    let lost = backend.pool_head_replay(proto::PoolHeadReplayRequest { continuation: Some(continuation), ..request }.try_into().unwrap()).await.map(|(page, _)| page);
    assert_eq!(
        *source.replays.lock().unwrap(),
        vec![ScriptedRanges::at(&source.expiring, 1), ScriptedRanges::at(&source.expiring, 2), ScriptedRanges::at(&source.expiring, 2)],
        "each replay starts at the exact held cursor and never past the gap",
    );
    assert_eq!(lost, Err(Reason::CursorExpired(proto::refusal::CursorExpired::default())));
}

#[tokio::test]
async fn a_bound_principal_reports_the_fence_actor_its_lineages_are_keyed_by() {
    let fixture = Fixture::new();
    let bound = fixture.heads.clone().bind(reader(&["orders"]).await, None);
    let realm = rtdb_domain::names::CellName::try_from(fixture.heads.access.cell().to_owned()).unwrap();
    let actor = bound.fence_actor().unwrap();
    let own = rtdb_domain::tenant::TenantSelector::Local { realm: realm.clone(), subject: "reader".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) };
    assert_eq!(actor.digest(), rtdb_principal::fence_actor_digest(Some(own.clone())).unwrap());
    assert_eq!(actor.digest(), rtdb_principal::fence_actor_digest(rtdb_principal::named_stable_actor(&realm, &own)).unwrap(),
        "the operator read of the same identity resolves the same digest");
    let lineage = rtdb_typed::fence::FenceLineageName::new("installation-a").unwrap();
    assert_eq!(bound.fence_namespace(&lineage).unwrap(), rtdb_typed::fence::FenceNamespace::of_lineage(actor, &lineage));
}

use rtdb_trust::rights::{Right, RightSet};
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::protocol::seal_evidence::{VerifiedFloor, batch_end, verify_birth, verify_fork_birth, verify_frame, verify_restorable_floor};
use rtdb_auth::{AuthConfig, Authenticator};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::test_support::{cell_logs::unordered_drop, hosted_cell::HostedCell};
use rtdb_cell_registers::records::{DropOrder, DropRecord, EndingOrder, NameRecord, NamedRecord, TerminalSealEvidenceRecord};
use rtdb_frame_evidence::frame_facts::AlignedFacts;
use rtdb_frame_evidence::frame_header::{FrameCoordinates, RestoredControlFields};
use rtdb_history::lineage::{Birth, ForkOrigin, ForkPoint, ForkedBirth, LossStart};
use rtdb_storage_encoding::coord::{Cut, Lsn, TimedCut, Version};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_cell::maintenance::due_store::DueStore;
use rtdb_log::CommittedPacket;
use uuid::Uuid;

use rtdb_adapter_api::evidence::database_end::{EndStatedByPool, StatedCause};
use crate::protocol::decode::cell::DecodedDatabaseEnd;

use super::*;
use super::test_fixtures::{
    Fixture, FrameWriter, NamedCommits, SeedCustody, configured_reader, query, reader, route_feed_roles, terms,
};

/// The order of a drop of `name` that `record` describes, for a log without a masking record.
fn dropped(name: &str, record: DropRecord) -> EndingOrder {
    EndingOrder::Drop(DropOrder { name: Some(name.to_owned()), record, quarantine: None, last_masking: 0 })
}

/// A page of the seals of `db` from `start` through the position `through`.
fn seals(db: Db, start: proto::seals_after_request::Start, through: u64) -> DecodedSealsAfter {
    let database_id = query(db).database_id;
    proto::SealsAfterRequest {
        database_id: database_id.clone(), start: Some(start), writer_epoch: None,
        through: Some(proto::Cut { database_id, position: Some(through), time_micros: None }),
    }.try_into().unwrap()
}

fn from_birth() -> proto::seals_after_request::Start {
    proto::seals_after_request::Start::Genesis(proto::GenesisStart::default())
}

fn behind(packet: &CommittedPacket) -> proto::seals_after_request::Start {
    let exact = crate::protocol::seal_evidence::exact_frame(packet, packet.last()).unwrap();
    proto::seals_after_request::Start::After(exact.sealed)
}

fn retired_at(db: Db, position: u64) -> Reason {
    Reason::CutRetired(proto::CutRetired {
        cut: Some(proto::Cut { database_id: query(db).database_id, position: Some(position), time_micros: None }),
    })
}

/// The cursor of a reader that a feed told `db` as it is now.
async fn told_cursor(fixture: &Fixture, db: Db) -> proto::PoolWatchDatabaseCursor {
    let change = fixture.heads.access.read_feed_head("pool", db.0).await.unwrap().unwrap();
    let head = super::pool_watch::wire_head(&change).unwrap();
    proto::PoolWatchDatabaseCursor {
        database_id: query(db).database_id, committed: head.cut.clone(), head: Some(head),
    }
}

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
    let (reply, checked) = scopes.into_parts();
    assert!(checked.is_some());
    assert!(matches!(reply.scopes[0].outcome, Some(proto::serving_scope_reply::Outcome::Scope(_))));
    assert!(matches!(reply.scopes[1].outcome, Some(proto::serving_scope_reply::Outcome::Refusal(_))));

    let answer = crate::verbs::heads(&bound, proto::HeadsRequest { databases, writer_epoch: None, challenge: None }).await.unwrap();
    let (reply, checked) = answer.into_parts();
    assert!(checked.is_some());
    let Some(proto::heads_reply::Outcome::Read(read)) = reply.outcome else { panic!("expected head evidence") };
    assert!(matches!(read.heads[0].head, Some(Kind::Parked(_))));
    assert!(matches!(read.heads[1].head, Some(Kind::Refusal(_))));
    let empty = bound.heads(DecodedHeadsRequest::unchallenged(Vec::new())).await;
    assert!(empty.into_parts().1.is_none());
}

#[tokio::test]
async fn watch_access_checks_coverage_and_signed_expiry() {
    use rtdb_trust::acl::Coverage;
    use rtdb_storage_encoding::key_range::KeyRange;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let issue = route_feed_roles(&fixture, store).await;
    let ranges = vec![KeyRange::bounded(vec![1], vec![3]).unwrap()];
    let principal = issue(Coverage::KeyRanges { ranges: ranges.clone() }, RightSet::only(Right::Read));
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    let capability = principal.role_session().unwrap();
    let renewed = || fixture.heads.renewed(&principal);
    watch.release_directory(&fixture.heads, renewed().await.unwrap(), DirectoryRead::Feed { pool: "pool", ranges: &ranges }).unwrap();
    assert!(capability.check(capability.expires_at()).is_err());
}

#[tokio::test]
async fn pool_feed_is_scoped_to_its_configured_pool() {
    let fixture = Fixture::new();
    let access = &fixture.heads.access;
    assert!(access.pool_feed("pool").is_some());
    assert!(access.pool_feed("another").is_none());
}

#[tokio::test]
async fn default_closed_heads_hide_unprovisioned_databases_from_routes_and_sealed_reads() {
    let fixture = Fixture::with_parts(DueStore::in_memory(), Default::default());
    let database = DatabaseId::from(fixture.bind_with_birth_access("orders", 1, None).await.0);
    let access = rtdb_history::attachment::tenant_access::TenantAccess::for_local(
        rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap(), "other", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]),
    ).unwrap();
    let denied = DatabaseId::from(fixture.bind_with_birth_access("other", 3, Some(access)).await.0);
    let absent = DatabaseId::from(Uuid::from_u128(2));
    let bound = fixture.heads.clone().bind(reader(&["orders", "other"]).await, None);
    let hidden = gone(GoneCause::Unspecified);
    assert_eq!(bound.database_route(database).await.unwrap_err(), hidden);
    assert_eq!(bound.database_route(absent).await.unwrap_err(), hidden);
    assert_eq!(bound.database_route(denied).await.unwrap_err(), hidden);
    assert_eq!(bound.sealed_read_scope(database.uuid()).await.unwrap_err(), hidden);
    assert_eq!(bound.sealed_read_scope(absent.uuid()).await.unwrap_err(), hidden);
    assert_eq!(bound.sealed_read_scope(denied.uuid()).await.unwrap_err(), hidden);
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
        assert_eq!(bound.database_route(asked).await.unwrap_err(), hidden);
        assert_eq!(directory_refusals(&bound, asked).await, [(); 4].map(|()| hidden.clone()));
    }
}

#[tokio::test]
async fn heads_built_before_their_storage_read_a_database_that_never_wrote_once_its_history_is_bound() {
    let fixture = Fixture::before_storage();
    let db = fixture.create("orders", 1).await;
    let line = || fixture.heads.access.version_line("pool", db.0, fixture.heads.seal_history.get());

    assert_eq!(line().await.unwrap_err().code, rtdb_log::errors::SEAL_UNAVAILABLE);
    fixture.open_storage();
    assert!(line().await.unwrap().is_some());
}

#[tokio::test]
async fn seals_after_pages_the_archive_and_refuses_a_foreign_or_a_retired_anchor() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let mut writer = fixture.write(db).await;
    writer.commit_through(2).await;
    writer.archive().await;
    writer.commit_through(4).await;

    let denied = fixture.heads.clone().bind(reader(&["other"]).await, None);
    assert_eq!(denied.seals_after(seals(db, from_birth(), 4)).await, Err(gone(GoneCause::Unspecified)));
    let route = fixture.heads.clone().bind(reader(&["orders"]).await, None);
    let archived = route.seals_after(seals(db, from_birth(), 4)).await.unwrap();
    assert_eq!(archived.entries.len(), 2, "a page ends where the archive ends");
    let anchor = proto::seals_after_request::Start::After(archived.continuation.unwrap());
    assert_eq!(route.seals_after(seals(db, anchor.clone(), 4)).await, Err(Reason::CutUnsealable(proto::CutUnsealable {
        cut: Some(proto::Cut { database_id: query(db).database_id, position: Some(4), time_micros: None }), inherited_through: None,
    })));

    writer.archive().await;
    for (start, first) in [(from_birth(), 1), (anchor.clone(), 3)] {
        let page = route.seals_after(seals(db, start, 4)).await.unwrap();
        assert!(page.continuation.is_none());
        let told = page.entries.iter().map(|entry| {
            let [frame] = entry.frames.as_slice() else { panic!("one frame to a packet") };
            let opened = verify_frame(entry.sealed.as_ref().unwrap(), frame).unwrap();
            assert_eq!(opened.database(), db.0.into_bytes());
            (opened.at(), opened.opening.opening().header.system_time().unwrap())
        }).collect::<Vec<_>>();
        let expected = (first..=4_u64).map(|at| (Lsn(at), (at > 1).then_some(Timestamp(at as i64)))).collect::<Vec<_>>();
        assert_eq!(told, expected);
    }

    let foreign = fixture.create("foreign", 8).await;
    let mut other = fixture.write(foreign).await;
    let id = query(db).database_id;
    let refused = DecodedSealsAfter::try_from(proto::SealsAfterRequest {
        database_id: id.clone(), start: Some(behind(&other.commit(2).await)), writer_epoch: None,
        through: Some(proto::Cut { database_id: id, position: Some(4), time_micros: None }),
    }).err().unwrap();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);

    writer.raise_floor(Lsn(3), 3).await;
    for start in [from_birth(), anchor] {
        assert_eq!(route.seals_after(seals(db, start, 4)).await, Err(retired_at(db, 3)));
    }
}

/// A reader the cell issuer admits on `db` alone.
async fn database_reader(fixture: &Fixture, store: rtdb_blob::RegisterSpace, db: Db) -> Arc<Principal> {
    database_reader_as(fixture, store, db, rtdb_auth::TokenSubject::KeyOnly).await
}

/// [`database_reader`] with `bearer` behind its chain.
async fn database_reader_as(
    fixture: &Fixture, store: rtdb_blob::RegisterSpace, db: Db, bearer: rtdb_auth::TokenSubject,
) -> Arc<Principal> {
    use rtdb_domain::names::{CellName, PoolName};

    let issuer = rtdb_crypto::evidence::PoolSigner::new(1, &[37; 32]);
    let grants = rtdb_cell_registers::grant_roots::GrantRoots::new(store, Cell::new("cell"));
    grants.install_test_epoch().await.unwrap();
    grants.genesis(&rtdb_trust::access::AssignmentRoot::new(issuer.slot().key().clone())).await.unwrap();
    grants.activate_signer(&Pool::new("pool"), 1, &SeedCustody(1), std::future::ready(Ok(()))).await.unwrap();
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    watch.roots.for_version(rtdb_trust::policy::PolicyVersions { cell: 1, signer: 1 }).await.unwrap();
    let birth_key = fixture.heads.access.birth_feed_key(db.0).await.unwrap().unwrap();
    let issued_at = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let chain = rtdb_auth::token::DatabaseToken::sign(&rtdb_auth::token::DatabaseClaims {
        cell: CellName::try_from("cell".to_owned()).unwrap(), pool_ceiling: rtdb_trust::acl::PoolCeiling::only(PoolName::try_from("pool".to_owned()).unwrap()),
        subject_key: [7; 32], issued_at, expires_at: rtdb_value::timestamp::Timestamp(issued_at.0 + 30_000_000),
        coverage: rtdb_trust::acl::Coverage::Database {
            id: *db.0.as_bytes(), birth_key: birth_key,
        },
        rights: rtdb_auth::RightSet::only(rtdb_auth::Right::Read).with(rtdb_auth::Right::Write), access: None,
    }, &issuer).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    auth.admit_test_token(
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
async fn a_watch_byte_refusal_is_local_to_the_subscription_and_releases_its_credit() {
    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_commits(DueStore::new(store.clone()), Arc::new(NamedCommits::default()));
    let db = fixture.create("orders", 29).await;
    let mut writer = fixture.write(db).await;
    writer.commit(2).await;
    let backend = Arc::clone(&fixture.heads).bind(database_reader(&fixture, store, db).await, None);
    let node = MemoryBudget::new(32 << 20);
    let limited = node.scope_with_limit(1);
    let mut small = backend.subscribe(subscribe_after(db, 0, Bytes::new()), limited.clone()).await.unwrap();
    let mut healthy = backend.subscribe(subscribe_after(db, 0, Bytes::new()), node.scope()).await.unwrap();

    assert_eq!(small.next().await.unwrap().unwrap_err(), crate::protocol::watch_bytes_refusal());
    assert_eq!(limited.used_bytes(), 0);
    let event = healthy.next().await.unwrap().unwrap();
    let Some(proto::subscription_event::Event::Changed(changed)) = event.event else { panic!("expected a change") };
    assert_eq!(changed.through.unwrap().position, Some(2));
    drop(healthy);
    assert_eq!(node.used_bytes(), 0);
}

#[tokio::test]
async fn a_subscription_reports_a_commit_made_between_its_starting_cut_and_its_first_feed_read() {
    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(NamedCommits::default());
    let fixture = Fixture::with_commits(DueStore::new(store.clone()), source.clone());
    let db = fixture.create("orders", 29).await;
    let mut writer = fixture.write(db).await;
    writer.commit(2).await;
    let backend = Arc::clone(&fixture.heads).bind(database_reader(&fixture, store, db).await, None);

    let mut subscription = backend.subscribe(subscribe_after(db, 0, Bytes::new()), MemoryBudget::new(32 << 20)).await.unwrap();
    let event = subscription.next().await.unwrap().unwrap();
    let Some(proto::subscription_event::Event::Changed(changed)) = event.event else { panic!("expected a change") };
    assert_eq!(changed.through.unwrap().position.unwrap(), 2);
    assert!(!event.resume_cursor.is_empty());

    for (cut, cursor) in [(0, event.resume_cursor.clone()), (2, Bytes::from_static(&[0xff]))] {
        let Err(refused) = backend.subscribe(subscribe_after(db, cut, cursor), MemoryBudget::new(32 << 20)).await else {
            panic!("the cursor does not fit the cut")
        };
        assert_eq!(crate::protocol::watch_subscription_refusal(&refused), start_again());
    }
    let mut resumed = backend.subscribe(subscribe_after(db, 2, event.resume_cursor), MemoryBudget::new(32 << 20)).await.unwrap();
    let mut caught_up = backend.subscribe(subscribe_after(db, 2, Bytes::new()), MemoryBudget::new(32 << 20)).await.unwrap();
    for quiet in [&mut subscription, &mut resumed, &mut caught_up] {
        assert!(tokio::time::timeout(std::time::Duration::from_millis(200), quiet.next()).await.is_err());
    }
}

#[tokio::test]
async fn an_account_withdrawn_during_a_subscription_gets_no_further_page() {
    use rtdb_auth::test_issuer::{IssuerAnswer, TestIssuer};

    for (then, released) in [(IssuerAnswer::Vouches, true), (IssuerAnswer::Refuses, false)] {
        let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
        let source = Arc::new(NamedCommits::default());
        let fixture = Fixture::with_commits(DueStore::new(store.clone()), source);
        let db = fixture.create("orders", 29).await;
        let _writer = fixture.write(db).await;
        let age = Duration::from_secs(1);
        let (issuer, account) = TestIssuer::login(rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), age).await;
        let bearer = rtdb_auth::TokenSubject::Account(account.proved_account().unwrap());
        let backend = Arc::clone(&fixture.heads).bind(database_reader_as(&fixture, store, db, bearer).await, None);
        let mut subscription = backend.subscribe(subscribe_after(db, 0, Bytes::new()), MemoryBudget::new(32 << 20)).await.unwrap();

        issuer.answers(IssuerAnswer::Silent);
        tokio::time::sleep(age + Duration::from_millis(100)).await;
        assert!(tokio::time::timeout(Duration::from_millis(500), subscription.next()).await.is_err(), "the ready page stays here");
        issuer.answers(then);
        let told = tokio::time::timeout(Duration::from_secs(10), subscription.next()).await.unwrap().unwrap();
        if released {
            assert!(matches!(told.unwrap().event, Some(proto::subscription_event::Event::Changed(_))));
        } else {
            assert_eq!(told.err(), Some(Reason::Forbidden(Empty {})));
        }
    }
}

#[tokio::test]
async fn a_subscription_to_a_database_that_already_ended_reports_the_end() {
    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let db = fixture.create("orders", 29).await;
    fixture.end(db, 0, dropped("orders", unordered_drop())).await;
    let backend = Arc::clone(&fixture.heads).bind(database_reader(&fixture, store, db).await, None);

    let mut subscription = backend.subscribe(subscribe_after(db, 0, Bytes::new()), MemoryBudget::new(32 << 20)).await.unwrap();
    let event = subscription.next().await.unwrap().unwrap();
    assert!(matches!(event.event, Some(proto::subscription_event::Event::Ended(_))));
    assert!(subscription.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_subscription_tells_a_commit_that_a_keeper_names_before_it_reads_the_head_itself() {
    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(NamedCommits::default());
    let fixture = Fixture::with_commits(DueStore::new(store.clone()), source.clone());
    let db = fixture.create("orders", 29).await;
    let mut writer = fixture.write(db).await;
    let backend = Arc::clone(&fixture.heads).bind(database_reader(&fixture, store, db).await, None);
    let mut subscription = backend.subscribe(subscribe_after(db, 0, Bytes::new()), MemoryBudget::new(32 << 20)).await.unwrap();
    subscription.next().await.unwrap().unwrap();

    writer.commit(2).await;
    source.name(db, 2);
    let started = tokio::time::Instant::now();
    let event = subscription.next().await.unwrap().unwrap();
    let Some(proto::subscription_event::Event::Changed(changed)) = event.event else { panic!("expected a change") };
    assert_eq!(changed.through.unwrap().position.unwrap(), 2);
    assert!(started.elapsed() < rtdb_pool_feed::HEAD_READ_PERIOD);
}

#[tokio::test]
async fn pool_watch_refuses_a_database_reader_before_any_log_reads() {
    let fixture = Fixture::new();
    fixture.create("idle", 28).await;
    fixture.log_reads();
    let principal = reader(&["idle"]).await;

    let backend = fixture.heads.clone().bind(principal, None);
    let selection = proto::PoolWatchRequest {
        pool: "pool".into(), intervals: vec![proto::FeedKeyInterval { start: Bytes::new(), end: None }],
        ..Default::default()
    };
    let answer = backend.pool_watch(selection.clone().try_into().unwrap()).await.map(|page| page.into_value());
    assert_eq!(answer, Err(Reason::Forbidden(Empty {})));
    assert!(matches!(backend.subscribe_feed(selection.try_into().unwrap(), MemoryBudget::new(32 << 20)).await, Err(Reason::Forbidden(_))));
    assert_eq!(fixture.log_reads(), 0);
}

#[test]
fn pool_feed_resumes_a_sampled_position_and_waits_for_the_next_commit() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    det.block_on(async move {
    use rtdb_cell_registers::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_auth::token::{DatabaseToken, DatabaseClaims};
    use rtdb_trust::acl::Coverage;
    use rtdb_trust::{
        rights::{Right, RightSet}
    };
    use rtdb_storage_encoding::{key_range::KeyRange};
    use rtdb_domain::{names::{CellName}};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let roots = GrantRoots::new(store, Cell::new("cell"));
    roots.install_test_epoch().await.unwrap();
    let pool = Pool::new("pool");
    let key = NodeKey::generate(rtdb_effects::system::entropy().as_ref()).unwrap();
    let coverage = Coverage::KeyRanges { ranges: vec![KeyRange::bounded(b"a".to_vec(), b"b".to_vec()).unwrap()] };
    let rights = RightSet::only(Right::Read);
    roots.genesis(&rtdb_trust::access::AssignmentRoot::new(PublicKey::from_spki(key.spki()).unwrap())).await.unwrap();
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    watch.roots.for_version(rtdb_trust::policy::PolicyVersions { cell: 1, signer: 0 }).await.unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let leaf = DatabaseClaims {
        pool_ceiling: rtdb_trust::acl::PoolCeiling::CellWide,
        cell: cell.clone(),
        issued_at: rtdb_value::timestamp::Timestamp(now.0),
        subject_key: KeyDigest::from([7; 32]),
        coverage,
        rights,
        expires_at: rtdb_value::timestamp::Timestamp(now.0 + 30_000_000),
        access: None,
    };
    let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
    let chain = DatabaseToken::from_signed(signed).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    let principal = auth.admit_test_token(
        &chain.encode_cbor(),
        rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        rtdb_auth::TokenSubject::KeyOnly,
        &watch.roots,
        watch.wall.now(),
    ).unwrap();
    let backend = Arc::clone(&fixture.heads).bind(principal, None);
    let intervals = vec![proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) }];
    let position = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: intervals.clone(),
        writer_epoch: None,
    }.try_into().unwrap()).await.unwrap();
    let mut subscription = backend.subscribe_feed(proto::PoolWatchRequest {
        pool: "pool".into(), intervals, position: Some(position), databases: Vec::new(),
        writer_epoch: None, follow: Vec::new(),
    }.try_into().unwrap(), MemoryBudget::new(32 << 20)).await.unwrap();
    let next = subscription.next();
    tokio::pin!(next);
    assert!(futures::poll!(&mut next).is_pending());

    roots.activate_signer(&pool, 1, &SeedCustody(1), std::future::ready(Ok(()))).await.unwrap();
    watch.roots.for_version(rtdb_trust::policy::PolicyVersions { cell: 1, signer: 1 }).await.unwrap();
    assert_eq!(watch.roots.versions(), rtdb_trust::policy::PolicyVersions { cell: 1, signer: 1 });
    });
}

#[tokio::test]
async fn a_poll_after_a_gap_tells_from_the_logs_what_the_keepers_forgot() {
    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(NamedCommits::default());
    let fixture = Fixture::with_commits(DueStore::new(store.clone()), source.clone());
    let db = fixture.create("orders", u128::from(b'a') << 120).await;
    let mut writer = fixture.write(db).await;
    let held = told_cursor(&fixture, db).await;
    writer.commit_through(4).await;

    let backend = Arc::clone(&fixture.heads).bind(feed_range_reader(&fixture, store).await, None);
    let interval = proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) };
    let initial = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], ..Default::default()
    }.try_into().unwrap()).await.unwrap();

    source.name(db, 4);
    source.trim();

    let watch_req = |position| proto::PoolWatchRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], position,
        databases: vec![held.clone()], ..Default::default()
    };
    let repaired = backend.pool_watch(watch_req(Some(initial.clone())).try_into().unwrap()).await.unwrap().into_value();
    assert_eq!(repaired.from_feed_position, initial.feed_position, "a page after a gap still starts where the reader stood");
    let [change] = repaired.changes.as_slice() else { panic!("expected the change that the gap hid") };
    assert_eq!(change.database_id, held.database_id);
    assert_eq!(change.committed.as_ref().unwrap().position, Some(4));
    assert_eq!(change.cursor.as_ref().unwrap().committed, change.committed);
    let [horizon] = repaired.shard_horizons.as_slice() else { panic!("expected one feed shard") };
    assert_eq!(horizon.complete_through_us, None, "a poll follows no head, so it claims nothing");

    let caught_up = backend.pool_watch(watch_req(repaired.position).try_into().unwrap()).await.unwrap().into_value();
    assert!(caught_up.changes.is_empty(), "a gap is made good once");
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
async fn serving_scope_reads_the_log_of_an_authorized_database_once() {
    let fixture = Fixture::new();
    let db = fixture.create("parked", 1).await;
    let (id, before) = (DatabaseId::from(db.0), fixture.standing(db).await);
    fixture.log_reads();

    let route = Arc::clone(&fixture.heads);
    let denied = route.bind(reader(&["other"]).await, None).serving_scope(id).await;
    assert_eq!(denied, Err(gone(GoneCause::Unspecified)));
    assert_eq!(fixture.log_reads(), 0);

    let scope = route.bind(reader(&["parked"]).await, None).serving_scope(id).await.unwrap();
    assert_eq!(scope, proto::ServingScope::placed(
        proto::ScopeRef { database_id: query(db).database_id, writer_epoch: 0 }, "pool", "cell",
    ), "no writer had the seat yet");
    assert_eq!(fixture.log_reads(), 1);
    assert_eq!(fixture.standing(db).await.tag, before.tag);
}

#[tokio::test]
async fn the_route_read_after_a_pool_move_shows_the_destination_and_the_next_route_generation() {
    let fixture = Fixture::new();
    let db = fixture.create("moving", 41).await;
    let id = Bytes::copy_from_slice(db.0.as_bytes());
    let (cell, source, dest) = (Cell::new("cell"), Pool::new("pool"), Pool::new("dest"));
    let route = Arc::clone(&fixture.heads);

    assert_eq!(
        route.bind(reader(&["other"]).await, None).database_route(DatabaseId::from_slice(&id).unwrap()).await,
        Err(gone(GoneCause::Unspecified)),
    );
    let before = route.bind(reader(&["moving"]).await, None).database_route(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    assert_eq!(before, proto::DatabaseRoute { pool: "pool".into(), route_generation: 1 });

    let records = fixture.registers.control_records();
    records.put_name(&dest, "moving", None, &NameRecord::bound(db)).await.unwrap();
    let bound = records.name(&source, "moving").await.unwrap().unwrap();
    records.put_name(&source, "moving", Some(&bound), &NameRecord::Moved { db, pool: dest.clone() }).await.unwrap();
    assert_eq!(
        route.bind(reader(&["moving"]).await, None).database_route(DatabaseId::from_slice(&id).unwrap()).await,
        Err(Reason::Unavailable(Empty {})),
    );

    records.move_route(&cell, "moving", &source, &dest, db).await.unwrap();
    let after = route.bind(reader(&["moving"]).await, None).database_route(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    assert_eq!(after, proto::DatabaseRoute { pool: "dest".into(), route_generation: before.route_generation + 1 });
}

async fn directory_refusals(bound: &BoundHeads, database: DatabaseId) -> [Reason; 4] {
    let [head, seals, restores] = history_refusals(bound, database).await;
    [head, seals, restores, bound.sealed_read_scope(database.uuid()).await.map(drop).unwrap_err()]
}

/// What the reads of a head, of its seals and of its restores refuse `bound` for `database`.
async fn history_refusals(bound: &BoundHeads, database: DatabaseId) -> [Reason; 3] {
    let Some(Kind::Refusal(refusal)) = bound.heads(DecodedHeadsRequest::unchallenged(vec![database.into()])).await.into_parts().0.remove(0).head else { panic!("a refused head") };
    let id = Bytes::copy_from_slice(&database.0);
    let seals = proto::SealsAfterRequest {
        database_id: id.clone(), through: Some(proto::Cut { database_id: id.clone(), position: Some(0), time_micros: None }), writer_epoch: None,
        start: Some(from_birth()),
    };
    [
        refusal.reason().unwrap(),
        bound.seals_after(seals.try_into().unwrap()).await.map(drop).unwrap_err(),
        bound.restore_chain(proto::RestoreChainRequest { database_id: id, from_marker: None, writer_epoch: None }.try_into().unwrap())
            .await.map(drop).unwrap_err(),
    ]
}

#[tokio::test]
async fn the_end_of_a_disposed_database_is_told_only_to_its_audience_under_a_grant_that_names_its_birth() {
    use rtdb_cell_registers::records::{DatabaseEnd, EndedAccess, EndedAt, EndedDatabase};
    use rtdb_history::attachment::access::AttachmentAccess;
    use rtdb_history::lineage::BirthStatement;
    use rtdb_trust::acl::{Coverage};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let registers = DueStore::new(store.clone());
    let fixture = Fixture::with_registers(registers.clone());
    let issue = route_feed_roles(&fixture, store).await;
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

    let named = |id: [u8; 16], birth_key: &[u8]| Coverage::Database { id, birth_key: birth_key.to_vec() };
    let asked = DatabaseId(gone_db.0.into_bytes());
    let own = Arc::clone(&fixture.heads).bind(issue(named(asked.0, b"birth-key"), RightSet::only(Right::Read)), None);
    assert_eq!(own.serving_scope(asked).await, Err(gone(GoneCause::Dropped)));
    assert_eq!(own.database_route(asked).await, Err(gone(GoneCause::Dropped)));
    assert_eq!(directory_refusals(&own, asked).await, [(); 4].map(|()| gone(GoneCause::Dropped)));
    for (coverage, rights) in [
        (named(asked.0, b"other"), RightSet::only(Right::Read)),
        (named([9; 16], b"birth-key"), RightSet::only(Right::Read)),
        (named(asked.0, b"birth-key"), RightSet::only(Right::ReadFootprint)),
        (Coverage::Cell, RightSet::only(Right::Read)),
    ] {
        let other = Arc::clone(&fixture.heads).bind(issue(coverage, rights), None);
        assert_eq!(other.serving_scope(asked).await, Err(Reason::Unauthorized(Default::default())), "it learns nothing of another's database");
        assert_eq!(other.database_route(asked).await, Err(Reason::Unauthorized(Default::default())));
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
        assert_eq!(guessed.database_route(asked).await, Err(Reason::Unauthorized(Default::default())));
        assert_eq!(directory_refusals(&guessed, asked).await, [(); 4].map(|()| Reason::Unauthorized(Default::default())));
    }
}


fn end_asked(db: Uuid, birth_key: &[u8]) -> DecodedDatabaseEnd {
    DecodedDatabaseEnd { database: DatabaseId::from(db), birth_key: birth_key.to_vec(), challenge: [5; 32] }
}

/// `signed` as the asker of [`end_asked`] checks it.
fn verified_end(signed: &[u8], db: Uuid, birth_key: &[u8]) -> EndStatedByPool {
    use rtdb_adapter_api::evidence::{database_end::{AskedDatabase, verify_end_stated_by_pool}, observation::Asked};
    use rtdb_crypto::evidence::PoolSigner;

    let signer = PoolSigner::new(1, &[1; 32]).slot();
    let asked = Asked {
        challenge: [5; 32], now: Timestamp(rtdb_effects::system::wall().now().as_micros()), max_age_micros: 60_000_000, max_ahead_micros: 60_000_000,
    };
    verify_end_stated_by_pool(signed, "cell", "pool", &signer, AskedDatabase { database: db, birth_key }, &asked).unwrap()
}

#[tokio::test]
async fn a_signed_drop_carries_the_facts_of_its_order_and_a_record_that_contradicts_the_head_signs_nothing() {
    use rtdb_cell_registers::records::{DatabaseEnd, DropBasis, DropOrigin, EndedAccess, EndedAt, EndedDatabase};
    use rtdb_history::attachment::access::AttachmentAccess;
    use rtdb_trust::acl::{Coverage};
    use rtdb_domain::end_order::DropOrdered;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
    let fixture = Fixture::with_parts(DueStore::new(store.clone()), CellHeadsCollaborators {
        incidents: Some(incidents.clone()), ..Default::default()
    });
    let issue = route_feed_roles(&fixture, store).await;
    let (cell, pool) = (Cell::new("cell"), Pool::new("pool"));
    let db = fixture.create("orders", 81).await;
    let record = DropRecord {
        unreadable_by_micros: 9_000_000, admitted_at_micros: Some(2_000_000), counters: Default::default(), origin: DropOrigin::default(),
        basis: DropBasis::Ordered { expected_version: fixture.standing(db).await.value.revision() },
    };
    let order = dropped("orders", record.clone());
    let made_by = order.shown().unwrap().unwrap();
    let head_version = fixture.end(db, 0, order).await;

    let own = |birth_key: &[u8]| Coverage::Database { id: db.0.into_bytes(), birth_key: birth_key.to_vec() };
    let ask = async |coverage: Coverage, rights: Right, asked: DecodedDatabaseEnd| {
        Arc::clone(&fixture.heads).bind(issue(coverage, RightSet::only(rights)), None).database_end(asked).await.map(|end| end.map(|end| end.statement))
    };
    let mut expected = EndStatedByPool {
        cell: "cell".into(), pool: "pool".into(), database: db.0,
        birth_key_digest: rtdb_adapter_api::evidence::database_end::birth_key_digest(db.0, db.0.as_bytes()),
        cause: StatedCause::Dropped { unreadable_by: Some(Timestamp(9_000_000)), dropped_at: Some(Timestamp(2_000_000)), ordered: Some(DropOrdered::By(made_by)) },
        head_version, position: 0, recorded_at: None, challenge: [5; 32], observed_at: Timestamp(0),
    };
    let told = async |coverage: Coverage| {
        let signed = ask(coverage, Right::Read, end_asked(db.0, db.0.as_bytes())).await.unwrap().unwrap();
        let stated = verified_end(&signed, db.0, db.0.as_bytes());
        EndStatedByPool { observed_at: Timestamp(0), ..stated }
    };
    assert_eq!(told(Coverage::Cell).await, expected);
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
    assert_eq!(configured.database_end(end_asked(db.0, db.0.as_bytes())).await.map(|end| end.map(|end| end.statement)), unknown());

    // The record of the disposal adds its time, and from then on only a grant that names the birth is told.
    let records = fixture.registers.control_records();
    let birth = records.named(&cell, db).await.unwrap().unwrap().value;
    let kept = |database: Db, kind: DatabaseEnd| EndedDatabase::of(
        database, &birth, kind, EndedAt::of(head_version, 0, Some(&record), 7), EndedAccess::of(database, &pool, &AttachmentAccess::Open),
    );
    records.record_end(&cell, db, &kept(db, DatabaseEnd::Dropped)).await.unwrap();
    records.forget_named(&cell, db).await.unwrap();
    expected.recorded_at = Some(Timestamp(7_000));
    assert_eq!(told(own(db.0.as_bytes())).await, expected);
    assert_eq!(ask(Coverage::Cell, Right::Read, end_asked(db.0, db.0.as_bytes())).await, unknown());
    refused(db.0).await;
    assert!(incidents.take().is_empty());

    // The record says dropped, and the database lives.
    let live = fixture.create("live", 82).await;
    records.record_end(&cell, live, &kept(live, DatabaseEnd::Dropped)).await.unwrap();
    assert_eq!(ask(Coverage::Cell, Right::Read, end_asked(live.0, live.0.as_bytes())).await, Err(Reason::Unavailable(Empty {})));
    let raised = incidents.take();
    assert_eq!(raised.iter().map(|incident| (incident.kind, incident.database.clone())).collect::<Vec<_>>(),
        [(rtdb_cell::head_access::ended::END_DISAGREES_TOTAL, Some(live.0.to_string()))]);
}

#[tokio::test]
async fn a_node_that_cannot_report_a_contradiction_signs_no_end() {
    use rtdb_trust::acl::Coverage;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let issue = route_feed_roles(&fixture, store).await;
    let live = fixture.create("live", 82).await;
    let bound = Arc::clone(&fixture.heads).bind(issue(Coverage::Cell, RightSet::only(Right::Read)), None);
    assert_eq!(bound.database_end(end_asked(live.0, live.0.as_bytes())).await.map(|end| end.map(|end| end.statement)), Err(Reason::Unavailable(Empty {})));
}

#[tokio::test]
async fn while_the_birth_record_stands_every_grant_that_could_read_a_database_hears_how_it_ended() {
    use rtdb_cell_registers::records::{DatabaseEnd, EndedAccess, EndedAt, EndedDatabase};
    use rtdb_domain::end_order::DropOrdered;
    use rtdb_trust::acl::{Coverage};
    use rtdb_storage_encoding::key_range::KeyRange;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
    let storage = HostedCell::new(Arc::new(|| Timestamp(1)));
    let fixture = Fixture::with_parts(DueStore::new(store.clone()), CellHeadsCollaborators {
        incidents: Some(incidents.clone()),
        database_opener: Some(storage.storage().clone()), ..Default::default()
    });
    let issue = route_feed_roles(&fixture, store).await;
    let (pool, successor) = (Pool::new("pool"), Uuid::from_u128(90));
    let dropped = fixture.create("orders", 81).await;
    let lost = fixture.create("lost", 82).await;
    let closed = fixture.bind_with_birth_access("closed", 83, None).await;
    fixture.born(closed).await;
    let live = fixture.create("live", 84).await;
    fixture.end(dropped, 0, self::dropped("orders", unordered_drop())).await;
    fixture.end(closed, 0, self::dropped("closed", unordered_drop())).await;
    let _writer = fixture.write(lost).await;
    let lost_version = fixture.lose(lost, successor, 1).await;

    let read = RightSet::only(Right::Read);
    let named = |id: Uuid, birth_key: &[u8]| Coverage::Database { id: id.into_bytes(), birth_key: birth_key.to_vec() };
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
    // The name of a lost database passes on to its successor, and its route goes. Its standing still tells the loss.
    let cell = Cell::new(fixture.heads.access.cell());
    let heir = fixture.bind("heir", 90).await;
    assert_eq!(heir.0, successor);
    names.record_loss_cut(&cell, lost, rtdb_cell_registers::records::LossRecord::decided(heir, None)).await.unwrap();
    let route = names.read_route(&cell, lost).await.unwrap().unwrap().value;
    names.forget_route(&cell, &pool, lost, route.stamp()).await.unwrap();
    assert!(names.read_route(&cell, lost).await.unwrap().is_none());
    for coverage in [named(lost.0, lost.0.as_bytes()), Coverage::Cell] {
        assert_eq!(ask(coverage, read, lost.0).await, (Err(lost_to.clone()), Err(lost_to.clone())));
    }
    for (coverage, rights) in [(named(lost.0, b"other"), read), (Coverage::Cell, RightSet::only(Right::ReadFootprint))] {
        assert_eq!(ask(coverage, rights, lost.0).await, (Err(unknown.clone()), Err(unknown.clone())));
    }

    // The pool signs the loss with the successor that the standing names, and a drop that nobody ordered as one. A living
    // database gets no statement.
    let signed = async |coverage: Coverage, db: Uuid| {
        Arc::clone(&fixture.heads).bind(issue(coverage, read), None).database_end(end_asked(db, db.as_bytes())).await.map(|end| end.map(|end| end.statement))
    };
    let statement = verified_end(&signed(Coverage::Cell, lost.0).await.unwrap().unwrap(), lost.0, lost.0.as_bytes());
    assert_eq!(statement.cause, StatedCause::Lost { successor, shared: None });
    assert_eq!((statement.head_version, statement.position, statement.recorded_at), (lost_version, 1, None));
    // Nothing says which pins were lost until a pass recorded it.
    let lost_cut = async || {
        let bound = Arc::clone(&fixture.heads).bind(issue(Coverage::Cell, read), None);
        bound.database_end(end_asked(lost.0, lost.0.as_bytes())).await.map(|end| end.unwrap().lost_cut)
    };
    assert_eq!(lost_cut().await, Ok(None));
    let pin_ids = [[8u8; 32], [7u8; 32]];
    let recorded = |successor: Uuid| Bytes::from(serde_json::json!({
        "format": 1, "successor": successor, "end_at": 1, "end_version": 101, "sealed_at_end": false,
        "pins_lost": { "pin_ids": pin_ids, "complete": true },
    }).to_string());
    let at = |db: Uuid| rtdb_unit_contract::key::ObjectKey::new(format!("collection/lost-cut/{}", db.simple())).unwrap();
    let units = storage.storage().store();
    units.create(&at(lost.0), recorded(successor)).await.unwrap();
    assert_eq!(lost_cut().await, Ok(Some(proto::LostCut {
        successor_database_id: Bytes::copy_from_slice(successor.as_bytes()), end_version: Some(101), sealed_at_end: false,
        pins_lost: Some(proto::PinsLost { pin_ids: vec![Bytes::from(vec![7; 32]), Bytes::from(vec![8; 32])], complete: true }),
    })));
    assert_eq!(signed(Coverage::Cell, live.0).await, Ok(None));
    let statement = verified_end(&signed(Coverage::Cell, dropped.0).await.unwrap().unwrap(), dropped.0, dropped.0.as_bytes());
    assert_eq!(statement.cause, StatedCause::Dropped {
        unreadable_by: Some(Timestamp(unordered_drop().unreadable_by_micros)), dropped_at: None, ordered: Some(DropOrdered::ByNobody),
    });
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
    use rtdb_trust::acl::{Coverage};
    use rtdb_storage_encoding::key_range::KeyRange;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let first = fixture.bind("first", 61).await;
    fixture.bind("second", 62).await;
    let issue = route_feed_roles(&fixture, store).await;
    let first_key = rtdb_domain::feed_key::at_birth(&[], first.0);
    let refused = [
        issue(Coverage::Cell, RightSet::only(Right::ReadFootprint)),
        issue(Coverage::KeyRanges { ranges: vec![KeyRange::bounded(Vec::new(), vec![0xff; 32]).unwrap()] }, RightSet::only(Right::Read)),
        issue(Coverage::Database { id: *first.0.as_bytes(), birth_key: first_key }, RightSet::only(Right::Read)),
        reader(&["first", "second"]).await,
    ];
    let pool = Some("pool".to_owned());
    let decode_changes = |request| DecodedRouteChanges::try_from(request).unwrap();
    let decode_snapshot = |request| DecodedRouteSnapshot::try_from(request).unwrap();
    for principal in refused {
        let backend = Arc::clone(&fixture.heads).bind(principal, None);
        assert_eq!(backend.route_changes(decode_changes(proto::RouteChangesRequest { pool: pool.clone(), ..Default::default() })).await, Err(Reason::Unauthorized(Default::default())));
        assert_eq!(backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest { pool: pool.clone(), ..Default::default() })).await, Err(Reason::Unauthorized(Default::default())));
    }

    let backend = Arc::clone(&fixture.heads).bind(issue(Coverage::Cell, RightSet::only(Right::Read)), None);
    assert!(matches!(DecodedRouteChanges::try_from(proto::RouteChangesRequest::default()), Err(status)
        if status.code() == tonic::Code::InvalidArgument));
    assert!(matches!(DecodedRouteSnapshot::try_from(proto::RouteSnapshotRequest::default()), Err(status)
        if status.code() == tonic::Code::InvalidArgument));
    let Ok(proto::route_changes_reply::Outcome::Page(page)) = backend.route_changes(decode_changes(proto::RouteChangesRequest { after: 0, limit: 0, wait_millis: 0, pool: pool.clone() })).await else {
        panic!("Read on the cell reads the route feed");
    };
    assert_eq!(page.pool, "pool");
    assert_eq!(page.changes.iter().map(|change| change.position).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(page.changes[0].database_id, Bytes::copy_from_slice(first.0.as_bytes()));
    assert_eq!(page.changes[0].route_generation, 1);
    assert_eq!(page.changes[0].change, Some(proto::route_change::Change::Claimed(proto::RouteClaimed { to_pool: "pool".into() })));

    let snapshot = backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest {
        pool: pool.clone(), ..Default::default()
    })).await.unwrap();
    assert_eq!(snapshot.pool, "pool");
    assert_eq!(snapshot.position, 2);
    assert_eq!(snapshot.routes.len(), 2);
    assert_eq!(snapshot.remainder, Some(proto::route_snapshot_page::Remainder::Complete(Empty {})));

    assert_eq!(backend.route_changes(decode_changes(proto::RouteChangesRequest { after: 3, limit: 0, wait_millis: 0, pool: pool.clone() })).await, Err(start_again()));
    let partial = backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest {
        pool: pool.clone(), limit: 1, continuation: None,
    })).await.unwrap();
    let Some(proto::route_snapshot_page::Remainder::Continuation(continuation)) = partial.remainder else {
        panic!("one route fits on the first page");
    };
    assert_eq!(backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest {
        pool: Some("other".into()), limit: 1, continuation: Some(continuation.clone()),
    })).await, Err(Reason::InvalidRequest(Default::default())));
    let resumed = backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest {
        pool: pool.clone(), limit: 1, continuation: Some(continuation),
    })).await.unwrap();
    assert_eq!(resumed.position, partial.position);

    let records = fixture.registers.control_records();
    let key = records.route_bounds_key(&Cell::new("cell"), &Pool::new("pool")).unwrap();
    let bounds = records.route_journal_bounds().read(&key).await.unwrap().unwrap();
    let raised = rtdb_cell_registers::records::RouteJournalBounds { floor: rtdb_cell_registers::records::RoutePosition(2), ..bounds.value };
    records.route_journal_bounds().cas(rtdb_store::register::Expected::held(&bounds.tag), &raised).await.unwrap().applied().unwrap();
    assert_eq!(
        backend.route_changes(decode_changes(proto::RouteChangesRequest { after: 0, limit: 0, wait_millis: 0, pool: pool.clone() })).await,
        Ok(proto::route_changes_reply::Outcome::CursorExpired(proto::RouteCursorExpired { floor: 2, pool: "pool".into() })),
    );
}

#[tokio::test]
async fn the_pool_envelope_publishes_limits_headroom_and_writer_capacity_from_membership() {
    use rtdb_cell_membership::membership::{Membership, MembershipClient};
    use rtdb_cell_membership::pool_envelope::{PoolEnvelopeSource, PoolLimits};
    use rtdb_cell_registers::records::{MemberRecord, MemberRole, WriterAppendCapacity, WriterSubmitGrouping};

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
    let fixture = Fixture::with_pool_envelope(PoolEnvelopeSource::new(pool.clone(), limits, Arc::clone(&membership), Arc::clone(&wall)));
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
    let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::entropy().as_ref(),
        Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb(),
    ).unwrap();
    let client = MembershipClient::new(Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic())), rtdb_identity_records::NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(98)).unwrap(), rtdb_identity_records::PoolAddress::new("cell", "observer").unwrap()), authority.trust(), &wall).unwrap();
    membership.refresh_node(fixture.registers.directory(), &client, &pool, &node.node, wall.as_ref(), Duration::from_secs(10), false)
        .await.unwrap();
    assert_eq!(envelope().pool_envelope().await, Err(Reason::Unavailable(Empty {})));
    time.fetch_add(10_000_000, std::sync::atomic::Ordering::SeqCst);
    membership.refresh_node(fixture.registers.directory(), &client, &pool, &node.node, wall.as_ref(), Duration::from_secs(10), false)
        .await.unwrap();

    fixture.log_reads();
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
    assert_eq!(fixture.log_reads(), 0);
}

#[tokio::test]
async fn serving_scope_tracks_a_wake_without_waking_the_parked_database() {
    let fixture = Fixture::new();
    let db = fixture.create("parked", 19).await;
    let id = DatabaseId::from(db.0);
    let first = fixture.write(db).await;
    let first_epoch = first.log.epoch.0;
    first.park([7; 32], None).await;
    let before = fixture.standing(db).await;
    let principal = reader(&["parked"]).await;

    let route = Arc::clone(&fixture.heads);
    let scope = async || route.bind(Arc::clone(&principal), None).serving_scope(id).await.unwrap().r#ref.unwrap();
    assert_eq!(scope().await, proto::ScopeRef { database_id: query(db).database_id, writer_epoch: first_epoch });
    assert_eq!(fixture.standing(db).await.tag, before.tag, "still parked");
    assert!(route.bind(reader(&["other"]).await, None).serving_scope(id).await.is_err());

    let woken = fixture.rewrite(db).await;
    assert!(woken.log.epoch.0 > first_epoch);
    assert_eq!(scope().await.writer_epoch, woken.log.epoch.0);
}

/// A caller that knew an earlier writer learns from one read of the database whether it may go on under the later one.
#[tokio::test]
async fn a_later_writer_continues_an_earlier_one_from_one_read_of_the_head() {
    use rtdb_store::register::ScopeRef;
    use rtdb_history::continuation::Break;

    let fixture = Fixture::new();
    let db = fixture.create("parked", 23).await;
    let earlier = fixture.write(db).await;
    let first = earlier.log.epoch.0;
    earlier.park([7; 32], None).await;
    let principal = reader(&["parked"]).await;
    let ask = |principal: &Arc<Principal>, writer_epoch, restored_at| {
        let bound = Arc::clone(&fixture.heads).bind(Arc::clone(principal), None);
        async move { bound.writer_continuation(DecodedWriterContinuation { scope: ScopeRef { database_id: db, writer_epoch }, restored_at }).await }
    };
    fixture.log_reads();
    assert_eq!(ask(&principal, first, None).await.unwrap().1, Continuation::Current);
    assert_eq!(fixture.log_reads(), 1);
    let other = reader(&["other"]).await;
    assert_eq!(ask(&other, first, None).await, Err(gone(GoneCause::Unspecified)));

    let woken = fixture.rewrite(db).await;
    let (scope, continued) = ask(&principal, first, None).await.unwrap();
    assert_eq!(continued, Continuation::Continued);
    let later = scope.r#ref.unwrap().writer_epoch;
    assert_eq!(later, woken.log.epoch.0);
    assert_eq!(ask(&principal, first, Some(7)).await.unwrap().1, Continuation::Broken(Break::Restored));
    assert_eq!(ask(&principal, later + 1, None).await.unwrap().1, Continuation::Ahead);
}

#[tokio::test]
async fn a_heads_read_of_parked_databases_wakes_none() {
    let fixture = Fixture::new();
    let mut parked = Vec::new();
    for n in 1..=3 {
        let db = fixture.create(&format!("parked{n}"), n).await;
        parked.push((db, fixture.standing(db).await.tag));
    }
    let queries = parked.iter().map(|(db, _)| query(*db)).collect::<Vec<_>>();
    fixture.log_reads();
    let heads = fixture.read(reader(&["parked1", "parked2", "parked3"]).await, &queries).await;
    assert_eq!(fixture.log_reads(), queries.len(), "one read per database");
    assert!(heads.iter().all(|head| matches!(&head.head, Some(Kind::Parked(parked)) if parked.through == 0)), "{heads:?}");
    for (db, tag) in parked {
        assert_eq!(fixture.standing(db).await.tag, tag, "still parked");
    }
}

#[tokio::test]
async fn heads_refuses_a_retired_head_without_refusing_other_databases() {
    let fixture = Fixture::new();
    let awake = fixture.create("awake", 1).await;
    let _writer = fixture.write(awake).await;
    let parked = fixture.create("parked", 2).await;
    let ended = fixture.create("ended", 3).await;
    fixture.end(ended, 0, EndingOrder::Successor(TerminalSealEvidenceRecord {
        database: ended, successor: Uuid::from_u128(9), cut_version: Version(0), cut_time_micros: None, capture_digest: [7; 32],
        sealed_batch: None, retain_for: 0, retain_until_micros: None,
    })).await;
    let hidden = fixture.create("hidden", 4).await;
    let unknown = Db(Uuid::from_u128(5));

    let queries = [query(awake), query(parked), query(ended), query(hidden), query(unknown)];
    let heads = fixture.read(reader(&["awake", "parked", "ended"]).await, &queries).await;

    assert!(matches!(&heads[0].head, Some(Kind::Awake(_))), "{:?}", heads[0]);
    assert_eq!(heads[0].cut.as_ref().unwrap().position, Some(1));
    assert!(matches!(&heads[1].head, Some(Kind::Parked(head)) if head.through == 0 && head.opaque_root_digest.len() == 32));
    assert_eq!(heads[2].head, Some(refused(retired_at(ended, 0))));
    assert!(matches!(&heads[3].head, Some(Kind::Refusal(refusal)) if refusal.reason() == Some(gone(GoneCause::Unspecified))), "one database the principal may not read");
    assert!(matches!(&heads[4].head, Some(Kind::Refusal(refusal)) if matches!(refusal.reason(), Some(Reason::Gone(_)))), "an id no name binds");
    assert!(heads[..2].iter().all(|head| head.version > 0));
}

#[tokio::test]
async fn heads_proves_the_restorable_floor_of_an_awake_database() {
    use proto::restorable_floor::Evidence;

    let fixture = Fixture::new();
    let db = fixture.create("awake", 1).await;
    let mut writer = fixture.write(db).await;
    writer.commit(9).await;
    writer.archive().await;
    let principal = reader(&["awake"]).await;
    let before = fixture.read(principal.clone(), &[query(db)]).await.pop().unwrap();
    assert!(matches!(before.head, Some(Kind::Awake(_))));
    assert_eq!(before.version, fixture.standing(db).await.value.revision());
    assert_eq!(before.restorable_floor.unwrap().evidence, Some(Evidence::Genesis(proto::GenesisStart::default())));

    writer.raise_floor(Lsn(2), 9).await;
    let after = fixture.read(principal, &[query(db)]).await.pop().unwrap();
    assert!(matches!(after.head, Some(Kind::Awake(_))));
    assert_eq!(after.version, fixture.standing(db).await.value.revision());
    assert!(after.version > before.version);
    assert_eq!(after.scope, before.scope);
    assert_eq!(after.cut, before.cut);
    let floor = after.restorable_floor.unwrap();
    assert_eq!(floor.cut, Some(proto::Cut { database_id: query(db).database_id, position: Some(2), time_micros: Some(9) }));
    assert_eq!(verify_restorable_floor(db.0.as_bytes(), &floor, &AlignedFacts), Ok(VerifiedFloor { position: 2, made_at: Some(Lsn(2)) }));
}

#[tokio::test]
async fn heads_reports_the_fork_cut_until_the_first_own_raise() {
    use proto::restorable_floor::Evidence;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let parent = fixture.create("parent", 1).await;
    let child = fixture.create("child", 2).await;
    let fork = ForkedBirth::new(child.0.into(), ForkOrigin::Branch { from: Cut::new(parent.0.into_bytes(), 1) }, terms()).unwrap();
    let line = FrameCoordinates::aligned_at(Lsn(0), Version(1)).unwrap();
    let mut writer = fixture.write_born(child, line, |_| Birth::Forked(fork)).await;

    let principal = reader(&["child"]).await;
    let awake = fixture.read(principal.clone(), &[query(child)]).await.pop().unwrap();
    assert!(matches!(awake.head, Some(Kind::Awake(_))));
    assert_eq!(capable_head(&fixture, store, child).await, awake, "a grant hears the head of an ordinary fork unsealed");
    let floor = awake.restorable_floor.unwrap();
    assert_eq!(floor.cut, Some(proto::Cut { database_id: query(child).database_id, position: Some(1), time_micros: None }));
    let Some(Evidence::ForkBirth(proof)) = floor.evidence else { panic!("expected the child's sealed birth") };
    assert_eq!(verify_fork_birth(&proof).unwrap(), fork);
    assert_eq!(awake.birth, Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Forked(proof)) }));

    writer.commit(9).await;
    writer.archive().await;
    writer.raise_floor(Lsn(2), 9).await;
    let own = fixture.read(principal, &[query(child)]).await.pop().unwrap();
    assert!(matches!(own.head, Some(Kind::Awake(_))));
    let floor = verify_restorable_floor(child.0.as_bytes(), own.restorable_floor.as_ref().unwrap(), &AlignedFacts);
    assert_eq!(floor, Ok(VerifiedFloor { position: 3, made_at: Some(Lsn(2)) }), "the second record of the child made version 3");
    assert_eq!(own.birth, awake.birth);
}

/// A database of this cell that continues version 4 of a database of another cell, open and with its signed birth.
async fn imported<'a>(fixture: &'a Fixture, name: &str, n: u128) -> (Db, FrameWriter<'a>) {
    let db = fixture.create(name, n).await;
    let lost = [0xee; 16];
    let point = ForkPoint { cut: TimedCut { basis: Cut::new(lost, 4), system_time: Timestamp(5) } };
    let birth = ForkedBirth::imported(db.0.into(), DatabaseId(lost), point, [3; 32], terms()).unwrap();
    let line = FrameCoordinates::aligned_at(Lsn(0), Version(4)).unwrap();
    (db, fixture.write_born(db, line, |_| Birth::Forked(birth)).await)
}

#[tokio::test]
async fn a_capability_caller_gets_the_sealed_head_of_an_imported_database_with_its_challenge() {
    use rtdb_adapter_api::evidence::{observation::Asked, recovery_certificate::verify_regional_head};
    use rtdb_crypto::evidence::PoolSigner;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let (db, _writer) = imported(&fixture, "imported", 41).await;
    let bound = Arc::clone(&fixture.heads).bind(database_reader(&fixture, store, db).await, None);
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while watch.roots.signer().is_none() { tokio::task::yield_now().await; }
    }).await.unwrap();
    let ask = async |challenge: Option<[u8; 32]>| {
        let request = proto::HeadsRequest {
            databases: vec![query(db)], writer_epoch: None, challenge: challenge.map(|bytes| Bytes::copy_from_slice(&bytes)),
        };
        let (reply, checked) = crate::verbs::heads(&bound, request).await.unwrap().into_parts();
        assert!(checked.is_some());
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
    let (reply, checked) = crate::verbs::heads(&bound, request).await.unwrap().into_parts();
    assert!(checked.is_some());
    let Some(proto::heads_reply::Outcome::Read(mut read)) = reply.outcome else { panic!("expected head evidence") };
    read.heads.remove(0)
}

#[tokio::test]
async fn a_grant_that_does_not_cover_a_database_hears_of_it_as_of_an_unknown_id() {
    use rtdb_history::attachment::tenant_access::TenantAccess;
    use rtdb_trust::acl::{Coverage};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let orders = fixture.create("orders", 111).await;
    let other = fixture.create("other", 112).await;
    let hidden = fixture.bind_with_birth_access("hidden", 113, Some(TenantAccess::Hidden)).await;
    let issue = route_feed_roles(&fixture, store).await;
    let read = RightSet::only(Right::Read);
    let over = |db: Db| Coverage::Database {
        id: db.0.into_bytes(), birth_key: rtdb_domain::feed_key::at_birth(&[], db.0),
    };
    let (known, unknown) = (DatabaseId(orders.0.into_bytes()), DatabaseId([0x77; 16]));
    let unauthorized = [(); 3].map(|()| Reason::Unauthorized(Default::default()));
    for (coverage, rights) in [
        (over(other), read),
        (over(orders), RightSet::only(Right::ReadFootprint)),
    ] {
        let bound = Arc::clone(&fixture.heads).bind(issue(coverage, rights), None);
        assert_eq!(history_refusals(&bound, known).await, unauthorized);
        assert_eq!(history_refusals(&bound, unknown).await, unauthorized);
    }
    // A stranger holds a grant for the whole cell, and the audience of the database does not hold the stranger.
    let stranger = Arc::clone(&fixture.heads).bind(issue(Coverage::Cell, read), None);
    assert_eq!(history_refusals(&stranger, DatabaseId(hidden.0.into_bytes())).await, unauthorized);
    assert_eq!(history_refusals(&stranger, unknown).await, unauthorized);

    let own = issue(over(orders), read);
    let bound = Arc::clone(&fixture.heads).bind(Arc::clone(&own), None);
    let head = async || bound.heads(DecodedHeadsRequest::unchallenged(vec![known.into()])).await.into_parts().0.remove(0).head;
    assert!(matches!(head().await, Some(Kind::Parked(_))));
    // The clock of the proofs never goes back, so one check after the last moment of the grant ends it.
    let after = fixture.heads.pool_watch.as_ref().unwrap().wall.now().as_micros() + 2 * 30_000_000;
    assert!(own.role_session().unwrap().check(WallTime::from_micros(after)).is_err());
    let ended = history_refusals(&bound, known).await;
    assert!(ended.iter().all(|reason| matches!(reason, Reason::Unauthorized(_))), "{ended:?}");
    assert_eq!(history_refusals(&bound, unknown).await, ended, "an ended grant does not learn that the id has a database");
}

#[tokio::test]
async fn a_grant_hears_the_incarnation_of_its_own_database_under_the_published_name_or_the_id() {
    use rtdb_trust::acl::{Coverage};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let orders = fixture.create("orders", 121).await;
    let other = fixture.create("other", 122).await;
    let issue = route_feed_roles(&fixture, store).await;
    let over = |db: Db| Arc::clone(&fixture.heads).bind(issue(Coverage::Database {
        id: db.0.into_bytes(), birth_key: rtdb_domain::feed_key::at_birth(&[], db.0),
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
        Some(Kind::Refusal(refusal)) => refusal.reason().unwrap(),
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
async fn heads_reports_created_birth_before_and_after_restorable_floor_advances() {
    use proto::restorable_floor::Evidence;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let db = fixture.create("created", 1).await;
    let mut writer = fixture.write(db).await;

    let principal = reader(&["created"]).await;
    let initial = fixture.read(principal.clone(), &[query(db)]).await.pop().unwrap();
    // A grant hears the same head, unsealed and without the challenge that it sent.
    assert_eq!(capable_head(&fixture, store, db).await, initial);
    let (birth, opened) = verify_birth(initial.birth.as_ref().unwrap()).unwrap();
    assert_eq!(birth, Birth::Created { database: db.0.into(), writer_epoch: writer.log.epoch, terms: terms() });
    assert_eq!((opened.database(), opened.at()), (db.0.into_bytes(), Lsn(1)));
    assert_eq!(initial.restorable_floor.unwrap().evidence, Some(Evidence::Genesis(proto::GenesisStart::default())));

    writer.commit(15).await;
    writer.archive().await;
    writer.raise_floor(Lsn(2), 15).await;
    let after = fixture.read(principal, &[query(db)]).await.pop().unwrap();
    let floor = after.restorable_floor.unwrap();
    assert_eq!(floor.cut.unwrap().position, Some(2));
    assert!(matches!(floor.evidence, Some(Evidence::Exact(_))));
    assert_eq!(after.birth, initial.birth);
}

#[tokio::test]
async fn heads_reports_the_declared_loss_successors_surviving_basis() {
    use proto::restorable_floor::Evidence;

    let fixture = Fixture::new();
    let (cell, pool) = (Cell::new("cell"), Pool::new("pool"));
    let lost = fixture.create("orders", 1).await;
    let successor = Db(Uuid::from_u128(2));
    let _lost_writer = fixture.write(lost).await;

    let names = fixture.records();
    let predecessor = names.named(&cell, lost).await.unwrap().unwrap();
    let birth_access = predecessor.value.birth_access.clone();
    names.create_named(&cell, successor, &NamedRecord { succeeds: Some(lost), birth_access, ..NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()) })
        .await.unwrap().applied().unwrap();
    fixture.lose(lost, successor.0, 1).await;
    names.succeed_name(&cell, &pool, "orders", lost, successor).await.unwrap();
    assert_eq!(names.read_named_route(&cell, "orders").await.unwrap().unwrap().value.database, successor);
    assert_eq!(names.named(&cell, lost).await.unwrap().unwrap().value, predecessor.value);

    fixture.born(successor).await;
    let birth = ForkedBirth::new(successor.0.into(), ForkOrigin::SucceedsLoss {
        lost: lost.0.into(),
        start: LossStart::At(ForkPoint { cut: TimedCut { basis: Cut::new(lost.0.into_bytes(), 1), system_time: Timestamp(5) } }),
    }, terms()).unwrap();
    let line = FrameCoordinates::aligned_at(Lsn(0), Version(1)).unwrap();
    let _writer = fixture.write_born(successor, line, |_| Birth::Forked(birth)).await;

    let answered = fixture.read(reader(&["orders"]).await, &[query(successor)]).await.pop().unwrap();
    assert!(matches!(answered.head, Some(Kind::Awake(_))), "{:?}", answered.head);
    let floor = answered.restorable_floor.unwrap();
    assert_eq!(floor.cut, Some(proto::Cut { database_id: query(successor).database_id, position: Some(1), time_micros: Some(5) }));
    verify_restorable_floor(successor.0.as_bytes(), &floor, &AlignedFacts).unwrap();
    let Some(Evidence::ForkBirth(evidence)) = floor.evidence else { panic!("expected signed loss birth evidence") };
    assert_eq!(verify_fork_birth(&evidence).unwrap(), birth);
}

#[tokio::test]
async fn heads_shows_the_kept_receipt_of_a_parked_cut_and_proves_the_floor_at_it() {
    let fixture = Fixture::new();
    let db = fixture.create("parked", 1).await;
    let mut writer = fixture.write(db).await;
    writer.commit(9).await;
    writer.archive().await;
    writer.raise_floor(Lsn(2), 9).await;
    let epoch = writer.log.epoch.0;
    writer.park([0x33; 32], Some(9)).await;
    fixture.log_reads();

    let head = fixture.read(reader(&["parked"]).await, &[query(db)]).await.pop().unwrap();
    assert_eq!(fixture.log_reads(), 1);
    assert_eq!(head.version, fixture.standing(db).await.value.revision());
    assert_eq!(head.scope.as_ref().unwrap().r#ref.as_ref().unwrap().writer_epoch, epoch);
    assert_eq!(head.cut, Some(proto::Cut { database_id: query(db).database_id, position: Some(2), time_micros: Some(9) }));
    let Some(Kind::Parked(parked)) = &head.head else { panic!("expected parked evidence: {head:?}") };
    assert_eq!((parked.through, parked.opaque_root_digest.as_ref()), (2, [0x33; 32].as_slice()));
    let Some(proto::parked_head::Evidence::Exact(exact)) = &parked.evidence else { panic!("expected Exact evidence") };
    assert_eq!(batch_end(&DatabaseId::from(db.0), exact), Ok(Lsn(2)));
    let floor = head.restorable_floor.as_ref().unwrap();
    assert_eq!(floor.cut, head.cut);
    assert_eq!(verify_restorable_floor(db.0.as_bytes(), floor, &AlignedFacts), Ok(VerifiedFloor { position: 2, made_at: Some(Lsn(2)) }));
}

#[tokio::test]
async fn a_head_read_that_names_an_epoch_is_answered_only_while_its_writer_serves() {
    let fixture = Fixture::new();
    let db = fixture.create("awake", 1).await;
    let writer = fixture.write(db).await;
    let epoch = writer.log.epoch.0;
    let principal = reader(&["awake"]).await;
    let route = Arc::clone(&fixture.heads);
    let asked = async |epoch: u64| {
        let asked = DecodedHeadsRequest::unchallenged(vec![DatabaseId::from(db.0).into()]);
        route.bind(Arc::clone(&principal), Some(epoch)).heads(asked).await.into_parts().0.remove(0).head
    };
    assert_eq!(asked(epoch + 1).await, Some(refused_scope(db, epoch)));
    assert!(matches!(asked(epoch).await, Some(Kind::Awake(_))));

    writer.park([7; 32], None).await;
    assert!(matches!(asked(epoch).await, Some(Kind::Parked(_))), "no later writer took the seat");
    let next = fixture.rewrite(db).await;
    assert_eq!(asked(epoch).await, Some(refused_scope(db, next.log.epoch.0)));
}

fn refused_scope(db: Db, epoch: u64) -> Kind {
    refused(Reason::WriterEpochStale(proto::WriterEpochStale {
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
        partition_in: vec![Bytes::from_static(b"home")],
        weight: Some(1.0),
        project: Some(proto::Projection {
            projection: Some(proto::projection::Projection::All(proto::Empty {})),
        }),
        rank: Some(Rank::Text(Text { index: "words".into(), query: "fox".into(), ..Default::default() })),
        ..Default::default()
    };
    let request = |components| crate::protocol::decode::data::DecodedRead::try_from(&rtdb_adapter_api::v1::QueryRequest {
        identity: Some(rtdb_adapter_api::v1::query_request::Identity::DatabaseId(Bytes::copy_from_slice(db.0.as_bytes()))),
        selector: Some(rtdb_adapter_api::v1::query_request::Selector::At(0)),
        queries: vec![proto::Query {
            shape: Some(Shape::Fuse(Fuse { components, limit: 1, ..Default::default() })),
            ..Default::default()
        }],
        ..Default::default()
    }).unwrap().into_sealed().unwrap();
    let explicit = request(vec![component("docs"), component("notes")]);
    assert_eq!(bound.sealed_read(explicit).await.err(), Some(Reason::Unavailable(Empty {})));

    let every_place = Component { partition_in: Vec::new(), ..component("notes") };
    let wide = request(vec![component("docs"), every_place]);
    assert_eq!(bound.sealed_read(wide).await.err(), Some(Reason::Unauthorized(Default::default())));
}

#[tokio::test]
async fn floors_never_cross_database_access_boundaries() {
    use rtdb_history::attachment::tenant_access::TenantAccess;
    use rtdb_domain::{names::CellName, tenant::{PrincipalIdentity, DatabaseAudience}};
    use rtdb_trust::acl::{Coverage};

    let outside = Reason::Unauthorized(proto::refusal::Unauthorized { outside_footprint_audience: true, ..Default::default() });
    let of = |key: u8| Some(TenantAccess::restricted(DatabaseAudience::try_from(BTreeSet::from([PrincipalIdentity::CapabilityKey {
        cell: CellName::try_from("cell".to_owned()).unwrap(), key_digest: [key; 32],
    }])).unwrap(), Default::default()));
    {
        let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
        let fixture = Fixture::with_registers(DueStore::new(store.clone()));
        let own = fixture.bind_with_birth_access("own", 91, of(7)).await;
        let foreign = fixture.bind_with_birth_access("foreign", 92, of(8)).await;
        let absent = Db(Uuid::from_u128(93));
        for db in [own, foreign] {
            fixture.born(db).await;
        }
        let issue = route_feed_roles(&fixture, store).await;
        let database = |db: Db| Coverage::Database {
            id: *db.0.as_bytes(), birth_key: rtdb_domain::feed_key::at_birth(&[], db.0),
        };
        for (asked, coverage, answers) in [
            (own, Coverage::Cell, true),
            (own, database(own), true),
            (foreign, Coverage::Cell, false),
            (foreign, database(foreign), false),
            (absent, Coverage::Cell, false),
            (absent, database(absent), false),
            (foreign, database(own), false),
        ] {
            let bound = fixture.heads.clone().bind(issue(coverage, RightSet::only(Right::Read).with(Right::ReadFootprint)), None);
            let id = DatabaseId(asked.0.into_bytes());
            assert_eq!([
                bound.retained_floor(id).await.err().as_ref() == Some(&outside),
                bound.restorable_floors(id).await.err().as_ref() == Some(&outside),
            ], [!answers; 2], "{asked:?}");
            if asked == foreign {
                let feed = bound.floors_sealer(&query(asked).database_id).await.map(drop);
                assert_eq!(feed, Err(outside.clone()));
                let head = bound.heads(DecodedHeadsRequest::unchallenged(vec![id.into()])).await.into_parts().0.remove(0).head;
                assert!(matches!(head, Some(Kind::Refusal(_))));
            }
        }
    }
}

#[tokio::test]
async fn seals_after_refuses_starts_inside_undone_or_retired_history() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 42).await;
    let mut writer = fixture.write(db).await;
    let second = writer.commit(2).await;
    let third = writer.commit(3).await;
    writer.commit(4).await;
    let restore = writer.restore(RestoredControlFields {
        marker_position: Lsn(5), marker_version: Version(5), cap_position: Version(2), cap_time_micros: Some(2),
        previous_marker: None, restore_time_micros: Some(502),
    }, [0xb1; 32], b"restore payload").await;
    writer.record_restore(restore).await;
    writer.archive().await;
    let route = fixture.heads.clone().bind(reader(&["orders"]).await, None);

    let cut = |position| Some(proto::Cut { database_id: query(db).database_id, position: Some(position), time_micros: Some(2) });
    let undone = Reason::Undone(proto::refusal::Undone { restored_marker: cut(5), cap: cut(2) });
    assert_eq!(route.seals_after(seals(db, behind(&third), 5)).await, Err(undone.clone()));
    assert_eq!(route.seals_after(seals(db, from_birth(), 4)).await, Err(undone));
    for (start, entries) in [(from_birth(), 5), (behind(&second), 3)] {
        assert_eq!(route.seals_after(seals(db, start, 5)).await.unwrap().entries.len(), entries);
    }

    writer.raise_floor(Lsn(5), 2).await;
    for start in [from_birth(), behind(&second)] {
        assert_eq!(route.seals_after(seals(db, start, 5)).await, Err(retired_at(db, 5)));
    }
}

/// A capability-chain reader of the feed interval `[a, b)` in `pool`.
pub(super) async fn feed_range_reader(fixture: &Fixture, store: rtdb_blob::RegisterSpace) -> Arc<Principal> {
    use rtdb_cell_registers::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_auth::token::{DatabaseToken, DatabaseClaims};
    use rtdb_trust::acl::Coverage;
    use rtdb_storage_encoding::{key_range::KeyRange};
    use rtdb_domain::{names::{CellName}};

    let roots = GrantRoots::new(store, Cell::new("cell"));
    roots.install_test_epoch().await.unwrap();
    let key = NodeKey::generate(rtdb_effects::system::entropy().as_ref()).unwrap();
    let coverage = Coverage::KeyRanges { ranges: vec![KeyRange::bounded(b"a".to_vec(), b"b".to_vec()).unwrap()] };
    let rights = RightSet::only(Right::Read);
    roots.genesis(&rtdb_trust::access::AssignmentRoot::new(PublicKey::from_spki(key.spki()).unwrap())).await.unwrap();
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    watch.roots.for_version(rtdb_trust::policy::PolicyVersions { cell: 1, signer: 0 }).await.unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let leaf = DatabaseClaims {
        pool_ceiling: rtdb_trust::acl::PoolCeiling::CellWide,
        cell: cell.clone(),
        issued_at: rtdb_value::timestamp::Timestamp(now.0),
        subject_key: KeyDigest::from([7; 32]),
        coverage,
        rights,
        expires_at: rtdb_value::timestamp::Timestamp(now.0 + 30_000_000),
        access: None,
    };
    let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
    let chain = DatabaseToken::from_signed(signed).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    auth.admit_test_token(
        &chain.encode_cbor(),
        rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        rtdb_auth::TokenSubject::KeyOnly,
        &watch.roots,
        watch.wall.now(),
    ).unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_keeper_that_never_names_a_commit_cannot_hide_it() {
    use proto::subscription_event::Event;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(NamedCommits::default());
    let fixture = Fixture::with_commits(DueStore::new(store.clone()), source.clone());
    let db = fixture.create("orders", u128::from(b'a') << 120).await;
    let mut writer = fixture.write(db).await;
    writer.commit_through(4).await;
    let backend = Arc::clone(&fixture.heads).bind(feed_range_reader(&fixture, store).await, None);
    let id = query(db).database_id;
    let mut subscription = backend.subscribe(proto::SubscribeRequest {
        database_id: id.clone(), from: Some(proto::Cut { database_id: id, position: Some(0), time_micros: None }),
        ..Default::default()
    }, MemoryBudget::new(32 << 20)).await.unwrap();

    let opened = subscription.next().await.unwrap().unwrap();
    let Some(Event::Changed(changed)) = opened.event else { panic!("expected what the opening read found") };
    assert_eq!(changed.through.unwrap().position.unwrap(), 4);
    writer.commit(5).await;

    let started = tokio::time::Instant::now();
    let event = subscription.next().await.unwrap().unwrap();
    let Some(Event::Changed(changed)) = event.event else { panic!("expected the advance") };
    assert_eq!(changed.through.unwrap().position.unwrap(), 5);
    assert!(started.elapsed() < 2 * rtdb_pool_feed::HEAD_READ_PERIOD);
    assert!(source.reads.load(Ordering::Relaxed) >= 2, "every page the keeper answered was empty");
}

/// No keeper names a database, as after a restart of the reader. The idle one is told at once.
#[tokio::test(start_paused = true)]
async fn a_pool_feed_tells_the_head_of_an_idle_database_asked_for_by_id_and_no_reason_for_the_others() {
    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(NamedCommits::default());
    let fixture = Fixture::with_commits(DueStore::new(store.clone()), source);
    let within = |ordinal: u128| (u128::from(b'a') << 120) | ordinal;
    let idle = fixture.create("idle", within(1)).await;
    let outside = fixture.create("outside", u128::from(b'c') << 120).await;
    let hidden = fixture.bind_with_birth_access("hidden", within(2), Some(rtdb_history::attachment::tenant_access::TenantAccess::Hidden)).await;
    fixture.born(hidden).await;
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
        let page = subscription.next().await.unwrap().unwrap().into_value();
        told.extend(page.changes.into_iter().map(|change| change.database_id));
        not_covered.extend(page.not_covered);
    }
    assert!(started.elapsed() < rtdb_pool_feed::HEAD_READ_PERIOD, "an idle database waits for no period");
    assert_eq!(told, [query(idle).database_id]);
    assert_eq!(not_covered, BTreeSet::from([outside, hidden, late].map(|db| query(db).database_id)), "one answer for all of them");

    fixture.create("late", late.0.as_u128()).await;
    let started = tokio::time::Instant::now();
    loop {
        let page = subscription.next().await.unwrap().unwrap().into_value();
        assert!(page.not_covered.is_empty(), "the same statement is made once");
        if let [change] = page.changes.as_slice() {
            assert_eq!(change.database_id, query(late).database_id);
            break;
        }
    }
    assert!(started.elapsed() <= 2 * rtdb_pool_feed::HEAD_READ_PERIOD);
}

#[tokio::test(start_paused = true)]
async fn a_feed_claims_to_be_complete_only_after_it_told_a_commit_that_no_keeper_named() {
    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(NamedCommits::default());
    let fixture = Fixture::with_commits(DueStore::new(store.clone()), source);
    let db = fixture.create("orders", u128::from(b'a') << 120).await;
    let mut writer = fixture.write(db).await;
    let held = told_cursor(&fixture, db).await;
    writer.commit_through(4).await;
    let backend = Arc::clone(&fixture.heads).bind(feed_range_reader(&fixture, store).await, None);
    let intervals = vec![proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) }];
    let position = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: intervals.clone(), ..Default::default()
    }.try_into().unwrap()).await.unwrap();
    let mut subscription = backend.subscribe_feed(proto::PoolWatchRequest {
        pool: "pool".into(), intervals, position: Some(position), databases: vec![held],
        ..Default::default()
    }.try_into().unwrap(), MemoryBudget::new(32 << 20)).await.unwrap();

    let (mut told, mut pages) = (false, 0);
    let (claimed, named_in) = loop {
        let page = subscription.next().await.unwrap().unwrap().into_value();
        told |= page.changes.iter().any(|change| change.committed.as_ref().is_some_and(|cut| cut.position == Some(4)));
        if let Some(claimed) = page.shard_horizons.iter().find_map(|shard| shard.complete_through_us.zip(shard.named_in_pages)) {
            break claimed;
        }
        pages += 1;
    };
    assert!(named_in <= pages, "a claim speaks for no database that only its own page names");
    assert!(told, "the commit is told before the range is said to be complete");
    assert!(claimed <= fixture.heads.pool_watch.as_ref().unwrap().wall.now().as_micros());
}


use crate::cell::heads::collaborators::CellHeadsCollaborators;
use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use futures::{StreamExt, stream};
use logkeeper_contract::{Lsn, Next};
use prost::Message as _;
use crate::cell::heads::route::{refused, test_fixtures::{
    Fixture, address, configured_reader, evidence_record, evidence_record_at, footprint_query, footprint_reader,
    query, reader, restored_evidence_record, route_feed_chains, sealed_restore_from_singleton,
}};
use crate::protocol::{decode::{cell::DecodedRestoreChain, data::{TotalsQuery, DecodedSealedChanges}}, proto::{self, Empty, refusal::Reason}};
use crate::protocol::seal_evidence::seal_evidence;
use rtdb_auth::{AuthConfig, Authenticator, LabelCoverage};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_due::due_store::DueStore;
use rtdb_store::register::{Cell, Pool};
use rtdb_trust::rights::{Right, RightSet};
use rtdb_value::coord::DatabaseId;
use uuid::Uuid;

#[tokio::test]
async fn each_answered_birth_contributes_a_window_to_the_footprint_batch() {
    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let first = fixture.create("first", 1).await;
    let second = fixture.create("second", 2).await;
    let issue = route_feed_chains(&fixture, store).await;
    let principal = issue(rtdb_auth::Coverage::Cell, RightSet::only(Right::ReadFootprint));
    let route = fixture.heads.bind(principal, None);
    let request = proto::RetainedFootprintRequest {
        databases: vec![query(first), query(second)],
    };
    let (_, release) = crate::verbs::retained_footprint(&route, request).await.unwrap().into_parts();
    assert_eq!(release.unwrap().windows().len(), 4);
}

#[tokio::test]
async fn footprint_grant_admits_only_retained_footprint_within_its_database() {
    use proto::retained_footprint_entry::Outcome;
    use rtdb_cell_records::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_trust::{
        capability::{Chain, Coverage, DUE_TICKET_MICROS, LabelCoverage, Leaf, RootCeiling, RootRef, RootRule, RootTransition},
        rights::{Right, RightSet},
    };
    use rtdb_domain::names::{CellName, RootId};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let allowed = fixture.bind("orders", 1).await;
    let denied = fixture.bind("other", 2).await;
    for db in [allowed, denied] {
        let image = rtdb_fold_persisted::durable_roots::ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        fixture.born(db, &image.root).await.unwrap();
    }
    let birth_key = rtdb_log::feed_key::at_birth(&[], allowed.0);
    let coverage = Coverage::Database { id: *allowed.0.as_bytes(), birth_key, labels: LabelCoverage::All };
    let rights = RightSet::only(Right::ReadFootprint);
    let key = NodeKey::generate().unwrap();
    let root_id = RootId::try_from("billing".to_owned()).unwrap();
    let roots = GrantRoots::new(store, Cell::new("cell"));
    roots.install_test_epoch().await.unwrap();
    roots.apply(1, RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: coverage.clone(), rights: rights.with(Right::Read) },
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap() },
    }).await.unwrap();
    let (roots, wall) = fixture.watch_authority();
    roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 0 }).await.unwrap();
    let wall_now = wall.now();
    let now = rtdb_value::timestamp::Timestamp(wall_now.as_micros());
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let leaf = Leaf {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: cell.clone(),
        root: RootRef::Operator(root_id),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: KeyDigest::from([7; 32]),
        coverage: coverage.clone(),
        rights,
        expires_at: rtdb_value::timestamp::Timestamp(now.0 + DUE_TICKET_MICROS),
        access: None,
    };
    let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
    let chain = Chain::single_leaf(cell, leaf.root.clone(), 1, signed).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    let raw = chain.encode_cbor();
    assert!(auth.admit_capability_chain(&raw, rtdb_crypto::ConnectionProof::Anonymous, rtdb_auth::ChainBearer::KeyOnly, roots, wall_now).is_err());
    assert!(auth.admit_capability_chain(&raw, rtdb_crypto::ConnectionProof::Keyed([8; 32]), rtdb_auth::ChainBearer::KeyOnly, roots, wall_now).is_err());
    let principal = auth.admit_capability_chain(&raw, rtdb_crypto::ConnectionProof::Keyed([7; 32]), rtdb_auth::ChainBearer::KeyOnly, roots, wall_now).unwrap();
    assert!(principal.authorize_whole("orders", Right::Read).is_err());
    let route = fixture.heads.clone();
    let bound = route.bind(principal.clone(), None);
    let table = proto::Table { schema: "app".into(), name: "orders".into() };
    let (heads_reply, release) = bound.heads(crate::protocol::decode::cell::DecodedHeadsRequest::unchallenged(vec![DatabaseId(allowed.0.into_bytes()).into()])).await.into_parts();
    assert!(release.is_none());
    assert!(matches!(
        heads_reply[0].head.as_ref(),
        Some(proto::head_evidence::Head::Refusal(proto::Refusal { reason: Some(Reason::Unauthorized(_)), .. }))
    ));
    let open = proto::ChangesOpen { database_id: query(allowed).database_id, limit_groups: 10, ..Default::default() };
    let range = proto::SealedRange {
        interests: vec![proto::Interest { id: Some(1), target: Some(proto::interest::Target::Selection(proto::Selection { table: Some(table), ..Default::default() })) }],
        until: Some(proto::sealed_range::Until::Terminal(proto::Empty {})), ..Default::default()
    };
    assert!(matches!(bound.sealed_changes(DecodedSealedChanges::page(&open, &range).unwrap()).await, Err(Reason::Unauthorized(_))));
    let malformed = Bytes::from_static(&[0; 15]);
    let request = proto::RetainedFootprintRequest {
        databases: vec![query(allowed), proto::HeadQuery { database_id: malformed.clone(), incarnation_name: None }, query(denied)],
    };
    let (reply, release) = crate::verbs::retained_footprint(&bound, request).await.unwrap().into_parts();
    assert_eq!(release.unwrap().windows().len(), 2);
    let Some(proto::retained_footprint_reply::Outcome::Read(answer)) = reply.outcome else { panic!("{reply:?}") };
    let answer = answer.databases;
    assert_eq!(answer.len(), 3);
    assert_eq!(answer[0].database_id, query(allowed).database_id);
    assert_eq!(answer[1].database_id, malformed);
    assert_eq!(answer[2].database_id, query(denied).database_id);
    assert!(matches!(answer[0].outcome.as_ref(), Some(Outcome::Footprint(_))));
    assert!(matches!(answer[1].outcome.as_ref(), Some(Outcome::Refusal(proto::Refusal { reason: Some(Reason::InvalidRequest(_)), .. }))));
    assert!(matches!(answer[2].outcome.as_ref(), Some(Outcome::Refusal(proto::Refusal { reason: Some(Reason::Unauthorized(_)), .. }))));
    let current = fixture.log.head(&rtdb_log::log_address::log_ref(&address(allowed))).await.unwrap().unwrap().version.0;
    let lookup = |db, expected_head_version| TotalsQuery {
        database: DatabaseId::from_slice(&query(db).database_id).unwrap(),
        expected_head_version: std::num::NonZeroU64::new(expected_head_version),
    };
    let (entries, release) = bound.table_storage_totals(vec![lookup(allowed, current), lookup(denied, current)]).await.into_parts();
    assert_eq!(release.unwrap().windows().len(), 2);
    use proto::table_storage_totals_entry::Outcome as TotalsOutcome;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].database_id, query(allowed).database_id);
    assert_eq!(entries[1].database_id, query(denied).database_id);
    let Some(TotalsOutcome::Totals(totals)) = entries[0].outcome.as_ref() else {
        panic!("expected totals: {:?}", entries[0].outcome);
    };
    assert_eq!(totals.head_version, current);
    assert!(totals.as_of_micros >= 0, "TableStorageTotals carries keeper-witnessed as_of_micros");
    let Some(proto::table_storage_totals::Contents::Tables(tables)) = totals.contents.as_ref() else {
        panic!("expected exact totals: {:?}", totals.contents);
    };
    assert!(tables.tables.is_empty(), "no table has a live row");
    assert!(matches!(entries[1].outcome.as_ref(), Some(TotalsOutcome::Refusal(proto::Refusal { reason: Some(Reason::Unauthorized(_)), .. }))));

    let (entries, release) = bound.table_storage_totals(vec![lookup(allowed, current + 1)]).await.into_parts();
    assert_eq!(release.unwrap().windows().len(), 2);
    assert!(matches!(entries[0].outcome.as_ref(), Some(TotalsOutcome::HeadChanged(changed))
        if changed.current_head_version == current && changed.held.is_none()
            && changed.current_cut == Some(proto::Cut { database_id: query(allowed).database_id, position: Some(0), time_micros: None })));
    let read_only = Leaf { rights: RightSet::only(Right::Read), ..leaf };
    let signed = Signed::sign(&read_only, key.signer().as_ref()).unwrap();
    let raw = Chain::single_leaf(read_only.cell.clone(), read_only.root.clone(), 1, signed).unwrap().encode_cbor();
    let configured = footprint_reader(&["orders"]).await;
    let beside = auth.admit_capability_chain(
        &raw, rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        rtdb_auth::ChainBearer::Account(configured.proved_account().unwrap()), roots, wall_now,
    ).unwrap();
    let empty_labels = configured_reader(&["orders"], rtdb_auth::PolicyGrant::scoped(
        RightSet::only(Right::Read), rtdb_domain::scope::ScopeGrant::default(),
    )).await;
    let not_applied = proto::Refusal::new(Reason::Unauthorized(Default::default()), crate::protocol::RefusalEffect::NotApplied);
    for denied_principal in [beside, empty_labels] {
        let denied = route.bind(denied_principal, None);
        let (totals, release) = denied.table_storage_totals(vec![lookup(allowed, current)]).await.into_parts();
        assert!(release.is_none());
        assert_eq!(totals[0].outcome, Some(TotalsOutcome::Refusal(not_applied.clone())));
        let (footprint, release) = denied.retained_footprint(vec![footprint_query(allowed)]).await.into_parts();
        assert!(release.is_none());
        assert_eq!(footprint[0].outcome, Some(Outcome::Refusal(not_applied.clone())));
        let id = DatabaseId(allowed.0.into_bytes());
        assert_eq!(denied.retained_floor(id).await.err(), Some(Reason::Unauthorized(Default::default())));
        assert_eq!(denied.restorable_floors(id).await.err(), Some(Reason::Unauthorized(Default::default())));
    }
    let backend = route.bind(principal, None);
    assert_eq!(route.grant_roots(&Pool::new("pool")).unwrap().version, 1);
    assert_eq!(backend.heads(crate::protocol::decode::cell::DecodedHeadsRequest::unchallenged(vec![DatabaseId(allowed.0.into_bytes()).into()])).await.into_parts().0[0].head, Some(refused(Reason::Unauthorized(Default::default()))));
}

#[tokio::test]
async fn the_right_to_footprints_is_judged_before_what_a_footprint_read_asks() {
    use proto::{retained_footprint_entry::Outcome as Entry, retained_footprint_reply::Outcome};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let issue = route_feed_chains(&fixture, store).await;
    let chain = |right| issue(rtdb_auth::Coverage::Cell, RightSet::only(right));
    let scoped = |rights| rtdb_auth::PolicyGrant::scoped(rights, rtdb_domain::scope::ScopeGrant::default());
    let not_applied = |reason| proto::Refusal::new(reason, crate::protocol::RefusalEffect::NotApplied);
    let asks = |principal: Arc<rtdb_auth::Principal>, ids: Vec<&'static [u8]>| {
        let heads = fixture.heads.bind(principal, None);
        async move {
            let databases = ids.into_iter()
                .map(|id| proto::HeadQuery { database_id: Bytes::from_static(id), incarnation_name: None }).collect();
            let answer = crate::verbs::retained_footprint(&heads, proto::RetainedFootprintRequest { databases }).await.unwrap();
            answer.into_parts().0.outcome.unwrap()
        }
    };
    for holder in [chain(Right::ReadFootprint), footprint_reader(&["orders"]).await] {
        assert_eq!(asks(holder.clone(), Vec::new()).await, Outcome::Read(proto::RetainedFootprints::default()));
        let Outcome::Read(read) = asks(holder, vec![b"fifteen bytes..".as_slice()]).await else { panic!("each malformed id has its own refusal") };
        assert_eq!(read.databases[0].outcome, Some(Entry::Refusal(not_applied(Reason::InvalidRequest(Default::default())))));
    }
    for stranger in [
        chain(Right::Read),
        configured_reader(&["orders"], rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read))).await,
        configured_reader(&["orders"], scoped(RightSet::only(Right::Read).with(Right::ReadFootprint))).await,
    ] {
        let unauthorized = not_applied(Reason::Unauthorized(Default::default()));
        assert_eq!(asks(stranger.clone(), Vec::new()).await, Outcome::Refusal(unauthorized.clone()));
        let Outcome::Read(read) = asks(stranger, vec![b"fifteen bytes..".as_slice()]).await else { panic!("each malformed id has its own refusal") };
        assert_eq!(read.databases[0].outcome, Some(Entry::Refusal(unauthorized)));
    }
}

#[tokio::test]
async fn restricted_deadline_discovery_refuses_before_cursors_or_watch_pages() {
    use crate::verbs::{self, WatchRequest, WatchSubscription};
    use proto::{armed_deadlines_reply, fired_deadlines_reply, pool_watch_reply, watch_session_reply, watch_session_request};
    use rtdb_cell_due::due_queue::DueMarker;
    use rtdb_history::row_deadline::{Edit, RowAddress, Slots};
    use rtdb_row_deadlines::{RowDeadlineIndex, RowDeadlineTimer};
    use rtdb_attachment::timer::DueTarget;
    use rtdb_trust::capability::Coverage;
    use rtdb_domain::scope::ScopeGrant;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let storage = crate::cell::test_support::hosted_cell::HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(0)));
    let fixture = Fixture::with_sealed_changes(DueStore::new(store.clone()), storage.storage().clone());
    let db = fixture.create("orders", 60).await;
    rtdb_lineage::birth_records::write_birth(storage.storage().store(), db.0, db.0).await.unwrap();
    let timer = RowDeadlineTimer {
        target: DueTarget::Unsharded,
        table: rtdb_value::id::TableRef::new("app", "leases"),
        row_key: b"governed-lease".to_vec(),
        role: "owner".into(),
        at_micros: 1_000_000,
        event_id: Uuid::from_u128(62),
    };
    let named = fixture.registers.deadlines().timer_names("cell", db).await.unwrap().timer(&timer);
    let marker = DueMarker::of_row_deadline(Pool::new("pool"), db, &named);
    let payload = serde_json::to_string(&named).unwrap();
    let due = [rtdb_cell_due::database_dues::DatabaseDue::named(marker.clone(), "n", payload)];
    fixture.registers.arm_database_dues(&Cell::new("cell"), db, Some(&Pool::new("pool")), &due).await.unwrap();
    let mut slots = Slots::default();
    slots.edit(&timer.role, Edit::Set { at_micros: timer.at_micros }, || timer.event_id).unwrap();
    let memory = MemoryBudget::new(1 << 20);
    let pool = Pool::new("pool");
    let roots = RowDeadlineIndex::new(fixture.registers.deadlines(), &memory, "cell", db).stage_rows(
        Default::default(),
        BTreeMap::from([(RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() }, slots)]),
    ).await.unwrap();
    let log = fixture.logs.of(&pool).await.unwrap().database(db.0);
    log.compare_row_deadline_roots(log.head().await.unwrap(), roots).await.unwrap();
    let issue = route_feed_chains(&fixture, store).await;
    let public = issue(Coverage::Cell, RightSet::only(Right::Read));
    let labelled = |labels| issue(Coverage::Database {
        id: *db.0.as_bytes(),
        birth_key: rtdb_log::feed_key::at_birth(&[], db.0),
        labels: LabelCoverage::Only(labels),
    }, RightSet::only(Right::Read).with(Right::ReadProtected));
    let refusal = proto::Refusal::new(
        Reason::Unsupported(proto::refusal::Unsupported { feature: "row-visibility".into() }),
        crate::protocol::RefusalEffect::NotApplied,
    );
    let table = proto::Table { schema: "app".into(), name: "leases".into() };
    let armed = proto::ArmedDeadlinesRequest {
        pool: "pool".into(), table: Some(table.clone()), not_before_micros: Some(0), through_micros: Some(2_000_000), limit: 1, ..Default::default()
    };
    let unrestricted = issue(Coverage::Cell, RightSet::only(Right::Read).with(Right::ReadProtected));
    let opened = Arc::clone(&fixture.heads).bind(unrestricted, None);
    let (page, release) = opened.armed_deadlines(armed.clone().try_into().unwrap()).await.unwrap();
    assert_eq!(release.windows().len(), 2);
    let page = page.split().0;
    let [deadline] = page.deadlines.as_slice() else { panic!("expected the armed deadline") };
    assert_eq!(deadline.address.as_ref().unwrap().row_key.as_ref(), timer.row_key.as_slice());
    assert!(matches!(page.remainder, Some(proto::armed_deadlines_page::Remainder::Continuation(_))));
    for principal in [
        Arc::clone(&public),
        labelled(ScopeGrant::default()),
        labelled(ScopeGrant { read: [b"a".to_vec()].into(), write: Default::default() }),
    ] {
        let bound = Arc::clone(&fixture.heads).bind(principal, None);
        for continuation in [None, Some(Bytes::from_static(b"invalid cursor"))] {
            let armed_reply = verbs::armed_deadlines(&bound, proto::ArmedDeadlinesRequest {
                continuation: continuation.clone(), ..armed.clone()
            }).await.unwrap();
            assert_eq!(armed_reply.reply().outcome, Some(armed_deadlines_reply::Outcome::Refusal(refusal.clone())));
            let fired = verbs::fired_deadlines(&bound, proto::FiredDeadlinesRequest {
                pool: "pool".into(), table: Some(table.clone()), purpose: "owner".into(), continuation, ..Default::default()
            }).await.unwrap();
            assert_eq!(fired.reply().outcome, Some(fired_deadlines_reply::Outcome::Refusal(refusal.clone())));
        }
    }

    let bound = Arc::new(Arc::clone(&fixture.heads).bind(public, None));
    let mut request = proto::PoolWatchRequest {
        pool: "pool".into(),
        intervals: vec![proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) }],
        ..Default::default()
    };
    let watch = verbs::pool_watch(&bound, request.clone()).await.unwrap();
    assert_eq!(watch.reply().outcome, Some(pool_watch_reply::Outcome::Refusal(refusal.clone())));
    request.position = Some(proto::PoolWatchPosition {
        cell: "cell".into(), pool: "pool".into(), intervals: request.intervals.clone(), ..Default::default()
    });
    let command = proto::WatchSessionRequest {
        subscription_id: 1,
        command: Some(watch_session_request::Command::PoolFeed(proto::PoolFeedRequest {
            selection: Some(request), capability_chain: Bytes::new(),
        })),
    };
    let command_size = command.encoded_len();
    let mut replies = verbs::watch_session(stream::iter([Ok((command, command_size))]), MemoryBudget::new(32 << 20),
        move |request, memory| {
            let bound = Arc::clone(&bound);
            async move {
                let WatchRequest::PoolFeed { selection, .. } = request else { panic!("expected a pool feed") };
                bound.subscribe_feed(selection, memory).await.map(WatchSubscription::PoolFeed)
            }
        });
    let (id, frame) = replies.next().await.unwrap().unwrap();
    let reply = crate::cell::service::watch_reply(id, frame, rtdb_effects::system::monotonic(), rtdb_effects::system::wall()).unwrap();
    assert_eq!(reply.outcome, Some(watch_session_reply::Outcome::Refusal(refusal)));
    assert!(replies.next().await.is_none());
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::new()));
}

#[tokio::test]
async fn sealed_changes_refuses_writer_epoch_unauthorized_and_unattached_reader() {
    let fixture = Fixture::new();
    let db = fixture.create("sealed", 9).await;
    let open = proto::ChangesOpen {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()), after: 0, limit_groups: 10, ..Default::default()
    };
    let range = proto::SealedRange {
        until: Some(proto::sealed_range::Until::of(None)),
        interests: vec![proto::Interest {
            id: Some(1),
            target: Some(proto::interest::Target::Selection(proto::Selection {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                places: vec![Bytes::from_static(b"home")],
                ..Default::default()
            })),
        }],
        ..Default::default()
    };

    let bound_epoch = fixture.heads.bind(reader(&["sealed"]).await, Some(1));
    assert_eq!(bound_epoch.sealed_changes(DecodedSealedChanges::page(&open, &range).unwrap()).await.err(), Some(Reason::Forbidden(Empty {})));

    let wrong_grant = fixture.heads.bind(reader(&["other"]).await, None);
    assert_eq!(wrong_grant.sealed_changes(DecodedSealedChanges::page(&open, &range).unwrap()).await.err(), Some(crate::protocol::gone(proto::refusal::GoneCause::Unspecified)));

    let public = configured_reader(&["sealed"], rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read))).await;
    let public = fixture.heads.bind(public, None);
    let restricted = Reason::Unsupported(proto::refusal::Unsupported { feature: rtdb_trust::principal::ROW_VISIBILITY.into() });
    assert_eq!(public.sealed_changes(DecodedSealedChanges::page(&open, &range).unwrap()).await.err(), Some(restricted.clone()));
    let unrestricted = fixture.heads.bind(reader(&["sealed"]).await, None);
    assert_eq!(unrestricted.sealed_changes(DecodedSealedChanges::page(&open, &range).unwrap()).await.err(), Some(Reason::Unavailable(Empty {})));
    let Some(proto::interest::Target::Selection(selection)) = &range.interests[0].target else { unreachable!() };
    let every_place = proto::SealedRange {
        interests: vec![proto::Interest {
            id: Some(1),
            target: Some(proto::interest::Target::Selection(proto::Selection { places: Vec::new(), ..selection.clone() })),
        }],
        ..range.clone()
    };
    assert_eq!(public.sealed_changes(DecodedSealedChanges::page(&open, &every_place).unwrap()).await.err(), Some(restricted));
    assert_eq!(unrestricted.sealed_changes(DecodedSealedChanges::page(&open, &every_place).unwrap()).await.err(), Some(Reason::Unavailable(Empty {})));

    let bad_id = proto::ChangesOpen { database_id: Bytes::from_static(b"short"), ..open };
    let status = DecodedSealedChanges::page(&bad_id, &range).err().unwrap();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn head_evidence_exposes_last_restore_and_seals_after_refuses_undone_intervals() {
    use logkeeper_contract::chain_base;
    use rtdb_cell_bridge::seal_history::SealHistory;
    use rtdb_frame_evidence::frame_header::RestoredControlFields;
    use proto::seals_after_request::Start;

    let store = rtdb_unit_store::memory::writer_for(Uuid::from_u128(41));
    let fixture = Fixture::with_collaborators(CellHeadsCollaborators {
        seal_history: Some(SealHistory::new(store, "domain".into())), ..Default::default()
    });
    let db = fixture.create("orders", 41).await;
    let db_address = address(db);
    let pool = Pool::new("pool");

    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&rtdb_log::log_address::log_ref(&db_address), logkeeper_contract::HeadVersion(1), Next::Open { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=4 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let first_fields = RestoredControlFields {
        marker_position: Lsn(5),
        marker_version: rtdb_value::coord::Version(5),
        cap_position: rtdb_value::coord::Version(2),
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(502),
    };
    let (first_record, first_frame, first_opening) = restored_evidence_record(writer.segment().id,
        first_fields,
        [0xa1; 32],
        b"first restore plaintext",
    );
    writer.send(Lsn(5), vec![first_record]).unwrap().await.unwrap();
    let seals = fixture.log.seals_after(&segment, Lsn(0), segment.genesis.last_allowed, 5).await.unwrap();
    let log = fixture.logs.of(&pool).await.unwrap().database(db.0);
    let principal = reader(&["orders"]).await;
    let route = fixture.heads.clone().bind(principal.clone(), None);
    let id = query(db).database_id;

    let named_query = proto::HeadQuery { incarnation_name: Some("orders".into()), ..query(db) };
    let request = proto::HeadsRequest { databases: vec![named_query], writer_epoch: None, challenge: None };
    let asked = || crate::protocol::decode::cell::DecodedHeadsRequest::try_from(&request).unwrap();
    let generation = |head: &proto::HeadEvidence| {
        u128::from_be_bytes(head.incarnation_generation.as_ref().unwrap().as_ref().try_into().unwrap())
    };

    // Before any restore, HeadEvidence.last_restore is absent.
    let before_heads = route.heads(asked()).await.into_parts().0;
    assert!(before_heads[0].last_restore.is_none());
    assert_eq!(generation(&before_heads[0]), 1 << 64);
    crate::verbs::directory::head_evidence(&request, &before_heads, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();

    // Publish first restore: marker=5, cap=2 (undone interval (2, 5)).
    let first_restore = sealed_restore_from_singleton(&segment.genesis, seals[4], first_frame, first_opening);
    log.scoped_heads().unwrap().publish_last_restore(&log.db, &first_restore).await.unwrap();

    let after_first_heads = route.heads(asked()).await.into_parts().0;
    crate::verbs::directory::head_evidence(&request, &after_first_heads, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!(generation(&after_first_heads[0]), (1 << 64) | 5);
    let observed_restore = after_first_heads[0].last_restore.as_ref().expect("last_restore present after restore");
    assert_eq!(observed_restore.marker, Some(proto::Cut { database_id: id.clone(), position: Some(5), time_micros: Some(2) }));
    assert_eq!(observed_restore.cap, Some(proto::Cut { database_id: id.clone(), position: Some(2), time_micros: Some(2) }));
    assert!(observed_restore.sealed.is_some());
    assert!(observed_restore.frame.is_some());
    assert!(observed_restore.opening.is_some());

    let from_genesis = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::copy_from_slice(&segment.genesis.id().0.to_be_bytes()),
            chain_base: Bytes::copy_from_slice(&chain_base(segment.genesis.id())),
            position: 0,
        })),
        through: Some(proto::Cut { database_id: id.clone(), position: Some(2), time_micros: Some(2) }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(from_genesis.clone().try_into().unwrap()).await.unwrap().0.entries.len(), 2, "positions at or below cap stay readable");

    let expected_first_undone = Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: id.clone(), position: Some(5), time_micros: Some(2) }),
        cap: Some(proto::Cut { database_id: id.clone(), position: Some(2), time_micros: Some(2) }),
    });
    // `through` inside (2, 5) refuses Undone.
    let through_undone = proto::SealsAfterRequest {
        through: Some(proto::Cut { database_id: id.clone(), position: Some(4), time_micros: None }),
        ..from_genesis.clone()
    };
    assert_eq!(route.seals_after(through_undone.try_into().unwrap()).await.map(|(page, _)| page), Err(expected_first_undone.clone()));
    // `start` inside (2, 5) refuses Undone.
    let start_undone = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::After(seal_evidence(&segment.genesis, Some(&seals[2]), proto::SealKind::Exact))),
        through: Some(proto::Cut { database_id: id.clone(), position: Some(5), time_micros: None }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(start_undone.try_into().unwrap()).await.map(|(page, _)| page), Err(expected_first_undone));

    // Nested second restore: append 6 and Restored at 7, publish marker=7, cap=1, previous_marker=5.
    writer.send(Lsn(6), vec![evidence_record(writer.segment().id, &6_u64.to_be_bytes())]).unwrap().await.unwrap();
    let second_fields = RestoredControlFields {
        marker_position: Lsn(7),
        marker_version: rtdb_value::coord::Version(7),
        cap_position: rtdb_value::coord::Version(1),
        cap_time_micros: Some(1),
        previous_marker: Some(rtdb_value::coord::Version(5)),
        restore_time_micros: Some(505),
    };
    let (second_record, second_frame, second_opening) = restored_evidence_record(writer.segment().id,
        second_fields,
        [0xa2; 32],
        b"second restore plaintext",
    );
    writer.send(Lsn(7), vec![second_record]).unwrap().await.unwrap();
    let more = fixture.log.seals_after(&segment, Lsn(5), segment.genesis.last_allowed, 2).await.unwrap();
    let second_restore = sealed_restore_from_singleton(&segment.genesis, more[1], second_frame, second_opening);
    log.scoped_heads().unwrap().publish_last_restore(&log.db, &second_restore).await.unwrap();

    let after_second_heads = route.heads(asked()).await.into_parts().0;
    crate::verbs::directory::head_evidence(&request, &after_second_heads, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!(generation(&after_second_heads[0]), (1 << 64) | 7);
    let observed_second = after_second_heads[0].last_restore.as_ref().expect("last_restore updated");
    assert_eq!(observed_second.marker, Some(proto::Cut { database_id: id.clone(), position: Some(7), time_micros: Some(1) }));
    assert_eq!(observed_second.cap, Some(proto::Cut { database_id: id.clone(), position: Some(1), time_micros: Some(1) }));

    let expected_second_undone = Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: id.clone(), position: Some(7), time_micros: Some(1) }),
        cap: Some(proto::Cut { database_id: id.clone(), position: Some(1), time_micros: Some(1) }),
    });
    // Previously readable cap position 2 and old marker 5 now both refuse Undone under (1, 7).
    assert_eq!(route.seals_after(from_genesis.clone().try_into().unwrap()).await.map(|(page, _)| page), Err(expected_second_undone.clone()));
    let at_old_marker = proto::SealsAfterRequest {
        through: Some(proto::Cut { database_id: id.clone(), position: Some(5), time_micros: None }),
        ..from_genesis.clone()
    };
    assert_eq!(route.seals_after(at_old_marker.try_into().unwrap()).await.map(|(page, _)| page), Err(expected_second_undone));
    // Position 1 (at new cap) stays readable.
    let at_new_cap = proto::SealsAfterRequest {
        through: Some(proto::Cut { database_id: id, position: Some(1), time_micros: Some(1) }),
        ..from_genesis
    };
    assert_eq!(route.seals_after(at_new_cap.try_into().unwrap()).await.unwrap().0.entries.len(), 1);
}

#[tokio::test]
async fn two_restore_chain_verifies_back_to_birth_or_floor_and_rejects_tampering() {
    use proto::restore_chain_page::End;
    use rtdb_cell_bridge::seal_history::SealHistory;
    use rtdb_frame_evidence::frame_header::RestoredControlFields;
    use rtdb_log::{restorable_floor::RestorableFloor};

    let store = rtdb_unit_store::memory::writer_for(Uuid::from_u128(43));
    let registers = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_parts(DueStore::new(registers.clone()), CellHeadsCollaborators {
        seal_history: Some(SealHistory::new(store.clone(), "domain".into())), ..Default::default()
    });
    let db = fixture.create("orders", 43).await;
    let db_address = address(db);
    let pool = Pool::new("pool");

    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&rtdb_log::log_address::log_ref(&db_address), logkeeper_contract::HeadVersion(1), Next::Open { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();

    for at in 1_u64..=3 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let first_record_salt = [0xc1; 32];
    let first_fields = RestoredControlFields {
        marker_position: Lsn(4),
        marker_version: rtdb_value::coord::Version(4),
        cap_position: rtdb_value::coord::Version(2),
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(502),
    };
    let (first_record, first_frame, first_opening) = restored_evidence_record(writer.segment().id,
        first_fields,
        first_record_salt,
        b"kept_name=secret-first-fork;row=tenant-secret-1",
    );
    writer.send(Lsn(4), vec![first_record]).unwrap().await.unwrap();

    for at in 5_u64..=6 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let second_record_salt = [0xc2; 32];
    let second_fields = RestoredControlFields {
        marker_position: Lsn(7),
        marker_version: rtdb_value::coord::Version(7),
        cap_position: rtdb_value::coord::Version(1),
        cap_time_micros: Some(1),
        previous_marker: Some(rtdb_value::coord::Version(4)),
        restore_time_micros: Some(505),
    };
    let (second_record, second_frame, second_opening) = restored_evidence_record(writer.segment().id,
        second_fields,
        second_record_salt,
        b"kept_name=secret-second-fork;row=tenant-secret-2",
    );
    writer.send(Lsn(7), vec![second_record]).unwrap().await.unwrap();

    let seals = fixture.log.seals_after(&segment, Lsn(0), segment.genesis.last_allowed, 7).await.unwrap();
    let first_sealed = sealed_restore_from_singleton(&segment.genesis, seals[3], first_frame, first_opening);
    let second_sealed = sealed_restore_from_singleton(&segment.genesis, seals[6], second_frame, second_opening);
    rtdb_reclaim_ledger::receipt_seals::record_restore_opening(
        store.as_ref(), "domain", db.0, &first_sealed, &rtdb_frame_evidence::frame_facts::AlignedFacts,
    ).await.unwrap();
    rtdb_reclaim_ledger::receipt_seals::record_restore_opening(
        store.as_ref(), "domain", db.0, &second_sealed, &rtdb_frame_evidence::frame_facts::AlignedFacts,
    ).await.unwrap();

    let log = fixture.logs.of(&pool).await.unwrap().database(db.0);
    log.scoped_heads().unwrap().publish_last_restore(&log.db, &first_sealed).await.unwrap();
    log.scoped_heads().unwrap().publish_last_restore(&log.db, &second_sealed).await.unwrap();

    let id = query(db).database_id;
    let route = fixture.heads.clone().bind(reader(&["orders"]).await, None);
    let denied = fixture.heads.clone().bind(reader(&["other"]).await, None);

    assert_eq!(
        denied.restore_chain(proto::RestoreChainRequest { database_id: id.clone(), from_marker: None, writer_epoch: None }.try_into().unwrap()).await.map(|(page, _)| page),
        Err(crate::protocol::gone(proto::refusal::GoneCause::Unspecified)),
    );
    let bad_marker = proto::RestoreChainRequest { database_id: id.clone(), from_marker: Some(0), writer_epoch: None };
    let status = crate::verbs::restore_chain(&route, bad_marker).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);

    // HeadEvidence.last_restore carries the authenticated opening of the newest restore and never leaks record salt or plaintext.
    let heads = route.heads(crate::protocol::decode::cell::DecodedHeadsRequest::unchallenged(vec![DatabaseId(db.0.into_bytes()).into()])).await.into_parts().0;
    crate::verbs::directory::head_evidence(&proto::HeadsRequest { databases: vec![query(db)], writer_epoch: None, challenge: None }, &heads, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    let last_restore = heads[0].last_restore.as_ref().unwrap();
    let (verified_head_restore, _) = crate::protocol::seal_evidence::verify_restored_opening(
        &id, last_restore.sealed.as_ref().unwrap(), last_restore.frame.as_ref().unwrap(), last_restore.opening.as_ref().unwrap(),
        &rtdb_frame_evidence::frame_facts::AlignedFacts,
    ).unwrap();
    assert_eq!(verified_head_restore, second_fields);
    let opening_bytes = last_restore.opening.as_ref().unwrap().encode_to_vec();
    assert!(!opening_bytes.windows(32).any(|w| w == second_record_salt));
    assert!(!opening_bytes.windows(b"secret-second-fork".len()).any(|w| w == b"secret-second-fork"));
    assert_ne!(last_restore.opening.as_ref().unwrap().salt.as_ref(), second_record_salt.as_slice());

    // restore_chain returns both openings back to End::Birth and verifies end to end.
    let full_req = DecodedRestoreChain::try_from(proto::RestoreChainRequest { database_id: id.clone(), from_marker: None, writer_epoch: None }).unwrap();
    let page = route.restore_chain(full_req).await.unwrap().0;
    crate::verbs::directory::restore_chain_reply(full_req, &page, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!(page.entries.len(), 2);
    assert_eq!(page.end, Some(End::Birth(Empty {})));
    let (verified_chain, end) = crate::protocol::seal_evidence::verify_restore_chain_page(
        &id,
        crate::protocol::seal_evidence::RestoreChainStart::FromHead(Some(&verified_head_restore)),
        &page,
        &rtdb_frame_evidence::frame_facts::AlignedFacts,
    ).unwrap();
    assert_eq!(verified_chain, vec![second_fields, first_fields]);
    assert_eq!(end, crate::protocol::seal_evidence::VerifiedChainEnd::Birth);

    // Starting at the earlier marker returns the remaining tail back to End::Birth.
    let tail_req = DecodedRestoreChain::try_from(proto::RestoreChainRequest { database_id: id.clone(), from_marker: Some(4), writer_epoch: None }).unwrap();
    let tail = route.restore_chain(tail_req).await.unwrap().0;
    crate::verbs::directory::restore_chain_reply(tail_req, &tail, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!(tail.entries.len(), 1);
    assert_eq!(tail.end, Some(End::Birth(Empty {})));
    assert_eq!(
        crate::protocol::seal_evidence::verify_restore_chain_page(
            &id,
            crate::protocol::seal_evidence::RestoreChainStart::FromMarker(4),
            &tail,
            &rtdb_frame_evidence::frame_facts::AlignedFacts,
        ),
        Ok((vec![first_fields], crate::protocol::seal_evidence::VerifiedChainEnd::Birth)),
    );
    assert_eq!(
        crate::protocol::seal_evidence::verify_restore_chain_page(
            &id,
            crate::protocol::seal_evidence::RestoreChainStart::FromHead(Some(&verified_head_restore)),
            &tail,
            &rtdb_frame_evidence::frame_facts::AlignedFacts,
        ),
        Err(crate::protocol::seal_evidence::SealRefused::Discontinuous),
    );

    // A grant over the database hears the same head and the same chain, from the head and from a marker. One over another
    // database hears nothing.
    let issue = route_feed_chains(&fixture, registers).await;
    let over = |id: Uuid| issue(
        rtdb_auth::Coverage::Database { id: id.into_bytes(), birth_key: rtdb_log::feed_key::at_birth(&[], id), labels: LabelCoverage::All },
        RightSet::only(Right::Read),
    );
    let capable = fixture.heads.clone().bind(over(db.0), None);
    let told = capable.heads(crate::protocol::decode::cell::DecodedHeadsRequest::unchallenged(vec![DatabaseId(db.0.into_bytes()).into()])).await.into_parts().0;
    assert_eq!(told, heads);
    assert_eq!(capable.restore_chain(full_req).await.map(|(page, _)| page), Ok(page.clone()));
    assert_eq!(capable.restore_chain(tail_req).await.map(|(page, _)| page), Ok(tail.clone()));
    let foreign = fixture.heads.clone().bind(over(Uuid::from_u128(44)), None);
    assert_eq!(foreign.restore_chain(full_req).await.map(|(page, _)| page), Err(Reason::Unauthorized(Default::default())));

    let mut after_birth = page.clone();
    after_birth.entries.push(page.entries[1].clone());
    assert_eq!(
        crate::protocol::seal_evidence::verify_restore_chain_page(
            &id,
            crate::protocol::seal_evidence::RestoreChainStart::FromHead(Some(&verified_head_restore)),
            &after_birth,
            &rtdb_frame_evidence::frame_facts::AlignedFacts,
        ),
        Err(crate::protocol::seal_evidence::SealRefused::Discontinuous),
    );
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &after_birth, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());

    // Tampering previous_marker or appending an extra byte to plaintext fails verification.
    let mut tampered_prev = page.clone();
    tampered_prev.entries[0].opening.as_mut().unwrap().previous_marker = Some(3);
    assert!(crate::protocol::seal_evidence::verify_sealed_restore(&id, &tampered_prev.entries[0], &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &tampered_prev, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());

    let mut tampered_plaintext = page.clone();
    let mut extra = tampered_plaintext.entries[0].opening.as_ref().unwrap().plaintext.to_vec();
    extra.push(0);
    tampered_plaintext.entries[0].opening.as_mut().unwrap().plaintext = Bytes::from(extra);
    assert!(crate::protocol::seal_evidence::verify_sealed_restore(&id, &tampered_plaintext.entries[0], &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &tampered_plaintext, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());

    // A chain skipping a link or omitting `end` fails verification.
    let mut skipped_link = page.clone();
    skipped_link.entries.pop();
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &skipped_link, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
    let mut missing_end = page.clone();
    missing_end.end = None;
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &missing_end, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());

    // Raising the restorable floor above marker 4 ends the chain with typed End::Floor carrying authenticated floor evidence.
    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 6, time_micros: Some(6) }, logkeeper_contract::Lsn(6)).await.unwrap();
    let floored_page = route.restore_chain(full_req).await.unwrap().0;
    crate::verbs::directory::restore_chain_reply(full_req, &floored_page, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!(floored_page.entries.len(), 1);
    let Some(End::Floor(floor)) = &floored_page.end else {
        panic!("expected typed End::Floor, got {:?}", floored_page.end);
    };
    assert_eq!(floor.cut.as_ref().and_then(|cut| cut.position), Some(6));
    assert!(floor.evidence.is_some());

    // An evidence-less End::Floor is refused.
    let mut no_evidence_floor = floored_page.clone();
    let Some(End::Floor(bad_floor)) = no_evidence_floor.end.as_mut() else { unreachable!() };
    bad_floor.evidence = None;
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &no_evidence_floor, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());

    let mut tampered_heads = heads.clone();
    tampered_heads[0].last_restore.as_mut().unwrap().opening.as_mut().unwrap().previous_marker = None;
    assert!(crate::verbs::directory::head_evidence(&proto::HeadsRequest { databases: vec![query(db)], writer_epoch: None, challenge: None }, &tampered_heads, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
}

#[tokio::test]
async fn retained_floor_answers_the_live_floor_and_pending_collection() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 45).await;
    let address = address(db);
    let (_, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&rtdb_log::log_address::log_ref(&address), logkeeper_contract::HeadVersion(1), Next::Open { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    writer.as_ref().unwrap().send(Lsn(1), vec![evidence_record(writer.as_ref().unwrap().segment().id, b"at floor")]).unwrap().await.unwrap();
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let floor = rtdb_log::restorable_floor::RestorableFloor { position: 1, time_micros: Some(5) };
    log.raise_restorable_floor(log.observe_head().await.unwrap(), floor, logkeeper_contract::Lsn(floor.position)).await.unwrap();

    let id = query(db).database_id;
    let denied = fixture.heads.clone().bind(reader(&["other"]).await, None);
    assert_eq!(denied.retained_floor(DatabaseId::from_slice(&id).unwrap()).await.err(), Some(Reason::Unauthorized(Default::default())));
    let route = fixture.heads.clone().bind(footprint_reader(&["orders"]).await, None);
    let (reply, release) = crate::verbs::retained_floor(&route, proto::RetainedFloorRequest { database_id: id.clone() })
        .await.unwrap().into_parts();
    assert!(release.unwrap().windows().is_empty());
    assert_eq!(reply.database_id, id);
    let Some(proto::retained_floor_reply::Outcome::Retained(retained)) = reply.outcome else { panic!("expected retained floor") };
    assert_eq!(retained.floor, Some(proto::Cut { database_id: id, position: Some(1), time_micros: Some(5) }));
    assert_eq!(retained.collected_before, 0);
    assert!(retained.seal.is_empty());
}

#[tokio::test]
async fn restorable_floors_key_every_incarnation_of_the_restore_chain_and_are_lowered_by_a_promotable_fork() {
    use proto::incarnation::Opened;
    use rtdb_cell_bridge::seal_history::SealHistory;
    use rtdb_frame_evidence::frame_header::{FrameCoordinates, RestoredControlFields};
    use rtdb_log::{restorable_floor::RestorableFloor};

    let store = rtdb_unit_store::memory::writer_for(Uuid::from_u128(43));
    let fixture = Fixture::with_collaborators(CellHeadsCollaborators {
        seal_history: Some(SealHistory::new(store.clone(), "domain".into())), ..Default::default()
    });
    let db = fixture.create("orders", 43).await;
    let db_address = address(db);
    let pool = Pool::new("pool");

    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&rtdb_log::log_address::log_ref(&db_address), logkeeper_contract::HeadVersion(1), Next::Open { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=3 {
        let frame = evidence_record_at(writer.segment().id, &(at + 1).to_be_bytes(), None, FrameCoordinates::aligned(1));
        writer.send(Lsn(at), vec![frame]).unwrap().await.unwrap();
    }
    let first_fields = RestoredControlFields {
        marker_position: Lsn(4),
        marker_version: rtdb_value::coord::Version(5),
        cap_position: rtdb_value::coord::Version(4),
        cap_time_micros: Some(4),
        previous_marker: None,
        restore_time_micros: Some(504),
    };
    let (first_record, first_frame, first_opening) = restored_evidence_record(writer.segment().id, first_fields, [0xd1; 32], b"first");
    writer.send(Lsn(4), vec![first_record]).unwrap().await.unwrap();
    for at in 5_u64..=6 {
        let frame = evidence_record_at(writer.segment().id, &(at + 1).to_be_bytes(), None, FrameCoordinates::aligned(1));
        writer.send(Lsn(at), vec![frame]).unwrap().await.unwrap();
    }
    let second_fields = RestoredControlFields {
        marker_position: Lsn(7),
        marker_version: rtdb_value::coord::Version(8),
        cap_position: rtdb_value::coord::Version(1),
        cap_time_micros: Some(1),
        previous_marker: Some(rtdb_value::coord::Version(5)),
        restore_time_micros: Some(505),
    };
    let (second_record, second_frame, second_opening) = restored_evidence_record(writer.segment().id, second_fields, [0xd2; 32], b"second");
    writer.send(Lsn(7), vec![second_record]).unwrap().await.unwrap();
    let seals = fixture.log.seals_after(&segment, Lsn(0), segment.genesis.last_allowed, 7).await.unwrap();
    let log = fixture.logs.of(&pool).await.unwrap().database(db.0);
    for sealed in [
        sealed_restore_from_singleton(&segment.genesis, seals[3], first_frame, first_opening),
        sealed_restore_from_singleton(&segment.genesis, seals[6], second_frame, second_opening),
    ] {
        rtdb_reclaim_ledger::receipt_seals::record_restore_opening(
            store.as_ref(), "domain", db.0, &sealed, &rtdb_frame_evidence::frame_facts::AlignedFacts,
        ).await.unwrap();
        log.scoped_heads().unwrap().publish_last_restore(&log.db, &sealed).await.unwrap();
    }

    let id = query(db).database_id;
    let route = fixture.heads.clone().bind(footprint_reader(&["orders"]).await, None);
    let denied = fixture.heads.clone().bind(reader(&["other"]).await, None);
    assert_eq!(denied.restorable_floors(DatabaseId::from_slice(&id).unwrap()).await.err(), Some(Reason::Unauthorized(Default::default())));
    let request = proto::HeadsRequest {
        databases: vec![proto::HeadQuery { incarnation_name: Some("orders".into()), ..query(db) }],
        writer_epoch: None,
        challenge: None,
    };
    let heads = route.heads(crate::protocol::decode::cell::DecodedHeadsRequest::try_from(&request).unwrap()).await.into_parts().0;
    crate::verbs::directory::head_evidence(&request, &heads, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    let head = &heads[0];
    let generation = u128::from_be_bytes(head.incarnation_generation.as_ref().unwrap().as_ref().try_into().unwrap());
    assert_eq!(generation as u64, 7);
    let marker = head.last_restore.as_ref().unwrap();
    assert_eq!(marker.marker.as_ref().unwrap().position.unwrap(), 7);
    let footprints = route.retained_footprint(vec![footprint_query(db)]).await.into_parts().0;
    let Some(proto::retained_footprint_entry::Outcome::Footprint(footprint)) = &footprints[0].outcome else { panic!("{footprints:?}") };
    assert!(footprint.cut.as_ref().unwrap().time_micros < footprint.order_time_micros);
    assert_eq!(footprint.order_time_micros, Some(505), "the commit time of the newest restore");
    assert_eq!(marker.opening.as_ref().unwrap().marker_version, Some(8));

    let chain_request = crate::protocol::decode::cell::DecodedRestoreChain::try_from(
        proto::RestoreChainRequest { database_id: id.clone(), from_marker: None, writer_epoch: None },
    ).unwrap();
    let chain = route.restore_chain(chain_request).await.unwrap().0;
    crate::verbs::directory::restore_chain_reply(chain_request, &chain, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    let chain_markers = |page: &proto::RestoreChainPage| page.entries.iter().map(|entry| {
        let opening = entry.opening.as_ref().unwrap();
        (opening.marker_position, opening.marker_version.unwrap())
    }).collect::<Vec<_>>();
    assert_eq!(chain_markers(&chain), vec![(7, 8), (4, 5)]);
    let seals_request = |through| proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(proto::seals_after_request::Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::copy_from_slice(&segment.id.0.to_be_bytes()),
            chain_base: Bytes::copy_from_slice(&logkeeper_contract::chain_base(segment.id)),
            position: 0,
        })),
        through: Some(proto::Cut { database_id: id.clone(), position: Some(through), time_micros: None }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(seals_request(7).try_into().unwrap()).await.unwrap().0.entries.len(), 7);
    let Err(Reason::Undone(undone)) = route.seals_after(seals_request(6).try_into().unwrap()).await else {
        panic!("LSN 6 has version 7 inside the undone interval");
    };
    assert_eq!(undone.restored_marker.unwrap().position.unwrap(), 8);
    assert_eq!(undone.cap.unwrap().position.unwrap(), 1);

    let cut = |position: u64| Some(proto::Cut { database_id: id.clone(), position: Some(position), time_micros: Some(position as i64) });
    let restored_at = |marker| Some(proto::Incarnation { opened: Some(Opened::RestoredAt(marker)) });
    let birth = Some(proto::Incarnation { opened: Some(Opened::Birth(Empty {})) });
    let retired = |marker, marker_version, cap: u64| Some(proto::Retirement { marker, marker_version: Some(marker_version), cap: cut(cap) });
    let keyed = |floors: &proto::RestorableFloors| floors.incarnations.iter()
        .map(|entry| (entry.incarnation.clone(), entry.retired.clone(), entry.floor.as_ref().and_then(|floor| floor.position)))
        .collect::<Vec<_>>();

    // The floor 0 lies at or below both caps: every incarnation, live and retired, takes it.
    let (floors, release) = route.restorable_floors(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    assert!(release.windows().is_empty());
    crate::verbs::directory::restorable_floors_reply(&id, &floors).unwrap();
    assert_eq!(keyed(&floors), vec![
        (restored_at(7), None, Some(0)),
        (restored_at(4), retired(7, 8, 1), Some(0)),
        (birth.clone(), retired(4, 5, 4), Some(0)),
    ]);
    assert!(floors.seal.is_empty(), "a call under a configured principal is answered unsealed");

    // Raised to 6, above both caps: the live incarnation takes the floor, the incarnation the restore at 7 retired
    // takes that restore's cap, and birth, retired at 4, lies wholly below the floor and is not listed.
    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 6, time_micros: Some(6) }, logkeeper_contract::Lsn(6)).await.unwrap();
    let (floors, release) = route.restorable_floors(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    assert!(release.windows().is_empty());
    crate::verbs::directory::restorable_floors_reply(&id, &floors).unwrap();
    assert_eq!(floors.database_floor, cut(6));
    assert_eq!(keyed(&floors), vec![(restored_at(7), None, Some(6)), (restored_at(4), retired(7, 8, 1), Some(1))]);
    let chain = route.restore_chain(chain_request).await.unwrap().0;
    crate::verbs::directory::restore_chain_reply(chain_request, &chain, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!(chain_markers(&chain), vec![(7, 8)]);
    let Some(proto::restore_chain_page::End::Floor(floor)) = chain.end else { panic!("the older restore is below the floor") };
    let Some(proto::restorable_floor::Evidence::Exact(sealed)) = &floor.evidence else { panic!("expected an Exact floor") };
    let floor_address = crate::protocol::seal_evidence::exact_floor_frame(
        &id, 6, sealed, floor.exact_frame.as_ref().unwrap(), &rtdb_frame_evidence::frame_facts::AlignedFacts,
    ).unwrap();
    assert_eq!(floor_address, Lsn(5));
    let mut against_wrong_version = floor.clone();
    against_wrong_version.cut.as_mut().unwrap().position = Some(5);
    assert!(crate::protocol::seal_evidence::verify_restorable_floor(&id, &against_wrong_version, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
    assert!(floors.targets.is_empty());

    // A promotable fork born at 5 lowers every floor above its birth cut to it.
    let child = uuid::Uuid::from_u128(0xf0);
    rtdb_lineage::lineage::record_child(
        store.as_ref(), db.0, child, rtdb_lineage::lineage::Birth::Fork { at: 5, as_of: Some(5) }, None, rtdb_lineage::lineage::BornOn::default(),
    ).await.unwrap();
    let (floors, release) = route.restorable_floors(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    assert!(release.windows().is_empty());
    crate::verbs::directory::restorable_floors_reply(&id, &floors).unwrap();
    assert_eq!(floors.database_floor, cut(6));
    assert_eq!(keyed(&floors), vec![(restored_at(7), None, Some(5)), (restored_at(4), retired(7, 8, 1), Some(1))]);
    assert_eq!(floors.targets, vec![Bytes::copy_from_slice(child.as_bytes())]);

    let mut forged = floors.clone();
    forged.incarnations.swap(0, 1);
    assert!(crate::verbs::directory::restorable_floors_reply(&id, &forged).is_err());
}

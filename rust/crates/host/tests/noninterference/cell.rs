use std::sync::atomic::{AtomicUsize, Ordering};

use rtdb_adapter_api::cell::v1 as cell;
use rtdb_adapter_server::cell::heads::{
    collaborators::CellHeadsCollaborators,
    route::{NodeHeads, PoolWatch},
};
use rtdb_adapter_server::protocol::decode::data::DecodedSealedChanges;
use rtdb_adapter_server::verbs;
use rtdb_cell::{PoolLogs, head_access::HeadAccess};
use rtdb_cell_records::records::{NameRecord, NamedRecord};
use rtdb_cell_due::due_store::DueStore;
use rtdb_crypto::{ConnectionProof, signed::Signed};
use logkeeper_effects::{WallClock, WallTime};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_trust::{
    capability::{
        Chain, Coverage, Leaf, PoolCeiling, PoolRoots, PoolSigner, RootCeiling, RootRef, RootSet, RootTransition,
    },
    trust_roots::TrustRootFreshness,
};
use rtdb_value::{
    timestamp::Timestamp,
};
use rtdb_domain::{
    names::{CellName, PoolName, RootId},
    tenant::{TenantSelector, TenantSelectors},
};

use super::*;
use fixtures::sealed::{CellLogs, seal_with_hold};

struct CountedPoolLogs {
    logs: Arc<CellLogs>,
    opens: AtomicUsize,
}

impl CountedPoolLogs {
    fn new(logs: Arc<CellLogs>) -> Arc<Self> { Arc::new(Self { logs, opens: AtomicUsize::new(0) }) }
    fn opens(&self) -> usize { self.opens.load(Ordering::Relaxed) }
}

#[async_trait::async_trait]
impl PoolLogs for CountedPoolLogs {
    async fn of(&self, pool: &Pool) -> rtdb_value::error::Result<rtdb_log::PoolLog> {
        self.opens.fetch_add(1, Ordering::Relaxed);
        self.logs.of(pool).await
    }
}

#[tokio::test]
async fn capability_cell_route_and_archive_feed_hide_another_tenant() {
    let scoped_heads = fixtures::hosted_cell::HostedCell::with_scoped_heads;
    let before = World::start_in_cell(Difference::TenantExists, false, scoped_heads).await;
    let after = World::start_in_cell(Difference::TenantExists, true, scoped_heads).await;
    let db = Db(uuid::Uuid::from_bytes(database_id(TENANT)));
    let cell = Cell::new("cell");
    let pool = Pool::new("pool");
    let realm = CellName::try_from("cell".to_owned()).unwrap();
    let owner_key = [21; 32];
    let visitor_key = [22; 32];
    let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
    let issuer = PoolSigner::new(1, &[19; 32]);
    let root = RootId::try_from("tenant-fixture".to_owned()).unwrap();
    let roots = RootSet::genesis()
        .apply(RootTransition::Register {
            id: root.clone(),
            ceiling: RootCeiling {
                pool_ceiling: PoolCeiling::CellWide,
                coverage: Coverage::Cell,
                rights,
            },
            rule: issuer.slot().rule(),
        })
        .unwrap();
    let monotonic = rtdb_effects::system::monotonic();
    let current = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
    current.install(
        PoolRoots::new(realm.clone(), PoolName::try_from("pool".to_owned()).unwrap(), roots, None).in_stream(rtdb_trust::capability::RootStream::new([9; 32], [9; 16]).unwrap()),
        rtdb_effects::HeldSince::now(&monotonic),
    );
    let wall: Arc<dyn WallClock> = Arc::new(flight_support::ManualClock(500_000_000.into()));
    let now = wall.now();
    let auth = Authenticator::open(
        AuthConfig::Disabled,
        before.running.node.memory().clone(),
        Arc::clone(&monotonic),
        None,
    )
    .await
    .unwrap();
    let principal = |subject_key| {
        let leaf = Leaf {
            pool_ceiling: PoolCeiling::CellWide,
            cell: realm.clone(),
            root: RootRef::Operator(root.clone()),
            root_version: 1,
            parent_digest: [0; 32],
            subject_key,
            coverage: Coverage::Cell,
            rights,
            expires_at: Timestamp(now.as_micros() + 10_000_000),
            access: None,
        };
        let chain = Chain::single_leaf(
            leaf.cell.clone(),
            leaf.root.clone(),
            leaf.root_version,
            Signed::sign(&leaf, &issuer).unwrap(),
        )
        .unwrap();
        auth.admit_capability_chain(
            &chain.encode_cbor(),
            ConnectionProof::Keyed(subject_key),
            rtdb_auth::ChainBearer::KeyOnly,
            &current,
            WallTime::from_micros(now.as_micros()),
        )
        .unwrap()
    };
    let visitor = principal(visitor_key);
    let owner = principal(owner_key);

    let absent_records = DueStore::in_memory();
    let private_records = DueStore::in_memory();
    let allowed = TenantSelectors::provision(
        TenantSelector::CapabilityKey {
            cell: realm,
            key_digest: owner_key,
        },
        None,
    )
    .unwrap();
    let records = private_records.control_records();
    records
        .create_named(
            &cell,
            db,
            &NamedRecord {
                birth_access: Some(TenantAccess::restricted(allowed, Default::default())),
                ..NamedRecord::new(TENANT, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
            },
        )
        .await
        .unwrap();
    records
        .claim_route(&cell, TENANT, &pool, db, true)
        .await
        .unwrap();
    records
        .put_name(&pool, TENANT, None, &NameRecord::bound(db))
        .await
        .unwrap();

    let before_logs = Arc::new(CellLogs(before.running.cell.logs().clone()));
    let after_logs = Arc::new(CellLogs(after.running.cell.logs().clone()));
    let before_access = CountedPoolLogs::new(before_logs);
    let after_access = CountedPoolLogs::new(Arc::clone(&after_logs));
    let heads = |registers, logs: Arc<CountedPoolLogs>, sealed_changes_reader| {
        NodeHeads::new(
            HeadAccess::new(registers, logs, None, cell.clone()),
            &rtdb_frame_evidence::frame_facts::AlignedFacts,
            CellHeadsCollaborators {
                pool_watch: Some(PoolWatch::new(
                    pool.to_string(), Arc::clone(&monotonic), Arc::clone(&wall), Arc::clone(&current),
                )),
                sealed_changes_reader,
                ..Default::default()
            },
        )
    };
    let absent = heads(absent_records, Arc::clone(&before_access), None);
    let private = heads(private_records.clone(), Arc::clone(&after_access), Some(crate::fixtures::sealed::sealed_changes_reader(&after.running.cell)));
    let request = cell::RouteRequest {
        database_id: db.0.as_bytes().to_vec().into(),
        fork_reservation: None,
    };
    let left = verbs::database_route(&absent.bind(visitor.clone(), None), request.clone())
        .await
        .unwrap();
    let right = verbs::database_route(&private.bind(visitor.clone(), None), request.clone())
        .await
        .unwrap();
    assert_eq!(left.reply(), right.reply());
    assert_eq!((before_access.opens(), after_access.opens()), (0, 0));
    assert!(matches!(
        &right.reply().outcome,
        Some(cell::route_reply::Outcome::Refusal(data::Refusal {
            reason: Some(data::refusal::Reason::Unauthorized(_)),
            ..
        }))
    ));
    let visible = verbs::database_route(&private.bind(owner.clone(), None), request)
        .await
        .unwrap();
    assert!(
        matches!(&visible.reply().outcome, Some(cell::route_reply::Outcome::Route(route)) if route.pool == "pool")
    );

    let tenant = after.tenant.as_ref().unwrap();
    let retained_after = tenant.handle().applied_head().await.unwrap().cut().basis.position();
    let definition = typed_definition(TYPED_PUBLIC, TypedVisibility::Public);
    after.commit_data(TENANT_B, data::SubmitRequest {
        database: TENANT.into(),
        database_id: db.0.as_bytes().to_vec().into(),
        retry_identity: Some(data::RetryKey { kind: Some(data::retry_key::Kind::Perpetual(vec![26; 16].into())) }),
        mutations: vec![data::Mutation {
            op: Some(data::mutation::Op::Put(data::Put {
                table: Some(table(TYPED_PUBLIC)), row: Some(0), terms: vec![], generation_units: vec![],
            })),
            bound_debits: Vec::new(),
        }],
        rows: vec![data::TableRows {
            table: Some(table(TYPED_PUBLIC)),
            arrow_ipc: typed::rows::encode(&definition, &[typed_text_row(3, b"one", None, "retained report")], None).unwrap(),
        }],
        within: Some(data::HistoryWindow::open()), bound: Some(data::submit_request::Bound::of(None)), incarnation: Some(data::submit_request::Incarnation::of(None)), ..Default::default()
    }).await;
    let row_cut = tenant.handle().applied_head().await.unwrap().cut().basis.position();
    assert!(row_cut > retained_after);
    tenant.maintenance().park_cold().await.unwrap();
    after.running.cell.logs().set_time(500_000_000);
    let terminal = seal_with_hold(
        &after_logs,
        &private_records,
        TENANT,
        db,
        Db(uuid::Uuid::from_u128(123)),
        None,
        Some(Timestamp(1_000_000_000)),
    )
    .await;
    assert!(terminal > row_cut, "parking orders later log records beyond the row cut");
    let open = data::ChangesOpen { database_id: db.0.as_bytes().to_vec().into(), after: retained_after, ..Default::default() };
    let range = data::SealedRange {
        until: Some(data::sealed_range::Until::of(Some(row_cut))),
        interests: vec![data::Interest {
            id: Some(1),
            target: Some(data::interest::Target::Selection(data::Selection {
                table: Some(table(TYPED_PUBLIC)),
                places: vec![bytes::Bytes::from_static(b"one")],
                ..Default::default()
            })),
        }],
        ..Default::default()
    };
    let opens_before = (before_access.opens(), after_access.opens());
    let left = verbs::sealed_page(&absent.bind(visitor.clone(), None), DecodedSealedChanges::page(&open, &range).unwrap())
        .await
        .unwrap()
        .reply()
        .unwrap()
        .clone();
    let right = verbs::sealed_page(&private.bind(visitor, None), DecodedSealedChanges::page(&open, &range).unwrap())
        .await
        .unwrap()
        .reply()
        .unwrap()
        .clone();
    assert_eq!(left, right);
    assert_eq!((before_access.opens(), after_access.opens()), opens_before);
    assert!(
        matches!(right.outcome, Some(data::changes_reply::Outcome::Refusal(refusal))
        if refusal.work.is_empty() && refusal.edep_evidence.is_none())
    );
    let visible = verbs::sealed_page(&private.bind(owner, None), DecodedSealedChanges::page(&open, &range).unwrap())
        .await
        .unwrap()
        .reply()
        .unwrap()
        .clone();
    assert!(
        matches!(
            &visible.outcome,
            Some(data::changes_reply::Outcome::Page(page))
                if page.groups.iter().any(|group| group.at == Some(row_cut) && !group.events.is_empty())
        ),
        "{visible:?}"
    );
    assert!(after_access.opens() > opens_before.1);
    before.stop().await;
    after.stop().await;
}

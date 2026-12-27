use super::*;

#[tokio::test]
async fn adding_an_unrelated_account_does_not_change_role_catalog_replies() {
    async fn observe(present: bool) -> Vec<(String, String, serde_json::Value)> {
        let world = World::start(Difference::OtherAccount, present).await;
        let mut pg = world.pg_client(CATALOG_READER, MAIN).await;
        assert_eq!(wire::rows(&pg.query("SELECT COUNT(*) FROM visible_rows").await), [vec![Some(b"1".to_vec())]]);
        let mut refusals = Vec::new();
        for (relation, column) in [("pg_user", "usename"), ("pg_roles", "rolname")] {
            for subject in [CATALOG_READER, TENANT_B] {
                let query = format!("SELECT {column} FROM pg_catalog.{relation} WHERE {column} = '{subject}'");
                let response = pg.query(&query).await;
                let error = response.iter().find(|frame| frame.0 == b'E').unwrap();
                let refusal = wire::error_fields(&error.1);
                assert_eq!(refusal.0, "0A000");
                assert!(wire::rows(&response).is_empty());
                assert!(!wire::tags(&response).contains(&b'C'));
                refusals.push(refusal);
            }
        }
        drop(pg);
        world.stop().await;
        refusals
    }

    assert_eq!(observe(false).await, observe(true).await);
}

#[tokio::test]
async fn tenant_membership_requires_proof_of_the_account() {
    let world = World::start(Difference::OtherTenant, true).await;
    let mut authenticated = world.pg_client(TENANT_B, TENANT).await;
    assert_eq!(
        wire::rows(&authenticated.query("SELECT COUNT(*) FROM visible_rows").await),
        [vec![Some(b"2".to_vec())]]
    );
    drop(authenticated);

    let AuthConfig::UserList { users, mut grants, .. } = auth_config() else { unreachable!() };
    grants.get_mut(TENANT_B).unwrap().insert(MAIN.into(), PolicyGrant::rights(RightSet::only(Right::Read)));
    let auth = AuthConfig::UserList { users, grants, rules: vec![MethodRule::any(Method::Trust)] };
    let auth =
        Authenticator::open(auth, world.running.node.memory().clone(), world.running.node.monotonic(), None)
            .await
            .unwrap();
    let (listener, task) = wire::listen(
        Default::default(),
        wire::Front::Plain,
        pool_sessions(&world.running.node),
        auth,
        None,
        world.running.node.memory().clone(),
    )
    .await;
    let mut named = wire::Client::startup(&listener, TENANT_B, MAIN, None, None).await
        .ok().expect("the same name and Trust rule reach an open attachment");
    assert_eq!(wire::rows(&named.query("SELECT COUNT(*) FROM visible_rows").await), [vec![Some(b"1".to_vec())]]);
    drop(named);
    let refusal = wire::Client::startup(&listener, TENANT_B, TENANT, None, None).await
        .err().expect("the immutable tenant audience requires proof");
    assert_eq!(wire::error_fields(&refusal).0, "42501");
    listener.shutdown();
    task.await.unwrap().unwrap();
    world.stop().await;
}

#[tokio::test]
async fn sql_grant_and_revoke_do_not_report_cosmetic_success() {
    let (front, tls) = pg_tls();
    let running = wire::Running::start_behind_tls(
        Default::default(), front, AuthConfig::SingleRootUser { password: rtdb_auth::Secret::new(PASSWORD) }, None,
    ).await;
    let mut writer = pg_startup(&running.server, &tls, MAIN, MAIN).await.ok().expect("root login");
    for statement in [
        "GRANT tenant_b TO tenant_a",
        "REVOKE tenant_b FROM tenant_a",
        "PREPARE role_edit AS GRANT tenant_b TO tenant_a",
        "EXPLAIN REVOKE tenant_b FROM tenant_a",
        "INSERT INTO mixed_roles (_id) VALUES (1); GRANT tenant_b TO tenant_a",
    ] {
        let response = writer.query(statement).await;
        let error =
            response.iter().find(|frame| frame.0 == b'E').expect("unimplemented role changes must be refused");
        assert_eq!(wire::error_fields(&error.1).0, "0A000");
        assert!(!wire::tags(&response).contains(&b'C'), "{statement}: {response:?}");
    }
    drop(writer);
    running.stop().await;
}

#[tokio::test]
async fn held_statement_reads_follow_their_admitted_database() {
    use rtdb_history::attachment::read_selector::ReadSelector;
    use rtdb_session::{ServiceAdmission, connection::{Caller, CallerOwner}};

    let world = World::start(Difference::OtherDatabase, false).await;
    let node = &world.running.node;
    let auth = Authenticator::open(auth_config(), node.memory().clone(), node.monotonic(), None).await.unwrap();
    let caller = Caller { principal: auth.verify_password(OWNER, PASSWORD).await.unwrap(), owner: CallerOwner::Anonymous, mac: None };
    let cancellation = tokio_util::sync::CancellationToken::new();
    let service = ServiceAdmission::new(node.clone());
    let database = node.catalog().database(OTHER).unwrap();
    let admitted = service.admit_database(&caller, &database, Right::Read, &cancellation).unwrap();
    let read = admitted.query(ReadSelector::latest(), None, node.now()).await.unwrap().read;

    assert!(node.wire_query_at_read(OTHER, &caller.principal, read.clone(), node.query_instant(), &cancellation).await.is_ok());
    let refused = node.wire_query_at_read(MAIN, &caller.principal, read, node.query_instant(), &cancellation)
        .await.err().unwrap();
    assert_eq!(refused.code, rtdb_trust::principal::errors::DATABASE_NOT_GRANTED);
    drop(admitted);
    drop(database);
    drop(service);
    world.stop().await;
}

#[tokio::test]
async fn database_read_permit_checks_full_capability_target() {
    use rtdb_auth::Principal;
    use rtdb_crypto::signed::Signed;
    use logkeeper_effects::WallTime;
    use rtdb_session::{admission::ExactReplicaTarget, connection::{Caller, CallerOwner}};
    use rtdb_trust::{
        capability::{
            Chain, Coverage, LabelCoverage, Leaf, PoolRoots, PoolSigner, RootCeiling, RootRef, RootRule, RootSet,
            RootTransition,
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
    use tokio_util::sync::CancellationToken;

    let world = World::start(Difference::HiddenLabels, false).await;
    let node = &world.running.node;
    let database = node.catalog().database(MAIN).unwrap();
    let (pool, birth) = database.serving().placed().capability_scope().unwrap();
    let issuer = PoolSigner::new(1, &[7; 32]);
    let root = RootId::try_from("fixture-root".to_owned()).unwrap();
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let right = RightSet::only(Right::Read);
    let subject_key = [9; 32];
    let reader = |key_digest| {
        let identities = TenantSelectors::provision(
            TenantSelector::CapabilityKey { cell: cell.clone(), key_digest }, None,
        ).unwrap();
        AttachmentAccess::Restricted { realm: cell.clone(), identities, ceilings: Default::default() }
    };
    let replica = ExactReplicaTarget {
        database: "replica".into(), id: database.database_id(), birth_key: birth.to_vec(),
        cell: cell.clone(), pool: PoolName::try_from(pool.to_owned()).unwrap(), access: reader(subject_key),
        installation: uuid::Uuid::from_u128(22), instance: uuid::Uuid::from_u128(23),
    };
    let roots = RootSet::genesis()
        .apply(RootTransition::Register {
            id: root.clone(),
            ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: right },
            rule: RootRule::Single { key: issuer.slot().key().clone() },
        })
        .unwrap();
    let cancel = CancellationToken::new();
    for (verifying_pool, birth_key, expected) in
        [(pool, birth.to_vec(), true), (pool, vec![7; birth.len()], false), ("other-pool", birth.to_vec(), false)]
    {
        let current = Arc::new(TrustRootFreshness::new(node.monotonic().clone()));
        current.install(
            PoolRoots::new(cell.clone(), PoolName::try_from(verifying_pool.to_owned()).unwrap(), roots.clone(), None).in_stream(rtdb_trust::capability::RootStream::new([9; 32], [9; 16]).unwrap()),
            rtdb_effects::HeldSince::now(&node.monotonic()),
        );
        let leaf = Leaf {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            cell: cell.clone(),
            root: RootRef::Operator(root.clone()),
            root_version: 1,
            parent_digest: [0; 32],
            subject_key,
            coverage: Coverage::Database { id: database.database_id(), birth_key, labels: LabelCoverage::All },
            rights: right,
            expires_at: Timestamp(node.now().0 + 1_000_000),
            access: None,
        };
        let signed = Signed::sign(&leaf, &issuer).unwrap();
        let chain = Chain::single_leaf(cell.clone(), leaf.root.clone(), leaf.root_version, signed).unwrap();
        let proof = current.admit(&chain, leaf.subject_key, WallTime::from_micros(node.now().0)).unwrap();
        let caller = Caller {
            owner: CallerOwner::Anonymous,
            principal: Principal::keyed(proof, node.memory()).unwrap(),
            mac: None,
        };
        let admission = rtdb_session::ServiceAdmission::new(node.clone());
        assert_eq!(admission.admit_database(&caller, &database, Right::Read, &cancel).is_ok(), expected);
        assert_eq!(admission.admit_exact_replica(&caller.principal, &replica, &cancel).is_ok(), expected);
        if expected {
            let foreign_cell = ExactReplicaTarget {
                cell: CellName::try_from("other-cell".to_owned()).unwrap(), ..replica.clone()
            };
            let foreign_tenant = ExactReplicaTarget { access: reader([3; 32]), ..replica.clone() };
            let unpublished = ExactReplicaTarget { access: AttachmentAccess::Closed, ..replica.clone() };
            for target in [foreign_cell, foreign_tenant, unpublished] {
                let Err(error) = admission.admit_exact_replica(&caller.principal, &target, &cancel) else {
                    panic!("a replica outside the caller's grant is refused");
                };
                assert_eq!(error.code, rtdb_trust::principal::errors::DATABASE_NOT_GRANTED);
            }
        }
    }
    drop(database);
    world.stop().await;
}

#[tokio::test]
async fn write_grant_does_not_authorize_erasure() {
    let world = World::start(Difference::HiddenLabels, false).await;
    let mut writer = world.pg_client(OWNER, MAIN).await;
    let response = writer.query("ERASE FROM visible_rows WHERE _id = 1").await;
    let error = response.iter().find(|frame| frame.0 == b'E').expect("erasure requires an independent grant");
    assert_eq!(wire::error_fields(&error.1).0, "42501");
    assert_eq!(wire::rows(&writer.query("SELECT _id FROM visible_rows").await), [vec![Some(b"1".to_vec())]]);
    drop(writer);
    world.stop().await;
}

#[tokio::test]
async fn oidc_login_requires_the_configured_resource_binding() {
    use rtdb_auth::{MethodOutcome, OidcConfig, Secret};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_outbound::{HttpExchange, HttpRequest, HttpResponse, TrustAnchors};
    use serde_json::json;

    struct Issuer;
    #[async_trait::async_trait]
    impl HttpExchange for Issuer {
        async fn execute(&self, request: HttpRequest) -> rtdb_value::error::Result<HttpResponse> {
            let body = match request.destination.path_and_query() {
                Some("/.well-known/openid-configuration") => json!({
                    "issuer": "https://issuer.example",
                    "introspection_endpoint": "https://issuer.example/introspect",
                    "token_endpoint": "https://issuer.example/token",
                    "userinfo_endpoint": "https://issuer.example/userinfo"
                }),
                Some("/token") => json!({"access_token": "fixture-token", "expires_in": 60}),
                Some("/introspect") => serde_json::json!({"active":true,"iss":"https://issuer.example","client_id":"rtdb-client","sub":"tenant_a","aud":"other-client"}),
                Some("/userinfo") => json!({"sub": "tenant_a", "aud": "other-client"}),
                path => panic!("unexpected fixture request {path:?}"),
            };
            HttpResponse::json(200, &body)
        }
    }

    let cert = rcgen::generate_simple_self_signed(vec!["issuer.example".into()]).unwrap();
    let config = OidcConfig {
        issuer_url: "https://issuer.example".into(),
        issuer_anchors: TrustAnchors::from_pem(cert.cert.pem().as_bytes()).unwrap(),
        endpoint_hosts: vec![],
        allow_private: false,
        audience: None,
        client_id: "rtdb-client".into(),
        client_secret: Secret::new(PASSWORD),
        max_proof_age: Duration::from_secs(300),
        accepted_client_credentials: Default::default(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: Default::default(),
    };

    for (audience, expect_proof) in [(Some("other-client"), true), (Some("rtdb-client"), false), (None, false)] {
        let config =
            AuthConfig::OpenIdConnect(OidcConfig { audience: audience.map(str::to_owned), ..config.clone() });
        let result = Authenticator::open(
            config,
            MemoryBudget::new(1 << 20),
            rtdb_effects::system::monotonic(),
            Some(rtdb_auth::OidcTransport { http: Arc::new(Issuer), wall: rtdb_effects::system::wall() }),
        )
        .await;
        match result {
            Ok(authenticator) => {
                assert!(audience.is_some());
                assert_eq!(
                    matches!(
                        authenticator.resolve_password(READER, PASSWORD, Some("127.0.0.1")).await,
                        Ok(MethodOutcome::Proved(_))
                    ),
                    expect_proof,
                );
            }
            Err(error) => {
                assert!(audience.is_none(), "configured audience should be validated during login: {error:?}");
                assert_eq!(error.code, rtdb_auth::errors::OIDC_CONFIGURATION);
            }
        }
    }
}

#[tokio::test]
async fn pgwire_tenant_startup_refusal_matches_an_absent_database() {
    let absent = World::start(Difference::TenantExists, false).await;
    let present = World::start(Difference::TenantExists, true).await;
    drop(present.pg_client(TENANT_B, TENANT).await);
    let left =
        pg_startup(&absent.pg, &absent.pg_tls, READER, TENANT).await.err().expect("absent database must be refused");
    let right =
        pg_startup(&present.pg, &present.pg_tls, READER, TENANT).await.err().expect("another tenant must be refused");
    assert_eq!(left, right, "PostgreSQL startup ErrorResponse");
    present.stop().await;
    absent.stop().await;
}

#[tokio::test]
async fn flight_tenant_handshake_refusal_matches_an_absent_database() {
    let absent = World::start(Difference::TenantExists, false).await;
    let present = World::start(Difference::TenantExists, true).await;
    assert!(Flight::login_on(present.grpc.clone(), TENANT_B, TENANT).await.is_ok());
    let left =
        Flight::login_on(absent.grpc.clone(), READER, TENANT).await.err().expect("absent database must be refused");
    let right =
        Flight::login_on(present.grpc.clone(), READER, TENANT).await.err().expect("another tenant must be refused");
    assert_eq!(left, right, "Flight Handshake status");
    present.stop().await;
    absent.stop().await;
}

#[tokio::test]
async fn hidden_commit_does_not_change_observable_global_progress() {
    let before = World::start(Difference::HiddenLabels, false).await;
    let after = World::start(Difference::HiddenLabels, false).await;
    let before_cut = applied_position(&before).await;
    let hidden = NativeClient::new(after.grpc.clone()).transact(authenticated(OWNER, native::TransactRequest {
        window: flight_support::any_time(),
        database: MAIN.into(),
        retry_key: flight_support::native_retry_key(35),
        ops: vec![native::Op { op: Some(native::op::Op::Put(native::Put {
            table: format!("public.{GOVERNED}"),
            rows: vec![protected_row(19, b"private-b", "invisible", 0, None)],
            if_absent: Some(false),
        })) }],
        ..Default::default()
    })).await.unwrap().into_inner();
    assert!(matches!(hidden.outcome, Some(native::receipt::Outcome::Then(_))) && !hidden.replayed, "{hidden:?}");
    after.running.flush(MAIN).await;
    assert!(applied_position(&after).await > before_cut, "the hidden commit must advance the raw cut");

    let sql = "SELECT _id, body FROM governed_rows ORDER BY _id";
    let left = native_query(before.grpc.clone(), READER, MAIN, sql).await.unwrap();
    let right = native_query(after.grpc.clone(), READER, MAIN, sql).await.unwrap();
    assert_eq!(left.rows.len(), 1);
    left.rows.assert_equal(&right.rows, true, "visible native rows");
    assert!(left.trailer.basis.is_none());
    assert_eq!(left.trailer.system_time_micros, 0);

    let requests = vec![typed_count(TYPED_PUBLIC)];
    let left_data = data_read(before.grpc.clone(), READER, MAIN, database_id(MAIN), requests.clone()).await.unwrap_err();
    let right_data = data_read(after.grpc.clone(), READER, MAIN, database_id(MAIN), requests).await.unwrap_err();
    left_data.assert_no_data_visibility();
    let left_feeds = scoped_feed_refusals(&before).await;
    let right_feeds = scoped_feed_refusals(&after).await;
    assert_eq!(left_feeds, right_feeds);
    let mut left_pg = before.pg_client(READER, MAIN).await;
    let mut right_pg = after.pg_client(READER, MAIN).await;
    for sql in [
        "SHOW latest_completed_txs",
        "SHOW latest_submitted_tx",
        "SHOW await_token",
        "SHOW snapshot_token",
        "SET AWAIT_TOKEN = 'invalid token'",
    ] {
        let left_progress = left_pg.query(sql).await;
        let right_progress = right_pg.query(sql).await;
        let error = left_progress.iter().find(|frame| frame.0 == b'E').expect("scoped progress refuses");
        assert_eq!(wire::error_fields(&error.1).0, "0A000", "{sql}");
        assert_eq!(left_progress, right_progress, "{sql}");
    }
    drop((left_pg, right_pg));
    before.stop().await;
    after.stop().await;

    assert_eq!(
        (left.trailer, left_data),
        (right.trailer, right_data),
        "native trailer and typed refusal for a scoped read",
    );
}

async fn applied_position(world: &World) -> u64 {
    let replies = data_read(world.grpc.clone(), OWNER, MAIN, database_id(MAIN), vec![]).await.unwrap();
    let Some(data::read_reply::Outcome::Page(page)) = &replies[0].outcome else { panic!("operator's raw head") };
    page.cut.as_ref().unwrap().position.unwrap()
}

async fn scoped_feed_refusals(world: &World) -> (Refusal, Refusal) {
    let mut native = NativeClient::new(world.grpc.clone());
    let request = authenticated(READER, native::ChangesRequest {
        database: MAIN.into(),
        limit: 1,
        progress_only: true,
        ..Default::default()
    });
    let native = native.changes(request).await.unwrap_err();
    let error = rtdb_wire::grpc::decode_status_anomaly(&native).unwrap();
    assert_eq!(native.code(), tonic::Code::Unimplemented);
    assert_eq!(error.context.get("feature").and_then(serde_json::Value::as_str), Some(rtdb_trust::principal::ROW_VISIBILITY));

    let mut data = DataClient::new(world.grpc.clone());
    let open = data::ChangesCommand {
        command: Some(data::changes_command::Command::Open(data::ChangesOpen {
            database: MAIN.into(),
            database_id: database_id(MAIN).to_vec().into(),
            limit_groups: 1,
            until: Some(data::changes_open::Until::Live(data::Empty {})), ..Default::default()
        })),
    };
    let request = authenticated(READER, futures::stream::iter([open]));
    let data = Refusal::from(data.changes(request).await.unwrap_err());
    data.assert_no_data_visibility();
    (native.into(), data)
}

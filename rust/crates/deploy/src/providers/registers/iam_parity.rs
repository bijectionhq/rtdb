use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc, time::{Duration, SystemTime}};

use aws_sdk_s3::config::{Credentials, SharedCredentialsProvider};
use bytes::Bytes;
use logkeeper::{Condition, Objects, RegisterError, Tag};
use logkeeper::locator::{HEAD_ROOT, directory_delta_key, directory_head_key, head_key};
use logkeeper_contract::{CellId, DbId, DbRef, DomainId, KeeperId, PoolId, PoolName, Scope, SourceIncarnation};
use logkeeper_proto::{RangeId, ViewChanges, ViewFollower, ViewLink, ViewUpdate};
use rtdb_blob::{ObjectKey, ReadContext};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_records::records::ControlFamily;
use rtdb_identity::{ClientDomain, NodeIdentity, NodeKey, NodeSubject, PoolAddress, UrnSubjectCodec, issuance::{CertificateAuthority, IssuableSubject}, local::LocalAuthority};
use rtdb_log::scoped_head::{HeadCensus, control_record_key};
use rtdb_net::{Acceptance, MemoryNetwork, NetAddress, Network};
use rtdb_outbound::{AwsHttpClient, HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors};
use rtdb_store::register::{Register, RegisterStore};
use rtdb_domain::names::{AvailabilityZoneId, NodeId};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::{RegistersBucket, register_spaces};

const BUCKET: &str = "cell.registers";
const REGION: &str = "eu-north-1";
const ORIGIN: &str = "https://s3.example.test";
const LIST: &str = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
const LIFECYCLE: &str = concat!(
    "<LifecycleConfiguration><Rule><ID>abort</ID><Filter><Prefix></Prefix></Filter><Status>Enabled</Status>",
    "<AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation>",
    "</AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>",
);

struct SignedRequest {
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
}

impl SignedRequest {
    fn assert_object(&self, method: &str, key: &str) {
        assert_eq!(self.method, method);
        assert_eq!(self.target.split('?').next().unwrap(), format!("/{BUCKET}/{key}"));
    }

    fn assert_list(&self, prefix: &str) {
        assert_eq!(self.method, "GET");
        let (path, query) = self.target.split_once('?').unwrap();
        assert_eq!(path.trim_end_matches('/'), format!("/{BUCKET}"));
        assert!(query.split('&').any(|pair| pair == "list-type=2"), "{query}");
        let received = query.split('&').find_map(|pair| pair.strip_prefix("prefix=")).unwrap();
        assert_eq!(received.replace("%2F", "/").replace("%2f", "/"), prefix);
    }

    fn assert_signing_region(&self, region: &str) {
        let authorization = &self.headers["authorization"];
        assert!(authorization.starts_with("AWS4-HMAC-SHA256 Credential=fixture/"), "{authorization}");
        assert!(authorization.contains(&format!("/{region}/s3/aws4_request,")), "{authorization}");
    }
}

fn fixture_db() -> DbRef {
    DbRef {
        cell: CellId::new("c1").unwrap(),
        pool: PoolId::new(DomainId::new("d1").unwrap(), PoolName::new("p1").unwrap()),
        db: DbId(1),
    }
}

#[tokio::test]
async fn mounted_s3_registers_and_logkeeper_use_independent_physical_namespaces() {
    let db = fixture_db();
    let head = head_key(&db);
    let annex = control_record_key(&db, [0; 32]);
    let hint = zone_root("c1");
    let enrollments = ControlFamily::FenceEnrollment.declaration();
    let enrollment = enrollments.key("c1", &["ns", "ledger", "database"]).unwrap();
    let requests = capture(&db, &annex, &hint, enrollment.as_str(), REGION).await;
    for request in &requests {
        request.assert_signing_region(REGION);
    }
    let [
        register_read, list_family, list_namespace, head_create, stale_swap, annex_read, hint_read, census,
        hint_write, advance_provision, advance_read, advance_create_check, delta_create, advance_create, advance_swap_check,
        delta_append, advance_swap, missing_bucket, unavailable_directory,
    ] = <[SignedRequest; 19]>::try_from(requests).ok().unwrap();
    let register_key = format!("registers/{}", enrollment.as_str());
    register_read.assert_object("GET", &register_key);
    let facts = crate::iam::Facts {
        registers: format!("arn:aws:s3:::{BUCKET}"),
        cell: "c1".to_owned().try_into().unwrap(),
        pool: None,
        domain: "d1".to_owned().try_into().unwrap(),
        node_roles: "arn:aws:iam::123456789012:role/rtdb.c1.*.node".into(),
        control_role: "arn:aws:iam::123456789012:role/rtdb.c1.control".into(),
    };
    let policy = crate::iam::concrete(crate::iam::Root::Cell, &facts).unwrap();
    let control = policy["control"].as_array().unwrap();
    for (sid, key) in [
        ("ControlCellCreateRead", format!("{}/registers/rtdb/cell/c1/cell-create/*", facts.registers)),
        ("ControlFenceRecoveryHeads", format!("{}/head/*", facts.registers)),
        ("ControlTerminalHeadAnnex", format!("{}/head-annex/*", facts.registers)),
    ] {
        let statement = control.iter().find(|statement| statement["Sid"] == sid).unwrap();
        assert_eq!(statement["Resource"], serde_json::json!([key]));
    }
    list_family.assert_list(&format!("registers/rtdb/cell/c1/cell-create/rtdb-cell/fence-enrollment/"));
    list_namespace.assert_list(&format!("registers/rtdb/cell/c1/cell-create/rtdb-cell/fence-enrollment/ns/"));
    head_create.assert_object("PUT", &head);
    assert_eq!(head_create.headers["if-none-match"], "*");
    assert!(!head_create.headers.contains_key("if-match"));
    stale_swap.assert_object("PUT", &head);
    assert_eq!(stale_swap.headers["if-match"], "\"stale\"");
    assert!(!stale_swap.headers.contains_key("if-none-match"));
    annex_read.assert_object("GET", &annex);
    hint_read.assert_object("GET", &hint);
    census.assert_list(HEAD_ROOT);
    hint_write.assert_object("PUT", &hint);
    assert_eq!(hint_write.headers["if-none-match"], "*");
    let scope = Scope { cell: db.cell.clone(), pool: db.pool.clone() };
    let directory = directory_head_key(&scope);
    advance_provision.assert_object("PUT", &directory);
    advance_read.assert_object("GET", &directory);
    advance_create_check.assert_object("GET", &directory);
    assert_eq!(advance_create_check.headers["if-none-match"], "\"empty\"");
    delta_create.assert_object("PUT", &directory_delta_key(&scope, 1));
    advance_create.assert_object("PUT", &directory);
    assert_eq!(advance_create.headers["if-match"], "\"empty\"");
    advance_swap_check.assert_object("GET", &directory);
    assert_eq!(advance_swap_check.headers["if-none-match"], "\"view-1\"");
    delta_append.assert_object("PUT", &directory_delta_key(&scope, 2));
    advance_swap.assert_object("PUT", &directory);
    for create in [&advance_provision, &delta_create, &delta_append] {
        assert_eq!(create.headers["if-none-match"], "*");
        assert!(!create.headers.contains_key("if-match"));
    }
    assert_eq!(advance_swap.headers["if-match"], "\"view-1\"");
    assert!(!advance_swap.headers.contains_key("if-none-match"));
    let other = Scope { pool: PoolId::new(db.pool.domain.clone(), PoolName::new("p2").unwrap()), ..scope };
    missing_bucket.assert_object("GET", &directory_head_key(&other));
    unavailable_directory.assert_object("GET", &directory_head_key(&other));
    assert!(head.starts_with("head/d1/"));
    assert!(annex.starts_with("head-annex/d1/"));
    assert!(hint.starts_with("hint/c1/"));
}

#[tokio::test]
async fn the_register_and_logkeeper_mounts_can_sign_for_different_regions_of_the_same_bucket() {
    let db = fixture_db();
    let annex = control_record_key(&db, [0; 32]);
    let hint = zone_root("c1");
    let enrollment = ControlFamily::FenceEnrollment.declaration().key("c1", &["ns", "ledger", "database"]).unwrap();
    let ambient_region = "eu-west-1";
    let requests = capture(&db, &annex, &hint, enrollment.as_str(), ambient_region).await;
    let [register_read, list_family, list_namespace, logkeeper_requests @ ..] = requests.as_slice() else {
        panic!("missing mounted register requests");
    };
    register_read.assert_object("GET", &format!("registers/{enrollment}"));
    logkeeper_requests.first().unwrap().assert_object("PUT", &head_key(&db));
    for request in [register_read, list_family, list_namespace] {
        request.assert_signing_region(REGION);
    }
    for request in logkeeper_requests {
        request.assert_signing_region(ambient_region);
    }
}

/// The zone trie root a node's refresh reads first; a member lookup reads no keeper presence.
fn zone_root(cell: &str) -> String {
    logkeeper::locator::hint_members_key(cell, &logkeeper_contract::Zone::new("euw1-az1").unwrap(), logkeeper_proto::HintBucket::ROOT)
}

async fn capture(db: &DbRef, annex: &str, hint: &str, enrollment: &str, sdk_region: &str) -> Vec<SignedRequest> {
    let timeout = Duration::from_secs(10);
    let effects = rtdb_effects::system::effects();
    let authority = LocalAuthority::serving(
        Arc::clone(effects.wall()), timeout * 60, UrnSubjectCodec::logkeeper(),
        ClientDomain::new("example.test").unwrap(),
    ).unwrap();
    let subject = NodeSubject::member(
        NodeId::new(uuid::Uuid::new_v4()).unwrap(),
        PoolAddress::new("c1", "s3").unwrap(),
    );
    let identity = NodeIdentity::obtain(&authority.caller(subject), authority.trust(), SystemTime::now()).await.unwrap();
    let acceptance = Acceptance::Tls(Arc::new(identity.server_only_config().unwrap()));
    let network = Arc::new(MemoryNetwork::new(Arc::clone(effects.monotonic())));
    let mut listener = network.bind(NetAddress::memory("s3.example.test:443")).await.unwrap();
    let anchors = TrustAnchors::new(vec![authority.root().as_ref().to_vec()]).unwrap();
    let endpoint = InfrastructureEndpoint::new(ORIGIN, Some(anchors)).unwrap();
    let grant = Infrastructure::new(network, vec![endpoint], None).unwrap();
    let http = AwsHttpClient::new(
        HttpClient::new(grant, MemoryBudget::new(1 << 20)),
        NonZeroTimeout::new(timeout).unwrap(), NonZeroUsize::new(1 << 20).unwrap(),
    );
    let credentials = SharedCredentialsProvider::new(Credentials::new("fixture", "test-secret", None, None, "test"));
    let aws_scope = rtdb_outbound::AwsScope::new(http.clone(), sdk_region.to_owned(), credentials.clone());
    let sdk = aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(sdk_region.to_owned()))
        .credentials_provider(credentials)
        .endpoint_url(ORIGIN)
        .http_client(http.clone())
        .build();
    let location = RegistersBucket { bucket: BUCKET.into() };

    let scope = Scope { cell: db.cell.clone(), pool: db.pool.clone() };
    let fixture = logkeeper::MemoryRegisters::new();
    ViewFollower::provision(&fixture, &scope).await.unwrap();
    let (empty_head, _) = fixture.get(&directory_head_key(&scope)).await.unwrap().unwrap();
    let empty_head = std::str::from_utf8(&empty_head).unwrap();
    let serve = async {
        let mut connection = listener.accept().await.unwrap().secure_server(&acceptance, timeout).await.unwrap();
        let replies = [
            ("200 OK", "x-amz-bucket-region: eu-north-1\r\n", ""),
            ("200 OK", "", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"),
            ("200 OK", "", "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"),
            ("200 OK", "", LIFECYCLE),
            ("200 OK", "etag: \"fixture\"\r\n", "register"),
            ("200 OK", "", LIST),
            ("200 OK", "", LIST),
            ("200 OK", "etag: \"fixture\"\r\n", ""),
            ("412 Precondition Failed", "", "<Error><Code>PreconditionFailed</Code></Error>"),
            ("200 OK", "etag: \"fixture\"\r\n", "annex"),
            ("200 OK", "etag: \"fixture\"\r\n", "hint"),
            ("200 OK", "", LIST),
            ("200 OK", "etag: \"fixture\"\r\n", ""),
            ("200 OK", "etag: \"empty\"\r\n", ""),
            ("200 OK", "etag: \"empty\"\r\n", empty_head),
            ("304 Not Modified", "etag: \"empty\"\r\n", ""),
            ("200 OK", "etag: \"delta-1\"\r\n", ""),
            ("200 OK", "etag: \"view-1\"\r\n", ""),
            ("304 Not Modified", "etag: \"view-1\"\r\n", ""),
            ("200 OK", "etag: \"delta-2\"\r\n", ""),
            ("200 OK", "etag: \"view-2\"\r\n", ""),
            ("404 Not Found", "", "<Error><Code>NoSuchBucket</Code></Error>"),
            ("403 Forbidden", "", "<Error><Code>AccessDenied</Code></Error>"),
        ];
        let mut requests = Vec::new();
        for (status, response_headers, body) in replies {
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") { request.push(connection.read_u8().await.unwrap()); }
            let request = String::from_utf8(request).unwrap();
            let mut lines = request.lines();
            let mut request_line = lines.next().unwrap().split_whitespace();
            let method = request_line.next().unwrap().to_owned();
            let target = request_line.next().unwrap().to_owned();
            let headers = lines.filter_map(|line| line.split_once(':'))
                .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned())).collect::<BTreeMap<_, _>>();
            assert_eq!(headers["host"], "s3.example.test");
            if let Some(length) = headers.get("content-length") {
                let mut payload = vec![0; length.parse().unwrap()];
                connection.read_exact(&mut payload).await.unwrap();
            }
            requests.push(SignedRequest { method, target, headers });
            let response = format!(
                "HTTP/1.1 {status}\r\n{response_headers}Content-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}", body.len(),
            );
            connection.write_all(response.as_bytes()).await.unwrap();
        }
        let [bucket_probe, versioning, lock, lifecycle, ..] = requests.as_slice() else { panic!("missing register probes") };
        bucket_probe.assert_signing_region(sdk_region);
        for request in [versioning, lock, lifecycle] {
            request.assert_signing_region(REGION);
        }
        requests.into_iter().skip(4).collect()
    };
    let exercise = async {
        let (registers, media) = register_spaces(&location, &effects, &aws_scope, &sdk).await.unwrap();
        assert!(registers.namespace().as_str().contains(&format!("{REGION}:{BUCKET}")));
        let key = ObjectKey::new(enrollment).unwrap();
        assert_eq!(registers.get_tagged(&key, &ReadContext::foreground()).await.unwrap().unwrap().0, "register");
        let family = Register::<()>::new(RegisterStore::new(registers), ControlFamily::FenceEnrollment.declaration());
        for suffix in [&[][..], &["ns"][..]] {
            let prefix = family.prefix("c1", suffix).unwrap();
            assert!(family.list_page(&prefix, None, 1).await.unwrap().into_items().is_empty());
        }
        let head = head_key(db);
        media.put_if(&head, Bytes::from_static(b"head"), Condition::Absent).await.unwrap();
        let stale = media.put_if(&head, Bytes::from_static(b"head"), Condition::Matches(Tag("\"stale\"".into()))).await;
        assert!(matches!(stale, Err(RegisterError::Lost)));
        assert_eq!(media.get(annex).await.unwrap().unwrap().0, "annex");
        assert_eq!(media.get(hint).await.unwrap().unwrap().0, "hint");
        assert!(HeadCensus::new(media.clone()).keys().await.unwrap().is_empty());
        media.put_if(hint, Bytes::from_static(b"hint"), Condition::Absent).await.unwrap();
        let verifier = logkeeper_contract::NoneRetired::new(Arc::new(
            logkeeper_net::CaIdentityVerifier::new(authority.trust().root_store()),
        ));
        ViewFollower::provision(media.as_ref(), &scope).await.unwrap();
        let mut directory = ViewFollower::new(scope);
        assert_eq!(directory.refresh(media.as_ref(), &verifier).await.unwrap(), ViewUpdate::Unchanged);
        for epoch in [1u64, 2] {
            let key = NodeKey::generate().unwrap();
            let node = NodeId::new(uuid::Uuid::from_u128(u128::from(epoch))).unwrap();
            let zone = AvailabilityZoneId::parse("eun1-az1").unwrap();
            let subject = IssuableSubject::keeper(node, db.cell.as_str(), zone).unwrap();
            let certificate = authority.issue(
                &key.csr().unwrap(), &subject, SystemTime::now() + timeout * 60,
            ).await.unwrap();
            let signer = logkeeper_net::NodeIdentity::new(
                certificate.chain().to_vec(), key.private_key_der(), authority.trust().root_store(),
            ).unwrap();
            let member = SourceIncarnation { keeper: KeeperId(signer.node().0), incarnation: u128::from(epoch) << 64 };
            let mut changes = ViewChanges { join: vec![member], ..ViewChanges::default() };
            if epoch == 1 {
                changes.open.push(RangeId { bounds: Default::default(), birth: epoch });
            }
            let base = directory.position();
            let signed_ms = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis().try_into().unwrap();
            assert!(directory.propose(media.as_ref(), &signer, &verifier, base, signed_ms, changes).await.unwrap());
            assert_eq!(directory.position().epoch, epoch);
            assert!(directory.current().members.contains(&member));
        }
        let denied_scope = Scope {
            cell: db.cell.clone(),
            pool: PoolId::new(db.pool.domain.clone(), PoolName::new("p2").unwrap()),
        };
        let denied_key = directory_head_key(&denied_scope);
        let read = media.get(&denied_key).await;
        assert!(matches!(read, Err(RegisterError::Failed(_))), "{read:?}");
        let mut unopened = ViewFollower::new(denied_scope);
        assert_eq!(unopened.refresh(media.as_ref(), &verifier).await,
            Err(RegisterError::denied(logkeeper_contract::ObjectOperation::Get, denied_key)));

        assert_eq!(unopened.position(), ViewLink::default());
    };
    let (requests, ()) = tokio::time::timeout(timeout, async { tokio::join!(serve, exercise) }).await.unwrap();
    requests
}

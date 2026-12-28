use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc, time::{Duration, SystemTime}};

use aws_sdk_s3::config::{Credentials, SharedCredentialsProvider};
use bytes::Bytes;
use bijection_object_store::{Condition, Objects, RegisterError, Tag};
use {logkeeper::head_annex_key, logkeeper_proto::locator::{HEAD_ROOT, head_key}};
use logkeeper_contract::{ClusterId, GroupId, LogId, LogRef, OwnerGroup, ScopeId};
use rtdb_blob::{ObjectKey, ReadContext};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_records::records::ControlFamily;
use rtdb_identity::{NodeIdentity, UrnSubjectCodec, local::LocalAuthority};
use rtdb_identity_records::{ClientDomain, NodeSubject, PoolAddress};
use rtdb_log::scoped_head::{EvidenceKind, HeadCensus, LastHead, ScopedHeadRegisters, delete_evidence};
use rtdb_net::{Acceptance, MemoryNetwork, NetAddress, Network};
use rtdb_outbound::{AwsHttpClient, HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors};
use rtdb_store::register::{Register, RegisterStore};
use rtdb_domain::{names::NodeId, placement::{DbRef, PoolId, Scope}};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::{RegistersBucket, controls, log_objects};

const BUCKET: &str = "cell.registers";
const LOG: &str = "cell.log";
const REGION: &str = "eu-north-1";
const ORIGIN: &str = "https://s3.example.test";
const LIST: &str = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
/// The digest of the evidence that the fixture's bucket lists.
const LISTED: &str = "0000000000000000000000000000000000000000000000000000000000000001";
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
    fn assert_object(&self, method: &str, bucket: &str, key: &str) {
        assert_eq!(self.method, method);
        assert_eq!(self.target.split('?').next().unwrap(), format!("/{bucket}/{key}"));
    }

    fn assert_list(&self, bucket: &str, prefix: &str) {
        assert_eq!(self.method, "GET");
        let (path, query) = self.target.split_once('?').unwrap();
        assert_eq!(path.trim_end_matches('/'), format!("/{bucket}"));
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

/// The database whose log is [`fixture_log`].
fn fixture_database() -> DbRef {
    let pool = PoolId::new("d1".to_owned().try_into().unwrap(), "p1".to_owned().try_into().unwrap());
    Scope { cell: "c1".to_owned().try_into().unwrap(), pool }.db(uuid::Uuid::from_u128(1))
}

fn evidence_directory() -> String { format!("registers/rtdb/keepers/d1/{}/evidence/", fixture_database().db) }

fn fixture_log() -> LogRef {
    LogRef {
        cluster: ClusterId::new("c1").unwrap(),
        owner: GroupId::new(ScopeId::new("d1").unwrap(), OwnerGroup::new("p1").unwrap()),
        log: LogId(1),
    }
}

#[tokio::test]
async fn s3_registers_and_logkeeper_use_buckets_of_their_own() {
    let log_ref = fixture_log();
    let head = head_key(&log_ref);
    let cursor = head_annex_key(&log_ref, "retirement-after");
    let hint = zone_root("c1");
    let names = ControlFamily::NameIndex.declaration();
    let name = names.key("c1", &["ns", "ledger", "database"]).unwrap();
    let requests = capture(&log_ref, &cursor, &hint, name.as_str()).await;
    for request in &requests {
        request.assert_signing_region(REGION);
    }
    let [
        register_read, list_family, list_namespace, head_create, stale_swap, cursor_read, hint_read, census,
        hint_write, missing_bucket, denied_head, evidence_create, evidence_read, evidence_list, evidence_delete,
    ] = <[SignedRequest; 15]>::try_from(requests).ok().unwrap();
    let register_key = format!("registers/{}", name.as_str());
    register_read.assert_object("GET", BUCKET, &register_key);
    let facts = rtdb_iam::Facts {
        registers: format!("arn:aws:s3:::{BUCKET}"),
        log_registers: format!("arn:aws:s3:::{LOG}"),
        cell: "c1".to_owned().try_into().unwrap(),
        pool: None,
        domain: "d1".to_owned().try_into().unwrap(),
        node_roles: "arn:aws:iam::123456789012:role/rtdb.c1.*.node".into(),
        control_role: "arn:aws:iam::123456789012:role/rtdb.c1.control".into(),
        key_home: rtdb_iam::KeyHomeFacts {
            key_buckets: Vec::new(), log_key_buckets: Vec::new(), domain_keys: Vec::new(), key_workers: Vec::new(),
            key_control: Vec::new(), partner_nodes: Vec::new(), partners: Vec::new(),
        },
        witness: rtdb_iam::WitnessFacts {
            tables: ["serving".into(), "replica".into()], home_role: "arn:aws:iam::123456789012:role/rtdb.c1.*.node".into(),
            member_conditions: None, member_role: None, partner_controls: Vec::new(), partner_nodes: Vec::new(),
        },
    };
    let policy = rtdb_iam::concrete(rtdb_iam::Policy::Registers(rtdb_iam::Root::Cell), &facts).unwrap();
    let control = policy["control"].as_array().unwrap();
    for (sid, key) in [
        ("ControlCellCreateRead", format!("{}/registers/rtdb/cell/c1/cell-create/*", facts.registers)),
        ("ControlHeadCensusRead", format!("{}/head/*", facts.log_registers)),
        ("ControlDestroyedStoresRead", format!("{}/head-annex/d1/destroyed-stores/*", facts.log_registers)),
        ("ControlDestroyedStoresWrite", format!("{}/head-annex/d1/destroyed-stores/*", facts.log_registers)),
        ("ControlKeeperEvidence", format!("{}/registers/rtdb/keepers/*/evidence/*", facts.registers)),
        ("ControlKeeperEvidenceDelete", format!("{}/registers/rtdb/keepers/*/evidence/*", facts.registers)),
    ] {
        let statement = control.iter().find(|statement| statement["Sid"] == sid).unwrap();
        assert_eq!(statement["Resource"], serde_json::json!([key]));
    }
    list_family.assert_list(BUCKET, &format!("registers/rtdb/cell/c1/cell-create/rtdb-cell-records/name-index/"));
    list_namespace.assert_list(BUCKET, &format!("registers/rtdb/cell/c1/cell-create/rtdb-cell-records/name-index/ns/"));
    head_create.assert_object("PUT", LOG, &head);
    assert_eq!(head_create.headers["if-none-match"], "*");
    assert!(!head_create.headers.contains_key("if-match"));
    stale_swap.assert_object("PUT", LOG, &head);
    assert_eq!(stale_swap.headers["if-match"], "\"stale\"");
    assert!(!stale_swap.headers.contains_key("if-none-match"));
    cursor_read.assert_object("GET", LOG, &cursor);
    hint_read.assert_object("GET", LOG, &hint);
    census.assert_list(LOG, HEAD_ROOT);
    hint_write.assert_object("PUT", LOG, &hint);
    assert_eq!(hint_write.headers["if-none-match"], "*");
    let other = head_key(&LogRef { log: LogId(2), ..log_ref.clone() });
    missing_bucket.assert_object("GET", LOG, &other);
    denied_head.assert_object("GET", LOG, &other);
    use logkeeper::{ClientRights, ClientStores, KeyCopy, client_statements, statements_json};
    use logkeeper_proto::locator::Part;

    let scope = ScopeId::new(facts.domain.as_str()).unwrap();
    let stores = ClientStores {
        partition: "aws", registers: LOG, cluster: Part::Id(&log_ref.cluster), scope: Part::Id(&scope),
        primary: KeyCopy { bucket: "log-keys", kms_key: None },
        secondary: KeyCopy { bucket: "log-keys-replica", kms_key: None },
    };
    for (rights, writes) in [(ClientRights::Writer, true), (ClientRights::Reader, false)] {
        let statements = statements_json(&client_statements(rights, &stores));
        let policy: Vec<serde_json::Value> = serde_json::from_str(&statements).unwrap();
        let allows = |action: &str, key: &str| policy.iter().any(|statement| {
            statement["Effect"] == "Allow" && statement["Action"] == serde_json::json!([action])
                && statement["Resource"].as_array().unwrap().iter().any(|resource| {
                    format!("{}/{key}", facts.log_registers).starts_with(resource.as_str().unwrap().trim_end_matches('*'))
                })
        });
        for key in [&head, &cursor] {
            assert!(allows("s3:GetObject", key));
            assert_eq!(allows("s3:PutObject", key), writes);
            assert!(!allows("s3:DeleteObject", key));
            let foreign = key.replace("/d1/", "/d12/");
            assert!(!allows("s3:GetObject", &foreign) && !allows("s3:PutObject", &foreign));
        }
        assert!(allows("s3:GetObject", &hint) && !allows("s3:PutObject", &hint));
        assert!(!allows("s3:GetObject", &zone_root("c12")));
        assert!(!statements.contains(&facts.registers));
    }
    let digest = EvidenceKind::Terminal.digest(b"order").bytes().iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    let evidence = format!("{}{digest}", evidence_directory());
    evidence_create.assert_object("PUT", BUCKET, &evidence);
    assert_eq!(evidence_create.headers["if-none-match"], "*");
    assert!(!evidence_create.headers.contains_key("if-match"));
    evidence_read.assert_object("GET", BUCKET, &evidence);
    evidence_list.assert_list(BUCKET, &evidence_directory());
    evidence_delete.assert_object("DELETE", BUCKET, &format!("{}{LISTED}", evidence_directory()));
    assert_eq!(evidence_delete.headers["if-match"], "\"kept\"");
    assert!(head.starts_with("head/d1/"));
    assert!(cursor.starts_with("head-annex/d1/"));
    assert!(hint.starts_with("hint/c1/"));
}

/// The zone trie root a node's refresh reads first; a member lookup reads no keeper presence.
fn zone_root(cell: &str) -> String {
    logkeeper_proto::locator::hint_members_key(cell, &logkeeper_contract::Zone::new("euw1-az1").unwrap(), logkeeper_proto::HintBucket::ROOT)
}

async fn capture(log_ref: &LogRef, cursor: &str, hint: &str, name_key: &str) -> Vec<SignedRequest> {
    let timeout = Duration::from_secs(10);
    let effects = rtdb_effects::system::effects();
    let authority = LocalAuthority::serving(rtdb_effects::system::entropy().as_ref(),
        Arc::clone(effects.wall()), timeout * 60, UrnSubjectCodec::logkeeper(),
        ClientDomain::new("example.test").unwrap(),
    ).unwrap();
    let subject = NodeSubject::member(
        NodeId::new(uuid::Uuid::new_v4()).unwrap(),
        PoolAddress::new("c1", "s3").unwrap(),
    );
    let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(subject), authority.trust(), SystemTime::now()).await.unwrap();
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
    let aws_scope = rtdb_outbound::AwsScope::new(http.clone(), REGION.to_owned(), credentials.clone());
    let sdk = aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(REGION.to_owned()))
        .credentials_provider(credentials)
        .endpoint_url(ORIGIN)
        .http_client(http.clone())
        .build();
    let [location, log] = [BUCKET, LOG].map(|bucket| RegistersBucket { bucket: bucket.into() });

    let evidence_listing = format!(
        "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>{}{LISTED}</Key>\
         <LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>&quot;kept&quot;</ETag><Size>1</Size></Contents></ListBucketResult>",
        evidence_directory(),
    );
    let serve = async {
        let mut connection = listener.accept().await.unwrap().secure_server(&acceptance, timeout).await.unwrap();
        let replies = [
            ("200 OK", "", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"),
            ("200 OK", "", "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"),
            ("200 OK", "", LIFECYCLE),
            ("200 OK", "etag: \"fixture\"\r\n", "register"),
            ("200 OK", "", LIST),
            ("200 OK", "", LIST),
            ("200 OK", "etag: \"fixture\"\r\n", ""),
            ("412 Precondition Failed", "", "<Error><Code>PreconditionFailed</Code></Error>"),
            ("200 OK", "etag: \"fixture\"\r\n", "cursor"),
            ("200 OK", "etag: \"fixture\"\r\n", "hint"),
            ("200 OK", "", LIST),
            ("200 OK", "etag: \"fixture\"\r\n", ""),
            ("404 Not Found", "", "<Error><Code>NoSuchBucket</Code></Error>"),
            ("403 Forbidden", "", "<Error><Code>AccessDenied</Code></Error>"),
            ("200 OK", "etag: \"kept\"\r\n", ""),
            ("404 Not Found", "", "<Error><Code>NoSuchKey</Code></Error>"),
            ("200 OK", "", evidence_listing.as_str()),
            ("204 No Content", "", ""),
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
        let [versioning, lock, lifecycle, ..] = requests.as_slice() else { panic!("missing register probes") };
        for request in [versioning, lock, lifecycle] {
            request.assert_signing_region(REGION);
        }
        requests.into_iter().skip(3).collect()
    };
    let exercise = async {
        let registers = controls(&location, &effects, &aws_scope, sdk.endpoint_url()).await.unwrap();
        let media = log_objects(&log, &sdk, &effects);
        assert!(registers.namespace().as_str().contains(&format!("{REGION}:{BUCKET}")));
        let key = ObjectKey::new(name_key).unwrap();
        assert_eq!(registers.get_tagged(&key, &ReadContext::foreground()).await.unwrap().unwrap().0, "register");
        let family = Register::<()>::new(RegisterStore::new(registers.clone()), ControlFamily::NameIndex.declaration());
        for suffix in [&[][..], &["ns"][..]] {
            let prefix = family.prefix("c1", suffix).unwrap();
            assert!(family.list_page(&prefix, None, 1).await.unwrap().into_items().is_empty());
        }
        let head = head_key(log_ref);
        media.put_if(&head, Bytes::from_static(b"head"), Condition::Absent).await.unwrap();
        let stale = media.put_if(&head, Bytes::from_static(b"head"), Condition::Matches(Tag("\"stale\"".into()))).await;
        assert!(matches!(stale, Err(RegisterError::Lost)));
        assert_eq!(media.get(cursor).await.unwrap().unwrap().0, "cursor");
        assert_eq!(media.get(hint).await.unwrap().unwrap().0, "hint");
        assert!(HeadCensus::new(media.clone()).keys().await.unwrap().is_empty());
        media.put_if(hint, Bytes::from_static(b"hint"), Condition::Absent).await.unwrap();
        let other = head_key(&LogRef { log: LogId(2), ..log_ref.clone() });
        let read = media.get(&other).await;
        assert!(matches!(read, Err(RegisterError::Failed(_))), "{read:?}");
        assert_eq!(media.get(&other).await, Err(RegisterError::denied(bijection_object_store::ObjectOperation::Get, other.clone())));

        let evidence = ScopedHeadRegisters::new(log_objects(&location, &sdk, &effects));
        let database = fixture_database();
        let digest = evidence.keep_evidence(&database, EvidenceKind::Terminal, Bytes::from_static(b"order")).await.unwrap();
        evidence.evidence(&database, EvidenceKind::Terminal, digest).await.unwrap_err();
        delete_evidence(&registers, &database, LastHead::Unborn).await.unwrap();
    };
    let (requests, ()) = tokio::time::timeout(timeout, async { tokio::join!(serve, exercise) }).await.unwrap();
    requests
}

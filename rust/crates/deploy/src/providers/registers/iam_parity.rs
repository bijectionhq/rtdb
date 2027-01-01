use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc, time::Duration};

use aws_sdk_s3::config::{Credentials, SharedCredentialsProvider};
use rtdb_unit_contract::ObjectKey;
use rtdb_blob::ReadContext;
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_records::records::ControlFamily;
use rtdb_identity::{NodeIdentity, UrnSubjectCodec, local::LocalAuthority};
use rtdb_identity_records::{ClientDomain, NodeSubject, PoolAddress};
use rtdb_net::{Acceptance, MemoryNetwork, NetAddress, Network};
use rtdb_outbound::{AwsHttpClient, HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors};
use rtdb_store::register::{Register, RegisterStore};
use rtdb_domain::names::NodeId;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::{RegistersBucket, controls};

const BUCKET: &str = "cell.registers";
const LOG: &str = "cell.log";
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

#[tokio::test]
async fn control_requests_stay_in_the_cell_bucket() {
    let names = ControlFamily::NameIndex.declaration();
    let name = names.key("c1", &["ns", "ledger", "database"]).unwrap();
    let requests = capture(name.as_str()).await;
    for request in &requests {
        request.assert_signing_region(REGION);
    }
    let [register_read, list_family, list_namespace] = <[SignedRequest; 3]>::try_from(requests).ok().unwrap();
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
    let statement = control.iter().find(|statement| statement["Sid"] == "ControlCellCreateRead").unwrap();
    let key = format!("{}/registers/rtdb/cell/c1/cell-create/*", facts.registers);
    assert_eq!(statement["Resource"], serde_json::json!([key]));
    list_family.assert_list(BUCKET, &format!("registers/rtdb/cell/c1/cell-create/rtdb-cell-records/name-index/"));
    list_namespace.assert_list(BUCKET, &format!("registers/rtdb/cell/c1/cell-create/rtdb-cell-records/name-index/ns/"));
}

async fn capture(name_key: &str) -> Vec<SignedRequest> {
    let timeout = Duration::from_secs(10);
    let effects = rtdb_effects::system::effects();
    let authority = LocalAuthority::serving(rtdb_effects::system::entropy().as_ref(),
        Arc::clone(effects.wall()), timeout * 60, UrnSubjectCodec::rtdb(),
        ClientDomain::new("example.test").unwrap(),
    ).unwrap();
    let subject = NodeSubject::member(
        NodeId::new(uuid::Uuid::new_v4()).unwrap(),
        PoolAddress::new("c1", "s3").unwrap(),
    );
    let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(subject), authority.trust(), effects.wall().now().to_system_time().unwrap()).await.unwrap();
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
    let location = RegistersBucket { bucket: BUCKET.into() };
    let serve = async {
        let mut connection = listener.accept().await.unwrap().secure_server(&acceptance, timeout).await.unwrap();
        let replies = [
            ("200 OK", "", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"),
            ("200 OK", "", "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"),
            ("200 OK", "", LIFECYCLE),
            ("200 OK", "etag: \"fixture\"\r\n", "register"),
            ("200 OK", "", LIST),
            ("200 OK", "", LIST),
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
        assert!(registers.namespace().as_str().contains(&format!("{REGION}:{BUCKET}")));
        let key = ObjectKey::new(name_key).unwrap();
        assert_eq!(registers.get_tagged(&key, &ReadContext::foreground()).await.unwrap().unwrap().0, "register");
        let family = Register::<()>::new(RegisterStore::new(registers.clone()), ControlFamily::NameIndex.declaration());
        for suffix in [&[][..], &["ns"][..]] {
            let prefix = family.prefix("c1", suffix).unwrap();
            assert!(family.list_page(&prefix, None, 1).await.unwrap().into_items().is_empty());
        }
    };
    let (requests, ()) = tokio::time::timeout(timeout, async { tokio::join!(serve, exercise) }).await.unwrap();
    requests
}

//! AWS adapters: the private CA behind the issuance function, and the node's
//! client for the function URL.
//!
//! The CA is an AWS Private CA in short-lived mode, one per cell plus one in
//! region scope, under one regional root. The function signs with the
//! `BlankEndEntityCertificate_APIPassthrough` template, so the CSR's own
//! names are ignored and the function's are the only ones issued.
#![forbid(unsafe_code)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use aws_sdk_acmpca::{
    error::ProvideErrorMetadata,
    primitives::Blob,
    types::{
        ApiPassthrough, Asn1Subject, ExtendedKeyUsage, ExtendedKeyUsageType, Extensions,
        GeneralName, KeyUsage, SigningAlgorithm, Validity, ValidityPeriodType,
    },
};
use rtdb_value::{error::{Anomaly, Code, Result}};
use rtdb_domain::{names::DomainName};
use rustls::pki_types::CertificateDer;

use bijection_effects::{Monotonic, WallClock};
use rtdb_outbound::{HttpClient, Infrastructure, NonZeroTimeout};
use rtdb_identity::{Certificate, IdentityPort, NodeKey, Trust, Usage, issuance::{CertificateAuthority, IssuableSubject}};
use rtdb_identity_records::{Certified, ClientDomain, PoolAddress, SubjectCodec};

pub mod accounts;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod aws_step;
pub mod issuance;
pub mod errors;
pub mod network;
pub mod registers;
use issuance::{Request, Response};

const TEMPLATE: &str = "arn:aws:acm-pca:::template/BlankEndEntityCertificate_APIPassthrough/V1";

fn unavailable(code: Code, error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(code, error.to_string())
}

fn signing_time(wall: &dyn WallClock, code: Code) -> Result<SystemTime> {
    wall.now().to_system_time().filter(|now| *now >= UNIX_EPOCH)
        .ok_or_else(|| unavailable(code, "The AWS signing clock is outside its supported range"))
}

/// Reads the pool's current create-only storage-domain binding at issuance time.
#[async_trait]
pub trait PoolDomainSource: Send + Sync {
    async fn current(&self, pool: &PoolAddress) -> Result<Option<DomainName>>;
}

/// One cell's AWS Private CA, called by the issuance function.
pub struct PrivateCa {
    client: aws_sdk_acmpca::Client,
    authority_arn: String,
    codec: Arc<dyn SubjectCodec>,
    /// The domain a data pool's certificates also name their pool's client hostname under, when the cell serves
    /// clients: a node presents its own identity to its clients.
    clients: Option<ClientDomain>,
    domain: DomainName,
    bindings: Arc<dyn PoolDomainSource>,
    clock: Arc<dyn Monotonic>,
}

impl PrivateCa {
    pub fn new(
        client: aws_sdk_acmpca::Client, authority_arn: impl rtdb_value::error::Wording, codec: Arc<dyn SubjectCodec>,
        clients: Option<ClientDomain>, domain: DomainName, bindings: Arc<dyn PoolDomainSource>, clock: Arc<dyn Monotonic>,
    ) -> Self {
        Self {
            client,
            authority_arn: authority_arn.worded(),
            codec,
            clients,
            domain,
            bindings,
            clock,
        }
    }
}

/// The names a certificate carries after the issuer has checked the data pool's durable binding.
async fn alternative_names(
    codec: &dyn SubjectCodec, clients: Option<&ClientDomain>, expected: &DomainName,
    bindings: &dyn PoolDomainSource, identity: &IssuableSubject,
) -> Result<Vec<GeneralName>> {
    let Some(mut subject) = identity.process().cloned() else {
        return Ok(identity.uris(codec).into_iter()
            .map(|uri| GeneralName::builder().uniform_resource_identifier(uri).build()).collect());
    };
    if subject.scope.is_data() {
        let bound = bindings.current(&subject.scope).await?
            .filter(|bound| bound == expected)
            .ok_or_else(|| Anomaly::from_code(rtdb_identity::errors::ISSUANCE_REFUSED, "The data pool is not bound to the issuer's storage domain"))?;
        subject = subject.with_domain(bound)?;
    }
    Ok(codec.encode(&subject)
        .into_iter()
        .map(|uri| GeneralName::builder().uniform_resource_identifier(uri).build())
        .chain(clients.and_then(|clients| clients.hostname(&subject.scope))
            .map(|host| GeneralName::builder().dns_name(host).build()))
        .collect())
}

fn build_ca_extensions(identity: &IssuableSubject) -> aws_sdk_acmpca::types::builders::ExtensionsBuilder {
    let mut extensions = Extensions::builder()
        .extended_key_usage(
            ExtendedKeyUsage::builder()
                .extended_key_usage_type(ExtendedKeyUsageType::ClientAuth)
                .build(),
        )
        .key_usage(KeyUsage::builder().digital_signature(true).build());
    if identity.process().is_some() {
        extensions = extensions.extended_key_usage(
            ExtendedKeyUsage::builder().extended_key_usage_type(ExtendedKeyUsageType::ServerAuth).build(),
        );
    }
    extensions
}

/// Asks once for the certificate. `None` while the CA still works on the request.
async fn issued_certificate(
    client: &aws_sdk_acmpca::Client, authority_arn: &str, certificate_arn: &str,
) -> Result<Option<Certificate>> {
    let reply = client.get_certificate()
        .certificate_authority_arn(authority_arn)
        .certificate_arn(certificate_arn)
        .send().await;
    let in_progress = reply.as_ref().is_err_and(|error| error.code() == Some("RequestInProgressException"));
    aws_step::issued_or_pending(reply, in_progress)
        .map_err(|error| unavailable(crate::errors::PRIVATE_CA, error))?
        .map(|output| certificate_from_parts(output.certificate(), output.certificate_chain()))
        .transpose()
}

async fn await_next_look(clock: &dyn Monotonic) {
    clock.sleep(Duration::from_millis(250)).await;
}

async fn await_issued_certificate(
    client: &aws_sdk_acmpca::Client,
    authority_arn: &str,
    certificate_arn: &str,
    clock: &dyn Monotonic,
) -> Result<Certificate> {
    for _ in 0..20 {
        if let Some(certificate) = issued_certificate(client, authority_arn, certificate_arn).await? {
            return Ok(certificate);
        }
        await_next_look(clock).await;
    }
    Err(unavailable(crate::errors::PRIVATE_CA, "the certificate was not issued in time"))
}

#[async_trait]
impl CertificateAuthority for PrivateCa {
    async fn issue(&self, csr: &[u8], identity: &IssuableSubject, not_after: SystemTime) -> Result<Certificate> {
        let seconds = not_after
            .duration_since(UNIX_EPOCH)
            .map_err(|_| unavailable(crate::errors::PRIVATE_CA, "validity precedes 1970"))?
            .as_secs();
        let seconds = i64::try_from(seconds)
            .map_err(|_| unavailable(crate::errors::PRIVATE_CA, "Validity exceeds the Private CA timestamp range"))?;
        let validity = Validity::builder()
            .r#type(ValidityPeriodType::Absolute)
            .value(seconds)
            .build()
            .map_err(|error| unavailable(crate::errors::PRIVATE_CA, error))?;
        let mut extensions = build_ca_extensions(identity);
        for name in alternative_names(self.codec.as_ref(), self.clients.as_ref(), &self.domain, self.bindings.as_ref(), identity).await? {
            extensions = extensions.subject_alternative_names(name);
        }
        let passthrough = ApiPassthrough::builder()
            .extensions(extensions.build())
            .subject(Asn1Subject::builder().common_name(identity.common_name()).build())
            .build();
        let issued = self
            .client
            .issue_certificate()
            .certificate_authority_arn(&self.authority_arn)
            .csr(Blob::new(rtdb_net::tls::pem::encode("CERTIFICATE REQUEST", csr).into_bytes()))
            .signing_algorithm(SigningAlgorithm::Sha256Withecdsa)
            .template_arn(TEMPLATE)
            .validity(validity)
            .api_passthrough(passthrough)
            .send()
            .await
            .map_err(|error| unavailable(crate::errors::PRIVATE_CA, error))?;
        let certificate_arn = issued
            .certificate_arn()
            .ok_or_else(|| unavailable(crate::errors::PRIVATE_CA, "no certificate ARN"))?
            .to_owned();
        await_issued_certificate(&self.client, &self.authority_arn, &certificate_arn, self.clock.as_ref()).await
    }
}

fn certificate_from_parts(leaf: Option<&str>, chain: Option<&str>) -> Result<Certificate> {
    let written = |part: &&str| !part.trim().is_empty();
    let (leaf, chain) = aws_step::cert_parts(leaf.filter(written), chain.filter(written)).map_err(missing_part)?;
    Certificate::from_pem(format!("{leaf}\n{chain}").as_bytes())
}

fn missing_part(part: aws_step::MissingPart) -> Anomaly {
    match part {
        aws_step::MissingPart::Leaf => unavailable(crate::errors::PRIVATE_CA_MISSING_LEAF, "Missing leaf certificate"),
        aws_step::MissingPart::Chain => unavailable(crate::errors::PRIVATE_CA_MISSING_CHAIN, "Missing issuer certificate chain"),
    }
}

/// The node's port: posts a CSR to the issuance function URL, signed with
/// the task role's credentials so the function learns the caller's role.
pub struct FunctionUrlPort {
    url: url::Url,
    region: String,
    credentials: SharedCredentialsProvider,
    http: HttpClient<Infrastructure>,
    trust: Trust,
    wall: Arc<dyn WallClock>,
}

impl FunctionUrlPort {
    pub fn new(
        url: &str,
        region: impl Into<String>,
        credentials: SharedCredentialsProvider,
        trust: Trust,
        wall: Arc<dyn WallClock>,
        http: HttpClient<Infrastructure>,
    ) -> Result<Self> {
        let url = url::Url::parse(url).map_err(|error| unavailable(crate::errors::ISSUANCE, error))?;
        if !crate::aws_step::function_url_valid(
            url.scheme() == "https",
            url.host_str().is_some(),
            url.fragment().is_some(),
            !url.username().is_empty(),
            url.password().is_some(),
        ) {
            return Err(unavailable(crate::errors::ISSUANCE, "Issuance requires an HTTPS URL without userinfo or a fragment"));
        }
        Ok(Self { url, region: region.into(), credentials, http, trust, wall })
    }

    async fn request(&self, key: &NodeKey) -> Result<Certificate> {
        use crate::aws_step::{FunctionResponseAction, function_response_action};
        let body = serde_json::to_vec(&Request::new(&key.csr()?))
            .map_err(|error| unavailable(crate::errors::ISSUANCE, error))?;
        let now = signing_time(self.wall.as_ref(), crate::errors::ISSUANCE)?;
        let request = signed_post(&self.credentials, &self.region, "lambda", self.url.as_str(),
            "application/json", now, body.into()).await?;
        let response = self.http.send(request, NonZeroTimeout::from_secs(30)?,
            const { std::num::NonZeroUsize::new(1 << 20).unwrap() }).await
            .map_err(|error| unavailable(crate::errors::ISSUANCE, error))?;
        let status = response.status();
        let bytes = response.into_body();
        match function_response_action(status.as_u16()) {
            FunctionResponseAction::Refused => {
                Err(Anomaly::from_code(rtdb_identity::errors::ISSUANCE_REFUSED, String::from_utf8_lossy(&bytes).into_owned()))
            }
            FunctionResponseAction::Unavailable => Err(unavailable(crate::errors::ISSUANCE, status)),
            FunctionResponseAction::Success => serde_json::from_slice::<Response>(&bytes)
                .map_err(|error| unavailable(crate::errors::ISSUANCE, error))?
                .certificate(),
        }
    }
}

async fn signed_post(
    credentials: &SharedCredentialsProvider, region: &str, service: &str, url: &str,
    content_type: &str, now: SystemTime, body: bytes::Bytes,
) -> Result<http::Request<bytes::Bytes>> {
    let credentials = credentials.provide_credentials().await.map_err(|error| unavailable(crate::errors::ISSUANCE, error))?;
    let mut request = http::Request::post(url).header(http::header::CONTENT_TYPE, content_type).body(body)
        .map_err(|error| unavailable(crate::errors::ISSUANCE, error))?;
    bijection_outbound::aws::sigv4(&mut request, &credentials, service, region, now)
        .map_err(|error| unavailable(crate::errors::ISSUANCE, error))?;
    Ok(request)
}

#[async_trait]
impl IdentityPort for FunctionUrlPort {
    async fn obtain(&self, key: &NodeKey) -> Result<Certificate> {
        self.request(key).await
    }

    async fn renew(&self, key: &NodeKey) -> Result<Certificate> {
        self.request(key).await
    }

    fn verify(&self, chain: &[CertificateDer<'_>], now: SystemTime) -> Result<Certified> {
        self.trust.verify(chain, now, Usage::Client)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_ca_answer_names_the_part_it_lacks() {
        use super::{certificate_from_parts, errors};
        let code = |leaf, chain| certificate_from_parts(leaf, chain).unwrap_err().code;
        assert_eq!(code(None, None), errors::PRIVATE_CA_MISSING_LEAF);
        assert_eq!(code(Some(" \n"), Some("chain")), errors::PRIVATE_CA_MISSING_LEAF);
        assert_eq!(code(Some("leaf"), Some(" ")), errors::PRIVATE_CA_MISSING_CHAIN);
        assert_eq!(code(Some("leaf"), None), errors::PRIVATE_CA_MISSING_CHAIN);
    }

    #[test]
    fn only_a_request_in_progress_is_looked_at_again() {
        use super::aws_step::issued_or_pending;
        assert_eq!(issued_or_pending::<_, u8>(Ok(7), false), Ok(Some(7)));
        assert_eq!(issued_or_pending::<u8, _>(Err(1), true), Ok(None));
        assert_eq!(issued_or_pending::<u8, _>(Err(1), false), Err(1));
    }

    use super::*;
    use rtdb_identity_records::NodeSubject;

    #[tokio::test]
    async fn issuance_posts_its_signed_request_over_pinned_https() {
        use std::time::Duration;
        use aws_credential_types::Credentials;
        use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
        use rtdb_net::{Acceptance, NetAddress, Network, TcpNetwork};
        use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_key = KeyPair::generate().unwrap();
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);
        let key = KeyPair::generate().unwrap();
        let leaf = CertificateParams::new(vec!["127.0.0.1".into()]).unwrap().signed_by(&key, &issuer).unwrap();
        let server_config = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions().unwrap().with_no_client_auth()
            .with_single_cert(vec![leaf.der().clone()], PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()))).unwrap();
        let acceptance = Acceptance::Tls(Arc::new(server_config));
        let network = Arc::new(TcpNetwork::new(rtdb_effects::system::monotonic()));
        let mut listener = network.bind(NetAddress::Tcp("127.0.0.1:0".parse().unwrap())).await.unwrap();
        let url = format!("https://{}/issue", listener.local_addr());
        let anchors = rtdb_outbound::TrustAnchors::new(vec![ca.der().as_ref().to_vec()]).unwrap();
        let endpoint = rtdb_outbound::InfrastructureEndpoint::new(&url, Some(anchors)).unwrap();
        let http = HttpClient::new(Infrastructure::new(network, vec![endpoint], None).unwrap(),
            rtdb_budget::memory::MemoryBudget::new(1 << 20));
        let trust = Trust::new(&[ca.der().clone()], Arc::new(rtdb_identity::UrnSubjectCodec::rtdb())).unwrap();
        let creds = SharedCredentialsProvider::new(Credentials::new("access", "secret", Some("session".into()), None, "test"));
        let port = FunctionUrlPort::new(&url, "us-east-1", creds, trust, rtdb_effects::system::wall(), http).unwrap();
        let server = async {
            let mut stream = listener.accept().await.unwrap().secure_server(&acceptance, Duration::from_secs(5)).await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") { head.push(stream.read_u8().await.unwrap()); }
            let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
            assert!(head.starts_with("post /issue http/1.1\r\n"));
            assert!(head.contains("authorization: aws4-hmac-sha256 credential=access/"));
            assert!(head.contains("x-amz-security-token: session\r\n"));
            assert!(head.contains("x-amz-content-sha256: "));
            let length = head.lines().find_map(|line| line.strip_prefix("content-length: ")).unwrap().parse().unwrap();
            stream.read_exact(&mut vec![0; length]).await.unwrap();
            stream.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 6\r\nConnection: close\r\n\r\ndenied").await.unwrap();
        };
        let node_key = NodeKey::generate(rtdb_effects::system::entropy().as_ref()).unwrap();
        let (response, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(port.obtain(&node_key), server)
        }).await.unwrap();
        assert_eq!(response.err().unwrap().code, rtdb_identity::errors::ISSUANCE_REFUSED);
    }

    #[test]
    fn aws_signing_refuses_a_clock_before_the_unix_epoch() {
        struct BeforeEpoch;

        impl WallClock for BeforeEpoch {
            fn now(&self) -> bijection_effects::WallTime {
                bijection_effects::WallTime::from_micros(-1)
            }
        }

        assert_eq!(signing_time(&BeforeEpoch, crate::errors::ISSUANCE).unwrap_err().code, crate::errors::ISSUANCE);
    }

    #[test]
    fn private_ca_refuses_a_missing_certificate_part() {
        for missing in [None, Some(" ")] {
            let leaf = certificate_from_parts(missing, Some("issuer")).unwrap_err();
            assert_eq!(leaf.code.name, "rtdb.identity/private-ca-missing-leaf");
            let chain = certificate_from_parts(Some("leaf"), missing).unwrap_err();
            assert_eq!(chain.code.name, "rtdb.identity/private-ca-missing-chain");
        }
    }

    struct TestPoolDomains(std::sync::Mutex<Result<Option<DomainName>>>);

    #[async_trait]
    impl PoolDomainSource for TestPoolDomains {
        async fn current(&self, pool: &PoolAddress) -> Result<Option<DomainName>> {
            assert_eq!(pool.pool(), "orders");
            self.0.lock().unwrap().clone()
        }
    }

    #[tokio::test]
    async fn the_private_ca_uses_the_configured_codec_for_pool_and_domain_sans() {
        use rtdb_identity::UrnSubjectCodec;

        let clients = ClientDomain::new("cell.example.com").unwrap();
        let node = rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(1)).unwrap();
        let scope = PoolAddress::new("cell", "orders").unwrap();
        let domain = DomainName::try_from("storage-main".to_owned()).unwrap();
        let bindings = TestPoolDomains(std::sync::Mutex::new(Ok(Some(domain.clone()))));

        let codec = UrnSubjectCodec::rtdb();
        let member = NodeSubject::member(node, scope.clone());
        let follower = NodeSubject::follower(node, scope.clone()).unwrap();
        for (subject, clients, dns) in [
            (member, Some(&clients), Some("orders.cell.example.com")),
            (follower, None, None),
        ] {
            let task = IssuableSubject::task(subject.clone()).unwrap();
            let names = alternative_names(&codec, clients, &domain, &bindings, &task).await.unwrap();
            assert_eq!(names.iter().filter_map(GeneralName::dns_name).collect::<Vec<_>>(), dns.into_iter().collect::<Vec<_>>());
            let mut uris = names.iter().filter_map(GeneralName::uniform_resource_identifier);
            let bound = subject.with_domain(domain.clone()).unwrap();
            assert_eq!(uris.clone().collect::<Vec<_>>(), codec.encode(&bound));
            assert_eq!(codec.decode(&mut uris).unwrap(), bound);
        }

        for pool in [rtdb_identity_records::CONTROL_POOL, rtdb_identity_records::INGRESS_POOL] {
            let subject = NodeSubject::member(node, PoolAddress::new("cell", pool).unwrap());
            let task = IssuableSubject::task(subject.clone()).unwrap();
            let names = alternative_names(&codec, Some(&clients), &domain, &bindings, &task).await.unwrap();
            let mut uris = names.iter().filter_map(GeneralName::uniform_resource_identifier);
            assert_eq!(uris.clone().count(), 3);
            assert_eq!(uris.clone().collect::<Vec<_>>(), codec.encode(&subject));
            assert_eq!(codec.decode(&mut uris).unwrap(), subject);
        }
    }

    #[tokio::test]
    async fn issuance_rechecks_the_domain_and_refuses_missing_foreign_or_unavailable_bindings() {
        let codec = rtdb_identity::UrnSubjectCodec::rtdb();
        let node = rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(1)).unwrap();
        let subject = IssuableSubject::task(NodeSubject::member(node, PoolAddress::new("cell", "orders").unwrap())).unwrap();
        let domain = DomainName::try_from("storage-main".to_owned()).unwrap();
        let bindings = TestPoolDomains(std::sync::Mutex::new(Ok(Some(domain.clone()))));
        assert!(alternative_names(&codec, None, &domain, &bindings, &subject).await.is_ok());
        for bound in [None, Some(DomainName::try_from("another-domain".to_owned()).unwrap())] {
            *bindings.0.lock().unwrap() = Ok(bound);
            let error = alternative_names(&codec, None, &domain, &bindings, &subject).await.unwrap_err();
            assert_eq!(error.code, rtdb_identity::errors::ISSUANCE_REFUSED);
        }
        let error = unavailable(crate::errors::ISSUANCE, "binding unavailable");
        *bindings.0.lock().unwrap() = Err(error.clone());
        assert_eq!(alternative_names(&codec, None, &domain, &bindings, &subject).await.unwrap_err(), error);
    }

    #[tokio::test]
    async fn reserved_pool_names_need_no_binding_and_carry_no_storage_domain() {
        let codec = rtdb_identity::UrnSubjectCodec::rtdb();
        let domain = DomainName::try_from("storage-main".to_owned()).unwrap();
        let bindings = TestPoolDomains(std::sync::Mutex::new(Ok(None)));
        let clients = ClientDomain::new("cell.example.com").unwrap();
        let node = rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(1)).unwrap();
        for (pool, dns) in [
            ("control", None),
            (rtdb_identity_records::INGRESS_POOL, Some("*.cell.example.com")),
        ] {
            let subject = NodeSubject::member(node, PoolAddress::new("cell", pool).unwrap());
            let identity = IssuableSubject::task(subject.clone()).unwrap();
            let names = alternative_names(&codec, Some(&clients), &domain, &bindings, &identity).await.unwrap();
            assert_eq!(names.iter().find_map(GeneralName::dns_name), dns);
            let uris = names.iter().filter_map(GeneralName::uniform_resource_identifier).collect::<Vec<_>>();
            assert_eq!(uris.len(), 3);
            assert_eq!(codec.decode(&mut uris.into_iter()).unwrap(), subject);
        }
    }
}

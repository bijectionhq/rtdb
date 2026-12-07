//! AWS adapters: the private CA behind the issuance function, and the node's
//! client for the function URL.
//!
//! The CA is an AWS Private CA in short-lived mode, one per cell plus one in
//! region scope, under one regional root. The function signs with the
//! `BlankEndEntityCertificate_APIPassthrough` template, so the CSR's own
//! names are ignored and the function's are the only ones issued.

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
use aws_sigv4::{
    http_request::{SignableBody, SignableRequest, SigningSettings, sign},
    sign::v4,
};
use aws_smithy_runtime_api::client::identity::Identity;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rustls::pki_types::CertificateDer;

use rtdb_effects::WallClock;
use rtdb_identity::{Certificate, Certified, IdentityPort, NodeKey, NodeSubject, SubjectCodec, Trust, Usage,
    issuance::CertificateAuthority};

pub mod issuance;
use issuance::{Request, Response};

const TEMPLATE: &str = "arn:aws:acm-pca:::template/BlankEndEntityCertificate_APIPassthrough/V1";

fn unavailable(code: &'static str, error: impl std::fmt::Display) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, code, error.to_string())
}

/// One cell's AWS Private CA, called by the issuance function.
pub struct PrivateCa {
    client: aws_sdk_acmpca::Client,
    authority_arn: String,
    codec: Arc<dyn SubjectCodec>,
}

impl PrivateCa {
    pub fn new(client: aws_sdk_acmpca::Client, authority_arn: impl Into<String>, codec: Arc<dyn SubjectCodec>) -> Self {
        Self {
            client,
            authority_arn: authority_arn.into(),
            codec,
        }
    }
}

#[async_trait]
impl CertificateAuthority for PrivateCa {
    async fn issue(&self, csr: &[u8], subject: &NodeSubject, not_after: SystemTime) -> Result<Certificate> {
        let seconds = not_after
            .duration_since(UNIX_EPOCH)
            .map_err(|_| unavailable("rtdb.identity/private-ca", "validity precedes 1970"))?
            .as_secs();
        let validity = Validity::builder()
            .r#type(ValidityPeriodType::Absolute)
            .value(seconds as i64)
            .build()
            .map_err(|error| unavailable("rtdb.identity/private-ca", error))?;
        let mut extensions = Extensions::builder()
            .extended_key_usage(
                ExtendedKeyUsage::builder()
                    .extended_key_usage_type(ExtendedKeyUsageType::ClientAuth)
                    .build(),
            )
            .extended_key_usage(
                ExtendedKeyUsage::builder()
                    .extended_key_usage_type(ExtendedKeyUsageType::ServerAuth)
                    .build(),
            )
            .key_usage(KeyUsage::builder().digital_signature(true).build());
        for uri in self.codec.encode(subject) {
            extensions = extensions.subject_alternative_names(
                GeneralName::builder().uniform_resource_identifier(uri).build(),
            );
        }
        let passthrough = ApiPassthrough::builder()
            .extensions(extensions.build())
            .subject(Asn1Subject::builder().common_name(subject.node.to_string()).build())
            .build();
        let issued = self
            .client
            .issue_certificate()
            .certificate_authority_arn(&self.authority_arn)
            .csr(Blob::new(pem::encode(&pem::Pem::new("CERTIFICATE REQUEST", csr)).into_bytes()))
            .signing_algorithm(SigningAlgorithm::Sha256Withecdsa)
            .template_arn(TEMPLATE)
            .validity(validity)
            .api_passthrough(passthrough)
            .send()
            .await
            .map_err(|error| unavailable("rtdb.identity/private-ca", error))?;
        let certificate_arn = issued
            .certificate_arn()
            .ok_or_else(|| unavailable("rtdb.identity/private-ca", "no certificate ARN"))?
            .to_owned();
        for _ in 0..20 {
            match self
                .client
                .get_certificate()
                .certificate_authority_arn(&self.authority_arn)
                .certificate_arn(&certificate_arn)
                .send()
                .await
            {
                Ok(output) => {
                    return certificate_from_parts(output.certificate(), output.certificate_chain());
                }
                Err(error) if error.code() == Some("RequestInProgressException") => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Err(error) => return Err(unavailable("rtdb.identity/private-ca", error)),
            }
        }
        Err(unavailable(
            "rtdb.identity/private-ca",
            "the certificate was not issued in time",
        ))
    }
}

fn certificate_from_parts(leaf: Option<&str>, chain: Option<&str>) -> Result<Certificate> {
    let leaf = leaf.filter(|part| !part.trim().is_empty())
        .ok_or_else(|| unavailable("rtdb.identity/private-ca-missing-leaf", "Missing leaf certificate"))?;
    let chain = chain.filter(|part| !part.trim().is_empty())
        .ok_or_else(|| unavailable("rtdb.identity/private-ca-missing-chain", "Missing issuer certificate chain"))?;
    Certificate::from_pem(format!("{leaf}\n{chain}").as_bytes())
}

/// The node's port: posts a CSR to the issuance function URL, signed with
/// the task role's credentials so the function learns the caller's role.
pub struct FunctionUrlPort {
    url: String,
    region: String,
    credentials: SharedCredentialsProvider,
    http: reqwest::Client,
    trust: Trust,
    wall: Arc<dyn WallClock>,
}

impl FunctionUrlPort {
    pub fn new(
        url: impl Into<String>,
        region: impl Into<String>,
        credentials: SharedCredentialsProvider,
        trust: Trust,
        wall: Arc<dyn WallClock>,
    ) -> Self {
        Self {
            url: url.into(),
            region: region.into(),
            credentials,
            http: reqwest::Client::new(),
            trust,
            wall,
        }
    }

    /// Credentials from the ECS task role, through the default chain.
    pub async fn from_environment(url: impl Into<String>, trust: Trust, wall: Arc<dyn WallClock>) -> Result<Arc<Self>> {
        let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
        let region = config
            .region()
            .map(|region| region.as_ref().to_owned())
            .ok_or_else(|| unavailable("rtdb.identity/issuance", "no AWS region configured"))?;
        let credentials = config
            .credentials_provider()
            .ok_or_else(|| unavailable("rtdb.identity/issuance", "no AWS credentials configured"))?;
        Ok(Arc::new(Self::new(url, region, credentials, trust, wall)))
    }

    async fn request(&self, key: &NodeKey) -> Result<Certificate> {
        let body = serde_json::to_vec(&Request::new(&key.csr()?))
            .map_err(|error| unavailable("rtdb.identity/issuance", error))?;
        let credentials = self
            .credentials
            .provide_credentials()
            .await
            .map_err(|error| unavailable("rtdb.identity/issuance", error))?;
        let identity: Identity = credentials.into();
        let params: aws_sigv4::http_request::SigningParams<'_> = v4::SigningParams::builder()
            .identity(&identity)
            .region(&self.region)
            .name("lambda")
            .time(self.wall.now().to_system_time().unwrap_or(UNIX_EPOCH))
            .settings(SigningSettings::default())
            .build()
            .map_err(|error| unavailable("rtdb.identity/issuance", error))?
            .into();
        let headers = [("content-type", "application/json")];
        let signable = SignableRequest::new(
            "POST",
            self.url.as_str(),
            headers.iter().copied(),
            SignableBody::Bytes(&body),
        )
        .map_err(|error| unavailable("rtdb.identity/issuance", error))?;
        let (instructions, _) = sign(signable, &params)
            .map_err(|error| unavailable("rtdb.identity/issuance", error))?
            .into_parts();
        let mut request = self.http.post(&self.url).body(body.clone());
        for (name, value) in headers.iter().copied().chain(instructions.headers()) {
            request = request.header(name, value);
        }
        let response = request
            .send()
            .await
            .map_err(|error| unavailable("rtdb.identity/issuance", error))?;
        let status = response.status();
        let bytes = response
            .bytes()
            .await
            .map_err(|error| unavailable("rtdb.identity/issuance", error))?;
        if status.as_u16() == 403 {
            return Err(Anomaly::new(
                AnomalyCategory::Forbidden,
                "rtdb.identity/issuance-refused",
                String::from_utf8_lossy(&bytes).into_owned(),
            ));
        }
        if !status.is_success() {
            return Err(unavailable("rtdb.identity/issuance", status));
        }
        serde_json::from_slice::<Response>(&bytes)
            .map_err(|error| unavailable("rtdb.identity/issuance", error))?
            .certificate()
    }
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
    use super::*;

    #[test]
    fn private_ca_refuses_a_missing_certificate_part() {
        for missing in [None, Some(" ")] {
            let leaf = certificate_from_parts(missing, Some("issuer")).unwrap_err();
            assert_eq!(leaf.code, "rtdb.identity/private-ca-missing-leaf");
            let chain = certificate_from_parts(Some("leaf"), missing).unwrap_err();
            assert_eq!(chain.code, "rtdb.identity/private-ca-missing-chain");
        }
    }
}

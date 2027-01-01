//! A process's AWS uses, bound once at composition (pc-d29 slice 1).
//!
//! The process root reads one environment snapshot into [`AwsSettings`].
//! [`Aws::bind`] turns it into a closed credential source and acquires the first credential before any service client
//! exists, so a failed or unsupported source is a startup refusal.
//! Refresh reuses that same provider: there is no ambient chain, no fallback provider and no executable branch.
//! `aws-config` is linked without `credentials-process`, so a profile naming a command, directly or through a nested
//! source profile, is refused while the chain is resolved, before anything could spawn.
//! Each service client receives an [`AwsScope`] whose transport admits only the configured origins of that service in
//! its region; credential exchanges receive only the metadata target or HTTPS origins their source needs.

use std::{fmt, num::NonZeroUsize, path::{Path, PathBuf}, sync::Arc, time::SystemTime};

use aws_config::{
    BehaviorVersion, Region, SdkConfig,
    profile::ProfileFileCredentialsProvider,
    provider_config::ProviderConfig,
    web_identity_token::{StaticConfiguration, WebIdentityTokenCredentialsProvider},
};
use aws_credential_types::{
    Credentials,
    provider::{ProvideCredentials, SharedCredentialsProvider, error::CredentialsError, future},
};
use aws_smithy_types::{DateTime, date_time::Format as DateTimeFormat};
use http::{HeaderMap, HeaderValue, Method, uri::PathAndQuery};
use rtdb_budget::memory::MemoryBudget;
use rtdb_net::Network;
use rtdb_outbound::{
    AwsHttpClient, AwsScope, HttpClient, Infrastructure, InfrastructureEndpoint, MetadataService, NonZeroTimeout,
    TrustAnchors, egress::egress_denied,
};
use rtdb_value::error::{Anomaly, Result};
use serde::Deserialize;

/// Selects the process's AWS credential source: `supplied`, `ecs`, `ec2-ipv4`, `ec2-ipv6`, `web-identity` or `profile`.
pub const CREDENTIALS: &str = "RTDB_AWS_CREDENTIALS";
/// The whitespace-delimited exact HTTPS origins of every AWS API and credential exchange the process may use.
pub const HTTPS_ORIGINS: &str = "RTDB_AWS_HTTPS_ORIGINS";
/// The PEM anchors that authenticate every AWS HTTPS origin.
pub const HTTPS_CA_PEM: &str = "RTDB_AWS_HTTPS_CA_PEM";

const SERVICE_TIMEOUT_SECONDS: u64 = 120;
const SERVICE_RESPONSE_BYTES: NonZeroUsize = NonZeroUsize::new(1 << 30).unwrap();
const _: () = assert!(SERVICE_RESPONSE_BYTES.get() >= rtdb_blob::WHOLE_OBJECT_BYTES);
const METADATA_TIMEOUT_SECONDS: u64 = 5;
const METADATA_RESPONSE_BYTES: NonZeroUsize = NonZeroUsize::new(16_384).unwrap();
const IMDS_TOKEN_TTL_SECONDS: &str = "21600";

/// The AWS facts of one process, read once from its root environment snapshot.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct AwsSettings {
    region: Option<String>,
    origins: Option<String>,
    anchors: Option<String>,
    source: Option<CredentialSource>,
}

/// The closed set of credential sources a process may select.
#[derive(Clone, PartialEq, Eq)]
pub enum CredentialSource {
    /// Network-free material supplied in the environment, such as the Lambda runtime's role session.
    Supplied { access_key_id: String, secret_access_key: String, session_token: Option<String> },
    /// The ECS task role through the typed container metadata target.
    Container { relative_uri: String },
    /// The EC2 instance profile through the typed IMDSv2 target.
    Instance(InstanceEndpoint),
    /// STS `AssumeRoleWithWebIdentity` over an admitted HTTPS origin, from a supplied token file.
    WebIdentity { role_arn: String, token_file: PathBuf, session_name: String },
    /// A named shared-configuration profile, resolved with its nested source profiles over admitted STS and SSO origins.
    Profile { name: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstanceEndpoint {
    Ipv4,
    Ipv6,
}

fn value_or_default(value: &impl Fn(&str) -> Option<String>, name: &str, default: &str) -> String {
    match value(name) {
        Some(found) => found,
        None => default.to_owned(),
    }
}

fn decode_ecs_source(
    value: &impl Fn(&str) -> Option<String>,
    required: &impl Fn(&str) -> Result<String>,
) -> Result<CredentialSource> {
    if !crate::aws_step::ecs_source_admitted(value("AWS_CONTAINER_CREDENTIALS_FULL_URI").is_some()) {
        return Err(credentials_error(
            "ECS credentials use only AWS_CONTAINER_CREDENTIALS_RELATIVE_URI on the typed metadata target",
        ));
    }
    Ok(CredentialSource::Container { relative_uri: required("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")? })
}

fn supplied_source(
    value: &impl Fn(&str) -> Option<String>,
    required: &impl Fn(&str) -> Result<String>,
) -> Result<CredentialSource> {
    Ok(CredentialSource::Supplied {
        access_key_id: required("AWS_ACCESS_KEY_ID")?,
        secret_access_key: required("AWS_SECRET_ACCESS_KEY")?,
        session_token: value("AWS_SESSION_TOKEN"),
    })
}

fn web_identity_source(
    value: &impl Fn(&str) -> Option<String>,
    required: &impl Fn(&str) -> Result<String>,
) -> Result<CredentialSource> {
    Ok(CredentialSource::WebIdentity {
        role_arn: required("AWS_ROLE_ARN")?,
        token_file: PathBuf::from(required("AWS_WEB_IDENTITY_TOKEN_FILE")?),
        session_name: value_or_default(value, "AWS_ROLE_SESSION_NAME", "rtdb"),
    })
}

/// The instance profile over the address family that `selected` names, which is the last selection there is.
fn instance_source(selected: &str) -> Result<CredentialSource> {
    match selected {
        "ec2-ipv4" => Ok(CredentialSource::Instance(InstanceEndpoint::Ipv4)),
        "ec2-ipv6" => Ok(CredentialSource::Instance(InstanceEndpoint::Ipv6)),
        other => Err(credentials_error(format!(
            "{CREDENTIALS} must be supplied, ecs, ec2-ipv4, ec2-ipv6, web-identity or profile, not {other:?}",
        ))),
    }
}

fn decode_credential_source(
    selected: &str,
    value: &impl Fn(&str) -> Option<String>,
    required: &impl Fn(&str) -> Result<String>,
) -> Result<CredentialSource> {
    match selected {
        "supplied" => supplied_source(value, required),
        "ecs" => decode_ecs_source(value, required),
        "web-identity" => web_identity_source(value, required),
        "profile" => Ok(CredentialSource::Profile { name: value_or_default(value, "AWS_PROFILE", "default") }),
        other => instance_source(other),
    }
}

impl AwsSettings {
    /// Reads the AWS settings from the process root's environment snapshot.
    /// An absent selection is kept and refused by [`Aws::bind`]; an invalid one is refused here.
    pub fn decode(variable: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let value = |name: &str| variable(name).filter(|value| !value.is_empty());
        let required = |name: &str| value(name).ok_or_else(|| {
            credentials_error(format!("{name} is required by the selected AWS credential source"))
        });
        let source = match value(CREDENTIALS).as_deref() {
            None => None,
            Some(selected) => Some(decode_credential_source(selected, &value, &required)?),
        };
        Ok(Self {
            region: value("AWS_REGION").or_else(|| value("AWS_DEFAULT_REGION")),
            origins: value(HTTPS_ORIGINS),
            anchors: value(HTTPS_CA_PEM),
            source,
        })
    }
}

impl fmt::Debug for AwsSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsSettings")
            .field("region", &self.region)
            .field("origins", &self.origins)
            .field("anchors", &self.anchors.is_some())
            .field("source", &self.source)
            .finish()
    }
}

impl fmt::Debug for CredentialSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Supplied { .. } => f.write_str("Supplied"),
            Self::Container { .. } => f.write_str("Container"),
            Self::Instance(endpoint) => f.debug_tuple("Instance").field(endpoint).finish(),
            Self::WebIdentity { role_arn, .. } => f.debug_struct("WebIdentity").field("role_arn", role_arn).finish_non_exhaustive(),
            Self::Profile { name } => f.debug_struct("Profile").field("name", name).finish(),
        }
    }
}

/// An AWS API a service client calls, scoped to the origins of that service in one region.
#[derive(Clone, Copy, Debug)]
pub enum AwsService<'a> {
    S3 { bucket: &'a str },
    Kms,
    CloudWatch,
    AcmPca,
    /// The recovery witness table's replica in one region.
    DynamoDb,
    /// The regional STS endpoint a declared-loss reader session is assumed through.
    Sts,
}

impl AwsService<'_> {
    fn label(&self) -> &'static str {
        match self {
            Self::S3 { .. } => "s3",
            Self::Kms => "kms",
            Self::CloudWatch => "monitoring",
            Self::AcmPca => "acm-pca",
            Self::DynamoDb => "dynamodb",
            Self::Sts => "sts",
        }
    }

    fn admits(&self, host: &str, region: &str) -> bool {
        let under = |prefix: String| {
            crate::aws_step::host_under_prefix(host.len(), prefix.len(), host.starts_with(&prefix))
        };
        let primary = under(format!("{}.{region}.", self.label()));
        match self {
            Self::S3 { bucket } => primary || under(format!("{bucket}.s3.{region}.")),
            _ => primary,
        }
    }
}

/// Constructs the provider of `source` on its own exchange scope.
fn selected_provider(source: &CredentialSource, ceiling: &Ceiling, region: Option<&str>) -> Result<SharedCredentialsProvider> {
    match source {
        CredentialSource::Supplied { access_key_id, secret_access_key, session_token } =>
            Ok(supplied_provider(access_key_id, secret_access_key, session_token.clone())),
        CredentialSource::Container { relative_uri } => MetadataCredentials::container(ceiling, relative_uri).map(SharedCredentialsProvider::new),
        CredentialSource::Instance(endpoint) => MetadataCredentials::instance(ceiling, *endpoint).map(SharedCredentialsProvider::new),
        CredentialSource::WebIdentity { role_arn, token_file, session_name } =>
            web_identity_provider(ceiling, region, role_arn, token_file, session_name),
        CredentialSource::Profile { name } => profile_provider(ceiling, region, name),
    }
}

fn supplied_provider(access_key_id: &str, secret_access_key: &str, session_token: Option<String>) -> SharedCredentialsProvider {
    SharedCredentialsProvider::new(Credentials::new(access_key_id, secret_access_key, session_token, None, "rtdb-supplied"))
}

fn web_identity_provider(
    ceiling: &Ceiling, region: Option<&str>, role_arn: &str, token_file: &Path, session_name: &str,
) -> Result<SharedCredentialsProvider> {
    let region = region.ok_or_else(|| credentials_error("Web identity credentials require AWS_REGION"))?;
    let sts = format!("sts.{region}.");
    let config = exchange_config(ceiling.client(|host| host.starts_with(&sts))?, Some(region));
    Ok(SharedCredentialsProvider::new(WebIdentityTokenCredentialsProvider::builder()
        .configure(&config)
        .static_configuration(StaticConfiguration {
            web_identity_token_file: token_file.to_owned(),
            role_arn: role_arn.to_owned(),
            session_name: session_name.to_owned(),
        })
        .build()))
}

/// A profile of network-free material needs no exchange origin. Its STS and SSO steps get only these.
fn profile_provider(ceiling: &Ceiling, region: Option<&str>, name: &str) -> Result<SharedCredentialsProvider> {
    let config = exchange_config(ceiling.scoped(profile_exchange, false)?, region);
    Ok(SharedCredentialsProvider::new(ProfileFileCredentialsProvider::builder()
        .configure(&config)
        .profile_name(name)
        .build()))
}

/// The process's bound AWS uses: the origin ceiling and its anchors, and one explicit credential provider that has
/// already produced a credential.
pub struct Aws {
    ceiling: Ceiling,
    region: Option<String>,
    credentials: SharedCredentialsProvider,
}

impl Aws {
    /// Binds `settings` over the injected network: validates the origin ceiling, constructs the selected credential
    /// source on its own exchange scope and acquires its first credential.
    pub async fn bind(settings: &AwsSettings, network: Arc<dyn Network>, memory: Arc<MemoryBudget>) -> Result<Self> {
        let source = settings.source.as_ref()
            .ok_or_else(|| credentials_error(format!("{CREDENTIALS} selects no AWS credential source")))?;
        let ceiling = Ceiling::new(settings, network, memory)?;
        let region = settings.region.clone();
        let credentials = selected_provider(source, &ceiling, region.as_deref())?;
        credentials.provide_credentials().await
            .map_err(|error| credentials_error(format!("Initial AWS credential acquisition failed: {error}")))?;
        Ok(Self { ceiling, region, credentials })
    }

    /// The process's configured region, required by uses that have no region of their own.
    pub fn region(&self) -> Result<&str> {
        self.region.as_deref().ok_or_else(|| credentials_error("This AWS use requires AWS_REGION"))
    }

    /// The process's explicit provider, for a signed request whose transport is bound separately (the issuer URL).
    pub fn credentials(&self) -> SharedCredentialsProvider {
        self.credentials.clone()
    }

    /// The bound use of `service` in `region`: its scoped transport, signing region and the process's provider.
    pub fn scope(&self, service: AwsService<'_>, region: &str) -> Result<AwsScope> {
        let http = self.ceiling.client(|host| service.admits(host, region))?;
        Ok(AwsScope::new(http, region.to_owned(), self.credentials.clone()))
    }

    /// The SDK configuration of `service` in `region`, built from its scope alone and never from ambient loaders.
    pub fn sdk_config(&self, service: AwsService<'_>, region: &str) -> Result<SdkConfig> {
        Ok(sdk_config(&self.scope(service, region)?))
    }
}

/// The SDK configuration of one bound scope.
pub fn sdk_config(scope: &AwsScope) -> SdkConfig {
    SdkConfig::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new(scope.region().to_owned()))
        .credentials_provider(scope.credentials().clone())
        .http_client(scope.http().clone())
        .build()
}

fn exchange_config(http: AwsHttpClient, region: Option<&str>) -> ProviderConfig {
    ProviderConfig::without_region()
        .with_region(region.map(|region| Region::new(region.to_owned())))
        .with_http_client(http)
}

fn profile_exchange(host: &str) -> bool {
    host.starts_with("sts.") || host.starts_with("portal.sso.") || host.starts_with("oidc.")
}

/// The configured AWS HTTPS origins, authenticated by one anchor set, from which every scope is cut.
struct Ceiling {
    network: Arc<dyn Network>,
    memory: Arc<MemoryBudget>,
    anchors: TrustAnchors,
    origins: Vec<(String, String)>,
}

fn parse_https_origin(origin: &str) -> Result<(String, String)> {
    let uri = origin.parse::<http::Uri>().map_err(|_| egress_denied("Invalid AWS HTTPS origin"))?;
    let host = uri.host();
    let valid = crate::aws_step::https_origin_valid(
        uri.scheme() == Some(&http::uri::Scheme::HTTPS),
        host.is_some(),
        matches!(uri.path(), "" | "/"),
        uri.query().is_some(),
        origin.contains(['@', '#']),
    );
    match (valid, host) {
        (true, Some(host)) => Ok((origin.to_owned(), host.to_ascii_lowercase())),
        _ => Err(egress_denied("AWS HTTPS grants require exact origins without paths or queries")),
    }
}

impl Ceiling {
    fn new(settings: &AwsSettings, network: Arc<dyn Network>, memory: Arc<MemoryBudget>) -> Result<Self> {
        let pem = settings.anchors.as_deref()
            .ok_or_else(|| egress_denied(format!("{HTTPS_CA_PEM} must name the AWS HTTPS trust anchors")))?;
        let anchors = TrustAnchors::from_pem(pem.as_bytes())?;
        let raw_origins = match settings.origins.as_deref() {
            Some(origins) => origins,
            None => "",
        };
        let origins = raw_origins.split_ascii_whitespace().map(parse_https_origin).collect::<Result<Vec<_>>>()?;
        if origins.is_empty() {
            return Err(egress_denied(format!("{HTTPS_ORIGINS} must name at least one pinned HTTPS origin")));
        }
        Ok(Self { network, memory, anchors, origins })
    }

    /// A Smithy transport admitting only the ceiling's origins whose host `admits`, and no metadata.
    fn client(&self, admits: impl Fn(&str) -> bool) -> Result<AwsHttpClient> {
        self.scoped(admits, true)
    }

    fn scoped(&self, admits: impl Fn(&str) -> bool, required: bool) -> Result<AwsHttpClient> {
        let endpoints = self.origins.iter().filter(|(_, host)| admits(host))
            .map(|(origin, _)| InfrastructureEndpoint::new(origin, Some(self.anchors.clone())))
            .collect::<Result<Vec<_>>>()?;
        if required && endpoints.is_empty() {
            return Err(egress_denied("No configured AWS HTTPS origin serves this use"));
        }
        let grant = Infrastructure::new(Arc::clone(&self.network), endpoints, None)?;
        Ok(AwsHttpClient::new(
            HttpClient::new(grant, Arc::clone(&self.memory)),
            NonZeroTimeout::from_secs(SERVICE_TIMEOUT_SECONDS)?,
            SERVICE_RESPONSE_BYTES,
        ))
    }

    /// A metadata-only grant for one typed credential target.
    fn metadata(&self, service: MetadataService) -> Result<HttpClient<Infrastructure>> {
        let grant = Infrastructure::new(Arc::clone(&self.network), vec![], Some(service))?;
        Ok(HttpClient::new(grant, Arc::clone(&self.memory)))
    }
}

/// Task-role or instance-profile credentials over the typed platform metadata target, never a URL.
#[derive(Clone)]
struct MetadataCredentials {
    client: HttpClient<Infrastructure>,
    exchange: MetadataExchange,
}

#[derive(Clone)]
enum MetadataExchange {
    Container(PathAndQuery),
    Instance,
}

impl MetadataCredentials {
    fn container(ceiling: &Ceiling, relative_uri: &str) -> Result<Self> {
        let path = PathAndQuery::try_from(relative_uri)
            .map_err(|_| credentials_error("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI must be an origin-form path"))?;
        if !crate::aws_step::container_uri_valid(path.path().starts_with('/'), path.path().starts_with("//")) {
            return Err(credentials_error("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI must be an origin-form path"));
        }
        let client = ceiling.metadata(MetadataService::Ecs)?;
        Ok(Self { client, exchange: MetadataExchange::Container(path) })
    }

    fn instance(ceiling: &Ceiling, endpoint: InstanceEndpoint) -> Result<Self> {
        let service = match endpoint {
            InstanceEndpoint::Ipv4 => MetadataService::Ec2Ipv4,
            InstanceEndpoint::Ipv6 => MetadataService::Ec2Ipv6,
        };
        let client = ceiling.metadata(service)?;
        Ok(Self { client, exchange: MetadataExchange::Instance })
    }

    async fn send(&self, path: PathAndQuery, method: Method, headers: HeaderMap) -> Result<Vec<u8>> {
        let response = self.client.send_metadata(
            path, method, headers, NonZeroTimeout::from_secs(METADATA_TIMEOUT_SECONDS)?, METADATA_RESPONSE_BYTES,
        ).await?;
        if response.status() != 200 {
            return Err(credentials_error(format!("AWS credential metadata answered HTTP {}", response.status())));
        }
        Ok(response.into_body().to_vec())
    }

    async fn acquire_imds(&self) -> Result<Vec<u8>> {
        let mut ttl = HeaderMap::new();
        ttl.insert("x-aws-ec2-metadata-token-ttl-seconds", HeaderValue::from_static(IMDS_TOKEN_TTL_SECONDS));
        let token = self.send(PathAndQuery::from_static("/latest/api/token"), Method::PUT, ttl).await?;
        let mut session = HeaderMap::new();
        session.insert("x-aws-ec2-metadata-token", HeaderValue::from_bytes(&token)
            .map_err(|_| credentials_error("IMDSv2 returned an invalid session token"))?);
        let roles = PathAndQuery::from_static("/latest/meta-data/iam/security-credentials/");
        let listing = self.send(roles, Method::GET, session.clone()).await?;
        let role = parse_imds_role(&listing)?;
        let path = PathAndQuery::try_from(format!("/latest/meta-data/iam/security-credentials/{role}"))
            .map_err(|_| credentials_error("IMDSv2 role path is invalid"))?;
        self.send(path, Method::GET, session).await
    }

    async fn acquire(&self) -> Result<Credentials> {
        let (body, provider) = match &self.exchange {
            MetadataExchange::Container(path) => (self.send(path.clone(), Method::GET, HeaderMap::new()).await?, "rtdb-ecs"),
            MetadataExchange::Instance => (self.acquire_imds().await?, "rtdb-imds"),
        };
        metadata_credentials(&body, provider)
    }
}

fn parse_imds_role(listing: &[u8]) -> Result<&str> {
    let text = std::str::from_utf8(listing)
        .map_err(|_| credentials_error("IMDSv2 names no valid instance-profile role"))?;
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .filter(|role| role.bytes().all(crate::aws_step::imds_role_char_valid))
        .ok_or_else(|| credentials_error("IMDSv2 names no valid instance-profile role"))
}

impl fmt::Debug for MetadataCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetadataCredentials").finish_non_exhaustive()
    }
}

impl ProvideCredentials for MetadataCredentials {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(async move {
            self.acquire().await.map_err(CredentialsError::provider_error)
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct MetadataDocument {
    #[serde(default)]
    code: Option<String>,
    access_key_id: String,
    secret_access_key: String,
    token: String,
    expiration: String,
}

fn metadata_credentials(body: &[u8], provider: &'static str) -> Result<Credentials> {
    let document: MetadataDocument = serde_json::from_slice(body)
        .map_err(|error| credentials_error(format!("AWS credential metadata is not a credential document: {error}")))?;
    let code_ok = match document.code.as_deref() {
        Some(code) => code == "Success",
        None => true,
    };
    if !crate::aws_step::metadata_document_valid(
        code_ok,
        !document.access_key_id.is_empty(),
        !document.secret_access_key.is_empty(),
        !document.token.is_empty(),
    ) {
        return Err(credentials_error("AWS credential metadata reported a failed or incomplete credential"));
    }
    let parsed = DateTime::from_str(&document.expiration, DateTimeFormat::DateTime)
        .map_err(|_| credentials_error("AWS credential metadata has no valid expiration"))?;
    let expiry = SystemTime::try_from(parsed)
        .map_err(|_| credentials_error("AWS credential metadata has no valid expiration"))?;
    Ok(Credentials::new(
        document.access_key_id, document.secret_access_key, Some(document.token), Some(expiry), provider,
    ))
}

fn credentials_error(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::AWS_CREDENTIALS, message)
}

#[cfg(test)]
mod tests;

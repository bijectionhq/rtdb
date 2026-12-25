mod authentication;
mod stated_grant;
pub mod yaml;
mod remotes;
mod node;
mod bounded;
mod hosted;
mod domain;

use std::{collections::{BTreeMap, BTreeSet}, path::PathBuf, time::Duration};
use rtdb_auth::AuthConfig;
use yaml::{Yaml, YamlFields, parse_yaml, resolve_env_vars, scalar_string};
use {rtdb_value::error::{Anomaly, Result}, rtdb_value::position::TxId};

pub(crate) use node::{erase_reserve_shortage, require_page_schema};
pub use remotes::RemoteConfig;
pub use bounded::{ConfigurationEnvironment, EnvironmentValue, ParsedConfiguration, ParsedYamlDocument};
pub use hosted::HOSTED_CONFIGURATION_FIELDS;
pub use domain::{DomainSettings, EraseRetirementSettings, PlaintextCacheSettings};

/// `pgwire`: the PostgreSQL wire service's settings. The engine binds no socket: a node's client front, and a local
/// deployment's loopback listener, hand it their connections, and the process decides whether it is served.
#[derive(Clone, Debug)]
pub struct PgwireSettings { pub connections: usize }
impl Default for PgwireSettings { fn default() -> Self { Self { connections: 42 } } }

/// The gRPC services' settings: `paging.pageTokenTtl` bounds the continuation tokens they issue, Native and Flight SQL
/// alike, and `flightSql` mounts Flight SQL beside `rtdb.v1`, `rtdb.data.v1`, `rtdb.cell.v1` and `rtdb.admin.v1` unless
/// it is null. `typedReadTimeout` ends one read of `rtdb.data.v1`. The engine binds no socket: a node's client front, its
/// peer relay, the cell ingress and a local deployment's loopback listener hand the services their connections.
#[derive(Clone, Debug)]
pub struct GrpcSettings { pub page_token_ttl: Duration, pub typed_read_time: Duration, pub flight_sql: Option<FlightSettings> }
/// How long one read of `rtdb.data.v1` may take where the configuration does not say.
const TYPED_READ_SECONDS: u64 = 300;
impl Default for GrpcSettings {
    fn default() -> Self { Self { page_token_ttl: Duration::from_secs(900), typed_read_time: Duration::from_secs(TYPED_READ_SECONDS), flight_sql: Some(FlightSettings::default()) } }
}
/// `flightSql`: the session leases of the Flight SQL service.
#[derive(Clone, Debug)]
pub struct FlightSettings {
    pub transaction_idle_timeout: Duration, pub prepared_statement_idle_timeout: Duration,
    pub session_idle_timeout: Duration, pub session_unclaimed_timeout: Duration,
}
impl Default for FlightSettings {
    fn default() -> Self { Self { transaction_idle_timeout: Duration::from_secs(1800), prepared_statement_idle_timeout: Duration::from_secs(1800), session_idle_timeout: Duration::from_secs(1800), session_unclaimed_timeout: Duration::from_secs(60) } }
}

/// Sealed execution role for Flight SQL analytical serving on a node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum AnalyticalReaderMode {
    /// Standard read-write coordinator node; plans parallel `PartitionSlice` tickets across live analytical readers.
    #[default]
    ReadWrite,
    /// Disaggregated stateless analytical reader; holds no writer tenure or write seat and refuses all writes.
    StatelessReader,
}

/// `analytical`: disaggregated Flight SQL analytical reader mode, isolated memory budget, and parallel slice routing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct AnalyticalSettings {
    pub mode: AnalyticalReaderMode,
    pub analytical_memory_bytes: Option<u64>,
    pub parallel_slices: Option<u32>,
    pub analytical_endpoints: Vec<String>,
}

impl AnalyticalSettings {
    pub(crate) fn is_stateless_reader(&self) -> bool {
        matches!(self.mode, AnalyticalReaderMode::StatelessReader)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if let Some(bytes) = self.analytical_memory_bytes {
            if bytes == 0 {
                return Err(invalid("analytical.analyticalMemoryBytes must be positive"));
            }
            usize::try_from(bytes)
                .map_err(|_| invalid("analytical.analyticalMemoryBytes exceeds addressable memory"))?;
        }
        if matches!(self.parallel_slices, Some(0)) {
            return Err(invalid("analytical.parallelSlices must be positive"));
        }
        for uri in &self.analytical_endpoints {
            validate_analytical_endpoint_uri(uri)?;
        }
        Ok(())
    }
}

pub(crate) fn validate_analytical_endpoint_uri(uri: &str) -> Result<()> {
    if uri.is_empty() || uri.trim() != uri {
        return Err(invalid("analytical.analyticalEndpoints entries must be non-empty URIs without surrounding whitespace"));
    }
    let parsed = url::Url::parse(uri)
        .map_err(|_| invalid(format!("Invalid analytical endpoint URI '{uri}'")))?;
    let valid_scheme = matches!(parsed.scheme(), "grpc" | "grpc+tls" | "grpc+tcp" | "http" | "https");
    if !valid_scheme
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(invalid(format!(
            "Analytical endpoint URI '{uri}' must use grpc, grpc+tls, grpc+tcp, http, or https with a host and no credentials, query, or fragment"
        )));
    }
    Ok(())
}
#[derive(Clone, Debug)]
pub struct MemoryCacheSettings { pub maximum_bytes: Option<usize>, pub maximum_ratio: f64 }
impl Default for MemoryCacheSettings { fn default() -> Self { Self { maximum_bytes: None, maximum_ratio: 0.5 } } }
#[derive(Clone, Debug)]
pub struct DiskCacheSettings { pub path: PathBuf, pub maximum_bytes: Option<u64>, pub maximum_ratio: f64 }
/// `peerCache`: whether the disk cache asks its zone's peers before the provider once the node is given its zone, and how
/// long a peer has to answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerCacheSettings { pub enabled: bool, pub timeout: Duration }
impl Default for PeerCacheSettings { fn default() -> Self { Self { enabled: true, timeout: Duration::from_millis(50) } } }
#[derive(Clone, Debug)]
pub struct IndexerSettings { pub log_limit: usize, pub page_limit: usize, pub flush_duration: Duration, pub skip_transactions: BTreeSet<TxId>, pub enabled: bool }
#[derive(Clone, Debug)]
pub struct CompactorSettings {
    pub threads: usize,
}
/// Full-text search's index lane; with it off, `MATCH` is still answered, by scanning.
#[derive(Clone, Debug)]
pub struct SearchSettings { pub enabled: bool, pub threads: usize }
#[derive(Clone, Debug)]
pub struct GarbageSettings { pub enabled: bool }
#[derive(Clone, Debug)]
pub struct TracingSettings { pub enabled: bool, pub endpoint: String, pub ca_anchors: Option<rtdb_outbound::TrustAnchors>, pub service_name: String, pub query_tracing: bool, pub transaction_tracing: bool }
/// Physical erasure enrolment for fresh Default primaries; both are off unless configured.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DefaultErasureSettings {
    /// Enrols a fresh native Local primary for public v1 Erase; applies only with `defaultV1Serving`.
    pub local: bool,
}
/// The original key vaults, captured from the startup environment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyVaultSettings {
    /// `RTDB_CLASSIC_KEY_VAULT`: seals classic logs and objects.
    pub classic: Option<PathBuf>,
    /// `RTDB_V1_CHECKPOINT_KEY_VAULT`: gives the default database checkpoint generations in the domain key service, and is
    /// the directory a sealed erasure enrollment enrolls.
    pub v1_checkpoint: Option<PathBuf>,
}
impl KeyVaultSettings {
    fn decode(environment: &impl Fn(&str) -> Option<String>) -> Self {
        let path = |name: &str| environment(name).map(PathBuf::from);
        Self { classic: path("RTDB_CLASSIC_KEY_VAULT"), v1_checkpoint: path("RTDB_V1_CHECKPOINT_KEY_VAULT") }
    }
}
#[derive(Clone, Debug)]
pub enum ModuleSettings {
    CloudWatch { namespace: String },
    Otlp(OtlpSettings),
}

/// A validated, signal-specific collector endpoint and a positive publication interval.
#[derive(Clone, Debug)]
pub struct OtlpSettings {
    endpoint: String,
    anchors: Option<rtdb_outbound::TrustAnchors>,
    interval: Duration,
}
impl OtlpSettings {
    fn decode(fields: &mut YamlFields) -> Result<Self> {
        let endpoint = fields.required_string("endpoint")?;
        let uri = endpoint.parse::<http::Uri>().map_err(|_| invalid("Invalid OTLP metrics URI"))?;
        if uri.authority().is_none() || endpoint.contains('#') || !uri.path().ends_with("/v1/metrics") {
            return Err(invalid("OTLP metrics require an absolute HTTP or HTTPS endpoint ending in /v1/metrics"));
        }
        let anchors = outbound_anchors(fields)?;
        rtdb_outbound::InfrastructureEndpoint::new(&endpoint, anchors.clone())?;
        let interval = duration(fields, "interval", 15)?;
        if interval < Duration::from_millis(1) || interval.as_nanos() > i64::MAX as u128 {
            return Err(invalid("OTLP metrics interval must be at least one millisecond and fit signed nanoseconds"));
        }
        Ok(Self { endpoint, anchors, interval })
    }
    pub(crate) fn interval(&self) -> Duration { self.interval }
    pub(crate) fn endpoint(&self) -> rtdb_outbound::binding::ExportEndpoint {
        rtdb_outbound::binding::ExportEndpoint { url: self.endpoint.clone(), anchors: self.anchors.clone() }
    }
}

/// A cell node's trust: the cell it serves and its observation of that cell's grant-root stream. Capability chains
/// admit under it, and the node's configured access holds only while the cell records the node's policy in it.
#[derive(Clone)]
pub(crate) struct CellTrust {
    pub(crate) realm: rtdb_domain::names::CellName,
    pub(crate) roots: std::sync::Arc<dyn rtdb_auth::TrustRootLookup>,
}

#[derive(Clone)]
pub struct NodeConfiguration {
    pub playground: bool,
    /// The pgwire service, absent when the process serves no pgwire.
    pub pgwire: Option<PgwireSettings>,
    /// The gRPC services, absent only for an ingest configuration, which serves nothing.
    pub grpc: Option<GrpcSettings>,
    #[cfg(feature = "servers")]
    pub(crate) installation_admin: Option<std::sync::Arc<dyn rtdb_adapter_server::admin::installation::InstallationAdminAuthority>>,
    #[cfg(feature = "servers")]
    pub(crate) adapter_lifecycle: Option<std::sync::Arc<rtdb_adapter_server::cell::lifecycle::PoolLifecycle>>,
    #[cfg(feature = "servers")]
    pub(crate) adapter_heads: Option<std::sync::Arc<rtdb_adapter_server::cell::heads::route::NodeHeads>>,
    pub(crate) cell_trust: Option<CellTrust>,
    pub remotes: BTreeMap<String, RemoteConfig>,
    pub memory_cache: MemoryCacheSettings,
    pub disk_cache: Option<DiskCacheSettings>,
    pub peer_cache: PeerCacheSettings,
    /// The configured node time zone; defaults to `UTC`.
    pub default_timezone: Option<String>,
    /// The statement timeout every session opens with (`statementTimeout`, ISO-8601); none by default.
    /// It ends a statement of pgwire, Flight SQL and the native service, and bounds how long a commit is sent again.
    pub statement_timeout: Option<Duration>,
    pub indexer: IndexerSettings,
    pub compactor: CompactorSettings,
    pub garbage: GarbageSettings,
    pub search: SearchSettings,
    pub auth: AuthConfig,
    pub tracing: TracingSettings,
    pub modules: Vec<ModuleSettings>,
    /// The bound AWS use a CloudWatch module publishes through, joined from the process's providers; never decoded.
    pub(crate) cloudwatch: Option<rtdb_outbound::AwsScope>,
    pub read_only_databases: bool,
    pub default_v1_serving: bool,
    pub default_erasure: DefaultErasureSettings,
    pub key_vaults: KeyVaultSettings,
    pub skipped_databases: BTreeSet<String>,
    /// The operator roots under which a chain reads footprints, censuses and floors outside the audience of a database
    /// (`censusClientRoots`). None by default.
    pub census_client_roots: BTreeSet<rtdb_domain::names::RootId>,
    pub node_id: String,
    pub join_build_rows: i64,
    /// Overrides the per-query spill limit: `query.spillLimitBytes`, else `RTDB_QUERY_SPILL_LIMIT_BYTES`.
    pub query_spill_limit_bytes: Option<u64>,
    pub generate_series_end_exclusive: bool,
    pub apple_sync: rtdb_store_fs::AppleSync,
    pub domain_storage: DomainSettings,
    pub(crate) analytical: AnalyticalSettings,
}
impl std::fmt::Debug for NodeConfiguration {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("NodeConfiguration").field("node_id", &self.node_id).field("remote_aliases", &self.remotes.keys()).finish_non_exhaustive()
    }
}

impl NodeConfiguration {
    /// Mounts the pool's lifecycle route on the ordinary Flight listener.
    #[cfg(feature = "servers")]
    pub fn with_adapter_lifecycle(mut self, route: std::sync::Arc<rtdb_adapter_server::cell::lifecycle::PoolLifecycle>) -> Self {
        self.adapter_lifecycle = Some(route);
        self
    }

    /// Joins the process's bound CloudWatch use to the configured CloudWatch module.
    pub(crate) fn with_cloudwatch(mut self, scope: Option<rtdb_outbound::AwsScope>) -> Self {
        self.cloudwatch = scope;
        self
    }

    /// Serves the adapter's batched head read on the ordinary Flight listener through `route`.
    #[cfg(feature = "servers")]
    pub fn with_adapter_heads(mut self, route: std::sync::Arc<rtdb_adapter_server::cell::heads::route::NodeHeads>) -> Self {
        self.adapter_heads = Some(route);
        self
    }

    pub fn from_yaml(text: &str, wall: std::time::SystemTime) -> Result<Self> { Self::from_yaml_with_environment(text, &|name| std::env::var(name).ok(), false, wall) }
    /// A node's or worker's engine settings, the `engine` mapping of its configuration document. They name no medium:
    /// the deployment does, and `rtdb-deploy` resolves [`SecretRef`]s on secret fields before calling here. No ambient
    /// process environment variable is consulted (Pass O §3.3, N18). A null mapping takes every default.
    /// CloudWatch export comes from the deployment document.
    pub fn from_engine(mut value: Yaml, wall: std::time::SystemTime) -> Result<Self> {
        if value.is_null() { value = Yaml::Mapping(Default::default()); }
        reject_retired_compactor_setting(&value)?;
        hosted::check(&value)?;
        Self::from_value(value, &|_| None, false, wall)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn from_ingest_yaml(text: &str, wall: std::time::SystemTime) -> Result<Self> { Self::from_yaml_with_environment(text, &|name| std::env::var(name).ok(), true, wall) }
    pub fn from_yaml_with_environment(text: &str, environment: &impl Fn(&str) -> Option<String>, ingest: bool, wall: std::time::SystemTime) -> Result<Self> {
        let mut value = if text.trim().is_empty() { Yaml::Mapping(Default::default()) } else { parse_yaml(text)? };
        reject_retired_compactor_setting(&value)?;
        resolve_env_vars(&mut value, environment)?;
        Self::from_value(value, environment, ingest, wall)
    }
    fn from_value(
        value: Yaml, environment: &impl Fn(&str) -> Option<String>, ingest: bool, _wall: std::time::SystemTime,
    ) -> Result<Self> {
        let mut fields = YamlFields::new(value, "node")?;
        let remotes = remotes::decode_map(fields.take("remotes"))?;
        let memory_cache = fields.take("memoryCache").map(memory_cache).transpose()?.unwrap_or_default();
        let disk_cache = fields.take_nullable("diskCache").map(disk_cache).transpose()?;
        let peer_cache = fields.take("peerCache").map(peer_cache).transpose()?.unwrap_or_default();
        let indexer = indexer(fields.take("indexer"), environment)?;
        let node_id = fields.string("nodeId")?.or_else(|| environment("RTDB_NODE_ID")).unwrap_or_else(|| uuid::Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()).to_string().split('-').next().unwrap_or("rtdb").into());
        // A value that is not a signed 64-bit integer keeps the default.
        let join_build_rows = environment("RTDB_JOIN_SPILL_THRESHOLD").and_then(|text| join_threshold(&text)).unwrap_or(100_000);
        let query_spill_limit_bytes = query_spill_limit(fields.take("query"), environment)?;
        let key_vaults = KeyVaultSettings::decode(environment);
        let generate_series_end_exclusive = environment("RTDB_GENERATE_SERIES_END_EXCLUSIVE").is_some_and(|value|value.eq_ignore_ascii_case("true"));
        let default_erasure = DefaultErasureSettings {
            local: erasure_flag(&mut fields, "defaultLocalErasure", "RTDB_DEFAULT_LOCAL_ERASURE", environment)?,
        };
        let domain_storage = fields.take_nullable("domainStorage").map(DomainSettings::decode).transpose()?.unwrap_or_default();
        let apple_sync = apple_sync(environment)?;
        let configuration = if ingest {
            Self { playground: false, pgwire: None, grpc: None,
                #[cfg(feature = "servers")]
                installation_admin: None,
                #[cfg(feature = "servers")]
                adapter_lifecycle: None,
                #[cfg(feature = "servers")]
                adapter_heads: None,
                cell_trust: None,
                remotes, memory_cache, disk_cache, peer_cache,
                default_timezone: None, statement_timeout: None, indexer, compactor: compactor(None, environment)?, garbage: garbage(None)?, search: search(None)?, auth: authentication::default_auth(environment),
                tracing: tracing(None)?, modules: Vec::new(), cloudwatch: None,
                read_only_databases: false, default_v1_serving: false, default_erasure, key_vaults, query_spill_limit_bytes, skipped_databases: BTreeSet::new(), census_client_roots: BTreeSet::new(), node_id, join_build_rows, generate_series_end_exclusive,
                apple_sync,
                domain_storage,
                analytical: AnalyticalSettings::default(),
            }
        } else {
            let pgwire = Some(fields.take("pgwire").map(pgwire).transpose()?.unwrap_or_default());
            let typed_read_time = duration(&mut fields, "typedReadTimeout", TYPED_READ_SECONDS)?;
            let grpc = Some(grpc(fields.take("paging"), fields.take("flightSql"), typed_read_time)?);
            let analytical = analytical(fields.take_nullable("analytical"))?;
            let default_timezone = fields.string("defaultTz")?.as_deref().map(rtdb_lang::normalize_timezone).transpose()?;
            let statement_timeout = fields.string("statementTimeout")?.as_deref().map(parse_duration).transpose()?.filter(|timeout| !timeout.is_zero());
            let compactor = compactor(fields.take("compactor"), environment)?;
            let garbage = garbage(fields.take("garbageCollector"))?;
            let search = search(fields.take("search"))?;
            let auth = fields.take("authn").map(|value| authentication::decode(value, environment)).transpose()?.unwrap_or_else(|| authentication::default_auth(environment));
            #[cfg(feature = "servers")]
            let installation_admin = authentication::installation_administrators(
                fields.sequence("installationAdminPrincipals")?, fields.sequence("installationCreatePrincipals")?,
            )?;
            #[cfg(not(feature = "servers"))]
            let _ = (fields.sequence("installationAdminPrincipals")?, fields.sequence("installationCreatePrincipals")?);
            let tracing = tracing(fields.take("tracer"))?;
            let modules = fields.sequence("modules")?.unwrap_or_default().into_iter().map(module).collect::<Result<_>>()?;
            let read_only_databases = fields.boolean("readOnlyDatabases")?.unwrap_or(false);
            let default_v1_serving = fields.boolean("defaultV1Serving")?.unwrap_or(false);
            let skipped_databases = match fields.sequence("skipDbs")? {
                Some(values) => values.iter().map(|value| scalar_string(value, "skipDbs")).collect::<Result<_>>()?,
                None => environment("RTDB_SKIP_DBS").into_iter().flat_map(|value| value.split(',').map(str::trim).filter(|value| !value.is_empty()).map(str::to_owned).collect::<Vec<_>>()).collect(),
            };
            let census_client_roots = fields.sequence("censusClientRoots")?.unwrap_or_default().iter()
                .map(|value| rtdb_domain::names::RootId::try_from(scalar_string(value, "censusClientRoots")?)).collect::<Result<_>>()?;
            let config = Self { playground: false, pgwire, grpc,
                #[cfg(feature = "servers")]
                installation_admin,
                #[cfg(feature = "servers")]
                adapter_lifecycle: None,
                #[cfg(feature = "servers")]
                adapter_heads: None,
                cell_trust: None,
                remotes, memory_cache, disk_cache, peer_cache, default_timezone, statement_timeout, indexer, compactor, garbage, search, auth, tracing, modules, cloudwatch: None, read_only_databases, default_v1_serving, default_erasure, key_vaults, query_spill_limit_bytes, skipped_databases, census_client_roots, node_id, join_build_rows, generate_series_end_exclusive,
                apple_sync,
                domain_storage,
                analytical,
            };
            config.validate_analytical()?;
            config
        };
        fields.finish()?;
        Ok(configuration)
    }
}

fn reject_retired_compactor_setting(value: &Yaml) -> Result<()> {
    if value.get("compactor").and_then(|compactor| compactor.get("automatic")).is_some() {
        return Err(invalid("Remove the retired configuration key 'compactor.automatic'"));
    }
    Ok(())
}

/// Reads an erasure switch from its YAML key, else from its environment variable.
/// The variable keeps its historical spelling: exactly `1` enables, and `0` or empty disables.
/// Any other value is rejected rather than read as off, since it once silently meant off and may have been meant as on.
fn erasure_flag(fields: &mut YamlFields, key: &str, variable: &str, environment: &impl Fn(&str) -> Option<String>) -> Result<bool> {
    if let Some(value) = fields.boolean(key)? { return Ok(value); }
    match environment(variable).as_deref() {
        None | Some("" | "0") => Ok(false),
        Some("1") => Ok(true),
        Some(_) => Err(invalid(format!("{variable} must be 1 or 0"))),
    }
}

/// The process setting that selects the Apple durable-write policy for every command of a binary.
pub const APPLE_SYNC_SETTING: &str = "RTDB_APPLE_SYNC";

/// Validates `RTDB_APPLE_SYNC` from the startup environment.
/// - Errors: a value other than blank, `full` or `fsync`.
pub fn apple_sync(environment: &impl Fn(&str) -> Option<String>) -> Result<rtdb_store_fs::AppleSync> {
    rtdb_store_fs::AppleSync::from_setting(environment(APPLE_SYNC_SETTING).as_deref())
        .map_err(|error| error.with_context("setting", APPLE_SYNC_SETTING.into()))
}

/// The process setting that caps one query's spill files when the YAML sets no `query.spillLimitBytes`.
pub const QUERY_SPILL_LIMIT_SETTING: &str = "RTDB_QUERY_SPILL_LIMIT_BYTES";

/// Reads `query.spillLimitBytes`, else [`QUERY_SPILL_LIMIT_SETTING`].
/// - Errors: a value that is not a non-negative byte count, or an unknown key in the `query` section.
fn query_spill_limit(value: Option<Yaml>, environment: &impl Fn(&str) -> Option<String>) -> Result<Option<u64>> {
    let mut fields = YamlFields::new(value.unwrap_or_else(empty), "query")?;
    let configured = fields.string("spillLimitBytes")?.map(|text| (text, "query.spillLimitBytes"));
    fields.finish()?;
    configured.or_else(|| environment(QUERY_SPILL_LIMIT_SETTING).map(|text| (text, QUERY_SPILL_LIMIT_SETTING)))
        .map(|(text, source)| text.trim().parse::<u64>().map_err(|_| invalid(format!("{source} must be a non-negative byte count"))))
        .transpose()
}

fn join_threshold(value: &str) -> Option<i64> {
    let (negative, digits) = match value.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, value.strip_prefix('+').unwrap_or(value)),
    };
    if digits.is_empty() { return None; }
    let magnitude = digits.chars().try_fold(0i64, |value, digit| value.checked_mul(10)?.checked_sub(i64::from(rtdb_value::decimal_text::decimal_digit(digit)?)))?;
    if negative { Some(magnitude) } else { magnitude.checked_neg() }
}

fn pgwire(value: Yaml) -> Result<PgwireSettings> {
    let mut fields = YamlFields::new(value, "pgwire")?;
    let connections = positive(fields.integer("maxConnections")?.unwrap_or(42) as i64, "pgwire.maxConnections")?;
    fields.finish()?;
    Ok(PgwireSettings { connections })
}
/// Decodes the gRPC services' paging and their optional Flight SQL service, which `flightSql: null` unmounts.
fn grpc(paging: Option<Yaml>, flight_sql: Option<Yaml>, typed_read_time: Duration) -> Result<GrpcSettings> {
    if typed_read_time.is_zero() { return Err(invalid("typedReadTimeout must be positive")); }
    let flight_sql = match flight_sql {
        None => Some(FlightSettings::default()),
        Some(Yaml::Null) => None,
        Some(value) => Some(flight(value)?),
    };
    let mut fields = YamlFields::new(paging.unwrap_or_else(empty), "paging")?;
    let page_token_ttl = duration(&mut fields, "pageTokenTtl", 900)?;
    if page_token_ttl.is_zero() {
        return Err(invalid("paging.pageTokenTtl must be positive"));
    }
    fields.finish()?;
    Ok(GrpcSettings { page_token_ttl, typed_read_time, flight_sql })
}
fn flight(value: Yaml) -> Result<FlightSettings> {
    let mut fields = YamlFields::new(value, "flightSql")?;
    let config = FlightSettings {
        transaction_idle_timeout: duration(&mut fields, "transactionIdleTimeout", 1800)?, prepared_statement_idle_timeout: duration(&mut fields, "preparedStatementIdleTimeout", 1800)?,
        session_idle_timeout: duration(&mut fields, "sessionIdleTimeout", 1800)?, session_unclaimed_timeout: duration(&mut fields, "sessionUnclaimedTimeout", 60)? };
    fields.finish()?;
    Ok(config)
}
fn analytical(value: Option<Yaml>) -> Result<AnalyticalSettings> {
    let Some(value) = value else {
        return Ok(AnalyticalSettings::default());
    };
    let mut fields = YamlFields::new(value, "analytical")?;
    let mode = match fields.string("mode")?.as_deref() {
        None | Some("read_write") => AnalyticalReaderMode::ReadWrite,
        Some("stateless_reader") => AnalyticalReaderMode::StatelessReader,
        Some(other) => {
            return Err(invalid(format!(
                "analytical.mode must be 'read_write' or 'stateless_reader', got '{other}'"
            )));
        }
    };
    let analytical_memory_bytes = match fields.nullable_string("analyticalMemoryBytes")? {
        Some(text) => Some(
            text.parse::<u64>()
                .map_err(|_| invalid("analytical.analyticalMemoryBytes must be a positive integer"))?,
        ),
        None => None,
    };
    let parallel_slices = match fields.nullable_string("parallelSlices")? {
        Some(text) => Some(
            text.parse::<u32>()
                .map_err(|_| invalid("analytical.parallelSlices must be a positive integer"))?,
        ),
        None => None,
    };
    let analytical_endpoints = match fields.sequence("analyticalEndpoints")? {
        Some(values) => values
            .iter()
            .map(|value| scalar_string(value, "analytical.analyticalEndpoints"))
            .collect::<Result<Vec<_>>>()?,
        None => Vec::new(),
    };
    fields.finish()?;
    let settings = AnalyticalSettings {
        mode,
        analytical_memory_bytes,
        parallel_slices,
        analytical_endpoints,
    };
    settings.validate()?;
    Ok(settings)
}

fn memory_cache(value: Yaml) -> Result<MemoryCacheSettings> {
    let mut fields = YamlFields::new(value, "memoryCache")?;
    let maximum_bytes = nullable_i64(&mut fields, "maxSizeBytes")?.map(|bytes| positive(bytes, "memoryCache.maxSizeBytes")).transpose()?;
    let maximum_ratio = ratio(&mut fields, "maxSizeRatio", 0.5)?;
    fields.finish()?;
    Ok(MemoryCacheSettings { maximum_bytes, maximum_ratio })
}
fn disk_cache(value: Yaml) -> Result<DiskCacheSettings> {
    let mut fields = YamlFields::new(value, "diskCache")?;
    let path = fields.required_string("path")?.into();
    let maximum_bytes = nullable_i64(&mut fields, "maxSizeBytes")?.map(|bytes| positive(bytes, "diskCache.maxSizeBytes").map(|bytes| bytes as u64)).transpose()?;
    let maximum_ratio = ratio(&mut fields, "maxSizeRatio", 0.75)?;
    fields.finish()?;
    Ok(DiskCacheSettings { path, maximum_bytes, maximum_ratio })
}
fn peer_cache(value: Yaml) -> Result<PeerCacheSettings> {
    let mut fields = YamlFields::new(value, "peerCache")?;
    let defaults = PeerCacheSettings::default();
    let enabled = fields.boolean("enabled")?.unwrap_or(defaults.enabled);
    let timeout = fields.string("timeout")?.map(|value| parse_duration(&value)).transpose()?.unwrap_or(defaults.timeout);
    if timeout.is_zero() { return Err(invalid("peerCache.timeout must be positive")); }
    fields.finish()?;
    Ok(PeerCacheSettings { enabled, timeout })
}
fn indexer(value: Option<Yaml>, environment: &impl Fn(&str) -> Option<String>) -> Result<IndexerSettings> {
    let mut fields = YamlFields::new(value.unwrap_or_else(empty), "indexer")?;
    let log_limit = positive(integer(&mut fields, "logLimit", 64)?, "logLimit")?;
    let page_limit = positive(integer(&mut fields, "pageLimit", 1024)?, "pageLimit")?;
    let flush_duration = duration(&mut fields, "flushDuration", DEFAULT_FLUSH_SECONDS)?;
    let skip_transactions = match fields.sequence("skipTxs")? {
        Some(values) => values.iter().map(|value| scalar_string(value, "skipTxs")?.parse::<i64>().map(TxId).map_err(|_| invalid("skipTxs must contain message IDs"))).collect::<Result<_>>()?,
        None => environment("RTDB_SKIP_TXS").into_iter().flat_map(|value| value.split(',').map(str::trim).map(str::to_owned).collect::<Vec<_>>()).map(|value| value.parse::<i64>().map(TxId).map_err(|_| invalid("RTDB_SKIP_TXS must contain message IDs"))).collect::<Result<_>>()?,
    };
    let enabled = fields.boolean("enabled")?.unwrap_or(true);
    fields.finish()?;
    Ok(IndexerSettings { log_limit, page_limit, flush_duration, skip_transactions, enabled })
}
/// The reference's `indexer.flushDuration` default.
const DEFAULT_FLUSH_SECONDS: u64 = 15 * 60;

/// Compaction threads default: a parseable `RTDB_COMPACTOR_THREADS`, else half the available processors and at least one.
pub fn default_compaction_threads(environment: impl Fn(&str) -> Option<String>) -> usize {
    match environment("RTDB_COMPACTOR_THREADS").and_then(|value| value.parse::<i32>().ok()) {
        Some(threads) => threads.max(0) as usize,
        None => (std::thread::available_parallelism().map_or(1, usize::from) / 2).max(1),
    }
}

fn compactor(value: Option<Yaml>, environment: &impl Fn(&str) -> Option<String>) -> Result<CompactorSettings> {
    let mut fields = YamlFields::new(value.unwrap_or_else(empty), "compactor")?;
    let threads = fields.integer("threads")?.map_or_else(|| default_compaction_threads(environment), |threads| threads.max(0) as usize);
    fields.finish()?;
    Ok(CompactorSettings { threads })
}
fn garbage(value: Option<Yaml>) -> Result<GarbageSettings> {
    let mut fields = YamlFields::new(value.unwrap_or_else(empty), "garbageCollector")?;
    let result = GarbageSettings { enabled: fields.boolean("enabled")?.unwrap_or(true) };
    fields.finish()?;
    Ok(result)
}
fn search(value: Option<Yaml>) -> Result<SearchSettings> {
    let mut fields = YamlFields::new(value.unwrap_or_else(empty), "search")?;
    let result = SearchSettings { enabled: fields.boolean("enabled")?.unwrap_or(true),
        threads: positive(fields.integer("threads")?.unwrap_or(1) as i64, "threads")? };
    fields.finish()?;
    Ok(result)
}
fn tracing(value: Option<Yaml>) -> Result<TracingSettings> {
    let mut fields = YamlFields::new(value.unwrap_or_else(empty), "tracer")?;
    let result = TracingSettings { enabled: fields.boolean("enabled")?.unwrap_or(false), endpoint: fields.string("endpoint")?.unwrap_or_else(|| "http://localhost:4318/v1/traces".into()),
        ca_anchors: outbound_anchors(&mut fields)?, service_name: fields.string("serviceName")?.unwrap_or_else(|| "rtdb".into()), query_tracing: fields.boolean("queryTracing")?.unwrap_or(true), transaction_tracing: fields.boolean("transactionTracing")?.unwrap_or(true) };
    fields.finish()?;
    Ok(result)
}
fn outbound_anchors(fields: &mut YamlFields) -> Result<Option<rtdb_outbound::TrustAnchors>> {
    fields.nullable_string("caCertificate")?.map(|pem| {
        if pem.len() > 64 * 1024 { return Err(invalid("caCertificate must be a PEM bundle up to 64 KiB")); }
        rtdb_outbound::TrustAnchors::from_pem(pem.as_bytes())
    }).transpose()
}
fn module(value: Yaml) -> Result<ModuleSettings> {
    let (tag, mut fields) = YamlFields::tagged(value, "module")?;
    let result = match tag.as_str() {
        "!Otlp" => ModuleSettings::Otlp(OtlpSettings::decode(&mut fields)?),
        "!CloudWatch" => ModuleSettings::CloudWatch { namespace: fields.string("namespace")?.unwrap_or_else(|| "rtdb.metrics".into()) },
        _ => return Err(invalid(format!("Unknown module configuration tag '{tag}'"))),
    };
    fields.finish()?;
    Ok(result)
}
fn empty() -> Yaml { Yaml::Mapping(Default::default()) }
fn positive(value: i64, key: &str) -> Result<usize> { usize::try_from(value).ok().filter(|value| *value > 0).ok_or_else(|| invalid(format!("{key} must be positive"))) }
fn integer(fields: &mut YamlFields, key: &str, default: i64) -> Result<i64> { fields.string(key)?.map(|value| value.parse().map_err(|_| invalid(format!("{key} must be an integer")))).transpose().map(|value| value.unwrap_or(default)) }
fn nullable_i64(fields: &mut YamlFields, key: &str) -> Result<Option<i64>> { fields.nullable_string(key)?.map(|value| value.parse().map_err(|_| invalid(format!("{key} must be an integer")))).transpose() }
fn ratio(fields: &mut YamlFields, key: &str, default: f64) -> Result<f64> {
    let value = fields.string(key)?.map(|value| value.parse::<f64>().map_err(|_| invalid(format!("{key} must be a ratio")))).transpose()?.unwrap_or(default);
    if !value.is_finite() || !(0.0..=1.0).contains(&value) || value == 0.0 { return Err(invalid(format!("{key} must be greater than zero and at most one"))); }
    Ok(value)
}
fn duration(fields: &mut YamlFields, key: &str, seconds: u64) -> Result<Duration> { fields.string(key)?.map(|value| parse_duration(&value)).transpose().map(|value| value.unwrap_or(Duration::from_secs(seconds))) }
/// The control process's `configuredAccess`: the configured access policy of the cell's nodes, in the exact shape of
/// a node engine's `authn` section, whose digest Control records in the grant-root stream. `rtdb-deploy` resolves its
/// secret references first; no ambient process environment variable is consulted. Omission is the default engine
/// `authn` under the same rule, which configures no account.
pub fn configured_access(value: Option<Yaml>) -> Result<AuthConfig> {
    match value {
        Some(value) => authentication::decode(value, &|_| None),
        None => Ok(authentication::default_auth(&|_| None)),
    }
}

/// Decodes the engine settings of a control process, which has no engine: only `modules` may be given.
pub fn control_modules(engine: Yaml) -> Result<Vec<ModuleSettings>> {
    if engine.is_null() { return Ok(Vec::new()); }
    let mut fields = YamlFields::new(engine, "engine")?;
    let modules = fields.sequence("modules")?.unwrap_or_default().into_iter().map(module).collect::<Result<_>>()?;
    fields.finish()?;
    Ok(modules)
}

/// Parses a non-negative ISO-8601 duration of days, hours, minutes and seconds.
pub fn parse_duration(value: &str) -> Result<Duration> {
    let nanos = duration_nanos(value)?;
    let seconds = u64::try_from(nanos / 1_000_000_000).map_err(|_| invalid("Duration must be nonnegative"))?;
    let fraction = u32::try_from(nanos % 1_000_000_000).map_err(|_| invalid("Duration must be nonnegative"))?;
    Ok(Duration::new(seconds, fraction))
}

/// Parses an ISO-8601 duration of days, hours, minutes and seconds that may be negative, as `java.time.Duration.parse`.
#[cfg(any(test, feature = "test-support"))]
pub fn parse_signed_duration(value: &str) -> Result<chrono::TimeDelta> {
    let nanos = duration_nanos(value)?;
    let seconds = i64::try_from(nanos.div_euclid(1_000_000_000)).map_err(|_| invalid("Duration exceeds range"))?;
    chrono::TimeDelta::new(seconds, nanos.rem_euclid(1_000_000_000) as u32).ok_or_else(|| invalid("Duration exceeds range"))
}

fn duration_nanos(value: &str) -> Result<i128> {
    let regex = regex::Regex::new(r"(?i)^([+-]?)P(?:([+-]?\d+)D)?(?:T(?:([+-]?\d+)H)?(?:([+-]?\d+)M)?(?:([+-]?\d+)(?:[.,](\d{0,9}))?S)?)?$").map_err(|error| invalid(error.to_string()))?;
    let captures = regex.captures(value).ok_or_else(|| invalid("Duration must use ISO-8601 days, hours, minutes and seconds"))?;
    if (2..=5).all(|index| captures.get(index).is_none()) || (value.to_ascii_uppercase().contains('T') && (3..=5).all(|index| captures.get(index).is_none())) { return Err(invalid("Duration has no components")); }
    let mut nanos = 0i128;
    for (index, factor) in [(2, 86400i128), (3, 3600), (4, 60), (5, 1)] {
        if let Some(value) = captures.get(index) { nanos = nanos.checked_add(value.as_str().parse::<i128>().map_err(|_| invalid("Duration exceeds range"))?.checked_mul(factor * 1_000_000_000).ok_or_else(|| invalid("Duration exceeds range"))?).ok_or_else(|| invalid("Duration exceeds range"))?; }
    }
    if let Some(fraction) = captures.get(6) {
        if !fraction.is_empty() {
            let fraction_value = fraction.as_str().parse::<i128>().map_err(|_| invalid("Invalid duration fraction"))? * 10i128.pow((9 - fraction.len()) as u32);
            let sign = if captures.get(5).is_some_and(|seconds| seconds.as_str().starts_with('-')) { -1 } else { 1 };
            nanos = nanos.checked_add(fraction_value * sign).ok_or_else(|| invalid("Duration exceeds range"))?;
        }
    }
    if captures.get(1).is_some_and(|sign| sign.as_str() == "-") { nanos = nanos.checked_neg().ok_or_else(|| invalid("Duration exceeds range"))?; }
    Ok(nanos)
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_NODE_CONFIG, message) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn otlp_engine_modules_validate_the_signal_interval_and_trust() {
        let decode = |settings: &str| NodeConfiguration::from_engine(
            parse_yaml(&format!("modules: [!Otlp {{{settings}}}]")).unwrap(), std::time::UNIX_EPOCH,
        );
        let config = decode("endpoint: 'http://127.0.0.1:9090/api/v1/otlp/v1/metrics', interval: PT5S").unwrap();
        let [ModuleSettings::Otlp(settings)] = config.modules.as_slice() else { panic!("expected OTLP") };
        assert_eq!(settings.interval(), Duration::from_secs(5));
        assert_eq!(settings.endpoint().url, "http://127.0.0.1:9090/api/v1/otlp/v1/metrics");
        for bad in [
            "", "endpoint: /v1/metrics", "endpoint: 'http://host/v1/traces'", "endpoint: 'ftp://host/v1/metrics'",
            "endpoint: 'http://host/v1/metrics#fragment'", "endpoint: 'https://host/v1/metrics'",
            "endpoint: 'http://169.254.169.254/v1/metrics'", "endpoint: 'http://user@host/v1/metrics'",
            "endpoint: 'http://host/v1/metrics', interval: PT0S", "endpoint: 'http://host/v1/metrics', interval: fast",
            "endpoint: 'http://host/v1/metrics', caCertificate: garbage", "endpoint: 'http://host/v1/metrics', extra: 1",
        ] { assert!(decode(bad).is_err(), "{bad}"); }
    }

    #[test]
    fn observability_defaults_use_rtdb_names() {
        assert_eq!(tracing(None).unwrap().service_name, "rtdb");
        let ModuleSettings::CloudWatch { namespace } = module(parse_yaml("!CloudWatch {}").unwrap()).unwrap() else { panic!("expected CloudWatch") };
        assert_eq!(namespace, "rtdb.metrics");
    }

    #[test]
    fn analytical_config_validates_modes_memory_slices_and_endpoint_uris() {
        let decode = |yaml: &str| NodeConfiguration::from_engine(
            parse_yaml(yaml).unwrap(), std::time::UNIX_EPOCH,
        );
        let defaults = decode("{}").unwrap();
        assert_eq!(defaults.analytical, AnalyticalSettings::default());
        assert_eq!(defaults.serving_role(), rtdb_database::serving::ServingRole::ReadWrite);
        assert!(!defaults.is_stateless_analytical_reader());

        let reader = decode(
            "analytical: {mode: stateless_reader, analyticalMemoryBytes: 67108864, parallelSlices: 2}",
        ).unwrap();
        assert!(reader.is_stateless_analytical_reader());
        assert_eq!(reader.serving_role(), rtdb_database::serving::ServingRole::StatelessAnalytical);
        assert_eq!(reader.analytical_memory_bytes(16 << 20).unwrap(), Some(67_108_864));

        let coordinator = decode(
            "analytical: {mode: read_write, parallelSlices: 4, analyticalEndpoints: ['grpc+tls://r1:50051', 'grpc+tls://r2:50051']}",
        ).unwrap();
        assert!(!coordinator.is_stateless_analytical_reader());
        let flight_settings = coordinator.grpc.as_ref().unwrap().flight_sql.as_ref().unwrap();
        let transport = coordinator
            .flight_transport(flight_settings, Duration::from_secs(900), 16 << 20, &["grpc+tls://live-r0:50051".into()])
            .unwrap();
        assert_eq!(transport.analytical_mode, rtdb_flight_sql::AnalyticalMode::ReadWrite);
        assert_eq!(transport.parallel_slices, 4);
        assert_eq!(
            transport.analytical_endpoints,
            vec![
                "grpc+tls://live-r0:50051".to_owned(),
                "grpc+tls://r1:50051".to_owned(),
                "grpc+tls://r2:50051".to_owned(),
            ]
        );

        for bad in [
            "analytical: {mode: unknown_mode}",
            "analytical: {mode: stateless_reader, analyticalMemoryBytes: 0}",
            "analytical: {mode: stateless_reader, analyticalMemoryBytes: -1}",
            "analytical: {mode: read_write, parallelSlices: 0}",
            "analytical: {mode: read_write, analyticalEndpoints: ['']}",
            "analytical: {mode: read_write, analyticalEndpoints: ['   ']}",
            "analytical: {mode: read_write, analyticalEndpoints: ['not-a-uri']}",
            "analytical: {mode: read_write, analyticalEndpoints: ['ftp://r1:50051']}",
            "analytical: {mode: read_write, analyticalEndpoints: ['grpc+tls://']}",
            "analytical: {mode: read_write, analyticalEndpoints: ['grpc+tls://user@r1:50051']}",
            "analytical: {mode: read_write, analyticalEndpoints: ['grpc+tls://r1:50051#frag']}",
            "flightSql: null\nanalytical: {mode: stateless_reader, analyticalMemoryBytes: 67108864}",
        ] {
            let error = decode(bad).unwrap_err();
            assert_eq!(error.code, crate::errors::INVALID_NODE_CONFIG, "{bad}");
        }
    }
}

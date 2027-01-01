mod authentication;
pub use authentication::{MembershipEdit, RoleParser};
#[cfg(any(test, feature = "role-sql"))]
pub use authentication::sql_roles;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod config_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stated_grant;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod setting_step;
pub mod yaml;
mod node;
mod hosted;
mod domain;

use std::{path::PathBuf, time::Duration};
use rtdb_auth::AuthConfig;
use rtdb_wire::analytical::AnalyticalSettings;
use rtdb_outbound::binding::ExportEndpoint;
use rtdb_telemetry::settings::{ModuleSettings, OtlpSettings, TracingSettings};
use setting_step::SizeFault;
use yaml::{Yaml, YamlFields, scalar_string};
use rtdb_value::error::{Anomaly, Result};

pub use node::{erase_reserve_shortage, require_page_schema};
pub use hosted::HOSTED_CONFIGURATION_FIELDS;
pub use domain::{DomainSettings, EraseRetirementSettings, PlaintextCacheSettings};

/// `pgwire`: the PostgreSQL wire service's settings. The engine binds no socket: a node's client front, and a local
/// deployment's loopback listener, hand it their connections, and the process decides whether it is served.
#[derive(Clone, Debug)]
pub struct PgwireSettings { pub connections: usize }
impl Default for PgwireSettings { fn default() -> Self { Self { connections: 42 } } }

/// The gRPC services' settings: `paging.pageTokenTtl` bounds the continuation tokens they issue, Native and Flight SQL
/// alike, and `flightSql` mounts Flight SQL beside `rtdb.v1`, `rtdb.v1.tables`, `rtdb.peer.observation.v1` and `rtdb.admin.v1` unless
/// it is null. `typedReadTimeout` ends one read of `rtdb.v1.tables`. The engine binds no socket: a node's client front, its
/// peer relay, the cell ingress and a local deployment's loopback listener hand the services their connections.
#[derive(Clone, Debug)]
pub struct GrpcSettings { pub page_token_ttl: Duration, pub typed_read_time: Duration, pub flight_sql: Option<FlightSettings> }
/// How long one read of `rtdb.v1.tables` may take where the configuration does not say.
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

fn validate_analytical_endpoint_uri(uri: &str) -> Result<()> {
    if !config_step::analytical_endpoint_text_valid(uri.is_empty(), uri.trim() == uri) {
        return Err(invalid("analytical.analyticalEndpoints entries must be non-empty URIs without surrounding whitespace"));
    }
    let parsed = url::Url::parse(uri)
        .map_err(|_| invalid(format!("Invalid analytical endpoint URI '{uri}'")))?;
    let valid_scheme = matches!(parsed.scheme(), "grpc" | "grpc+tls" | "grpc+tcp" | "http" | "https");
    if !config_step::analytical_endpoint_parts_valid(
        valid_scheme,
        parsed.host_str().is_some(),
        parsed.username().is_empty(),
        parsed.password().is_some(),
        parsed.query().is_some(),
        parsed.fragment().is_some(),
    ) {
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
pub struct NvmeCacheSettings { pub directory: PathBuf, pub bytes: std::num::NonZeroU64 }
#[derive(Clone, Debug)]
pub struct DiskCacheSettings { pub path: PathBuf, pub maximum_bytes: Option<u64>, pub maximum_ratio: f64 }
/// `peerCache`: whether the disk cache asks its zone's peers before the provider once the node is given its zone, and how
/// long a peer has to answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerCacheSettings { pub enabled: bool, pub timeout: Duration }
impl Default for PeerCacheSettings { fn default() -> Self { Self { enabled: true, timeout: Duration::from_millis(50) } } }
#[derive(Clone, Debug)]
pub struct CompactorSettings {
    pub threads: usize,
}
/// Full-text search's index lane; with it off, `MATCH` is still answered, by scanning.
#[derive(Clone, Debug)]
pub struct SearchSettings { pub enabled: bool }
#[derive(Clone, Debug)]
pub struct GarbageSettings { pub enabled: bool }
/// A cell node's trust: the cell it serves and its observation of that cell's grant-root stream. Capability chains
/// admit under it, and the node's configured access holds only while the cell records the node's policy in it.
#[derive(Clone)]
pub struct CellTrust {
    pub realm: rtdb_domain::names::CellName,
    pub roots: std::sync::Arc<dyn rtdb_auth::PolicyLookup>,
}

#[derive(Clone)]
pub struct NodeConfiguration {
    pub scratch_parent: PathBuf,
    pub playground: bool,
    /// The pgwire service, absent when the process serves no pgwire.
    pub pgwire: Option<PgwireSettings>,
    /// The gRPC services, absent only for an ingest configuration, which serves nothing.
    pub grpc: Option<GrpcSettings>,
    #[cfg(feature = "servers")]
    pub database_admin: Option<std::sync::Arc<dyn rtdb_adapter_services::admin::database::DatabaseAdminAuthority>>,
    #[cfg(feature = "servers")]
    pub adapter_lifecycle: Option<std::sync::Arc<rtdb_adapter_services::cell::lifecycle::PoolLifecycle>>,
    #[cfg(feature = "servers")]
    pub adapter_heads: Option<std::sync::Arc<rtdb_adapter_services::cell::heads::route::NodeHeads>>,
    pub cell_trust: Option<CellTrust>,
    pub memory_cache: MemoryCacheSettings,
    pub disk_cache: Option<DiskCacheSettings>,
    pub nvme_cache: Option<std::sync::Arc<NvmeCacheSettings>>,
    pub peer_cache: PeerCacheSettings,
    /// The configured node time zone; defaults to `UTC`.
    pub default_timezone: Option<String>,
    /// The statement timeout every session opens with (`statementTimeout`, ISO-8601); none by default.
    /// It ends a statement of pgwire, Flight SQL and the native service, and bounds how long a commit is sent again.
    pub statement_timeout: Option<Duration>,
    pub compactor: CompactorSettings,
    pub garbage: GarbageSettings,
    pub search: SearchSettings,
    pub auth: AuthConfig,
    pub tracing: TracingSettings,
    pub modules: Vec<ModuleSettings>,
    /// The bound AWS use a CloudWatch module publishes through, joined from the process's providers; never decoded.
    pub cloudwatch: Option<rtdb_outbound::AwsScope>,
    pub read_only_databases: bool,
    pub node_id: String,
    /// Overrides the per-query spill limit: `query.spillLimitBytes`.
    pub query_spill_limit_bytes: Option<u64>,
    pub domain_storage: DomainSettings,
    pub analytical: AnalyticalSettings<Option<u64>>,
}
impl std::fmt::Debug for NodeConfiguration {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("NodeConfiguration").field("node_id", &self.node_id).finish_non_exhaustive()
    }
}

impl NodeConfiguration {
    /// Mounts the pool's lifecycle route on the ordinary Flight listener.
    #[cfg(feature = "servers")]
    pub fn with_adapter_lifecycle(mut self, route: std::sync::Arc<rtdb_adapter_services::cell::lifecycle::PoolLifecycle>) -> Self {
        self.adapter_lifecycle = Some(route);
        self
    }

    /// Joins the process's bound CloudWatch use to the configured CloudWatch module.
    pub fn with_cloudwatch(mut self, scope: Option<rtdb_outbound::AwsScope>) -> Self {
        self.cloudwatch = scope;
        self
    }

    /// Serves the adapter's batched head read on the ordinary Flight listener through `route`.
    #[cfg(feature = "servers")]
    pub fn with_adapter_heads(mut self, route: std::sync::Arc<rtdb_adapter_services::cell::heads::route::NodeHeads>) -> Self {
        self.adapter_heads = Some(route);
        self
    }

    /// A node's or worker's engine settings, the `engine` mapping of its configuration document. They name no medium:
    /// the deployment does, and `rtdb-deploy` resolves secret references on secret fields before calling here. No ambient
    /// process environment variable is consulted (Pass O §3.3, N18). A null mapping takes every default.
    /// CloudWatch export comes from the deployment document.
    #[cfg(any(test, feature = "role-sql"))]
    pub fn from_engine(value: Yaml, wall: std::time::SystemTime) -> Result<Self> {
        Self::from_engine_with_roles(value, wall, sql_roles)
    }

    /// Decodes engine settings using the launcher's role membership parser.
    pub fn from_engine_with_roles(value: Yaml, _wall: std::time::SystemTime, parse_roles: RoleParser) -> Result<Self> {
        let value = setting_step::engine_document(value.is_null(), value).unwrap_or_else(empty);
        reject_retired_compactor_setting(&value)?;
        hosted::check(&value)?;
        let mut fields = YamlFields::new(value, "node")?;
        let shared = decode_shared_fields(&mut fields)?;
        let configuration = decode_serving_config(&mut fields, shared, parse_roles)?;
        fields.finish()?;
        Ok(configuration)
    }
}

struct SharedConfigFields {
    memory_cache: MemoryCacheSettings,
    disk_cache: Option<DiskCacheSettings>,
    peer_cache: PeerCacheSettings,
    node_id: String,
    query_spill_limit_bytes: Option<u64>,
    domain_storage: DomainSettings,
}

fn default_node_id() -> String {
    let generated = uuid::Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()).to_string();
    match generated.split('-').next() {
        Some(prefix) => prefix.into(),
        None => "rtdb".into(),
    }
}

fn decode_shared_fields(fields: &mut YamlFields) -> Result<SharedConfigFields> {
    let memory_cache = config_step::configured(fields.take("memoryCache").map(memory_cache).transpose()?, MemoryCacheSettings::default());
    let disk_cache = fields.take_nullable("diskCache").map(disk_cache).transpose()?;
    let peer_cache = config_step::configured(fields.take("peerCache").map(peer_cache).transpose()?, PeerCacheSettings::default());
    let node_id = match fields.string("nodeId")? {
        Some(id) => id,
        None => default_node_id(),
    };
    let query_spill_limit_bytes = query_spill_limit(fields.take("query"))?;
    let domain_storage = config_step::configured(fields.take_nullable("domainStorage").map(DomainSettings::decode).transpose()?, DomainSettings::default());
    Ok(SharedConfigFields { memory_cache, disk_cache, peer_cache, node_id, query_spill_limit_bytes, domain_storage })
}

fn decode_serving_services(fields: &mut YamlFields) -> Result<(Option<PgwireSettings>, Option<GrpcSettings>, AnalyticalSettings<Option<u64>>, Option<String>, Option<Duration>)> {
    let pgwire = Some(match fields.take("pgwire").map(pgwire).transpose()? {
        Some(v) => v,
        None => PgwireSettings::default(),
    });
    let typed_read_time = duration(fields, "typedReadTimeout", TYPED_READ_SECONDS)?;
    let grpc = Some(grpc(fields.take("paging"), fields.take("flightSql"), typed_read_time)?);
    let analytical = analytical(fields.take_nullable("analytical"))?;
    let default_timezone = fields.string("defaultTz")?.as_deref().map(rtdb_storage_encoding::zone::ZoneId::parse).transpose()?.map(|zone| zone.to_string());
    let statement_timeout = fields.string("statementTimeout")?.as_deref().map(parse_duration).transpose()?
        .filter(|timeout| config_step::statement_timeout_kept(timeout.is_zero()));
    Ok((pgwire, grpc, analytical, default_timezone, statement_timeout))
}

fn decode_serving_modules(fields: &mut YamlFields) -> Result<(Vec<ModuleSettings>, bool)> {
    let raw_modules = match fields.sequence("modules")? {
        Some(list) => list,
        None => Vec::new(),
    };
    let modules = raw_modules.into_iter().map(module).collect::<Result<_>>()?;
    let read_only_databases = match fields.boolean("readOnlyDatabases")? {
        Some(v) => v,
        None => false,
    };
    Ok((modules, read_only_databases))
}

fn decode_serving_config(
    fields: &mut YamlFields, shared: SharedConfigFields, parse_roles: RoleParser,
) -> Result<NodeConfiguration> {
    let (pgwire, grpc, analytical, default_timezone, statement_timeout) = decode_serving_services(fields)?;
    let compactor = compactor(fields.take("compactor"))?;
    let garbage = garbage(fields.take("garbageCollector"))?;
    let search = search(fields.take("search"))?;
    let auth = configured_access_with_roles(fields.take("authn"), parse_roles)?;
    #[cfg(feature = "servers")]
    let database_admin = authentication::database_administrators(
        fields.sequence("databaseAdminPrincipals")?, fields.sequence("databaseCreatePrincipals")?,
    )?;
    #[cfg(not(feature = "servers"))]
    {
        fields.sequence("databaseAdminPrincipals")?;
        fields.sequence("databaseCreatePrincipals")?;
    }
    let tracing = tracing(fields.take("tracer"))?;
    let (modules, read_only_databases) = decode_serving_modules(fields)?;
    let config = NodeConfiguration {
        scratch_parent: config_step::configured(fields.string("scratchParent")?.map(PathBuf::from), rtdb_scratch::SCRATCH_PARENT.into()),
        playground: false, pgwire, grpc,
        #[cfg(feature = "servers")]
        database_admin,
        #[cfg(feature = "servers")]
        adapter_lifecycle: None,
        #[cfg(feature = "servers")]
        adapter_heads: None,
        cell_trust: None,
        memory_cache: shared.memory_cache, disk_cache: shared.disk_cache, nvme_cache: None, peer_cache: shared.peer_cache,
        default_timezone, statement_timeout, compactor, garbage, search, auth, tracing, modules,
        cloudwatch: None, read_only_databases, query_spill_limit_bytes: shared.query_spill_limit_bytes,
        node_id: shared.node_id, domain_storage: shared.domain_storage, analytical,
    };
    config.validate_analytical()?;
    Ok(config)
}

fn reject_retired_compactor_setting(value: &Yaml) -> Result<()> {
    if value.get("compactor").and_then(|compactor| compactor.get("automatic")).is_some() {
        return Err(invalid("Remove the retired configuration key 'compactor.automatic'"));
    }
    Ok(())
}

/// Reads `query.spillLimitBytes`.
/// - Errors: a value that is not a non-negative byte count, or an unknown key in the `query` section.
fn query_spill_limit(value: Option<Yaml>) -> Result<Option<u64>> {
    let mut fields = YamlFields::new(value.unwrap_or_else(empty), "query")?;
    let configured = fields.string("spillLimitBytes")?;
    fields.finish()?;
    configured.map(|text| text.trim().parse::<u64>().map_err(|_| invalid("query.spillLimitBytes must be a non-negative byte count")))
        .transpose()
}

fn pgwire(value: Yaml) -> Result<PgwireSettings> {
    let mut fields = YamlFields::new(value, "pgwire")?;
    let connections = positive(fields.integer("maxConnections")?.unwrap_or(42) as i64, "pgwire.maxConnections")?;
    fields.finish()?;
    Ok(PgwireSettings { connections })
}
fn decode_flight_sql(flight_sql: Option<Yaml>) -> Result<Option<FlightSettings>> {
    let is_null = matches!(flight_sql, Some(Yaml::Null));
    match (config_step::flight_sql_presence(flight_sql.is_some(), is_null), flight_sql) {
        (config_step::FlightSqlKind::DefaultSettings, _) => Ok(Some(FlightSettings::default())),
        (config_step::FlightSqlKind::Unmounted, _) => Ok(None),
        (config_step::FlightSqlKind::Configured, Some(value)) => Ok(Some(flight(value)?)),
        (config_step::FlightSqlKind::Configured, None) => Ok(Some(FlightSettings::default())),
    }
}

/// Decodes the gRPC services' paging and their optional Flight SQL service, which `flightSql: null` unmounts.
fn grpc(paging: Option<Yaml>, flight_sql: Option<Yaml>, typed_read_time: Duration) -> Result<GrpcSettings> {
    if !config_step::duration_is_positive(typed_read_time.as_secs(), typed_read_time.subsec_nanos()) {
        return Err(invalid("typedReadTimeout must be positive"));
    }
    let flight_sql = decode_flight_sql(flight_sql)?;
    let mut fields = YamlFields::new(match paging { Some(v) => v, None => empty() }, "paging")?;
    let page_token_ttl = duration(&mut fields, "pageTokenTtl", 900)?;
    if !config_step::duration_is_positive(page_token_ttl.as_secs(), page_token_ttl.subsec_nanos()) {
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
fn parse_analytical_u64(fields: &mut YamlFields) -> Result<Option<u64>> {
    match fields.nullable_string("analyticalMemoryBytes")? {
        Some(text) => Ok(Some(text.parse::<u64>().map_err(|_| invalid("analytical.analyticalMemoryBytes must be a positive integer"))?)),
        None => Ok(None),
    }
}

fn parse_analytical_u32(fields: &mut YamlFields) -> Result<Option<u32>> {
    match fields.nullable_string("parallelSlices")? {
        Some(text) => Ok(Some(text.parse::<u32>().map_err(|_| invalid("analytical.parallelSlices must be a positive integer"))?)),
        None => Ok(None),
    }
}

fn parse_analytical_endpoints(fields: &mut YamlFields) -> Result<Vec<String>> {
    match fields.sequence("analyticalEndpoints")? {
        Some(values) => values.iter().map(|value| scalar_string(value, "analytical.analyticalEndpoints")).collect(),
        None => Ok(Vec::new()),
    }
}

fn analytical_reader(fields: &mut YamlFields) -> Result<bool> {
    match fields.string("mode")?.as_deref() {
        None | Some("read_write") => Ok(false),
        Some("stateless_reader") => Ok(true),
        Some(other) => Err(invalid(format!(
            "analytical.mode must be 'read_write' or 'stateless_reader', got '{other}'"
        ))),
    }
}

fn analytical(value: Option<Yaml>) -> Result<AnalyticalSettings<Option<u64>>> {
    let Some(value) = value else {
        return Ok(AnalyticalSettings::default());
    };
    let mut fields = YamlFields::new(value, "analytical")?;
    let reader = analytical_reader(&mut fields)?;
    let analytical_memory_bytes = parse_analytical_u64(&mut fields)?;
    let parallel_slices = parse_analytical_u32(&mut fields)?;
    let analytical_endpoints = parse_analytical_endpoints(&mut fields)?;
    fields.finish()?;
    if let Some(fault) = setting_step::analytical_fault(setting_step::Analytical {
        reader, memory_bytes: analytical_memory_bytes, slices: parallel_slices, endpoints: !analytical_endpoints.is_empty(),
    }) {
        return Err(invalid(fault.reason()));
    }
    if !config_step::memory_fits(reader, analytical_memory_bytes) {
        return Err(invalid("analytical.analyticalMemoryBytes exceeds addressable memory"));
    }
    analytical_mode(reader, analytical_memory_bytes, parallel_slices, analytical_endpoints)
}

fn analytical_mode(reader: bool, analytical_memory_bytes: Option<u64>, slices: Option<u32>, endpoints: Vec<String>)
    -> Result<AnalyticalSettings<Option<u64>>>
{
    if reader { return Ok(AnalyticalSettings::StatelessReader { analytical_memory_bytes }); }
    for uri in &endpoints { validate_analytical_endpoint_uri(uri)?; }
    Ok(AnalyticalSettings::ReadWrite { parallel_slices: node::node_step::slice_count(slices), endpoints })
}

fn memory_cache(value: Yaml) -> Result<MemoryCacheSettings> {
    let mut fields = YamlFields::new(value, "memoryCache")?;
    let (bytes, maximum_ratio) = cache_size(&mut fields, "memoryCache", 0.5)?;
    let maximum_bytes = bytes.map(|bytes| usize::try_from(bytes).map_err(|_| invalid("memoryCache.maxSizeBytes exceeds addressable memory"))).transpose()?;
    fields.finish()?;
    Ok(MemoryCacheSettings { maximum_bytes, maximum_ratio })
}
fn disk_cache(value: Yaml) -> Result<DiskCacheSettings> {
    let mut fields = YamlFields::new(value, "diskCache")?;
    let path = fields.required_string("path")?.into();
    let (maximum_bytes, maximum_ratio) = cache_size(&mut fields, "diskCache", 0.75)?;
    fields.finish()?;
    Ok(DiskCacheSettings { path, maximum_bytes, maximum_ratio })
}
/// The size of a cache: its bytes where they are stated, and the ratio that decides otherwise.
fn cache_size(fields: &mut YamlFields, section: &str, default_ratio: f64) -> Result<(Option<u64>, f64)> {
    let bytes = nullable_i64(fields, "maxSizeBytes")?;
    let stated_ratio = ratio(fields, "maxSizeRatio")?;
    let bytes = setting_step::cache_size(bytes, stated_ratio.is_some()).map_err(|fault| invalid(match fault {
        SizeFault::Twice => format!("{section} takes maxSizeBytes or maxSizeRatio, not both"),
        SizeFault::NotPositive => format!("{section}.maxSizeBytes must be positive"),
    }))?;
    Ok((bytes, stated_ratio.unwrap_or(default_ratio)))
}
fn peer_cache(value: Yaml) -> Result<PeerCacheSettings> {
    let mut fields = YamlFields::new(value, "peerCache")?;
    let defaults = PeerCacheSettings::default();
    let enabled = config_step::configured(fields.boolean("enabled")?, defaults.enabled);
    let timeout = config_step::configured(fields.string("timeout")?.map(|value| parse_duration(&value)).transpose()?, defaults.timeout);
    if !config_step::duration_is_positive(timeout.as_secs(), timeout.subsec_nanos()) {
        return Err(invalid("peerCache.timeout must be positive"));
    }
    fields.finish()?;
    Ok(PeerCacheSettings { enabled, timeout })
}
/// Compaction threads where the configuration states none: half the available processors, and at least one.
pub fn default_compaction_threads() -> usize {
    config_step::default_compaction_threads_for(std::thread::available_parallelism().map_or(1, usize::from))
}

fn compactor(value: Option<Yaml>) -> Result<CompactorSettings> {
    let mut fields = YamlFields::new(value.unwrap_or_else(empty), "compactor")?;
    let threads = match fields.integer("threads")? {
        Some(count) => setting_step::threads(count).ok_or_else(|| invalid("compactor.threads must not be negative. Zero switches the compactor off"))?,
        None => default_compaction_threads(),
    };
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
    let result = SearchSettings { enabled: fields.boolean("enabled")?.unwrap_or(true) };
    fields.finish()?;
    Ok(result)
}
fn bool_or(fields: &mut YamlFields, key: &str, default: bool) -> Result<bool> {
    match fields.boolean(key)? {
        Some(v) => Ok(v),
        None => Ok(default),
    }
}
fn string_or(fields: &mut YamlFields, key: &str, default: &str) -> Result<String> {
    match fields.string(key)? {
        Some(v) => Ok(v),
        None => Ok(default.into()),
    }
}
fn tracing(value: Option<Yaml>) -> Result<TracingSettings> {
    let mut fields = YamlFields::new(match value { Some(v) => v, None => empty() }, "tracer")?;
    let result = TracingSettings {
        enabled: bool_or(&mut fields, "enabled", false)?,
        endpoint: string_or(&mut fields, "endpoint", "http://localhost:4318/v1/traces")?,
        ca_anchors: outbound_anchors(&mut fields)?,
        service_name: string_or(&mut fields, "serviceName", "rtdb")?,
        query_tracing: bool_or(&mut fields, "queryTracing", true)?,
        transaction_tracing: bool_or(&mut fields, "transactionTracing", true)?,
    };
    fields.finish()?;
    Ok(result)
}
fn outbound_anchors(fields: &mut YamlFields) -> Result<Option<rtdb_outbound::TrustAnchors>> {
    fields.nullable_string("caCertificate")?.map(|pem| {
        if !config_step::ca_bundle_size_valid(pem.len()) { return Err(invalid("caCertificate must be a PEM bundle up to 64 KiB")); }
        rtdb_outbound::TrustAnchors::from_pem(pem.as_bytes())
    }).transpose()
}
fn otlp(fields: &mut YamlFields) -> Result<OtlpSettings> {
    let endpoint = ExportEndpoint { url: fields.required_string("endpoint")?, anchors: outbound_anchors(fields)? };
    OtlpSettings::new(endpoint, duration(fields, "interval", 15)?)
}
fn module(value: Yaml) -> Result<ModuleSettings> {
    let (tag, mut fields) = YamlFields::tagged(value, "module")?;
    let result = match tag.as_str() {
        "!Otlp" => ModuleSettings::Otlp(otlp(&mut fields)?),
        "!CloudWatch" => ModuleSettings::CloudWatch { namespace: fields.string("namespace")?.unwrap_or_else(|| "rtdb.metrics".into()) },
        _ => return Err(invalid(format!("Unknown module configuration tag '{tag}'"))),
    };
    fields.finish()?;
    Ok(result)
}
fn empty() -> Yaml { Yaml::Mapping(Default::default()) }
fn positive(value: i64, key: &str) -> Result<usize> {
    config_step::positive_i64(value)
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| invalid(format!("{key} must be positive")))
}
fn integer(fields: &mut YamlFields, key: &str, default: i64) -> Result<i64> { fields.string(key)?.map(|value| value.parse().map_err(|_| invalid(format!("{key} must be an integer")))).transpose().map(|value| value.unwrap_or(default)) }
fn nullable_i64(fields: &mut YamlFields, key: &str) -> Result<Option<i64>> { fields.nullable_string(key)?.map(|value| value.parse().map_err(|_| invalid(format!("{key} must be an integer")))).transpose() }
fn ratio(fields: &mut YamlFields, key: &str) -> Result<Option<f64>> {
    let Some(value) = fields.string(key)? else { return Ok(None) };
    value.parse::<f64>().ok().filter(|value| config_step::ratio_bounds_valid(*value > 0.0, *value <= 1.0)).map(Some)
        .ok_or_else(|| invalid(format!("{key} must be greater than zero and at most one")))
}
fn duration(fields: &mut YamlFields, key: &str, seconds: u64) -> Result<Duration> { fields.string(key)?.map(|value| parse_duration(&value)).transpose().map(|value| value.unwrap_or(Duration::from_secs(seconds))) }
/// The control process's `configuredAccess`: the configured access policy of the cell's nodes, in the exact shape of
/// a node engine's `authn` section, whose digest Control records in the grant-root stream. `rtdb-deploy` resolves its
/// secret references first; no ambient process environment variable is consulted. Omission is the default engine
/// `authn` under the same rule, which configures no account.
#[cfg(any(test, feature = "role-sql"))]
pub fn configured_access(value: Option<Yaml>) -> Result<AuthConfig> {
    configured_access_with_roles(value, sql_roles)
}

/// Decodes control policy with the same parser as the node engine.
pub fn configured_access_with_roles(value: Option<Yaml>, parse_roles: RoleParser) -> Result<AuthConfig> {
    let configured = value.map(|value| authentication::decode(value, parse_roles));
    setting_step::authentication_step(configured, AuthConfig::Disabled)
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
    let (seconds, fraction) = config_step::non_negative_duration_nanos_parts(nanos)
        .ok_or_else(|| invalid("Duration must be nonnegative"))?;
    Ok(Duration::new(seconds, fraction))
}

/// Parses an ISO-8601 duration of days, hours, minutes and seconds that may be negative, as `java.time.Duration.parse`.
#[cfg(any(test, feature = "test-support"))]
pub fn parse_signed_duration(value: &str) -> Result<chrono::TimeDelta> {
    let nanos = duration_nanos(value)?;
    let seconds = i64::try_from(nanos.div_euclid(1_000_000_000)).map_err(|_| invalid("Duration exceeds range"))?;
    chrono::TimeDelta::new(seconds, nanos.rem_euclid(1_000_000_000) as u32).ok_or_else(|| invalid("Duration exceeds range"))
}

fn duration_range_error() -> Anomaly { invalid("Duration exceeds range") }

fn accumulate_duration_parts(captures: &regex::Captures<'_>) -> Result<i128> {
    let mut nanos = 0i128;
    for (index, factor) in [(2, 86400i128), (3, 3600), (4, 60), (5, 1)] {
        if let Some(matched) = captures.get(index) {
            let parsed = matched.as_str().parse::<i128>().map_err(|_| duration_range_error())?;
            let scaled = parsed.checked_mul(factor * 1_000_000_000).ok_or_else(duration_range_error)?;
            nanos = nanos.checked_add(scaled).ok_or_else(duration_range_error)?;
        }
    }
    Ok(nanos)
}

fn duration_fraction_nanos(captures: &regex::Captures<'_>) -> Result<i128> {
    let Some(fraction) = captures.get(6) else { return Ok(0); };
    let Some(scale) = config_step::duration_fraction_scale(fraction.len()) else { return Ok(0); };
    let parsed = fraction.as_str().parse::<i128>().map_err(|_| invalid("Invalid duration fraction"))?;
    let sign = if captures.get(5).is_some_and(|seconds| seconds.as_str().starts_with('-')) { -1 } else { 1 };
    Ok(parsed * (scale as i128) * sign)
}

fn duration_nanos(value: &str) -> Result<i128> {
    let regex = regex::Regex::new(r"(?i)^([+-]?)P(?:([+-]?\d+)D)?(?:T(?:([+-]?\d+)H)?(?:([+-]?\d+)M)?(?:([+-]?\d+)(?:[.,](\d{0,9}))?S)?)?$").map_err(|error| invalid(error.to_string()))?;
    let captures = regex.captures(value).ok_or_else(|| invalid("Duration must use ISO-8601 days, hours, minutes and seconds"))?;
    if !config_step::duration_components_present(
        captures.get(2).is_some(), captures.get(3).is_some(), captures.get(4).is_some(), captures.get(5).is_some(),
        value.to_ascii_uppercase().contains('T'),
    ) {
        return Err(invalid("Duration has no components"));
    }
    let base = accumulate_duration_parts(&captures)?;
    let mut nanos = base.checked_add(duration_fraction_nanos(&captures)?).ok_or_else(duration_range_error)?;
    if captures.get(1).is_some_and(|sign| sign.as_str() == "-") {
        nanos = nanos.checked_neg().ok_or_else(duration_range_error)?;
    }
    Ok(nanos)
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_NODE_CONFIG, message) }

#[cfg(test)]
mod tests {
    use super::*;
    use super::yaml::parse_yaml;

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
            "analytical: {mode: stateless_reader, analyticalMemoryBytes: 67108864}",
        ).unwrap();
        assert!(reader.is_stateless_analytical_reader());
        assert_eq!(reader.serving_role(), rtdb_database::serving::ServingRole::StatelessAnalytical);
        assert_eq!(reader.analytical_memory_bytes(16 << 20).unwrap(), Some(67_108_864));
        let inherited = decode("analytical: {mode: stateless_reader}").unwrap();
        assert_eq!(inherited.analytical_memory_bytes(16 << 20).unwrap(), Some(16 << 20));
        assert!(inherited.analytical_memory_bytes(0).is_err());

        let coordinator = decode(
            "analytical: {mode: read_write, parallelSlices: 4, analyticalEndpoints: ['grpc+tls://r1:50051', 'grpc+tls://r2:50051']}",
        ).unwrap();
        assert!(!coordinator.is_stateless_analytical_reader());
        #[cfg(feature = "flight-sql")]
        {
            let flight_settings = coordinator.grpc.as_ref().unwrap().flight_sql.as_ref().unwrap();
            let transport = coordinator
                .flight_transport(flight_settings, Duration::from_secs(900), 16 << 20, &["grpc+tls://live-r0:50051".into()])
                .unwrap();
            assert!(matches!(transport.analytical, AnalyticalSettings::ReadWrite { .. }));
            assert_eq!(transport.analytical.parallel_slices(), 4);
            assert_eq!(
                transport.analytical.endpoints(),
                vec![
                    "grpc+tls://live-r0:50051".to_owned(),
                    "grpc+tls://r1:50051".to_owned(),
                    "grpc+tls://r2:50051".to_owned(),
                ]
            );
        }

        for bad in [
            "analytical: {mode: unknown_mode}",
            "analytical: {mode: stateless_reader, analyticalMemoryBytes: 0}",
            "analytical: {mode: stateless_reader, analyticalMemoryBytes: -1}",
            "analytical: {mode: read_write, parallelSlices: 0}",
            "analytical: {mode: read_write, analyticalMemoryBytes: 67108864}",
            "analytical: {mode: stateless_reader, parallelSlices: 2}",
            "analytical: {mode: stateless_reader, analyticalEndpoints: ['grpc+tls://r1:50051']}",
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

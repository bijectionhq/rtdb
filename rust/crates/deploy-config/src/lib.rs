//! The process document, independent of provider startup, network clients and host services.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]

use std::{fmt::Debug, net::SocketAddr, path::PathBuf};
use serde::{Deserialize, de::DeserializeOwned};
use serde_yaml::Value as Yaml;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod process_step;
pub mod secret;

/// The deployment and leaves interpreted by the consumer of a process document.
pub trait Fields: Clone + Debug + PartialEq {
    type Deployment: Clone + Debug + PartialEq + DeserializeOwned;
    type PoolClass: Clone + Debug + PartialEq + DeserializeOwned;
    type AccountId: Clone + Debug + PartialEq + DeserializeOwned;
    type AssignmentRoot: Clone + Debug + PartialEq + DeserializeOwned;
    type GenesisDatabase: Clone + Debug + PartialEq + DeserializeOwned;
}

/// The document a process runs from.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[serde(bound(deserialize = ""))]
pub struct Config<T: Fields> {
    #[serde(with = "serde_yaml::with::singleton_map")]
    pub deployment: T::Deployment,
    #[serde(with = "serde_yaml::with::singleton_map")]
    pub process: Process<T>,
}

/// The process a document runs, and its own sections.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[serde(bound(deserialize = ""))]
pub enum Process<T: Fields> {
    Node(NodeProcess<T>),
    Worker(WorkerProcess),
    Follower(FollowerProcess),
    Ingress(IngressProcess),
    Control(ControlProcess<T>),
    Local(LocalProcess<T>),
}

/// One local process running Control and a node under separate identities.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[serde(bound(deserialize = ""))]
pub struct LocalProcess<T: Fields> {
    /// Optional address for this process's public HTTP probes.
    #[serde(default)]
    pub probe: Option<SocketAddr>,
    /// Control's certificate under the deployment's trust anchors. The deployment's identity belongs to the node.
    pub control_identity: CertificateFiles,
    pub control: ControlProcess<T>,
    pub node: NodeProcess<T>,
}

/// A node: the agent, the relay and the serving engine.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[serde(bound(deserialize = ""))]
pub struct NodeProcess<T: Fields> {
    /// Optional address for this process's public HTTP probes.
    #[serde(default)]
    pub probe: Option<SocketAddr>,
    /// Where the node accepts verified peers.
    pub peer: SocketAddr,
    /// The address peers use when the peer listener binds on all interfaces.
    #[serde(default)]
    pub advertise_host: Option<String>,
    /// The port the node's client front terminates client TLS on, on the peer listener's IP; `NODE_CLIENT_PORT` when
    /// absent. The node advertises the address it bound in its member record, and the edge dials exactly that.
    #[serde(default)]
    pub client_port: Option<u16>,
    /// The node's zone; the agent's default when absent.
    #[serde(default)]
    pub zone: Option<String>,
    /// The node's disk cache directory.
    pub cache: PathBuf,
    /// Bounds on per-database retained bytes and on one record's size.
    pub quota_bytes: u64,
    pub max_record_bytes: usize,
    /// The class used by hosted database placement. Standalone pools can omit it.
    #[serde(default)]
    pub pool_class: Option<T::PoolClass>,
    /// The most nodes the node's pool scales to (its pool root's node service maximum), published in the pool's
    /// envelope; absent in a cell that bounds none.
    #[serde(default)]
    pub max_nodes: Option<std::num::NonZeroU32>,
    /// The pool class's reads per second per follower.
    #[serde(default)]
    pub follower_read_target: Option<std::num::NonZeroU32>,
    /// Whether the node serves pgwire.
    #[serde(default)]
    pub pgwire: Pgwire,
    /// A local deployment node's loopback developer listener; refused in any other deployment.
    #[serde(default)]
    pub local: Option<LocalListener>,
    /// How many hint leaves the node reads per keeper zone; Logkeeper's default when absent.
    #[serde(default)]
    pub node_buckets: Option<usize>,
    /// How many appends each of the node's writers keeps in flight (Logkeeper API-v1 §5.4), from 1 to 1024;
    /// Logkeeper's default (16) when absent.
    #[serde(default)]
    pub pipeline_depth: Option<usize>,
    /// How many writes a single-owner writer can hold in a burst. Defaults to 64.
    #[serde(default)]
    pub burst_capacity: Option<usize>,
    #[serde(default)]
    pub member_ttl_secs: Option<u64>,
    #[serde(default)]
    pub max_holdings: Option<usize>,
    #[serde(default)]
    pub activations: Option<usize>,
    #[serde(default)]
    pub drain_per_second: Option<u32>,
    /// Whether this node's writers compact their own databases; off when the pool has workers.
    #[serde(default = "process_step::local_compaction")]
    pub local_compaction: bool,
    /// The node's allocation limit; unbounded when absent.
    #[serde(default)]
    pub memory_limit_bytes: Option<usize>,
    /// The serving engine's settings.
    #[serde(default)]
    pub engine: Yaml,
}

/// Whether a node serves pgwire (wave 46 P4: pgwire is optional, and off for a pool reached only by typed gRPC).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Pgwire {
    /// The node runs its pgwire service, under the engine's `pgwire` settings, and its client front accepts ALPN
    /// `postgresql`.
    #[default]
    Served,
    /// The node runs no pgwire service, and its engine names no `pgwire` section.
    Off,
}

/// `process.node.local`: the plaintext loopback addresses a local deployment's node serves developer clients on,
/// beside its client front.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LocalListener {
    /// Where the node serves pgwire; requires `pgwire: served`.
    #[serde(default)]
    pub pgwire: Option<SocketAddr>,
    /// Where the node serves its gRPC services, Flight SQL among them unless the engine unmounts it.
    #[serde(default)]
    pub grpc: Option<SocketAddr>,
}

/// A worker: compaction jobs from its pool's nodes.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerProcess {
    /// Optional address for this process's public HTTP probes.
    #[serde(default)]
    pub probe: Option<SocketAddr>,
    /// The worker's peer listener: its pool's nodes dispatch jobs to it, and its zone reads its peer cache from it.
    pub peer: SocketAddr,
    #[serde(default)]
    pub advertise_host: Option<String>,
    #[serde(default)]
    pub zone: Option<String>,
    /// The worker's disk cache, when the engine settings name none.
    #[serde(default)]
    pub cache: Option<PathBuf>,
    #[serde(default)]
    pub memory_limit_bytes: Option<usize>,
    #[serde(default)]
    pub engine: Yaml,
}

/// A read follower: it serves the pool reads its pool's nodes relay to it, and writes no database.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FollowerProcess {
    /// Optional address for this process's public HTTP probes.
    #[serde(default)]
    pub probe: Option<SocketAddr>,
    /// Where the follower accepts its pool's nodes' relayed reads.
    pub peer: SocketAddr,
    /// The address peers use when the peer listener binds on all interfaces.
    #[serde(default)]
    pub advertise_host: Option<String>,
    /// The follower's zone; the agent's default when absent.
    #[serde(default)]
    pub zone: Option<String>,
    /// The follower's disk cache directory.
    pub cache: PathBuf,
    /// How many hint leaves the follower reads per keeper zone; Logkeeper's default when absent.
    #[serde(default)]
    pub node_buckets: Option<usize>,
    #[serde(default)]
    pub member_ttl_secs: Option<u64>,
    /// How many databases the follower follows at once; sized from its memory when absent.
    #[serde(default)]
    pub max_followed: Option<usize>,
    /// The follower's allocation limit; unbounded when absent.
    #[serde(default)]
    pub memory_limit_bytes: Option<usize>,
    /// The serving engine's settings.
    #[serde(default)]
    pub engine: Yaml,
}

/// The cell's single TLS listener for spliced pgwire and routed HTTP/2.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IngressProcess {
    /// Dedicated TCP reactors. Omit to use the process runtime.
    #[serde(default)]
    pub ingress_workers: Option<std::num::NonZeroUsize>,
    /// Optional address for this process's public HTTP probes.
    #[serde(default)]
    pub probe: Option<SocketAddr>,
    /// The cell the edge routes into.
    pub cell: String,
    pub listen: SocketAddr,
    /// CA anchors for pool grants in HTTP/2 client certificates. Defaults to the cell's CA anchors.
    #[serde(default)]
    pub client_ca_pem: Option<String>,
    #[serde(default)]
    pub k: Option<usize>,
    #[serde(default)]
    pub max_connections: Option<usize>,
    #[serde(default)]
    pub max_connections_per_pool: Option<usize>,
    /// How long the edge lets its clients finish when it stops. With 9 seconds for the rest it has to fit the stop limit of the
    /// container, which is 30 seconds in the Terraform module.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
}

/// The control process: the admin API and `route/`.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[serde(bound(deserialize = ""))]
pub struct ControlProcess<T: Fields> {
    /// Optional address for this process's public HTTP probes.
    #[serde(default)]
    pub probe: Option<SocketAddr>,
    pub peer: SocketAddr,
    pub operator: SocketAddr,
    #[serde(default)]
    pub home_account: Option<T::AccountId>,
    #[serde(default)]
    pub advertise_host: Option<String>,
    /// The public half of the cell's KMS assignment key, base64 DER SubjectPublicKeyInfo, which the process registers
    /// as the cell's first grant root when the cell has published none (round 28 items 6 and 8). Absent for a cell
    /// with no assignment key.
    #[serde(default)]
    pub assignment_root: Option<T::AssignmentRoot>,
    #[serde(default)]
    pub genesis_databases: Vec<T::GenesisDatabase>,
    /// `domainStorage.legalErasureBound` as an ISO-8601 duration, the same text the deployment gives every node: the
    /// bound every database drop the control process admits states its deadline under (K11). Required, with no
    /// default, so a cell never inherits a legal bound silently: a control process without it refuses to start.
    pub legal_erasure_bound: String,
    /// The cell's configured access policy in the exact shape of the node engine `authn` section, whose digest the
    /// control process records as the cell's configured policy revision. A node whose own `authn` grants differ refuses
    /// every configured-grant access. Omission is the default engine `authn`, which configures no account.
    #[serde(default)]
    pub configured_access: Option<Yaml>,
    /// Only `modules`, in the shape of the node engine's: where the process sends its metrics.
    #[serde(default)]
    pub engine: Yaml,
}

impl<T: Fields> Config<T> {
    pub fn parse(text: &str) -> Result<Self, serde_yaml::Error> {
        serde_yaml::from_str(text)
    }
}

/// A cell on one machine's disk: registers, objects and keys under absolute local directories, and a pre-issued
/// identity.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Local {
    /// The cell's registers under `registers/`, Logkeeper's under `logkeeper/`, and the storage domain's objects under
    /// `objects/<domain>/`.
    pub directory: PathBuf,
    /// The cell CA's anchors, PEM.
    pub trust: PathBuf,
    pub identity: CertificateFiles,
    pub keepers: Keepers,
    pub domain: String,
    pub keys: FileKeyHome,
}

/// A PEM certificate and its PKCS#8 DER private key: a node identity that is never renewed.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CertificateFiles {
    pub certificate: PathBuf,
    pub private_key: PathBuf,
}

/// Optional X-7 clock uncertainty envelope configured for the cell's keepers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ClockBoundsConfig {
    pub max_behind_us: u64,
    pub max_ahead_us: u64,
    pub max_rate_ppm: u32,
}

/// The cell's keepers: the zones whose hints a node reads, their writer silence `q` (every segment that a node
/// starts names it, and a keeper with a shorter `quiet_ms` refuses the segment), optional X-7 clock uncertainty bounds floor,
/// and the operator whose word about a destroyed store counts.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Keepers {
    pub zones: Vec<String>,
    pub quiet_ms: u64,
    #[serde(default)]
    pub clock_bounds: Option<ClockBoundsConfig>,
    /// The Ed25519 public key, in 64 hex digits, of the operator who says that a store of a keeper was destroyed
    /// (`rtdb destroyed-keeper-store`). Without one no such word counts, and what a lost keeper stored stays owed.
    #[serde(default)]
    pub operator_key: Option<String>,
}

/// A local key home: both key media and the file KMS in directories under one absolute path, and those of the log under
/// `log/` in it, durable on that one disk only. A destroyed key may still be readable on that disk, so an erasure settled in a local cell is no evidence of
/// physical erasure (premise X-9).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FileKeyHome {
    pub directory: PathBuf,
}

impl Local {
    pub fn validate_paths(&self) -> Result<(), String> {
        let paths = process_step::AbsolutePaths {
            directory: self.directory.is_absolute(),
            keys: self.keys.directory.is_absolute(),
            trust: self.trust.is_absolute(),
            certificate: self.identity.certificate.is_absolute(),
            private_key: self.identity.private_key.is_absolute(),
        };
        match process_step::first_relative(paths) {
            Some(field) => Err(format!("{field} must be an absolute path")),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_paths_report_the_first_relative_field_in_document_order() {
        let absolute = std::env::current_dir().unwrap();
        let mut local = Local {
            directory: "data".into(),
            keys: FileKeyHome { directory: "keys".into() },
            trust: "trust".into(),
            identity: CertificateFiles { certificate: "cert".into(), private_key: "key".into() },
            keepers: Keepers { zones: vec![], quiet_ms: 0, clock_bounds: None, operator_key: None },
            domain: String::new(),
        };
        let refusal = |field: &str| Err(format!("deployment.local.{field} must be an absolute path"));
        assert_eq!(local.validate_paths(), refusal("directory"));
        local.directory = absolute.join("data");
        assert_eq!(local.validate_paths(), refusal("keys.directory"));
        local.keys.directory = absolute.join("keys");
        assert_eq!(local.validate_paths(), refusal("trust"));
        local.trust = absolute.join("trust");
        assert_eq!(local.validate_paths(), refusal("identity.certificate"));
        local.identity.certificate = absolute.join("cert");
        assert_eq!(local.validate_paths(), refusal("identity.privateKey"));
        local.identity.private_key = absolute.join("key");
        assert_eq!(local.validate_paths(), Ok(()));
    }
}

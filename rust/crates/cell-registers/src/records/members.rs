//! Register values for pool membership, lease standing, and placement capacity.

use super::{*, life_step::takes_work};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod members_step;
use members_step::{Role, Stated};

/// Sealed member role derived from the process's certificate (Pass C §2, §3.3, T24a, I13-02).
/// Writer keys exist ONLY on `Node` — workers carry no empty `key_digest` string.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum MemberRole {
    Node {
        writer_key: [u8; 32],
        addr: String,
        /// Where the node's client front terminates client TLS, as it bound it; absent for a node that serves no client
        /// protocol. The edge dials exactly this address.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client: Option<String>,
        /// Whether the node serves its disk cache to its zone, on its peer listener at `addr`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        serves_cache: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache: Option<String>,
        #[serde(default)]
        schemas: rtdb_history::admission::AdvertisedSchemas,
        draining: bool,
    },
    Worker {
        /// The worker's peer listener, which serves jobs and, when `serves_cache`, its zone peer cache.
        addr: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        serves_cache: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache: Option<String>,
        #[serde(default)]
        schemas: rtdb_history::admission::AdvertisedSchemas,
        draining: bool,
    },
    /// Control leases are persisted in the control roster, never as data advertisements.
    #[serde(skip)]
    Control {
        addr: String,
    },
    /// A read follower: it writes no database and holds no writer key. The pool's nodes relay the reads of a database
    /// to its followers by rendezvous over them (`PoolView::followers`), and it answers at an admitted cut at or above
    /// the read's min cut. Change feeds and writes stay on the database's writer.
    Follower {
        addr: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache: Option<String>,
        #[serde(default)]
        schemas: rtdb_history::admission::AdvertisedSchemas,
        draining: bool,
    },
    /// A stateless analytical reader: it writes no database, holds no writer key and is certified a pool `AnalyticalReader`. It
    /// serves Flight SQL reads at the exact cut each ticket pins, at `addr`, to the read-write nodes that plan slices
    /// over it (`AnalyticalReaderDirectory`). It is never a read follower: no node relays a read to it, no read placement
    /// or follower scaling counts it, and it takes no ring position.
    AnalyticalReader {
        addr: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache: Option<String>,
        #[serde(default)]
        schemas: rtdb_history::admission::AdvertisedSchemas,
        draining: bool,
    },
}

impl MemberRole {
    /// The kind of process that advertises this role.
    fn process(&self) -> rtdb_identity_records::ProcessKind {
        match self {
            Self::Node { .. } => rtdb_identity_records::ProcessKind::Node,
            Self::Worker { .. } => rtdb_identity_records::ProcessKind::Worker,
            Self::Control { .. } => rtdb_identity_records::ProcessKind::Control,
            Self::Follower { .. } => rtdb_identity_records::ProcessKind::Follower,
            Self::AnalyticalReader { .. } => rtdb_identity_records::ProcessKind::AnalyticalReader,
        }
    }

    fn role(&self) -> Role {
        match self {
            Self::Node { .. } => Role::Node,
            Self::Worker { .. } => Role::Worker,
            Self::Control { .. } => Role::Control,
            Self::Follower { .. } => Role::Follower,
            Self::AnalyticalReader { .. } => Role::AnalyticalReader,
        }
    }

    fn stated(&self) -> Stated {
        let role = self.role();
        match self {
            Self::Node { draining, serves_cache, .. } | Self::Worker { draining, serves_cache, .. } =>
                Stated { role, draining: *draining, serves_cache: *serves_cache },
            Self::Follower { draining, .. } | Self::AnalyticalReader { draining, .. } => Stated { role, draining: *draining, serves_cache: false },
            Self::Control { .. } => Stated { role, draining: false, serves_cache: false },
        }
    }

    /// Refuses `rtdb.cell/member-certificate-role` unless `certified`, the role the advertising process's certificate
    /// names, is the one this role requires: a member cannot advertise an analytical reader, and an analytical reader
    /// cannot advertise a follower.
    pub fn require_certified(&self, certified: rtdb_identity_records::PoolRole) -> Result<()> {
        if !certified.runs(self.process()) {
            return Err(Anomaly::from_code(
                crate::errors::MEMBER_CERTIFICATE_ROLE,
                format!("A {certified:?} certificate cannot advertise this member role"),
            ));
        }
        Ok(())
    }

    pub fn require_data_advertisement(&self) -> Result<()> {
        let (addr, client) = match self {
            Self::Node { addr, client, .. } => (addr, client.as_ref()),
            Self::Worker { addr, .. } | Self::Follower { addr, .. } | Self::AnalyticalReader { addr, .. } => (addr, None),
            Self::Control { .. } => return Err(Anomaly::from_code(
                crate::errors::CONTROL_POOL, "A control advertisement must use the control roster",
            )),
        };
        for endpoint in std::iter::once(addr).chain(client) {
            rtdb_domain::member_endpoint::check_member_endpoint(endpoint)?;
        }
        Ok(())
    }
}

/// The member's own record, keyed at `member/<node>` (`ControlFamily::Member`, no `alias/`).
///
/// `node`, `instance`, `revision`, `zone` and `role` are what the member advertises, and change rarely; `expires_at_millis` and
/// `utilization` and `writer_append_capacity` are its lease and load, and can change with every renewal.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberRecord {
    pub node: NodeId,
    pub instance: Uuid,
    /// The RTDB commit compiled into the process, absent when its build did not supply one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    pub zone: String,
    pub role: MemberRole,
    pub expires_at_millis: i64,
    /// The member's admission load in `[0, 1]`; placement weighs a node by its headroom `1 - utilization`.
    pub utilization: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_append_capacity: Option<WriterAppendCapacity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement_load: Option<MemberPlacementLoad>,
    /// How this instance ended, once an operator stated it ([`MemberStanding::settle_ended`]). The record is then
    /// final: no process renews, replaces or withdraws it. Only the list of an operator reads this. The lease, the role
    /// and the writer key stay as the process left them, so placement and recovery judge an ended member as they judge
    /// any member whose lease expired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<EndEvidence>,
}

/// A person's statement that one exact process ended.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndEvidence {
    /// What was looked at to know it.
    pub because: String,
    /// The authenticated operator who stated it.
    pub by: String,
    /// When it was stated, in wall-clock milliseconds. It decides nothing.
    pub at: Millis,
}

impl EndEvidence {
    pub const MAX_BECAUSE_BYTES: usize = 1024;

    pub fn stated(because: String, by: String, at: Millis) -> Result<Self> {
        let controls = because.chars().any(char::is_control);
        if !members_step::statement_fits(because.trim().is_empty(), because.len(), Self::MAX_BECAUSE_BYTES, controls) {
            return Err(Anomaly::from_code(crate::errors::MEMBER_EVIDENCE, format!(
                "The statement says in one line of at most {} bytes how the end of the process is known", Self::MAX_BECAUSE_BYTES,
            )));
        }
        Ok(Self { because, by, at })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseLoadCounts {
    pub total: u64,
    pub heaviest: Vec<(Db, u64)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadPlacementLoad {
    pub reads: DatabaseLoadCounts,
    pub follower_target_per_minute: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberPlacementLoad {
    pub sampled_at_millis: i64,
    pub appends: Option<DatabaseLoadCounts>,
    pub reads: Option<ReadPlacementLoad>,
}

/// A writer node's observation, valid while both the sample and its member lease are current.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriterAppendCapacity {
    pub appends_per_second: u64,
    pub valid_until_millis: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grouping: Option<WriterSubmitGrouping>,
}

/// A writer node's grouping observation expires independently of batches that carry no submits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriterSubmitGrouping {
    pub submits_per_batch_milli: u64,
    pub valid_until_millis: i64,
}

impl MemberRecord {
    pub fn rank_id(&self) -> &str {
        match &self.role {
            MemberRole::Node { cache, .. }
            | MemberRole::Worker { cache, .. }
            | MemberRole::Follower { cache, .. }
            | MemberRole::AnalyticalReader { cache, .. } => cache.as_deref().unwrap_or(self.node.as_str()),
            MemberRole::Control { .. } => self.node.as_str(),
        }
    }

    pub fn schemas(&self) -> Option<&rtdb_history::admission::AdvertisedSchemas> {
        match &self.role {
            MemberRole::Node { schemas, .. }
            | MemberRole::Worker { schemas, .. }
            | MemberRole::Follower { schemas, .. }
            | MemberRole::AnalyticalReader { schemas, .. } => Some(schemas),
            MemberRole::Control { .. } => None,
        }
    }

    pub fn is_candidate(
        &self,
        now_millis: i64,
        required_schemas: Option<&rtdb_history::admission::AdmittedSchemas>,
    ) -> bool {
        self.takes_work_of(Role::Node, now_millis, required_schemas)
    }

    pub fn is_worker(&self, now_millis: i64) -> bool { self.takes_work_of(Role::Worker, now_millis, None) }

    /// Whether this member may be given the work of `role`, which needs `required_schemas`.
    fn takes_work_of(
        &self, role: Role, now_millis: i64, required_schemas: Option<&rtdb_history::admission::AdmittedSchemas>,
    ) -> bool {
        members_step::same_role(self.role.role(), role)
            && takes_work(self.draining(), self.expires_at_millis, now_millis, self.reads_needed(required_schemas))
    }

    fn reads_needed(&self, required: Option<&rtdb_history::admission::AdmittedSchemas>) -> bool {
        let reads = |admitted| self.schemas().is_some_and(|schemas| schemas.reads_admitted(admitted));
        members_step::reads_needed(required.map(reads))
    }

    /// Whether this member is a live, undrained follower that reads `required_schemas`: a read may be relayed to it.
    pub fn is_follower(
        &self,
        now_millis: i64,
        required_schemas: Option<&rtdb_history::admission::AdmittedSchemas>,
    ) -> bool {
        self.takes_work_of(Role::Follower, now_millis, required_schemas)
    }

    pub fn writer_key(&self) -> Option<[u8; 32]> {
        match &self.role {
            MemberRole::Node { writer_key, .. } => Some(*writer_key),
            _ => None,
        }
    }

    pub fn addr(&self) -> &str {
        match &self.role {
            MemberRole::Node { addr, .. }
            | MemberRole::Worker { addr, .. }
            | MemberRole::Follower { addr, .. }
            | MemberRole::AnalyticalReader { addr, .. }
            | MemberRole::Control { addr } => addr,
        }
    }

    /// Where a node's client front accepts client TLS; `None` for a node that serves no client protocol and for every
    /// other role.
    pub fn client(&self) -> Option<&str> {
        match &self.role {
            MemberRole::Node { client, .. } => client.as_deref(),
            MemberRole::Worker { .. }
            | MemberRole::Follower { .. }
            | MemberRole::AnalyticalReader { .. }
            | MemberRole::Control { .. } => None,
        }
    }

    pub fn draining(&self) -> bool { members_step::drains(self.role.stated()) }

    /// The load placement weighs: a node's, a follower's or an analytical reader's advertised utilization; a worker or
    /// control member takes no placement. An analytical reader's load weighs only Flight slice planning, never a
    /// database's placement or a relay.
    pub fn utilization(&self) -> f64 {
        if members_step::weighs_load(self.role.role()) { self.utilization } else { 0.0 }
    }

    /// Whether this member serves its zone peer cache on its peer listener.
    pub fn serves_cache(&self) -> bool { members_step::serves_cache(self.role.stated()) }

    pub fn is_node(&self) -> bool { members_step::same_role(self.role.role(), Role::Node) }
}

impl MemberRecord {
    /// What this member advertises, as the membership log carries it.
    pub fn advert(&self) -> MemberAdvert {
        MemberAdvert {
            node: self.node.clone(), instance: self.instance, revision: self.revision.clone(),
            zone: self.zone.clone(), role: self.role.clone(),
        }
    }

    /// This member's lease and load, as the membership summary carries it.
    pub fn lease(&self) -> MemberLease {
        MemberLease {
            node: self.node.clone(),
            expires_at_millis: self.expires_at_millis,
            utilization: self.utilization,
            writer_append_capacity: self.writer_append_capacity,
            placement_load: self.placement_load.clone(),
        }
    }

    /// The record an advertisement and its lease describe together.
    pub fn joined(advert: &MemberAdvert, lease: &MemberLease) -> Self {
        Self {
            node: advert.node.clone(),
            instance: advert.instance,
            revision: advert.revision.clone(),
            zone: advert.zone.clone(),
            role: advert.role.clone(),
            expires_at_millis: lease.expires_at_millis,
            utilization: lease.utilization,
            writer_append_capacity: lease.writer_append_capacity,
            placement_load: lease.placement_load.clone(),
            evidence: None,
        }
    }
}

/// What a member advertises: its identity, build, zone and role. Changes rarely; the membership log carries it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberAdvert {
    pub node: NodeId,
    pub instance: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    pub zone: String,
    pub role: MemberRole,
}

/// A member's lease and load. Changes with every renewal; the membership summary carries it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberLease {
    pub node: NodeId,
    pub expires_at_millis: i64,
    pub utilization: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_append_capacity: Option<WriterAppendCapacity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement_load: Option<MemberPlacementLoad>,
}

/// One change to a pool's advertised membership.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum MemberChange {
    /// The member joined, or its advertisement changed.
    Advertised(MemberAdvert),
    /// The member left: its record expired or was withdrawn.
    Withdrawn(NodeId),
}

impl MemberChange {
    pub fn node(&self) -> &NodeId {
        match self {
            Self::Advertised(advert) => &advert.node,
            Self::Withdrawn(node) => node,
        }
    }
}

/// Entry `version` of a pool's membership log (`ControlFamily::MembershipHistory(MembershipHistory::Delta)`): the changes that take the advertised
/// membership from log version `version - 1` to `version`. Created once, by the refresher that wins its key.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MembershipDelta {
    pub version: u64,
    pub changes: Vec<MemberChange>,
}

/// Number of shards a membership checkpoint is split into; a member's shard is fixed by its node id.
pub const MEMBERSHIP_VIEW_BUCKETS: u16 = 16;

/// The checkpoint shard a member's advertisement belongs to.
pub fn membership_view_bucket(node: &NodeId) -> u16 {
    let [first, ..]: [u8; 32] = Sha256::digest(node.as_str().as_bytes()).into();
    members_step::shard_of(first, MEMBERSHIP_VIEW_BUCKETS)
}

/// One shard of a pool's advertised membership at log version `version` (`ControlFamily::MembershipHistory(MembershipHistory::Checkpoint)`).
/// A checkpoint is every shard `0..MEMBERSHIP_VIEW_BUCKETS` at one version; each is created once and never changes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MembershipViewBucket {
    pub version: u64,
    pub shard: u16,
    pub members: Vec<MemberAdvert>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CensusCoverage {
    Enumerated(u64),
    Incomplete,
}

impl CensusCoverage {
    pub fn is_complete(self) -> bool { members_step::is_whole(self.missing()) }

    /// How many members the census missed, where it could count them.
    fn missing(self) -> Option<u64> {
        match self { Self::Enumerated(missing) => Some(missing), Self::Incomplete => None }
    }
}

/// A pool's membership summary (`ControlFamily::MembershipSummary`), rewritten by CAS at every refresher publish.
///
/// `version` counts publishes. The advertised membership is checkpoint `checkpoint` (no shards when it is 0, the
/// empty membership) followed by log entries `checkpoint + 1 ..= through`; log entries above `log_floor` are retained,
/// so a reader at a log version in `log_floor ..= through` catches up from the log alone.
/// `leases` holds observed live members' leases and load, sorted by node.
/// An incomplete census allows positive lookups only.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MembershipSummaryRecord {
    pub version: u64,
    pub coverage: CensusCoverage,
    pub through: u64,
    pub checkpoint: u64,
    pub log_floor: u64,
    pub updated_at_millis: i64,
    pub refresh_by_millis: i64,
    pub leases: Vec<MemberLease>,
}

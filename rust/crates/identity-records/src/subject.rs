//! The node name and isolation address established by a node certificate.

use std::{fmt, ops::Deref, time::SystemTime};

use rtdb_crypto::KeyDigest;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::{AvailabilityZoneId, CellName, DomainName, NodeId, PoolName}};

use crate::{
    names_step::{self, Admits},
    pool_role::{self, PoolKind, PoolRole},
    subject_step::{self, HostnameMode, PlacementTag, PoolTag, RoleUriKind},
};

/// The pool of a cell's control plane: the only writer of `route/<cell>/`, and the only sender of lifecycle acts and
/// operator requests to a pool's nodes. No database lives in it.
pub const CONTROL_POOL: &str = "control";
/// The cell's HTTPS ingress relay, with no database or storage domain.
pub const INGRESS_POOL: &str = "ingress";
/// The cell's Logkeeper processes.
pub const KEEPERS_POOL: &str = "keepers";

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum NodePool {
    Control,
    Ingress,
    Keeper,
    Data(PoolName),
}

impl NodePool {
    fn tag(&self) -> PoolTag {
        match self {
            Self::Control => PoolTag::Control,
            Self::Ingress => PoolTag::Ingress,
            Self::Keeper => PoolTag::Keeper,
            Self::Data(_) => PoolTag::Data,
        }
    }

    /// What the pool's processes are.
    pub const fn kind(&self) -> PoolKind {
        match self {
            Self::Data(_) => PoolKind::Data,
            Self::Control => PoolKind::Control,
            Self::Ingress => PoolKind::Ingress,
            Self::Keeper => PoolKind::Keeper,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Control => CONTROL_POOL,
            Self::Ingress => INGRESS_POOL,
            Self::Keeper => KEEPERS_POOL,
            Self::Data(name) => name.as_str(),
        }
    }
}

impl TryFrom<String> for NodePool {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> {
        match subject_step::pool_tag_from_name(
            name == CONTROL_POOL,
            name == INGRESS_POOL,
            name == KEEPERS_POOL,
        ) {
            PoolTag::Control => Ok(Self::Control),
            PoolTag::Ingress => Ok(Self::Ingress),
            PoolTag::Keeper => Ok(Self::Keeper),
            PoolTag::Data => PoolName::try_from(name).map(Self::Data),
        }
    }
}

impl From<NodePool> for String {
    fn from(pool: NodePool) -> Self {
        match pool {
            NodePool::Control => CONTROL_POOL.into(),
            NodePool::Ingress => INGRESS_POOL.into(),
            NodePool::Keeper => KEEPERS_POOL.into(),
            NodePool::Data(name) => name.into(),
        }
    }
}

impl Deref for NodePool {
    type Target = str;

    fn deref(&self) -> &str { self.as_str() }
}

impl fmt::Display for NodePool {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { self.as_str().fmt(formatter) }
}

/// The isolation address named by a node certificate.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
pub struct PoolAddress {
    pub cell: CellName,
    pub pool: NodePool,
}

impl PoolAddress {
    pub fn new(cell: impl Into<String>, pool: impl Into<String>) -> Result<Self> {
        let cell = CellName::try_from(cell.into()).map_err(|_| invalid("Invalid cell URI"))?;
        let pool = NodePool::try_from(pool.into()).map_err(|_| invalid("Invalid pool URI"))?;
        Ok(Self { cell, pool })
    }

    pub fn control(cell: impl Into<String>) -> Result<Self> {
        Self::new(cell, CONTROL_POOL)
    }

    pub fn pool(&self) -> &str { self.pool.as_str() }

    pub fn is_control(&self) -> bool { subject_step::pool_tag_is_control(self.pool.tag()) }

    pub fn is_ingress(&self) -> bool { subject_step::pool_tag_is_ingress(self.pool.tag()) }

    pub fn is_data(&self) -> bool {
        matches!(&self.pool, NodePool::Data(_))
    }

    pub fn same_pool(&self, other: &Self) -> bool {
        names_step::admits(other.only(), self.cell.as_str().as_bytes(), self.pool().as_bytes())
    }

    /// The policy that admits this pool and no other.
    pub fn only(&self) -> Admits<'_> {
        Admits::Pool { cell: self.cell.as_str().as_bytes(), pool: self.pool().as_bytes() }
    }
}

impl fmt::Display for PoolAddress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.cell, self.pool)
    }
}

/// The DNS domain a cell's pools serve clients under: a client names pool `p` as `p.<domain>`, the edge routes on that
/// first label, and the pool's nodes present a certificate naming it. The cell's issuance function writes the name
/// into every node and worker certificate of a data pool, so the identity a node holds by its tenure is also what it
/// presents to clients, renewed with it; no client certificate or key is stored anywhere.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ClientDomain(String);

impl ClientDomain {
    /// Room left in a 253-byte DNS name for the pool label and its dot.
    const MAX_BYTES: usize = 253 - 64;

    /// Lowercase DNS labels of letters, digits and inner hyphens, at least two of them.
    pub fn new(domain: impl Into<String>) -> Result<Self> {
        let domain = domain.into();
        if !names_step::is_client_domain(domain.as_bytes()) {
            return Err(Anomaly::from_code(
                crate::errors::CLIENT_DOMAIN,
                format!("A client domain is at most {} bytes of two or more lowercase DNS labels", Self::MAX_BYTES),
            ));
        }
        Ok(Self(domain))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The DNS name certified for this scope's client listener.
    pub fn hostname(&self, scope: &PoolAddress) -> Option<String> {
        match subject_step::client_hostname_mode(scope.pool.tag()) {
            HostnameMode::None => None,
            HostnameMode::Wildcard => Some(format!("*.{}", self.0)),
            HostnameMode::PoolPrefixed => Some(format!("{}.{}", scope.pool.as_str(), self.0)),
        }
    }
}

impl fmt::Display for ClientDomain {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(formatter) }
}

impl PoolRole {
    /// The role of a pool's own process: the member of a data pool, or the single kind of a reserved pool.
    pub const fn of_pool(pool: &NodePool) -> Self {
        pool_role::of_pool(pool.kind())
    }

    /// The RTDB role URI this role's certificate carries. Only the two reading roles of a data pool have one.
    pub fn uri_value(self) -> Option<&'static str> {
        match subject_step::role_uri_kind(
            matches!(self, Self::Follower),
            matches!(self, Self::AnalyticalReader),
        ) {
            RoleUriKind::Follower => Some(FOLLOWER_ROLE),
            RoleUriKind::AnalyticalReader => Some(ANALYTICAL_READER_ROLE),
            RoleUriKind::None => None,
        }
    }
}

fn same_home(peer: (&PoolAddress, Option<&DomainName>), own: (&PoolAddress, Option<&DomainName>)) -> bool {
    let domains_agree = names_step::both_or_neither(
        peer.1.map(|domain| domain.as_str().as_bytes()), own.1.map(|domain| domain.as_str().as_bytes()),
    );
    subject_step::same_home_admitted(peer.0.same_pool(own.0), domains_agree)
}

/// The value a follower certificate's role URI carries.
const FOLLOWER_ROLE: &str = "follower";
/// The value an analytical reader certificate's role URI carries.
const ANALYTICAL_READER_ROLE: &str = "analytical-reader";

/// The placement asserted by a certificate's subject.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CertificatePlacement {
    StorageDomain(DomainName),
    KeeperZone(AvailabilityZoneId),
}

impl CertificatePlacement {
    fn tag(&self) -> PlacementTag {
        match self {
            Self::StorageDomain(_) => PlacementTag::StorageDomain,
            Self::KeeperZone(_) => PlacementTag::KeeperZone,
        }
    }

    fn domain(&self) -> Option<&DomainName> {
        if !subject_step::placement_is_domain(self.tag()) {
            return None;
        }
        match self {
            Self::StorageDomain(domain) => Some(domain),
            Self::KeeperZone(_) => None,
        }
    }

    fn zone(&self) -> Option<&AvailabilityZoneId> {
        if !subject_step::placement_is_zone(self.tag()) {
            return None;
        }
        match self {
            Self::KeeperZone(zone) => Some(zone),
            Self::StorageDomain(_) => None,
        }
    }
}

/// The names a certificate carries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeSubject {
    pub node: NodeId,
    pub scope: PoolAddress,
    pub role: PoolRole,
    placement: Option<CertificatePlacement>,
}

impl NodeSubject {
    pub fn placement(&self) -> Option<&CertificatePlacement> { self.placement.as_ref() }

    /// The process of `scope`'s pool ([`PoolRole::of_pool`]): a data pool's writing member, or a reserved pool's own process.
    pub fn member(node: NodeId, scope: PoolAddress) -> Self {
        let role = PoolRole::of_pool(&scope.pool);
        Self { node, scope, role, placement: None }
    }

    /// A read follower of `scope`'s data pool.
    pub fn follower(node: NodeId, scope: PoolAddress) -> Result<Self> {
        Self::of_role(node, scope, PoolRole::Follower)
    }

    /// A stateless analytical reader of `scope`'s data pool.
    pub fn analytical_reader(node: NodeId, scope: PoolAddress) -> Result<Self> {
        Self::of_role(node, scope, PoolRole::AnalyticalReader)
    }

    /// The subject `role` names for `node` in `scope`, refused when `scope`'s pool has no such role.
    pub fn of_role(node: NodeId, scope: PoolAddress, role: PoolRole) -> Result<Self> {
        if !pool_role::held_in(role, scope.pool.kind()) {
            return Err(invalid("The pool has no process of this role"));
        }
        Ok(Self { node, scope, role, placement: None })
    }

    pub fn keeper(node: NodeId, cell: impl Into<String>, zone: AvailabilityZoneId) -> Result<Self> {
        let scope = PoolAddress::new(cell, KEEPERS_POOL)?;
        let placement = Some(CertificatePlacement::KeeperZone(zone));
        Ok(Self { node, scope, role: PoolRole::Keeper, placement })
    }

    pub fn with_domain(mut self, domain: DomainName) -> Result<Self> {
        if !subject_step::subject_domain_admitted(self.scope.is_data()) {
            return Err(invalid("Only a data-pool certificate names a storage domain"));
        }
        self.placement = Some(CertificatePlacement::StorageDomain(domain));
        Ok(self)
    }

    pub fn domain(&self) -> Option<&DomainName> {
        self.placement.as_ref().and_then(CertificatePlacement::domain)
    }

    pub fn zone(&self) -> Option<&AvailabilityZoneId> {
        self.placement.as_ref().and_then(CertificatePlacement::zone)
    }
}

pub trait SubjectCodec: Send + Sync {
    /// The certificate's URIs for identity, pool role and placement.
    fn encode(&self, subject: &NodeSubject) -> Vec<String>;
    fn decode<'a>(&self, names: &mut dyn Iterator<Item = &'a str>) -> Result<NodeSubject>;
}

/// What `verify` establishes about a peer (SPEC P6).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Certified {
    pub node: NodeId,
    pub scope: PoolAddress,
    /// What the peer is to its pool, as its certificate states it.
    pub role: PoolRole,
    pub placement: Option<CertificatePlacement>,
    pub not_after: SystemTime,
    /// The peer's key digest: the identity key keepers record.
    pub key: KeyDigest,
}

impl Certified {
    pub fn new(subject: NodeSubject, not_after: SystemTime, key: KeyDigest) -> Self {
        let NodeSubject { node, scope, role, placement } = subject;
        Self { node, scope, role, placement, not_after, key }
    }

    pub fn domain(&self) -> Option<&DomainName> {
        self.placement.as_ref().and_then(CertificatePlacement::domain)
    }

    pub fn zone(&self) -> Option<&AvailabilityZoneId> {
        self.placement.as_ref().and_then(CertificatePlacement::zone)
    }

    /// Whether the peer is of the pool of `own` and of its storage domain. A certificate for another domain, from before the
    /// pool's name was given out again, opens nothing of the pool.
    pub fn shares_home(&self, own: &Self) -> bool {
        same_home((&self.scope, self.domain()), (&own.scope, own.domain()))
    }

    /// [`Self::shares_home`] for a process that is known by its subject.
    pub fn shares_home_of(&self, own: &NodeSubject) -> bool {
        same_home((&self.scope, self.domain()), (&own.scope, own.domain()))
    }

    pub fn subject(&self) -> NodeSubject {
        NodeSubject {
            node: self.node,
            scope: self.scope.clone(),
            role: self.role,
            placement: self.placement.clone(),
        }
    }
}

/// Whether two cells have the same name, from the first byte to the last.
pub fn same_cell(left: &CellName, right: &CellName) -> bool {
    names_step::same(left.as_str().as_bytes(), right.as_str().as_bytes())
}

pub fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_CERTIFICATE, message.to_owned())
}

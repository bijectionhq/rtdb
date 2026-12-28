//! The node name and isolation address established by a node certificate.

use std::{fmt, ops::Deref, time::SystemTime};

use logkeeper_contract::{ClusterId, OwnerGroup, ScopeId, Zone};
use logkeeper_pki::{CallerError, RoleSan, SAN_PREFIX, San, Sans};
use rtdb_crypto::KeyDigest;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::{AvailabilityZoneId, CellName, DomainName, NodeId, PoolName}};
use uuid::Uuid;

use crate::{
    names_step::{self, Admits, Placement, Unread},
    pool_role::{self, Access, PoolKind, PoolRole},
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
    pub(crate) const fn kind(&self) -> PoolKind {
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
    pub(crate) fn only(&self) -> Admits<'_> {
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
    fn uri_value(self) -> Option<&'static str> {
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

impl From<Access> for RoleSan {
    fn from(access: Access) -> Self {
        match access {
            Access::Writer => Self::Writer,
            Access::Reader => Self::Reader,
            Access::Keeper => Self::Keeper,
        }
    }
}

impl From<RoleSan> for Access {
    fn from(role: RoleSan) -> Self {
        match role {
            RoleSan::Writer => Self::Writer,
            RoleSan::Reader => Self::Reader,
            RoleSan::Keeper => Self::Keeper,
        }
    }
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

    pub(crate) fn keeper(node: NodeId, cell: impl Into<String>, zone: AvailabilityZoneId) -> Result<Self> {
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

/// The certificate namespace of a cell: Logkeeper's subject URIs, with RTDB's follower and analytical reader roles beside
/// them. Logkeeper grants a data-pool certificate no caller unless it states exactly one access
/// (`urn:logkeeper:role:writer` or `:reader`) and exactly one storage domain (`urn:logkeeper:scope:<domain>`), and
/// [`SubjectCodec::decode`] refuses the same certificates.
pub struct UrnSubjectCodec(());

// `names_step` reads what is written here, and `logkeeper_net` what is of Logkeeper's namespace. A new kind of URI is read by
// every node before an issuer writes it, and a kind that a Control certificate ever carried stays readable for good
// (`names_step::Kind`).
const ROLE_PREFIX: &str = "urn:rtdb:role:";

/// The names of `subject` in Logkeeper's namespace, where the cell is a cluster, a data pool an owner group and a storage
/// domain a scope. A keeper is of no group: its role says what it is. Each name of RTDB's is one that Logkeeper takes. A name that it did not take
/// would be missing, and [`SubjectCodec::decode`] refuses a certificate without it.
fn logkeeper_names(subject: &NodeSubject) -> impl Iterator<Item = San> {
    let group = match &subject.scope.pool {
        NodePool::Keeper => None,
        pool @ (NodePool::Control | NodePool::Ingress | NodePool::Data(_)) => OwnerGroup::new(pool.as_str()),
    };
    let placement = match &subject.placement {
        Some(CertificatePlacement::StorageDomain(domain)) => ScopeId::new(domain.as_str()).map(San::Scope),
        Some(CertificatePlacement::KeeperZone(zone)) => Zone::new(zone.as_str()).map(San::Zone),
        None => None,
    };
    [
        Some(San::Node(logkeeper_contract::NodeId(subject.node.as_uuid().as_u128()))),
        ClusterId::new(subject.scope.cell.as_str()).map(San::Cluster),
        group.map(San::Group),
        pool_role::access(subject.role).map(|access| San::Role(access.into())),
        placement,
    ].into_iter().flatten()
}

impl UrnSubjectCodec {
    pub const fn logkeeper() -> Self {
        Self(())
    }
}

impl SubjectCodec for UrnSubjectCodec {
    fn encode(&self, subject: &NodeSubject) -> Vec<String> {
        let role = subject.role.uri_value().map(|role| format!("{ROLE_PREFIX}{role}"));
        logkeeper_names(subject).map(|name| name.to_string()).chain(role).collect()
    }

    fn decode<'a>(&self, names: &mut dyn Iterator<Item = &'a str>) -> Result<NodeSubject> {
        let uris: Vec<&str> = names.collect();
        let stated = Sans::read(uris.iter().copied()).map_err(|refused| invalid(match refused {
            CallerError::Duplicate(_) => "The certificate repeats a URI kind",
            _ => "The certificate carries a Logkeeper URI that names nothing",
        }))?;
        let named = certificate_process(&uris)?;
        if !subject_step::decoded_core_uris_present(stated.node.is_some(), stated.cluster.is_some(), stated.group.is_some() || stated.role == Some(RoleSan::Keeper)) {
            return Err(invalid("The certificate lacks a node, cluster or group URI"));
        }
        let Sans { node: Some(node), cluster: Some(cluster), group, scope: domain, zone, role: access, writer_key } = stated else {
            return Err(invalid("The certificate lacks a node, cluster or group URI"));
        };
        if writer_key.is_some() {
            return Err(invalid("The certificate signs what a log keeps for another key, and no peer presents it"));
        }
        let node = NodeId::new(Uuid::from_u128(node.0)).map_err(|_| invalid("A node URI needs a nonzero UUID"))?;
        let scope = certificate_scope(cluster.as_str(), group.as_ref().map(|name| name.as_str()), &access)?;
        let (role, placement) = certificate_role(&scope, named, access, domain.is_some(), zone.is_some())?;
        finish_decoded_subject(node, scope, role, placement, domain, zone)
    }
}

fn certificate_process<'a>(uris: &[&'a str]) -> Result<Option<&'a [u8]>> {
    let others: Vec<&[u8]> = uris.iter().copied().filter(|uri| !uri.starts_with(SAN_PREFIX)).map(|uri| uri.as_bytes()).collect();
    names_step::process_role(&others).map_err(|refused| invalid(match refused {
        Unread::Repeated => "The certificate carries more than one URI beside Logkeeper's",
        Unread::Unknown | Unread::NotGranted => "The certificate carries a URI that names nothing of a process",
    }))
}

fn certificate_scope(cluster: &str, group: Option<&str>, access: &Option<RoleSan>) -> Result<PoolAddress> {
    let pool = match (group, access) {
        (None, Some(RoleSan::Keeper)) => KEEPERS_POOL,
        (Some(name), None | Some(RoleSan::Writer | RoleSan::Reader)) if name != KEEPERS_POOL => name,
        _ => return Err(invalid("A keeper states its role and no group, and any other process the group of its pool")),
    };
    PoolAddress::new(cluster, pool)
}

fn certificate_role(
    scope: &PoolAddress, named: Option<&[u8]>, access: Option<RoleSan>, domain: bool, zone: bool,
) -> Result<(PoolRole, Placement)> {
    let named = named.map(|value| names_step::reading_role(value)
        .ok_or_else(|| invalid("A role URI names a follower or an analytical reader"))).transpose()?;
    let role = pool_role::stated(scope.pool.kind(), named, access.map(Access::from))
        .ok_or_else(|| invalid("The certificate must state its Logkeeper access exactly as its pool role has it"))?;
    let placement = names_step::placement(scope.pool.kind(), domain, zone)
        .ok_or_else(|| invalid("A keeper names its zone alone, a data pool's process its domain alone, and any other neither"))?;
    // An issuer reads the domain of a pool from its binding, so a subject can stand without one until then. A certificate
    // cannot: Logkeeper derives no caller from it, and two pools of one name would take each other.
    if !subject_step::certificate_placement_step(scope.is_data(), matches!(placement, Placement::Nothing)) {
        return Err(invalid("A data pool's certificate names the storage domain of its pool"));
    }
    Ok((role, placement))
}

fn finish_decoded_subject(
    node: NodeId, scope: PoolAddress, role: PoolRole, placement: Placement, domain: Option<ScopeId>, zone: Option<Zone>,
) -> Result<NodeSubject> {
    match placement {
        Placement::Zone => {
            let zone = zone.and_then(|zone| AvailabilityZoneId::parse(&zone.to_string()))
                .ok_or_else(|| invalid("A keeper certificate needs exactly one AWS Availability Zone ID"))?;
            NodeSubject::keeper(node, scope.cell, zone)
        }
        Placement::Domain => {
            let domain = domain.and_then(|domain| DomainName::try_from(String::from(domain)).ok())
                .ok_or_else(|| invalid("The certificate names an invalid storage domain"))?;
            NodeSubject::of_role(node, scope, role)?.with_domain(domain)
        }
        Placement::Nothing => NodeSubject::of_role(node, scope, role),
    }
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
    pub(crate) fn new(subject: NodeSubject, not_after: SystemTime, key: KeyDigest) -> Self {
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
    pub(crate) fn shares_home(&self, own: &Self) -> bool {
        same_home((&self.scope, self.domain()), (&own.scope, own.domain()))
    }

    /// [`Self::shares_home`] for a process that is known by its subject.
    pub(crate) fn shares_home_of(&self, own: &NodeSubject) -> bool {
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
pub(crate) fn same_cell(left: &CellName, right: &CellName) -> bool {
    names_step::same(left.as_str().as_bytes(), right.as_str().as_bytes())
}

pub(crate) fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_CERTIFICATE, message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unbound(pool: &str) -> NodeSubject {
        NodeSubject::member(NodeId::new(Uuid::from_u128(1)).unwrap(), PoolAddress::new("cell-a", pool).unwrap())
    }

    fn in_blue(subject: NodeSubject) -> NodeSubject {
        subject.with_domain(DomainName::try_from("blue".to_owned()).unwrap()).unwrap()
    }

    /// The subject that an issuer certifies: a data pool's names its storage domain.
    fn subject(pool: &str) -> NodeSubject {
        let subject = unbound(pool);
        if subject.scope.is_data() { in_blue(subject) } else { subject }
    }

    #[test]
    fn a_data_pool_certificate_without_a_storage_domain_names_nobody() {
        let codec = UrnSubjectCodec::logkeeper();
        let member = unbound("orders");
        let follower = NodeSubject::follower(member.node, member.scope.clone()).unwrap();
        let reader = NodeSubject::analytical_reader(member.node, member.scope.clone()).unwrap();
        for process in [member, follower, reader] {
            let uris = codec.encode(&process);
            assert!(codec.decode(&mut uris.iter().map(String::as_str)).is_err(), "{:?}", process.role);
            let bound = in_blue(process);
            let uris = codec.encode(&bound);
            assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap(), bound);
        }
    }

    #[test]
    fn only_a_follower_certificate_names_its_role_and_only_as_follower() {
        let codec = UrnSubjectCodec::logkeeper();
        let member = subject("pool-a");
        assert!(codec.encode(&member).iter().all(|uri| !uri.starts_with("urn:rtdb:role:")));
        let follower = in_blue(NodeSubject::follower(member.node, member.scope.clone()).unwrap());
        let uris = codec.encode(&follower);
        assert_eq!(uris.iter().filter(|uri| *uri == "urn:rtdb:role:follower").count(), 1);
        assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap(), follower);

        for other in ["urn:rtdb:role:worker", "urn:rtdb:role:node", "urn:rtdb:role:", "urn:rtdb:roles:follower",
            "urn:rtdb:operator:cell-a/alice", "urn:rtdb:client-cell:cell-a", "urn:rtdb:client-pool:pool-a", "URN:RTDB:role:follower",
            "spiffe://cell-a/follower"] {
            let mut named = codec.encode(&member);
            named.push(other.into());
            assert!(codec.decode(&mut named.iter().map(String::as_str)).is_err(), "{other}");
        }
        let mut twice = uris.clone();
        twice.push("urn:rtdb:role:follower".into());
        assert!(codec.decode(&mut twice.iter().map(String::as_str)).is_err());

        let control = PoolAddress::control("cell-a").unwrap();
        assert!(NodeSubject::follower(member.node, control.clone()).is_err());
        let mut control_follower = codec.encode(&NodeSubject::member(member.node, control));
        control_follower.push("urn:rtdb:role:follower".into());
        assert!(codec.decode(&mut control_follower.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn an_analytical_reader_certificate_names_its_own_role_once_and_only_in_a_data_pool() {
        let codec = UrnSubjectCodec::logkeeper();
        let member = subject("pool-a");
        let reader = in_blue(NodeSubject::analytical_reader(member.node, member.scope.clone()).unwrap());
        let uris = codec.encode(&reader);
        assert_eq!(uris.iter().filter(|uri| *uri == "urn:rtdb:role:analytical-reader").count(), 1);
        assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap().role, PoolRole::AnalyticalReader);

        let mut both = uris.clone();
        both.push("urn:rtdb:role:follower".into());
        assert!(codec.decode(&mut both.iter().map(String::as_str)).is_err());
        let mut twice = uris;
        twice.push("urn:rtdb:role:analytical-reader".into());
        assert!(codec.decode(&mut twice.iter().map(String::as_str)).is_err());

        let control = PoolAddress::control("cell-a").unwrap();
        assert!(NodeSubject::analytical_reader(member.node, control.clone()).is_err());
        let mut control_reader = codec.encode(&NodeSubject::member(member.node, control));
        control_reader.push("urn:rtdb:role:analytical-reader".into());
        assert!(codec.decode(&mut control_reader.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn the_codec_names_node_cell_and_pool_in_the_logkeeper_namespace() {
        let codec = UrnSubjectCodec::logkeeper();
        let subject = subject("pool-a");
        let uris = codec.encode(&subject);
        assert!(uris.iter().all(|uri| uri.starts_with("urn:logkeeper:")));
        assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap(), subject);
        let another: Vec<_> = uris.iter().map(|uri| uri.replace("urn:logkeeper:", "urn:other:")).collect();
        assert!(codec.decode(&mut another.iter().map(String::as_str)).is_err());

        let mut duplicate = uris.clone();
        duplicate.push(uris[1].clone());
        assert!(codec.decode(&mut duplicate.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn placement_and_follower_sans_round_trip() {
        let member = subject("orders");
        let domain = DomainName::try_from("blue".to_owned()).unwrap();
        let data = NodeSubject::follower(member.node, member.scope).unwrap().with_domain(domain.clone()).unwrap();
        let zone = AvailabilityZoneId::parse("euw1-az1").unwrap();
        let keeper = NodeSubject::keeper(member.node, "cell-a", zone.clone()).unwrap();
        let codec = UrnSubjectCodec::logkeeper();
        let uris = codec.encode(&data);
        assert!(uris.contains(&"urn:rtdb:role:follower".to_owned()));
        assert!(uris.contains(&"urn:logkeeper:scope:blue".to_owned()));
        let certified = codec.decode(&mut uris.iter().map(String::as_str)).unwrap();
        assert_eq!(certified.domain(), Some(&domain));
        assert_eq!(certified, data);

        let uris = codec.encode(&keeper);
        assert!(uris.contains(&"urn:logkeeper:zone:euw1-az1".to_owned()));
        let certified = codec.decode(&mut uris.iter().map(String::as_str)).unwrap();
        assert_eq!(certified.zone(), Some(&zone));
        assert_eq!(certified, keeper);
    }

    #[test]
    fn the_logkeeper_namespace_refuses_invalid_or_misplaced_placement_sans() {
        let codec = UrnSubjectCodec::logkeeper();
        for (pool, extra) in [
            ("orders", &["urn:logkeeper:zone:euw1-az1"][..]),
            ("orders", &["urn:logkeeper:scope:two"][..]),
            ("orders", &["urn:logkeeper:role:worker"][..]),
            ("ingress", &["urn:logkeeper:scope:blue"][..]),
            ("control", &["urn:logkeeper:scope:blue"][..]),
            (KEEPERS_POOL, &[][..]),
            (KEEPERS_POOL, &["urn:logkeeper:zone:eu-west-1a"][..]),
            (KEEPERS_POOL, &["urn:logkeeper:zone:euw1-az1", "urn:logkeeper:zone:euw1-az1"][..]),
            (KEEPERS_POOL, &["urn:logkeeper:zone:euw1-az1", "urn:logkeeper:scope:blue"][..]),
        ] {
            let uris = codec.encode(&subject(pool));
            assert!(codec.decode(&mut uris.iter().map(String::as_str).chain(extra.iter().copied())).is_err());
        }
        let uris = codec.encode(&unbound("orders"));
        assert!(codec.decode(&mut uris.iter().map(String::as_str).chain(["urn:logkeeper:scope:/invalid"])).is_err());
    }

    #[test]
    fn a_logkeeper_data_certificate_states_writer_access_only_for_a_member() {
        let codec = UrnSubjectCodec::logkeeper();
        let member = subject("orders");
        let uris = codec.encode(&member);
        assert_eq!(uris.iter().filter(|uri| *uri == "urn:logkeeper:role:writer").count(), 1);
        assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap(), member);
        let follower = in_blue(NodeSubject::follower(member.node, member.scope.clone()).unwrap());
        let read_only = codec.encode(&follower);
        assert!(read_only.contains(&"urn:logkeeper:role:reader".to_owned()));
        assert!(!read_only.contains(&"urn:logkeeper:role:writer".to_owned()));

        let unstated: Vec<_> = uris.iter().filter(|uri| !uri.starts_with("urn:logkeeper:role:")).cloned().collect();
        assert!(codec.decode(&mut unstated.iter().map(String::as_str)).is_err());
        let mut escalated = read_only.clone();
        escalated.retain(|uri| uri != "urn:logkeeper:role:reader");
        escalated.push("urn:logkeeper:role:writer".into());
        assert!(codec.decode(&mut escalated.iter().map(String::as_str)).is_err());
        for pool in [CONTROL_POOL, INGRESS_POOL] {
            let uris = codec.encode(&subject(pool));
            assert!(uris.iter().all(|uri| !uri.starts_with("urn:logkeeper:role:")), "{pool}");
        }
    }

    #[test]
    fn a_keeper_is_known_by_its_role_and_never_by_a_group() {
        let codec = UrnSubjectCodec::logkeeper();
        let zone = AvailabilityZoneId::parse("euw1-az1").unwrap();
        let keeper = NodeSubject::keeper(subject("orders").node, "cell-a", zone).unwrap();
        let uris = codec.encode(&keeper);
        assert!(uris.contains(&"urn:logkeeper:role:keeper".to_owned()));
        assert!(uris.iter().all(|uri| !uri.starts_with("urn:logkeeper:group:")));
        let stated = |names: Vec<String>| codec.decode(&mut names.iter().map(String::as_str));
        assert_eq!(stated(uris.clone()).unwrap(), keeper);

        for group in ["keepers", "orders"] {
            let grouped = uris.iter().cloned().chain([format!("urn:logkeeper:group:{group}")]).collect();
            assert!(stated(grouped).is_err(), "{group}");
        }
        let by_group = uris.iter().map(|uri| uri.replace("urn:logkeeper:role:keeper", "urn:logkeeper:group:keepers")).collect();
        assert!(stated(by_group).is_err());
        let member = codec.encode(&subject("orders"));
        let as_keeper = member.iter().map(|uri| uri.replace("role:writer", "role:keeper")).collect();
        assert!(stated(as_keeper).is_err());
    }

    #[test]
    fn a_certificate_that_signs_for_another_key_names_no_peer() {
        let codec = UrnSubjectCodec::logkeeper();
        let mut uris = codec.encode(&subject("orders"));
        uris.push(format!("urn:logkeeper:writer-key:{}", "0a".repeat(32)));
        assert!(codec.decode(&mut uris.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn logkeeper_derives_a_caller_from_no_control_or_ingress_certificate() {
        let codec = UrnSubjectCodec::logkeeper();
        for pool in [CONTROL_POOL, INGRESS_POOL] {
            let uris = codec.encode(&subject(pool));
            let stated = Sans::read(uris.iter().map(String::as_str)).unwrap();
            let name = OwnerGroup::new(pool).unwrap();
            assert_eq!((stated.group, stated.role), (Some(name), None));
            assert_eq!((stated.scope, stated.zone), (None, None));
        }
    }

    #[test]
    fn the_longest_names_of_rtdb_are_names_of_logkeeper() {
        let codec = UrnSubjectCodec::logkeeper();
        for name in ["-".to_owned(), "a".repeat(63), "9".repeat(63)] {
            let scope = PoolAddress::new(name.clone(), name.clone()).unwrap();
            let member = NodeSubject::member(NodeId::new(Uuid::from_u128(1)).unwrap(), scope)
                .with_domain(DomainName::try_from(name).unwrap()).unwrap();
            let uris = codec.encode(&member);
            assert_eq!(uris.len(), 5);
            assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap(), member);
        }
    }

    #[test]
    fn a_reserved_pool_has_one_kind_of_process_and_it_is_never_a_member() {
        let codec = UrnSubjectCodec::logkeeper();
        for (pool, role) in [(CONTROL_POOL, PoolRole::Control), (INGRESS_POOL, PoolRole::Ingress), (KEEPERS_POOL, PoolRole::Keeper)] {
            let process = subject(pool);
            assert_eq!(process.role, role);
            for other in [PoolRole::Member, PoolRole::Follower, PoolRole::AnalyticalReader] {
                assert!(NodeSubject::of_role(process.node, process.scope.clone(), other).is_err(), "{pool} {other:?}");
                let mut changed = process.clone();
                changed.role = other;
                assert!(crate::issuance::IssuableSubject::task(changed).is_err());
            }
            assert!(NodeSubject::of_role(process.node, PoolAddress::new("cell-a", "orders").unwrap(), role).is_err());
            for access in ["writer", "reader"] {
                let mut uris = codec.encode(&process);
                uris.push(format!("urn:logkeeper:role:{access}"));
                assert!(codec.decode(&mut uris.iter().map(String::as_str)).is_err(), "{pool} {access}");
            }
        }
        for pool in [CONTROL_POOL, INGRESS_POOL] {
            let process = subject(pool);
            let mut uris = codec.encode(&process);
            assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap(), process);
            uris.extend(["urn:logkeeper:scope:blue".to_owned(), "urn:logkeeper:role:writer".to_owned()]);
            assert!(codec.decode(&mut uris.iter().map(String::as_str)).is_err());
        }
    }

    #[test]
    fn there_is_no_cell_wide_pool() {
        let codec = UrnSubjectCodec::logkeeper();
        assert!(PoolAddress::new("cell-a", "*").is_err());
        let mut uris = codec.encode(&subject("pool-a"));
        uris[2] = "urn:logkeeper:group:*".into();
        assert!(codec.decode(&mut uris.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn a_scope_is_one_pool() {
        let a = PoolAddress::new("cell-a", "pool-a").unwrap();
        assert!(a.same_pool(&PoolAddress::new("cell-a", "pool-a").unwrap()));
        assert!(!a.same_pool(&PoolAddress::new("cell-a", "pool-b").unwrap()));
        assert!(!a.same_pool(&PoolAddress::new("cell-b", "pool-a").unwrap()));
        assert!(PoolAddress::control("cell-a").unwrap().is_control());
        assert!(!a.is_control());
    }

    #[test]
    fn a_client_domain_names_each_data_pool_and_never_the_control_pool() {
        let domain = ClientDomain::new("cell-a.example.com").unwrap();
        assert_eq!(domain.hostname(&PoolAddress::new("cell-a", "orders").unwrap()).as_deref(), Some("orders.cell-a.example.com"));
        assert_eq!(domain.hostname(&PoolAddress::control("cell-a").unwrap()), None);
    }

    #[test]
    fn a_client_domain_is_lowercase_dns_labels() {
        for refused in ["", "localhost", "Cell.example", "cell..example", "-cell.example", "cell-.example", "cell.exa_mple"] {
            assert_eq!(ClientDomain::new(refused).unwrap_err().code, crate::errors::CLIENT_DOMAIN, "{refused}");
        }
        assert!(ClientDomain::new(format!("{}.example", "a".repeat(63))).is_ok());
        assert!(ClientDomain::new(["a".repeat(63), "b".repeat(63), "c".repeat(63)].join(".")).is_err());
    }
}

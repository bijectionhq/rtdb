//! The process subject carried by Logkeeper certificate URIs.

use logkeeper_contract::{ClusterId, OwnerGroup, ScopeId, Zone};
use logkeeper_pki::{CallerError, RoleSan, SAN_PREFIX, San, Sans};
use rtdb_domain::names::{AvailabilityZoneId, DomainName, NodeId};
use rtdb_identity_records::{
    CertificatePlacement, KEEPERS_POOL, NodeSubject, PoolAddress, PoolRole, SubjectCodec,
    names_step::{self, Placement, Unread}, pool_role::{self, Access}, subject::invalid,
};
use rtdb_value::error::Result;
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod urn_step;
use urn_step::{PeerFault, PlacementFault};

fn role_san(access: Access) -> RoleSan {
    match access {
        Access::Writer => RoleSan::Writer,
        Access::Reader => RoleSan::Reader,
        Access::Keeper => RoleSan::Keeper,
    }
}

fn role_access(role: RoleSan) -> Access {
    match role {
        RoleSan::Writer => Access::Writer,
        RoleSan::Reader => Access::Reader,
        RoleSan::Keeper => Access::Keeper,
    }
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
    let pool = &subject.scope.pool;
    let group = urn_step::issued_group(pool.kind(), pool.as_str()).and_then(OwnerGroup::new);
    let placement = match subject.placement() {
        Some(CertificatePlacement::StorageDomain(domain)) => ScopeId::new(domain.as_str()).map(San::Scope),
        Some(CertificatePlacement::KeeperZone(zone)) => Zone::new(zone.as_str()).map(San::Zone),
        None => None,
    };
    [
        Some(San::Node(logkeeper_contract::NodeId(subject.node.as_uuid().as_u128()))),
        ClusterId::new(subject.scope.cell.as_str()).map(San::Cluster),
        group.map(San::Group),
        pool_role::access(subject.role).map(|access| San::Role(role_san(access))),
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
            CallerError::Malformed | CallerError::Missing(_) | CallerError::Invalid(_) =>
                "The certificate carries a Logkeeper URI that names nothing",
        }))?;
        let named = certificate_process(&uris)?;
        let Sans { node, cluster, group, scope: domain, zone, role, writer_key } = stated;
        let access = role.map(role_access);
        let (node, cluster) = urn_step::peer_names(node, cluster, group.is_some(), access, writer_key.is_some())
            .map_err(|fault| invalid(match fault {
                PeerFault::Missing => "The certificate lacks a node, cluster or group URI",
                PeerFault::Evidence => "The certificate signs what a log keeps for another key, and no peer presents it",
            }))?;
        let node = NodeId::new(Uuid::from_u128(node.0)).map_err(|_| invalid("A node URI needs a nonzero UUID"))?;
        let scope = certificate_scope(cluster.as_str(), group.as_ref().map(|name| name.as_str()), access)?;
        let (role, placement) = certificate_role(&scope, named, access, domain.is_some(), zone.is_some())?;
        finish_decoded_subject(node, scope, role, placement, domain, zone)
    }
}

fn certificate_process<'a>(uris: &[&'a str]) -> Result<Option<&'a [u8]>> {
    let others: Vec<&[u8]> = uris.iter().map(|uri| uri.as_bytes())
        .filter(|uri| urn_step::outside_namespace(uri, SAN_PREFIX.as_bytes())).collect();
    names_step::process_role(&others).map_err(|refused| invalid(match refused {
        Unread::Repeated => "The certificate carries more than one URI beside Logkeeper's",
        Unread::Unknown | Unread::NotGranted => "The certificate carries a URI that names nothing of a process",
    }))
}

fn certificate_scope(cluster: &str, group: Option<&str>, access: Option<Access>) -> Result<PoolAddress> {
    let pool = urn_step::certified_pool(group, access, KEEPERS_POOL)
        .ok_or_else(|| invalid("A keeper states its role and no group, and any other process the group of its pool"))?;
    PoolAddress::new(cluster, pool)
}

fn certificate_role(
    scope: &PoolAddress, named: Option<&[u8]>, access: Option<Access>, domain: bool, zone: bool,
) -> Result<(PoolRole, Placement)> {
    let named = named.map(|value| names_step::reading_role(value)
        .ok_or_else(|| invalid("A role URI names a follower or an analytical reader"))).transpose()?;
    let role = pool_role::stated(scope.pool.kind(), named, access)
        .ok_or_else(|| invalid("The certificate must state its Logkeeper access exactly as its pool role has it"))?;
    let placement = urn_step::certified_placement(scope.pool.kind(), domain, zone)
        .map_err(|fault| invalid(match fault {
            PlacementFault::Misplaced => "A keeper names its zone alone, a data pool's process its domain alone, and any other neither",
            PlacementFault::Unbound => "A data pool's certificate names the storage domain of its pool",
        }))?;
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
            let invalid_domain = || invalid("The certificate names an invalid storage domain");
            let domain = DomainName::try_from(String::from(domain.ok_or_else(invalid_domain)?))
                .map_err(|_| invalid_domain())?;
            NodeSubject::of_role(node, scope, role)?.with_domain(domain)
        }
        Placement::Nothing => NodeSubject::of_role(node, scope, role),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_identity_records::{CONTROL_POOL, ClientDomain, INGRESS_POOL};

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
    fn missing_peer_names_are_refused_before_a_writer_key() {
        let codec = UrnSubjectCodec::logkeeper();
        let mut names = codec.encode(&subject("orders"));
        names.push(format!("urn:logkeeper:writer-key:{}", "0a".repeat(32)));
        for prefix in ["urn:logkeeper:node:", "urn:logkeeper:cluster:", "urn:logkeeper:group:"] {
            let mut incomplete = names.iter().map(String::as_str).filter(|uri| !uri.starts_with(prefix));
            let refused = codec.decode(&mut incomplete).unwrap_err();
            assert_eq!(refused.code, rtdb_identity_records::errors::INVALID_CERTIFICATE);
            assert_eq!(refused.message.as_deref(), Some("The certificate lacks a node, cluster or group URI"));
        }
    }

    #[test]
    fn a_near_match_for_the_logkeeper_namespace_is_still_checked() {
        let codec = UrnSubjectCodec::logkeeper();
        let names = codec.encode(&subject("orders"));
        for extra in ["", "urn:logkeeper", "urn:logkeeperx:role:writer", "URN:logkeeper:role:writer"] {
            assert!(codec.decode(&mut names.iter().map(String::as_str).chain([extra])).is_err(), "{extra}");
        }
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
            assert_eq!(ClientDomain::new(refused).unwrap_err().code, rtdb_identity_records::errors::CLIENT_DOMAIN, "{refused}");
        }
        assert!(ClientDomain::new(format!("{}.example", "a".repeat(63))).is_ok());
        assert!(ClientDomain::new(["a".repeat(63), "b".repeat(63), "c".repeat(63)].join(".")).is_err());
    }
}

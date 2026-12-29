//! The process subject carried by Logkeeper certificate URIs.

use logkeeper_pki::SAN_PREFIX;
use rtdb_domain::names::{DomainName, NodeId};
use rtdb_identity_records::{
    CertificatePlacement, NodeSubject, PoolAddress, PoolRole, SubjectCodec,
    names_step::{self, Placement, Unread}, pool_role::{self, Access}, subject::invalid,
};
use rtdb_value::error::Result;
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod urn_step;
use urn_step::{PeerFault, PlacementFault};

/// Only RTDB processes are peers of the cell CA.
pub struct UrnSubjectCodec(());

const ROLE_PREFIX: &str = "urn:rtdb:role:";

fn put<'a>(slot: &mut Option<&'a str>, value: &'a str) -> Result<()> {
    if !urn_step::put_once(slot, value) {
        return Err(invalid("The certificate has an empty or repeated URI kind"));
    }
    Ok(())
}

/// What the process URIs of a certificate name, each at most once.
#[derive(Default)]
struct ProcessNames<'a> {
    node: Option<&'a str>,
    cluster: Option<&'a str>,
    group: Option<&'a str>,
    domain: Option<&'a str>,
    role: Option<&'a str>,
    writer_key: Option<&'a str>,
}

impl<'a> ProcessNames<'a> {
    fn read(uris: &[&'a str]) -> Result<Self> {
        let mut names = Self::default();
        for uri in uris.iter().filter_map(|uri| uri.strip_prefix(SAN_PREFIX)) {
            let slot = uri.split_once(':').and_then(|(kind, value)| Some((names.slot(kind)?, value)));
            let (slot, value) = slot.ok_or_else(|| invalid("The certificate carries an unknown process URI"))?;
            put(slot, value)?;
        }
        Ok(names)
    }

    fn slot(&mut self, kind: &str) -> Option<&mut Option<&'a str>> {
        match kind {
            "node" => Some(&mut self.node),
            "cluster" => Some(&mut self.cluster),
            "group" => Some(&mut self.group),
            "scope" => Some(&mut self.domain),
            "role" => Some(&mut self.role),
            "writer-key" => Some(&mut self.writer_key),
            _ => None,
        }
    }
}

fn access_named(role: &str) -> Result<Access> {
    match role {
        "reader" => Ok(Access::Reader),
        "writer" => Ok(Access::Writer),
        "keeper" => Err(invalid("The RTDB cell CA does not admit keeper certificates")),
        _ => Err(invalid("A cell process can only have reader or writer access")),
    }
}

fn canonical_node(name: &str) -> Result<NodeId> {
    let id = Uuid::parse_str(name).ok().filter(|id| id.to_string() == name)
        .ok_or_else(|| invalid("A node URI needs a canonical UUID"))?;
    NodeId::new(id).map_err(|_| invalid("A node URI needs a nonzero UUID"))
}

impl UrnSubjectCodec {
    /// The certificate URI codec for RTDB cell processes.
    pub const fn rtdb() -> Self {
        Self(())
    }
}

impl SubjectCodec for UrnSubjectCodec {
    fn encode(&self, subject: &NodeSubject) -> Vec<String> {
        let pool = &subject.scope.pool;
        let mut names = vec![
            format!("{SAN_PREFIX}node:{}", subject.node.as_uuid()),
            format!("{SAN_PREFIX}cluster:{}", subject.scope.cell.as_str()),
            format!("{SAN_PREFIX}group:{}", pool.as_str()),
        ];
        if let Some(access) = pool_role::access(subject.role) {
            let name = match access { Access::Reader => "reader", Access::Writer => "writer" };
            names.push(format!("{SAN_PREFIX}role:{name}"));
        }
        if let Some(CertificatePlacement::StorageDomain(domain)) = subject.placement() {
            names.push(format!("{SAN_PREFIX}scope:{}", domain.as_str()));
        }
        if let Some(role) = subject.role.uri_value() {
            names.push(format!("{ROLE_PREFIX}{role}"));
        }
        names
    }

    fn decode<'a>(&self, names: &mut dyn Iterator<Item = &'a str>) -> Result<NodeSubject> {
        let uris: Vec<&str> = names.collect();
        let named = certificate_process(&uris)?;
        let ProcessNames { node, cluster, group, domain, role, writer_key } = ProcessNames::read(&uris)?;
        let access = role.map(access_named).transpose()?;
        let (node, cluster, group) = urn_step::peer_names(node, cluster, group, writer_key.is_some())
            .map_err(|fault| invalid(match fault {
                PeerFault::Missing => "The certificate lacks a node, cluster or group URI",
                PeerFault::Evidence => "The certificate signs what a log keeps for another key, and no peer presents it",
            }))?;
        let node = canonical_node(node)?;
        let scope = PoolAddress::new(cluster, group)?;
        let (role, placement) = certificate_role(&scope, named, access, domain.is_some(), false)?;
        finish_decoded_subject(node, scope, role, placement, domain)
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

fn certificate_role(
    scope: &PoolAddress, named: Option<&[u8]>, access: Option<Access>, domain: bool, zone: bool,
) -> Result<(PoolRole, Placement)> {
    let named = named.map(|value| names_step::reading_role(value)
        .ok_or_else(|| invalid("A role URI names a follower or an analytical reader"))).transpose()?;
    let role = pool_role::stated(scope.pool.kind(), named, access)
        .ok_or_else(|| invalid("The certificate must state its Logkeeper access exactly as its pool role has it"))?;
    let placement = urn_step::certified_placement(scope.pool.kind(), domain, zone)
        .map_err(|fault| invalid(match fault {
            PlacementFault::Misplaced => "Only a data pool may name its storage domain",
            PlacementFault::Unbound => "A data pool's certificate names the storage domain of its pool",
        }))?;
    Ok((role, placement))
}

fn finish_decoded_subject(
    node: NodeId, scope: PoolAddress, role: PoolRole, placement: Placement, domain: Option<&str>,
) -> Result<NodeSubject> {
    match placement {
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

    #[test]
    fn refused_uri_values_leave_the_slot_unchanged() {
        let mut slot = None;
        assert!(put(&mut slot, "").is_err());
        assert_eq!(slot, None);
        put(&mut slot, "first").unwrap();
        assert!(put(&mut slot, "second").is_err());
        assert_eq!(slot, Some("first"));
    }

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
        let codec = UrnSubjectCodec::rtdb();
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
        let codec = UrnSubjectCodec::rtdb();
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
        let codec = UrnSubjectCodec::rtdb();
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
        let codec = UrnSubjectCodec::rtdb();
        let subject = subject("pool-a");
        let uris = codec.encode(&subject);
        assert_eq!(uris, [
            "urn:logkeeper:node:00000000-0000-0000-0000-000000000001",
            "urn:logkeeper:cluster:cell-a",
            "urn:logkeeper:group:pool-a",
            "urn:logkeeper:role:writer",
            "urn:logkeeper:scope:blue",
        ]);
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
        let codec = UrnSubjectCodec::rtdb();
        let uris = codec.encode(&data);
        assert!(uris.contains(&"urn:rtdb:role:follower".to_owned()));
        assert!(uris.contains(&"urn:logkeeper:scope:blue".to_owned()));
        let certified = codec.decode(&mut uris.iter().map(String::as_str)).unwrap();
        assert_eq!(certified.domain(), Some(&domain));
        assert_eq!(certified, data);
    }

    #[test]
    fn the_logkeeper_namespace_refuses_invalid_or_misplaced_placement_sans() {
        let codec = UrnSubjectCodec::rtdb();
        for (pool, extra) in [
            ("orders", &["urn:logkeeper:zone:euw1-az1"][..]),
            ("orders", &["urn:logkeeper:scope:two"][..]),
            ("orders", &["urn:logkeeper:role:worker"][..]),
            ("ingress", &["urn:logkeeper:scope:blue"][..]),
            ("control", &["urn:logkeeper:scope:blue"][..]),
        ] {
            let uris = codec.encode(&subject(pool));
            assert!(codec.decode(&mut uris.iter().map(String::as_str).chain(extra.iter().copied())).is_err());
        }
        let uris = codec.encode(&unbound("orders"));
        assert!(codec.decode(&mut uris.iter().map(String::as_str).chain(["urn:logkeeper:scope:/invalid"])).is_err());
    }

    #[test]
    fn a_logkeeper_data_certificate_states_writer_access_only_for_a_member() {
        let codec = UrnSubjectCodec::rtdb();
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
    fn a_keeper_role_cannot_substitute_for_a_cell_role() {
        let codec = UrnSubjectCodec::rtdb();
        for pool in ["orders", CONTROL_POOL, INGRESS_POOL] {
            let names = codec.encode(&subject(pool));
            let mut as_keeper = names.iter().map(String::as_str)
                .filter(|uri| !uri.starts_with("urn:logkeeper:role:"))
                .chain(["urn:logkeeper:role:keeper"]);
            let refused = codec.decode(&mut as_keeper).unwrap_err();
            assert_eq!(refused.code, rtdb_domain::errors::INVALID_CERTIFICATE);
            assert_eq!(refused.message.as_deref(), Some("The RTDB cell CA does not admit keeper certificates"));
        }
    }

    #[test]
    fn every_cell_process_requires_its_group() {
        let codec = UrnSubjectCodec::rtdb();
        for pool in ["orders", CONTROL_POOL, INGRESS_POOL] {
            let names = codec.encode(&subject(pool));
            let mut missing = names.iter().map(String::as_str).filter(|uri| !uri.starts_with("urn:logkeeper:group:"));
            let refused = codec.decode(&mut missing).unwrap_err();
            assert_eq!(refused.message.as_deref(), Some("The certificate lacks a node, cluster or group URI"));
        }
    }

    #[test]
    fn a_keeper_cannot_be_a_cell_peer() {
        let codec = UrnSubjectCodec::rtdb();
        let stated = |names: Vec<String>| codec.decode(&mut names.iter().map(String::as_str));
        let keeper = crate::test_support::keeper_uris(Uuid::from_u128(1), "cell-a", "euw1-az1").unwrap();
        assert_eq!(keeper, [
            "urn:logkeeper:node:00000000-0000-0000-0000-000000000001",
            "urn:logkeeper:cluster:cell-a",
            "urn:logkeeper:role:keeper",
            "urn:logkeeper:zone:euw1-az1",
        ]);
        assert!(stated(keeper).is_err());
        let member = codec.encode(&subject("orders"));
        let as_keeper = member.iter().map(|uri| uri.replace("role:writer", "role:keeper")).collect();
        assert!(stated(as_keeper).is_err());
    }

    #[test]
    fn missing_peer_names_are_refused_before_a_writer_key() {
        let codec = UrnSubjectCodec::rtdb();
        let mut names = codec.encode(&subject("orders"));
        names.push(format!("urn:logkeeper:writer-key:{}", "0a".repeat(32)));
        for prefix in ["urn:logkeeper:node:", "urn:logkeeper:cluster:", "urn:logkeeper:group:"] {
            let mut incomplete = names.iter().map(String::as_str).filter(|uri| !uri.starts_with(prefix));
            let refused = codec.decode(&mut incomplete).unwrap_err();
            assert_eq!(refused.code, rtdb_domain::errors::INVALID_CERTIFICATE);
            assert_eq!(refused.message.as_deref(), Some("The certificate lacks a node, cluster or group URI"));
        }
    }

    #[test]
    fn a_near_match_for_the_logkeeper_namespace_is_still_checked() {
        let codec = UrnSubjectCodec::rtdb();
        let names = codec.encode(&subject("orders"));
        for extra in ["", "urn:logkeeper", "urn:logkeeperx:role:writer", "URN:logkeeper:role:writer"] {
            assert!(codec.decode(&mut names.iter().map(String::as_str).chain([extra])).is_err(), "{extra}");
        }
    }

    #[test]
    fn a_certificate_that_signs_for_another_key_names_no_peer() {
        let codec = UrnSubjectCodec::rtdb();
        let mut uris = codec.encode(&subject("orders"));
        uris.push(format!("urn:logkeeper:writer-key:{}", "0a".repeat(32)));
        assert!(codec.decode(&mut uris.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn logkeeper_derives_a_caller_from_no_control_or_ingress_certificate() {
        let codec = UrnSubjectCodec::rtdb();
        for pool in [CONTROL_POOL, INGRESS_POOL] {
            let uris = codec.encode(&subject(pool));
            assert!(uris.contains(&format!("urn:logkeeper:group:{pool}")));
            assert!(uris.iter().all(|uri| !uri.starts_with("urn:logkeeper:role:") && !uri.starts_with("urn:logkeeper:scope:")));
            assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap(), subject(pool));
        }
    }

    #[test]
    fn the_longest_names_of_rtdb_are_names_of_logkeeper() {
        let codec = UrnSubjectCodec::rtdb();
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
        let codec = UrnSubjectCodec::rtdb();
        for (pool, role) in [(CONTROL_POOL, PoolRole::Control), (INGRESS_POOL, PoolRole::Ingress)] {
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
        let codec = UrnSubjectCodec::rtdb();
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

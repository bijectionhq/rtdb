//! The production keeper boundary: keepers chosen from the hints they advertise in the cell's registers, reached over
//! mTLS presenting the node's certificate.

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use logkeeper::{Objects, KeeperDirectory, KeeperPort, TransportPort};
use logkeeper_contract::{CellId, IdentityVerifier};
use logkeeper_net::{CaIdentityVerifier, Family, Transport};
use rtdb_cell::log_registers::LogRegisters;
use rtdb_effects::Effects;
use rtdb_identity::{NodeIdentity, Trust};
use rtdb_log::keeper::{KeeperBoundary, Placement, Scale, Zones};
use rtdb_blob::RegisterSpace;
use rtdb_store::register::RegisterStore;
use rtdb_value::error::{Anomaly, Result};
use rtdb_keys::StorageDomain;


/// The cell's zones a node reads keeper hints in: at least one, each named.
pub fn keeper_zones(zones: impl IntoIterator<Item = String>) -> Result<Zones> {
    Zones::new(zones).ok_or_else(|| Anomaly::from_code(crate::errors::NO_KEEPER_ZONES, "A node on keeper hints needs the cell's zones, each a valid Logkeeper zone"))
}

/// The node's mTLS transport to the cell's keepers, which a certificate renewal re-keys in place.
pub struct KeeperTransport(Arc<dyn Transport>);

impl KeeperTransport {
    /// SPEC P6: installs a renewed certificate over the same key into the keepers' transport, for
    /// `Renewal::on_renew`. Calls in flight finish on their connections; new connections present the renewed chain.
    /// Writer state is untouched, because the key digest, node and scope keepers derive are unchanged.
    pub fn renew(&self, identity: &NodeIdentity) -> Result<()> {
        self.0.renew(transport_identity(identity).map_err(tier_error)?).map_err(tier_error)
    }
}

pub(super) fn own_ip(peer: SocketAddr, advertise_host: Option<&str>) -> Option<IpAddr> {
    advertise_host.and_then(|host| host.parse::<IpAddr>().ok())
        .or_else(|| (!peer.ip().is_unspecified()).then_some(peer.ip()))
}

/// Opens the production keeper boundary: keepers are chosen from the hints they advertise in the register `space`
/// under the cell's `zones`, and reached over mTLS presenting `identity`'s certificate. The keepers derive the caller's
/// key and `{cell, domain, pool}` from it.
pub(super) fn open(
    identity: &NodeIdentity, domain: &StorageDomain, space: RegisterSpace, scale: Scale, zones: Zones,
    own_ip: Option<IpAddr>, effects: &Effects,
) -> Result<(KeeperBoundary, KeeperTransport)> {
    let transport_identity = transport_identity(identity).map_err(tier_error)?;
    if transport_identity.caller().domain.as_ref().map(|name| name.as_str()) != Some(domain.as_str()) {
        return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "The certificate's storage domain differs from the pool's key home"));
    }
    let hints: Arc<dyn Objects> = Arc::new(LogRegisters::new(RegisterStore::new(space), Arc::clone(effects.monotonic())));
    let cell = CellId::new(identity.scope().cell)
        .ok_or_else(|| Anomaly::from_code(crate::errors::CELL, "The node certificate names no valid cell"))?;
    let directory = Arc::new(KeeperDirectory::new(
        hints, cell, zones.names().to_vec(), scale.node_buckets, [], Family::preferred_by(own_ip),
    ).map_err(tier_error)?);
    let transport = logkeeper_net::connect(transport_identity, directory.discovery().clone());
    let port: Arc<dyn KeeperPort> = Arc::new(TransportPort::new(Arc::clone(&transport)));
    Ok((KeeperBoundary::new(port, Placement::Hints(directory)), KeeperTransport(transport)))
}

/// The verifier of keepers' fence replies over the cell's trust anchors, the anchors the node's own identity and its
/// peer TLS chain to. A reply verifies only under a certificate those anchors issued in the `keepers` pool, naming the
/// replying keeper, valid when the keeper signed it.
pub(super) fn verifier(trust: &Trust) -> Arc<dyn IdentityVerifier> {
    Arc::new(CaIdentityVerifier::new(trust.root_store()))
}

/// The keepers' transport identity for a node identity: its chain and key as they stand now, and the cell's trust
/// anchors.
fn transport_identity(identity: &NodeIdentity) -> io::Result<logkeeper_net::NodeIdentity> {
    logkeeper_net::NodeIdentity::new(identity.chain(), identity.private_key(), identity.trust().root_store())
}

fn tier_error(error: io::Error) -> Anomaly {
    let code = match error.kind() {
        io::ErrorKind::InvalidInput => crate::errors::LOG_TIER_INVALID,
        _ => crate::errors::LOG_TIER,
    };
    Anomaly::from_code(code, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_on_keeper_hints_without_its_cells_zones_is_refused() {
        let refused = |names: &[&str]| keeper_zones(names.iter().map(|name| (*name).to_owned())).unwrap_err().code;
        assert_eq!(refused(&[]), crate::errors::NO_KEEPER_ZONES);
        assert_eq!(refused(&["a", ""]), crate::errors::NO_KEEPER_ZONES, "an unnamed zone");
        assert_eq!(
            keeper_zones(["use1-az2", "use1-az1", "use1-az4"].map(str::to_owned)).unwrap().names().iter().map(|zone| zone.as_str()).collect::<Vec<_>>(),
            ["use1-az1", "use1-az2", "use1-az4"],
        );
    }

    #[tokio::test]
    async fn the_keeper_transport_prefers_the_nodes_family_and_renews_in_place() {
        use logkeeper_net::Discovery;
        use rtdb_identity::{NodeSubject, SubjectCodec, subject::logkeeper::LogkeeperSubjectCodec};

        struct TestSubjects;
        impl SubjectCodec for TestSubjects {
            fn encode(&self, subject: &NodeSubject) -> Vec<String> {
                let mut names = LogkeeperSubjectCodec.encode(subject);
                names.push("urn:logkeeper:domain:bound".into());
                names
            }

            fn decode<'a>(&self, names: &mut dyn Iterator<Item = &'a str>) -> Result<NodeSubject> {
                LogkeeperSubjectCodec.decode(names)
            }
        }
        let authority = rtdb_identity::local::LocalAuthority::new(
            rtdb_effects::system::wall(), std::time::Duration::from_secs(3600), TestSubjects,
        ).unwrap();
        let subject = rtdb_identity::NodeSubject {
            node: rtdb_value::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(),
            scope: rtdb_identity::PoolAddress::new("cell", "pool").unwrap(),
            role: rtdb_identity::PoolRole::Follower,
        };
        let identity = NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap();
        let space = RegisterStore::in_memory().space().clone();
        let zones = keeper_zones(["a", "b", "c"].map(str::to_owned)).unwrap();
        let effects = rtdb_effects::system::effects();
        let wrong_domain = StorageDomain::new("other").unwrap();
        let refusal = open(&identity, &wrong_domain, space.clone(), Scale::default(), zones.clone(), None, &effects).err().unwrap();
        assert_eq!(refusal.code, rtdb_log::errors::LOG_SCOPE);
        let domain = StorageDomain::new("bound").unwrap();
        for (peer, advertise_host, family) in [
            ("[::]:5448", Some("10.0.0.2"), Family::Ipv4),
            ("[::]:5448", Some("2001:db8::2"), Family::Ipv6),
            ("[::1]:5448", None, Family::Ipv6),
            ("127.0.0.1:5448", None, Family::Ipv4),
            ("[::]:5448", Some("node.example"), Family::Ipv4),
        ] {
            let ip = own_ip(peer.parse().unwrap(), advertise_host);
            let (boundary, transport) = open(
                &identity, &domain, space.clone(), Scale::default(), zones.clone(), ip, &effects,
            ).unwrap();
            let Placement::Hints(directory) = boundary.placement else { panic!("expected keeper discovery") };
            assert_eq!(directory.discovery().prefer(), family);
            transport.renew(&identity).unwrap();
        }
    }
}

//! The production keeper boundary: keepers chosen from the hints they advertise in the cell's registers, reached over
//! mTLS presenting the node's certificate.

use std::io;
use std::sync::Arc;

use logkeeper::{KeeperDirectory, KeeperPort, Objects, TransportPort};
use logkeeper_effects::WallClock;
use logkeeper_contract::{ClusterId, EvidenceVerifier, Replication};
use logkeeper_net::Transport;
use rtdb_identity::{NodeIdentity, Trust};
use rtdb_log::keeper::{KeeperBoundary, Placement, Scale, Zones};
use rtdb_value::error::{Anomaly, Result};
use rtdb_domain::names::AvailabilityZoneId;
use rtdb_domain::storage_domain::StorageDomain;

use crate::deployment::RetiredCa;
use super::evidence::TrustedCas;

#[path = "keepers_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keepers_step;
use keepers_step as step;

fn missing(reason: step::Missing) -> Anomaly {
    match reason {
        step::Missing::Cell => Anomaly::from_code(crate::errors::CELL, "The node certificate names no valid cell"),
        step::Missing::Clock => Anomaly::from_code(rtdb_identity::errors::INVALID_CERTIFICATE, "The deployment clock is outside its supported range"),
        step::Missing::Zones => Anomaly::from_code(crate::errors::NO_KEEPER_ZONES, "A node on keeper hints needs the cell's regional Availability Zone IDs"),
    }
}

/// The regional AZ IDs a node reads keeper hints in.
pub fn keeper_zones(zones: impl IntoIterator<Item = String>) -> Result<Zones> {
    let invalid = || missing(step::Missing::Zones);
    let zones = zones.into_iter().map(|name| AvailabilityZoneId::parse(&name).map(|_| name).ok_or_else(invalid))
        .collect::<Result<Vec<_>>>()?;
    step::required(Zones::new(zones), step::Missing::Zones).map_err(missing)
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

/// Opens the production keeper boundary: keepers are chosen from the hints they advertise in the Logkeeper object store
/// under the cell's `zones`, and reached over mTLS presenting `identity`'s certificate. The keepers derive the caller's
/// key and `{cell, domain, pool}` from it.
pub(super) fn open(
    identity: &NodeIdentity, domain: &StorageDomain, hints: Arc<dyn Objects>, scale: Scale, zones: Zones, replication: Replication,
    wall: Arc<dyn WallClock>,
) -> Result<(KeeperBoundary, Option<KeeperTransport>)> {
    let certified = identity.certified();
    let cert = certified.domain().map(|name| name.as_str().as_bytes());
    if !step::scope_matches(cert, domain.as_str().as_bytes()) {
        return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "The certificate's storage domain differs from the pool's key home"));
    }
    let transport_identity = transport_identity(identity).map_err(tier_error)?;
    let cluster = step::required(ClusterId::new(identity.scope().cell), step::Missing::Cell).map_err(missing)?;
    // Construction checks zone configuration. Hint reads happen on refresh.
    let directory = Arc::new(KeeperDirectory::new(
        wall, hints, cluster, zones.names().to_vec(), scale.node_buckets, [],
    ).map_err(|_| missing(step::Missing::Zones))?);
    let standard = match replication {
        Replication::Standard => true,
        Replication::LocalSingleKeeper => false,
    };
    Ok(match step::transport_plan(standard, transport_identity) {
        step::Plan::Connect(transport_identity) => {
            let transport = logkeeper_net::connect(transport_identity, directory.discovery().clone());
            let port: Arc<dyn KeeperPort> = Arc::new(TransportPort::new(Arc::clone(&transport)));
            step::renewable(KeeperBoundary::Standard { port, placement: Placement::Hints(directory) }, KeeperTransport(transport))
        }
        step::Plan::Local(transport_identity) => (KeeperBoundary::LocalSingleKeeper { identity: transport_identity, directory }, None),
    })
}

/// The verifier of keepers' replies and of retained evidence over the cell's trust anchors, the anchors the node's own
/// identity and its peer TLS chain to, and over the `retired` CAs, which certify older evidence and no connection.
pub(super) fn ca_verifier(trust: &Trust, retired: &[RetiredCa], wall: &dyn WallClock) -> Result<Arc<dyn EvidenceVerifier>> {
    let now = step::required(wall.now().to_system_time(), step::Missing::Clock).map_err(missing)?;
    TrustedCas::open(trust, crate::deployment::retired_anchors(retired)?, now)
}

/// The keepers' transport identity for a node identity: its chain and key as they stand now, and the cell's trust
/// anchors.
pub(super) fn transport_identity(identity: &NodeIdentity) -> io::Result<logkeeper_net::NodeIdentity> {
    logkeeper_net::NodeIdentity::new(identity.chain(), identity.private_key(), identity.trust().root_store())
}

fn tier_error(error: io::Error) -> Anomaly {
    let code = match step::tier_failure(error.kind() == io::ErrorKind::InvalidInput) {
        step::Tier::Invalid => crate::errors::LOG_TIER_INVALID,
        step::Tier::Unavailable => crate::errors::LOG_TIER,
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
        assert_eq!(refused(&["euw1-az1", ""]), crate::errors::NO_KEEPER_ZONES, "an unnamed zone");
        assert_eq!(refused(&["euw1-az1", "eu-west-1a"]), crate::errors::NO_KEEPER_ZONES);
        assert_eq!(
            keeper_zones(["use1-az2", "use1-az1", "use1-az4"].map(str::to_owned)).unwrap().names().iter().map(|zone| zone.as_str()).collect::<Vec<_>>(),
            ["use1-az1", "use1-az2", "use1-az4"],
        );
    }

    #[tokio::test]
    async fn the_keeper_transport_renews_in_place_under_the_same_domain() {
        use rtdb_identity::{NodeSubject, UrnSubjectCodec};
        use rtdb_domain::names::DomainName;

        let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::entropy().as_ref(),
            rtdb_effects::system::wall(), std::time::Duration::from_secs(3600), UrnSubjectCodec::logkeeper(),
        ).unwrap();
        let subject = NodeSubject::follower(
            rtdb_domain::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(),
            rtdb_identity::PoolAddress::new("cell", "pool").unwrap(),
        ).unwrap().with_domain(DomainName::try_from("bound".to_owned()).unwrap()).unwrap();
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap();
        let hints: Arc<dyn Objects> = Arc::new(logkeeper::MemoryRegisters::new());
        let zones = keeper_zones(["euw1-az1", "euw1-az2", "euw1-az3"].map(str::to_owned)).unwrap();
        let wrong_domain = StorageDomain::new("other").unwrap();
        let wall = rtdb_effects::system::wall();
        let refusal = open(
            &identity, &wrong_domain, Arc::clone(&hints), Scale::default(), zones.clone(), Replication::Standard, wall.clone(),
        ).err().unwrap();
        assert_eq!(refusal.code, rtdb_log::errors::LOG_SCOPE);
        let domain = StorageDomain::new("bound").unwrap();
        let (local, local_transport) = open(
            &identity, &domain, Arc::clone(&hints), Scale::default(), keeper_zones(["euw1-az1".to_owned()]).unwrap(),
            Replication::LocalSingleKeeper, wall.clone(),
        ).unwrap();
        assert!(local_transport.is_none());
        let evidence = || ca_verifier(identity.trust(), &[], rtdb_effects::system::wall().as_ref()).unwrap();
        let local_verifier = local.verifier(evidence());
        assert_eq!(local_verifier.now().replication(), Replication::LocalSingleKeeper);
        let (boundary, transport) = open(&identity, &domain, hints, Scale::default(), zones, Replication::Standard, wall).unwrap();
        assert!(matches!(boundary, KeeperBoundary::Standard { placement: Placement::Hints(_), .. }));
        let transport = transport.unwrap();
        transport.renew(&identity).unwrap();
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64;
        let kind = logkeeper_contract::SignKind::WriterBinding;
        let signature = transport.0.sign(kind, b"binding").unwrap();
        let verifier = boundary.verifier(evidence());
        assert_eq!(verifier.now().replication(), Replication::Standard);
        let caller = verifier.now().verify_caller(now, kind, b"binding", &signature).unwrap();
        assert_eq!(caller, *transport_identity(&identity).unwrap().caller());
        assert_eq!(local_verifier.now().verify_caller(now, kind, b"binding", &signature), Some(caller));
        for verifier in [verifier, local_verifier] {
            assert_eq!(verifier.now().verify_caller(now, kind, b"other binding", &signature), None);
        }
    }
}

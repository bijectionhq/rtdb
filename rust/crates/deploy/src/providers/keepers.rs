//! The production keeper boundary: keepers chosen from the hints they advertise in the cell's registers, reached over
//! mTLS presenting the node's certificate.

use std::io;
use std::sync::Arc;

use logkeeper::{HintStore, KeeperDirectory, KeeperPort, TransportPort};
use logkeeper_contract::{CellId, IdentityVerifier};
use logkeeper_net::{CaIdentityVerifier, Discovery, Transport};
use rtdb_cell::log_registers::LogRegisters;
use rtdb_effects::Effects;
use rtdb_identity::{NodeIdentity, Trust};
use rtdb_log::keeper::{KeeperBoundary, Placement, Scale, Zones};
use rtdb_store::ObjectStore;
use rtdb_store::register::RegisterStore;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

/// A node on keeper hints was told no zone, or an unnamed one, to read them in.
pub const NO_KEEPER_ZONES: &str = "rtdb.deploy/no-keeper-zones";

/// The cell's zones a node reads keeper hints in: at least one, each named.
pub fn keeper_zones(zones: impl IntoIterator<Item = String>) -> Result<Zones> {
    Zones::new(zones).ok_or_else(|| Anomaly::incorrect(NO_KEEPER_ZONES, "A node on keeper hints needs the cell's zones, each a valid Logkeeper zone"))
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

/// Opens the production keeper boundary: keepers are chosen from the hints they advertise in the registers `store`
/// under the cell's `zones`, and reached over mTLS presenting `identity`'s certificate. The keepers derive the caller's
/// key and `{cell, pool}` from it.
pub(super) fn open(
    identity: &NodeIdentity, store: Arc<dyn ObjectStore>, scale: Scale, zones: Zones, effects: &Effects,
) -> Result<(KeeperBoundary, KeeperTransport)> {
    let hints: Arc<dyn HintStore> = Arc::new(LogRegisters::new(RegisterStore::new(store), Arc::clone(effects.monotonic())));
    let cell = CellId::new(identity.scope().cell)
        .ok_or_else(|| Anomaly::incorrect("rtdb.deploy/cell", "The node certificate names no valid cell"))?;
    let directory = Arc::new(KeeperDirectory::new(hints, cell, zones.names().to_vec(), scale.node_buckets, []).map_err(tier_error)?);
    let transport = connect(identity, directory.discovery().clone()).map_err(tier_error)?;
    let port: Arc<dyn KeeperPort> = Arc::new(TransportPort::new(Arc::clone(&transport)));
    Ok((KeeperBoundary::new(port, Placement::Hints(directory)), KeeperTransport(transport)))
}

/// The verifier of keepers' fence replies over the cell's trust anchors, the anchors the node's own identity and its
/// peer TLS chain to. A reply verifies only under a certificate those anchors issued in the `keepers` pool, naming the
/// replying keeper, valid when the keeper signed it.
pub(super) fn verifier(trust: &Trust) -> Arc<dyn IdentityVerifier> {
    Arc::new(CaIdentityVerifier::new(trust.root_store()))
}

fn connect(identity: &NodeIdentity, discovery: Arc<dyn Discovery>) -> io::Result<Arc<dyn Transport>> {
    Ok(logkeeper_net::connect(transport_identity(identity)?, discovery))
}

/// The keepers' transport identity for a node identity: its chain and key as they stand now, and the cell's trust
/// anchors.
fn transport_identity(identity: &NodeIdentity) -> io::Result<logkeeper_net::NodeIdentity> {
    logkeeper_net::NodeIdentity::new(identity.chain(), identity.private_key(), identity.trust().root_store())
}

fn tier_error(error: io::Error) -> Anomaly {
    let category = match error.kind() {
        io::ErrorKind::InvalidInput => AnomalyCategory::Incorrect,
        _ => AnomalyCategory::Unavailable,
    };
    Anomaly::new(category, "rtdb.deploy/log-tier", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_on_keeper_hints_without_its_cells_zones_is_refused() {
        let refused = |names: &[&str]| keeper_zones(names.iter().map(|name| (*name).to_owned())).unwrap_err().code;
        assert_eq!(refused(&[]), NO_KEEPER_ZONES);
        assert_eq!(refused(&["a", ""]), NO_KEEPER_ZONES, "an unnamed zone");
        assert_eq!(
            keeper_zones(["use1-az2", "use1-az1", "use1-az4"].map(str::to_owned)).unwrap().names().iter().map(|zone| zone.as_str()).collect::<Vec<_>>(),
            ["use1-az1", "use1-az2", "use1-az4"],
        );
    }

    #[tokio::test]
    async fn the_keepers_transport_presents_the_node_certificate_and_renews_in_place() {
        let authority = rtdb_identity::local::LocalAuthority::new(
            rtdb_effects::system::wall(), std::time::Duration::from_secs(3600), rtdb_log::keeper::subject::LogkeeperSubjectCodec,
        ).unwrap();
        let subject = rtdb_identity::NodeSubject {
            node: rtdb_value::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(),
            scope: rtdb_identity::PoolAddress::new("cell", "pool").unwrap(),
        };
        let identity = NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(rtdb_store::memory::MemoryStore::default());
        let zones = keeper_zones(["a", "b", "c"].map(str::to_owned)).unwrap();
        let (_boundary, transport) = open(&identity, store, Scale::default(), zones, &rtdb_effects::system::effects()).unwrap();
        transport.renew(&identity).unwrap();
    }
}

//! Capabilities (value `Capability`): short-lived grants a gateway signs for one session's principal on one deployment.
//! A node accepts one in place of the principal's password, so a gateway can reconnect an authenticated session to a new holder.

use std::net::IpAddr;
use std::path::Path;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};
use rtdb_pgwire::{CapabilityVerifier, VerifiedCapability};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

/// The key a cell's gateways sign capabilities with and its nodes verify them with.
pub struct CellSecret { key: hmac::Key }

#[derive(Debug, Serialize, Deserialize)]
struct Claims { deployment: String, principal: String, read_only: bool, expires_at_ms: i64 }

impl CellSecret {
    pub fn new(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 32 { return Err(Anomaly::incorrect("rtdb.multi/cell-secret", "A cell secret needs at least 32 bytes")); }
        Ok(Self { key: hmac::Key::new(hmac::HMAC_SHA256, bytes) })
    }
    pub fn generate() -> Result<Self> {
        let mut bytes = [0u8; 32];
        SystemRandom::new().fill(&mut bytes).map_err(|_| Anomaly::fault("rtdb.multi/random", "No randomness for a cell secret"))?;
        Self::new(&bytes)
    }
    pub fn from_file(path: &Path) -> Result<Self> {
        let bytes = std::fs::read(path).map_err(|error| Anomaly::incorrect("rtdb.multi/cell-secret", format!("{}: {error}", path.display())))?;
        Self::new(&bytes)
    }

    /// A grant by which one of the cell's nodes asks another for a deployment's data or to publish on its behalf, which no client can make.
    pub fn node_grant(&self, deployment: &str) -> String { self.mint(deployment, NODE_PRINCIPAL, false, Duration::from_secs(30)) }

    /// Refuses unless `grant` is a node grant for `deployment` under this cell's secret.
    pub fn verify_node_grant(&self, grant: &str, deployment: &str) -> Result<()> {
        if self.verify(grant, deployment)?.principal == NODE_PRINCIPAL { Ok(()) } else { Err(refused("The grant is not a node's")) }
    }

    pub(crate) fn flight_session_cipher(&self) -> Result<crate::cipher::Cipher> {
        crate::cipher::Cipher::new(hmac::sign(&self.key, b"rtdb.multi/flight-sql/session-route/v1").as_ref())
    }

    pub(crate) fn sign_route(&self, binding: &[u8]) -> [u8; 32] {
        hmac::sign(&self.key, binding).as_ref().try_into().expect("a SHA-256 MAC is 32 bytes")
    }

    pub(crate) fn verify_route(&self, binding: &[u8], proof: &[u8; 32]) -> bool {
        hmac::verify(&self.key, binding, proof).is_ok()
    }

    pub(crate) fn flight_peer(&self, deployment: &str, epoch: u64, fresh: bool, peer: IpAddr) -> String {
        self.mint(&flight_peer_scope(deployment, epoch, fresh), &peer.to_string(), true, Duration::from_secs(60))
    }

    pub(crate) fn flight_exact_replica_peer(&self, deployment: &str, instance: uuid::Uuid, peer: IpAddr) -> String {
        self.mint(&flight_exact_replica_scope(deployment, instance), &peer.to_string(), true, Duration::from_secs(60))
    }

    pub(crate) fn flight_exact_holder_peer(&self, deployment: &str, epoch: u64, peer: IpAddr) -> String {
        self.mint(&flight_exact_holder_scope(deployment, epoch), &peer.to_string(), true, Duration::from_secs(60))
    }

    pub(crate) fn flight_exact_replica_resume(&self, deployment: &str, instance: uuid::Uuid, peer: IpAddr, principal: &str) -> String {
        self.mint(&flight_exact_replica_resume_scope(deployment, instance), &format!("{peer}|{principal}"), true, Duration::from_secs(60))
    }

    pub(crate) fn flight_exact_holder_resume(&self, deployment: &str, epoch: u64, peer: IpAddr, principal: &str) -> String {
        self.mint(&flight_exact_holder_resume_scope(deployment, epoch), &format!("{peer}|{principal}"), true, Duration::from_secs(60))
    }

    /// A capability for `principal` on `deployment`, valid for `ttl`.
    pub fn mint(&self, deployment: &str, principal: &str, read_only: bool, ttl: Duration) -> String {
        let claims = Claims { deployment: deployment.into(), principal: principal.into(), read_only, expires_at_ms: rtdb_directory::now_ms() + ttl.as_millis() as i64 };
        let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).expect("claims serialize"));
        let tag = URL_SAFE_NO_PAD.encode(hmac::sign(&self.key, payload.as_bytes()));
        format!("{payload}.{tag}")
    }

    fn open_claims(&self, token: &str) -> Result<Claims> {
        let (payload, tag) = token.split_once('.').ok_or_else(|| refused("The capability is malformed"))?;
        let tag = URL_SAFE_NO_PAD.decode(tag).map_err(|_| refused("The capability is malformed"))?;
        hmac::verify(&self.key, payload.as_bytes(), &tag).map_err(|_| refused("The capability's signature is not the cell's"))?;
        let claims: Claims = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).map_err(|_| refused("The capability is malformed"))?)
            .map_err(|_| refused("The capability is malformed"))?;
        if claims.expires_at_ms <= rtdb_directory::now_ms() { return Err(refused("The capability has expired")); }
        Ok(claims)
    }
}

impl CapabilityVerifier for CellSecret {
    fn verify(&self, token: &str, database: &str) -> Result<VerifiedCapability> {
        let claims = self.open_claims(token)?;
        if claims.deployment != database { return Err(refused("The capability names another deployment")); }
        Ok(VerifiedCapability { principal: claims.principal, read_only: claims.read_only })
    }

    fn require_installation(&self, installation: &str, database: &rtdb_node::Database) -> Result<()> {
        if attachment_identity(database)?.0 == installation { Ok(()) }
        else { Err(refused("The attachment belongs to another installation")) }
    }
}

impl std::fmt::Debug for CellSecret {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("CellSecret") }
}

impl rtdb_flight_sql::FlightPeerVerifier for CellSecret {
    fn verify(&self, proof: &str, attachment: &rtdb_node::Database) -> Result<(IpAddr, bool)> {
        let (deployment, epoch) = attachment_identity(attachment)?;
        let verify = |fresh| <Self as CapabilityVerifier>::verify(self, proof, &flight_peer_scope(&deployment, epoch, fresh));
        let (peer, fresh) = match verify(true) {
            Ok(peer) => (peer, true),
            Err(_) => (verify(false)?, false),
        };
        let address = peer.principal.parse().map_err(|_| refused("The Flight SQL peer address is invalid"))?;
        Ok((address, fresh))
    }

    fn verify_exact_replica(&self, proof: &str) -> Result<Option<(IpAddr, uuid::Uuid, uuid::Uuid)>> {
        let claims = self.open_claims(proof)?;
        let Some(rest) = claims.deployment.strip_prefix("~flight/exact-replica/") else { return Ok(None); };
        let (deployment, instance) = rest.split_once('/').ok_or_else(|| refused("The exact-replica scope is malformed"))?;
        let installation = uuid::Uuid::parse_str(deployment).map_err(|_| refused("The exact-replica installation is invalid"))?;
        let instance = uuid::Uuid::parse_str(instance).map_err(|_| refused("The exact-replica instance is invalid"))?;
        let address = claims.principal.parse().map_err(|_| refused("The Flight SQL peer address is invalid"))?;
        Ok(Some((address, installation, instance)))
    }

    fn verify_exact_holder(&self, proof: &str, attachment: &rtdb_node::Database) -> Result<Option<IpAddr>> {
        let (deployment, epoch) = attachment_identity(attachment)?;
        let claims = self.open_claims(proof)?;
        if claims.deployment != flight_exact_holder_scope(&deployment, epoch) { return Ok(None); }
        let address = claims.principal.parse().map_err(|_| refused("The Flight SQL peer address is invalid"))?;
        Ok(Some(address))
    }

    fn verify_exact_replica_resume(&self, proof: &str) -> Result<Option<(IpAddr, uuid::Uuid, uuid::Uuid, Option<String>)>> {
        let claims = self.open_claims(proof)?;
        let Some(rest) = claims.deployment.strip_prefix("~flight/exact-replica-resume/") else { return Ok(None); };
        let (deployment, instance) = rest.split_once('/').ok_or_else(|| refused("The exact-replica resume scope is malformed"))?;
        let installation = uuid::Uuid::parse_str(deployment).map_err(|_| refused("The exact-replica installation is invalid"))?;
        let instance = uuid::Uuid::parse_str(instance).map_err(|_| refused("The exact-replica instance is invalid"))?;
        let (address, principal) = parse_resumed_peer(&claims.principal)?;
        Ok(Some((address, installation, instance, principal)))
    }

    fn verify_exact_holder_resume(&self, proof: &str, attachment: &rtdb_node::Database) -> Result<Option<(IpAddr, Option<String>)>> {
        let (deployment, epoch) = attachment_identity(attachment)?;
        let claims = self.open_claims(proof)?;
        if claims.deployment != flight_exact_holder_resume_scope(&deployment, epoch) { return Ok(None); }
        let (address, principal) = parse_resumed_peer(&claims.principal)?;
        Ok(Some((address, principal)))
    }
}

fn parse_resumed_peer(encoded: &str) -> Result<(IpAddr, Option<String>)> {
    let (peer, principal) = encoded.split_once('|').ok_or_else(|| refused("The resumed Flight peer claim is malformed"))?;
    let address = peer.parse().map_err(|_| refused("The Flight SQL peer address is invalid"))?;
    let principal = (!principal.is_empty()).then(|| principal.to_owned());
    Ok((address, principal))
}

fn attachment_identity(attachment: &rtdb_node::Database) -> Result<(String, u64)> {
    let placement = attachment.application_placement()
        .ok_or_else(|| refused("The attachment has no signed application placement"))?;
    Ok((placement.installation.to_string(), placement.directory_epoch))
}

fn flight_peer_scope(deployment: &str, epoch: u64, fresh: bool) -> String {
    let role = if fresh { "fresh-holder" } else { "holder" };
    format!("~flight/{role}/{deployment}/{epoch}")
}

fn flight_exact_replica_scope(deployment: &str, instance: uuid::Uuid) -> String {
    format!("~flight/exact-replica/{deployment}/{instance}")
}

fn flight_exact_holder_scope(deployment: &str, epoch: u64) -> String {
    format!("~flight/exact-holder/{deployment}/{epoch}")
}

fn flight_exact_replica_resume_scope(deployment: &str, instance: uuid::Uuid) -> String {
    format!("~flight/exact-replica-resume/{deployment}/{instance}")
}

fn flight_exact_holder_resume_scope(deployment: &str, epoch: u64) -> String {
    format!("~flight/exact-holder-resume/{deployment}/{epoch}")
}

const NODE_PRINCIPAL: &str = "~cell-node";

fn refused(message: &str) -> Anomaly { Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/capability-refused", message) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_capability_grants_only_its_deployment_until_it_expires_and_only_under_its_secret() {
        let secret = CellSecret::generate().unwrap();
        let token = secret.mint("shop", "alice", true, Duration::from_secs(60));
        assert_eq!(secret.verify(&token, "shop").unwrap(), VerifiedCapability { principal: "alice".into(), read_only: true });
        assert!(secret.verify(&token, "blog").is_err(), "another deployment refuses it");
        assert!(CellSecret::generate().unwrap().verify(&token, "shop").is_err(), "another cell's secret refuses it");
        let (payload, tag) = token.split_once('.').unwrap();
        let forged = URL_SAFE_NO_PAD.encode(String::from_utf8(URL_SAFE_NO_PAD.decode(payload).unwrap()).unwrap().replace("alice", "admin"));
        assert!(secret.verify(&format!("{forged}.{tag}"), "shop").is_err(), "an altered grant refuses");
        assert!(secret.verify(&secret.mint("shop", "alice", false, Duration::ZERO), "shop").is_err(), "an expired grant refuses");
    }

    #[test]
    fn exact_replica_peer_proofs_bind_deployment_and_instance() {
        use rtdb_flight_sql::FlightPeerVerifier as _;

        let secret = CellSecret::generate().unwrap();
        let installation = uuid::Uuid::new_v4();
        let instance = uuid::Uuid::new_v4();
        let peer: IpAddr = "127.0.0.1".parse().unwrap();
        let proof = secret.flight_exact_replica_peer(&installation.to_string(), instance, peer);
        assert_eq!(secret.verify_exact_replica(&proof).unwrap(), Some((peer, installation, instance)));
        let holder_proof = secret.flight_peer(&installation.to_string(), 1, false, peer);
        assert_eq!(secret.verify_exact_replica(&holder_proof).unwrap(), None);
        assert!(CellSecret::generate().unwrap().verify_exact_replica(&proof).is_err());
    }

    #[test]
    fn exact_read_resume_proofs_bind_principal_and_stay_disjoint_from_handshake_proofs() {
        use rtdb_flight_sql::FlightPeerVerifier as _;

        let secret = CellSecret::generate().unwrap();
        let installation = uuid::Uuid::new_v4();
        let instance = uuid::Uuid::new_v4();
        let peer: IpAddr = "127.0.0.1".parse().unwrap();

        let replica_named = secret.flight_exact_replica_resume(&installation.to_string(), instance, peer, "alice");
        assert_eq!(
            secret.verify_exact_replica_resume(&replica_named).unwrap(),
            Some((peer, installation, instance, Some("alice".into()))),
        );
        assert_eq!(secret.verify_exact_replica(&replica_named).unwrap(), None);

        let replica_anon = secret.flight_exact_replica_resume(&installation.to_string(), instance, peer, "");
        assert_eq!(
            secret.verify_exact_replica_resume(&replica_anon).unwrap(),
            Some((peer, installation, instance, None)),
        );

        let handshake_proof = secret.flight_exact_replica_peer(&installation.to_string(), instance, peer);
        assert_eq!(secret.verify_exact_replica_resume(&handshake_proof).unwrap(), None);
        assert!(CellSecret::generate().unwrap().verify_exact_replica_resume(&replica_named).is_err());
    }
}

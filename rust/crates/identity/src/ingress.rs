//! Certificate authority for the client keys allowed to use the cell's routed ingress.

use std::{collections::BTreeSet, sync::Arc, time::{SystemTime, UNIX_EPOCH}};

use logkeeper_contract::effects::WallTime;
use rtdb_crypto::{KeyDigest, PublicKey};
use rtdb_effects::certificate_cutoff;
use rtdb_net::tls::validation::PeerChainVerifier;
use rtdb_value::{error::Result};
use rtdb_domain::{names::{CellName, PoolName}};
use rustls::{pki_types::{CertificateDer, UnixTime, pem::PemObject}, server::danger::ClientCertVerifier};
use x509_parser::{certificate::X509Certificate, extensions::GeneralName};

use crate::{certificate::{chain_end, parse_certificate}, peer_step, subject::invalid};

const CELL_SAN: &str = "urn:rtdb:client-cell:";
const POOL_SAN: &str = "urn:rtdb:client-pool:";

/// A client certificate issuer trusted by one cell's ingress.
pub struct ClientPoolTrust {
    cell: CellName,
    verifier: Arc<PeerChainVerifier>,
}

impl ClientPoolTrust {
    pub fn from_pem(cell: CellName, pem: &[u8]) -> Result<Self> {
        let roots = CertificateDer::pem_slice_iter(pem)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| invalid("Invalid ingress client trust anchor PEM"))?;
        Self::new(cell, &roots)
    }

    pub fn new(cell: CellName, roots: &[CertificateDer<'_>]) -> Result<Self> {
        let verifier = PeerChainVerifier::new(roots).map_err(|_| invalid("Invalid ingress client trust anchors"))?;
        Ok(Self { cell, verifier: Arc::new(verifier) })
    }

    pub fn tls_verifier(&self) -> Arc<dyn ClientCertVerifier> {
        let cell = self.cell.clone();
        let admit = Arc::new(move |leaf: &CertificateDer<'_>| {
            parse_certificate(leaf).and_then(|cert| client_pools(&cert, &cell)).map(|_| ())
                .map_err(|_| rustls::Error::InvalidCertificate(rustls::CertificateError::ApplicationVerificationFailure))
        });
        self.verifier.client_verifier(admit, true)
    }

    pub(crate) fn cell(&self) -> &CellName { &self.cell }

    /// Call with the peer chain from the completed client-authenticated TLS handshake.
    pub fn client(&self, chain: &[CertificateDer<'_>], now: SystemTime) -> Result<IngressClient> {
        let (leaf, intermediates) = chain.split_first().ok_or_else(|| invalid("The client certificate is missing"))?;
        let since_epoch = now.duration_since(UNIX_EPOCH).map_err(|_| invalid("The clock precedes 1970"))?;
        self.verifier.verify_client(leaf, intermediates, UnixTime::since_unix_epoch(since_epoch))
            .map_err(|_| invalid("The client certificate does not chain to an ingress client issuer"))?;
        let cert = parse_certificate(leaf)?;
        let pools = client_pools(&cert, &self.cell)?;
        let not_after = chain_end(chain)?;
        let key = PublicKey::from_spki(cert.public_key().raw)?.digest();
        Ok(IngressClient { key, pools, not_after })
    }
}

fn client_pools(cert: &X509Certificate<'_>, expected_cell: &CellName) -> Result<BTreeSet<PoolName>> {
    let names = cert.subject_alternative_name().map_err(|_| invalid("Malformed subject alternative names"))?
        .ok_or_else(|| invalid("The client certificate names no cell or pools"))?;
    let mut cell = None;
    let mut pools = BTreeSet::new();
    for name in &names.value.general_names {
        let GeneralName::URI(uri) = name else { continue };
        if let Some(name) = uri.strip_prefix(CELL_SAN) {
            if cell.replace(name).is_some() {
                return Err(invalid("The client certificate repeats its cell"));
            }
        } else if let Some(name) = uri.strip_prefix(POOL_SAN) {
            let pool = PoolName::try_from(name.to_owned())?;
            if !pools.insert(pool) {
                return Err(invalid("The client certificate repeats a pool"));
            }
        } else if uri.starts_with(crate::subject::RTDB_PREFIX) {
            return Err(invalid("The client certificate carries an unknown RTDB URI"));
        }
    }
    if cell != Some(expected_cell.as_str()) || pools.is_empty() {
        return Err(invalid("The client certificate must grant pools of this cell"));
    }
    Ok(pools)
}

/// The immutable route authority obtained from the TLS peer certificate.
pub struct IngressClient {
    key: KeyDigest,
    pools: BTreeSet<PoolName>,
    not_after: SystemTime,
}

impl IngressClient {
    pub fn not_after(&self) -> SystemTime { self.not_after }

    /// Authorizes one request, unless the certificate's end can have passed ([`certificate_cutoff`]), and returns
    /// the key the selected node binds the request's capability to.
    pub fn authorize(&self, target: &PoolName, now: SystemTime) -> Result<KeyDigest> {
        let cutoff = certificate_cutoff(WallTime::from_system_time(self.not_after));
        if !peer_step::may_ask_pool(WallTime::from_system_time(now).as_micros(), cutoff.as_micros(), self.pools.contains(target)) {
            return Err(invalid("The client certificate does not authorize the requested pool"));
        }
        Ok(self.key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair};
    use std::time::Duration;

    #[test]
    fn ingress_certificate_authenticates_multiple_explicit_pools_and_refuses_others() {
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::default();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params.subject_alt_names = ["urn:rtdb:client-cell:cell-a", "urn:rtdb:client-pool:one", "urn:rtdb:client-pool:two"]
            .into_iter().map(|uri| rcgen::SanType::URI(uri.try_into().unwrap())).collect();
        let leaf = params.signed_by(&key, &issuer).unwrap();
        let cell = |name: &str| CellName::try_from(name.to_owned()).unwrap();
        let pool = |name: &str| PoolName::try_from(name.to_owned()).unwrap();
        let now = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
        let trust = ClientPoolTrust::new(cell("cell-a"), std::slice::from_ref(ca.der())).unwrap();
        let client = trust.client(std::slice::from_ref(leaf.der()), now).unwrap();
        assert_eq!(client.authorize(&pool("one"), now).unwrap(), client.authorize(&pool("two"), now).unwrap());
        assert!(client.authorize(&pool("three"), now).is_err());
        assert!(client.authorize(&pool("two"), client.not_after()).is_err());
        let cutoff = client.not_after() - rtdb_effects::HOST_WALL_BEHIND;
        assert!(client.authorize(&pool("two"), cutoff).is_err(), "the host's clock can be behind the end");
        assert!(client.authorize(&pool("two"), cutoff - Duration::from_micros(1)).is_ok());
        let other_cell = ClientPoolTrust::new(cell("cell-b"), std::slice::from_ref(ca.der())).unwrap();
        assert!(other_cell.client(std::slice::from_ref(leaf.der()), now).is_err());
        let self_signed = params.self_signed(&key).unwrap();
        assert!(trust.client(std::slice::from_ref(self_signed.der()), now).is_err());
    }

    #[test]
    fn ingress_tls_requires_the_cell_and_valid_data_pool_grants() {
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);
        let key = KeyPair::generate().unwrap();
        let cell = CellName::try_from("cell-a".to_owned()).unwrap();
        let verifier = ClientPoolTrust::new(cell, std::slice::from_ref(ca.der())).unwrap().tls_verifier();
        let now = UnixTime::since_unix_epoch(Duration::from_secs(2_000_000_000));
        let correct_cell = "urn:rtdb:client-cell:cell-a";
        let pool = "urn:rtdb:client-pool:one";

        for (uris, accepted) in [
            (&[correct_cell, pool][..], true),
            (&["urn:rtdb:client-cell:other", pool][..], false),
            (&[correct_cell][..], false),
            (&[pool][..], false),
            (&[correct_cell, "urn:rtdb:client-pool:control"][..], false),
            (&[correct_cell, "urn:rtdb:client-pool:invalid/name"][..], false),
            (&[correct_cell, correct_cell, pool][..], false),
            (&[correct_cell, pool, pool][..], false),
            (&[correct_cell, pool, "urn:rtdb:operator:cell-a/alice"][..], false),
            (&[correct_cell, pool, "urn:rtdb:client-pools:two"][..], false),
        ] {
            let mut params = CertificateParams::default();
            params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
            params.subject_alt_names = uris.iter()
                .map(|&uri| rcgen::SanType::URI(uri.try_into().unwrap())).collect();
            let leaf = params.signed_by(&key, &issuer).unwrap();
            assert_eq!(verifier.verify_client_cert(leaf.der(), &[], now).is_ok(), accepted, "{uris:?}");
        }
    }

    #[tokio::test]
    async fn an_ingress_listener_requires_client_trust_for_its_certified_cell() {
        use crate::{INGRESS_POOL, NodeIdentity, NodeSubject, PoolAddress, UrnSubjectCodec, local::LocalAuthority};
        use rtdb_domain::names::NodeId;

        let wall = rtdb_effects::manual::FixedWall::at_micros(2_000_000_000_000_000);
        let now = wall.now().to_system_time().unwrap();
        let authority = LocalAuthority::new(wall, Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
        let scope = PoolAddress::new("cell-a", INGRESS_POOL).unwrap();
        let node = NodeId::new(uuid::Uuid::from_u128(1)).unwrap();
        let identity = NodeIdentity::obtain(&authority.caller(NodeSubject::member(node, scope)), authority.trust(), now).await.unwrap();
        let trust = |cell: &str| ClientPoolTrust::new(
            CellName::try_from(cell.to_owned()).unwrap(), std::slice::from_ref(authority.root()),
        ).unwrap();
        assert!(identity.ingress_listener_config(&trust("cell-a")).is_ok());
        assert!(identity.ingress_listener_config(&trust("cell-b")).is_err());
    }
}

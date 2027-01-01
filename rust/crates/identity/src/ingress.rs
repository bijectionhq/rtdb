//! Certificate authority for the client keys allowed to use the cell's routed ingress.

use std::{collections::BTreeSet, sync::Arc, time::{SystemTime, UNIX_EPOCH}};

use bijection_effects::WallTime;
use rtdb_crypto::{KeyDigest, PublicKey};
use rtdb_effects::certificate::certificate_cutoff;
use rtdb_net::tls::validation::PeerChainVerifier;
use rtdb_value::error::{Anomaly, Result};
use rtdb_domain::{names::{CellName, PoolName}};
use rustls::{pki_types::{CertificateDer, UnixTime, pem::PemObject}, server::danger::ClientCertVerifier};
use x509_parser::certificate::X509Certificate;

use crate::{certificate::{chain_end, client_uris, parse_certificate, text}, peer_step};
use rtdb_identity_records::{names_step::{self, Unread}, subject::invalid};

#[path = "ingress_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ingress_step;
use ingress_step as step;

/// A client certificate issuer trusted by one cell's ingress.
pub struct ClientPoolTrust {
    cell: CellName,
    verifier: Arc<PeerChainVerifier>,
}

impl ClientPoolTrust {
    pub fn from_pem(cell: CellName, pem: &[u8]) -> Result<Self> {
        let roots = CertificateDer::pem_slice_iter(pem)
            .try_fold(Vec::new(), step::collect_root)
            .map_err(|fault| invalid(step::anchor_message(fault)))?;
        Self::new(cell, &roots)
    }

    pub fn new(cell: CellName, roots: &[CertificateDer<'_>]) -> Result<Self> {
        let issuer = step::anchor_set(roots).and_then(|anchors| step::issuer(PeerChainVerifier::new(anchors)));
        let (cell, verifier) = step::bind_cell(cell, issuer).map_err(|fault| invalid(step::anchor_message(fault)))?;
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
    let uris = client_uris(cert)?;
    let names: Vec<&[u8]> = uris.iter().map(|uri| uri.as_bytes()).collect();
    names_step::read_client(&names, expected_cell.as_str().as_bytes()).map_err(|refused| invalid(match refused {
        Unread::Unknown => "The client certificate carries a URI of RTDB that names no cell and no pool",
        Unread::Repeated => "The client certificate repeats its cell",
        Unread::NotGranted => "The client certificate must grant pools of this cell",
    }))?;
    granted_pools(&names)
}

/// The pools that the URIs of an accepted client certificate grant, each of them once.
fn granted_pools(names: &[&[u8]]) -> Result<BTreeSet<PoolName>> {
    let mut pools = BTreeSet::new();
    for pool in names.iter().filter_map(|uri| names_step::client_pool(uri)) {
        if !pools.insert(PoolName::try_from(text(pool)?.to_owned())?) {
            return Err(invalid("The client certificate repeats a pool"));
        }
    }
    Ok(pools)
}

/// The immutable route authority obtained from the TLS peer certificate.
pub struct IngressClient {
    key: KeyDigest,
    pools: BTreeSet<PoolName>,
    not_after: SystemTime,
}

/// The refusal of a pool that the certificate does not grant. A request for a database that the cell does not have gets
/// the same one, so its caller does not learn which of the two it was.
pub fn unauthorized_pool() -> Anomaly { invalid(UNAUTHORIZED_POOL) }

const UNAUTHORIZED_POOL: &str = "The client certificate does not authorize this request";

impl IngressClient {
    pub fn not_after(&self) -> SystemTime { self.not_after }

    /// Candidates for a cell-level call. The ingress still authorizes the chosen destination at dispatch.
    pub fn granted_pools(&self) -> impl Iterator<Item = &PoolName> { self.pools.iter() }

    /// Authorizes one request, unless the certificate's end can have passed ([`certificate_cutoff`]), and returns
    /// the key the selected node binds the request's capability to.
    pub fn authorize(&self, target: &PoolName, now: SystemTime) -> Result<KeyDigest> {
        let cutoff = certificate_cutoff(WallTime::from_system_time(self.not_after));
        if !peer_step::may_ask_pool(WallTime::from_system_time(now).as_micros(), cutoff.as_micros(), self.pools.contains(target)) {
            return Err(invalid(UNAUTHORIZED_POOL));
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
        let cutoff = client.not_after() - rtdb_effects::certificate::HOST_WALL_BEHIND;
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
            (&[correct_cell, pool, "URN:RTDB:client-pool:two"][..], false),
            (&[correct_cell, pool, "urn:rtdb:role:follower"][..], false),
            (&[correct_cell, pool, "https://example.com/two"][..], true),
            (&["spiffe://example.com/billing", correct_cell, pool][..], true),
            (&[correct_cell, "spiffe://example.com/billing"][..], false),
        ] {
            let mut params = CertificateParams::default();
            params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
            params.subject_alt_names = uris.iter()
                .map(|&uri| rcgen::SanType::URI(uri.try_into().unwrap())).collect();
            let leaf = params.signed_by(&key, &issuer).unwrap();
            assert_eq!(verifier.verify_client_cert(leaf.der(), &[], now).is_ok(), accepted, "{uris:?}");
        }

        let mut params = CertificateParams::default();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params.subject_alt_names = [correct_cell, pool].into_iter()
            .map(|uri| rcgen::SanType::URI(uri.try_into().unwrap())).collect();
        let sign_in_name = (vec![1, 3, 6, 1, 4, 1, 311, 20, 2, 3], rcgen::OtherNameValue::Utf8String("ann@example.com".into()));
        params.subject_alt_names.push(rcgen::SanType::OtherName(sign_in_name));
        let leaf = params.signed_by(&key, &issuer).unwrap();
        assert!(verifier.verify_client_cert(leaf.der(), &[], now).is_ok(), "a sign-in name for another program gives nothing");
    }

    #[tokio::test]
    async fn an_ingress_listener_requires_client_trust_for_its_certified_cell() {
        use crate::{NodeIdentity, UrnSubjectCodec, local::LocalAuthority};
        use rtdb_identity_records::{INGRESS_POOL, NodeSubject, PoolAddress};
        use rtdb_domain::names::NodeId;

        let wall = rtdb_effects::manual::FixedWall::at_micros(2_000_000_000_000_000);
        let now = wall.now().to_system_time().unwrap();
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), wall, Duration::from_secs(60), UrnSubjectCodec::rtdb()).unwrap();
        let scope = PoolAddress::new("cell-a", INGRESS_POOL).unwrap();
        let node = NodeId::new(uuid::Uuid::from_u128(1)).unwrap();
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(NodeSubject::member(node, scope)), authority.trust(), now).await.unwrap();
        let trust = |cell: &str| ClientPoolTrust::new(
            CellName::try_from(cell.to_owned()).unwrap(), std::slice::from_ref(authority.root()),
        ).unwrap();
        assert!(identity.ingress_listener_config(&trust("cell-a")).is_ok());
        assert!(identity.ingress_listener_config(&trust("cell-b")).is_err());
    }
}

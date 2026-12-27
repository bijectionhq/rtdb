use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use bijection_effects::WallTime;
use rtdb_net::tls::validation::{PeerAdmission, PeerChainVerifier};
use rtdb_value::error::Result;
use rustls::{
    crypto::CryptoProvider,
    pki_types::{CertificateDer, UnixTime, pem::PemObject},
};

use crate::{PeerPolicy, Certified, SubjectCodec, certificate::{leaf, parse_certificate, parse_leaf, chain_end, valid_from}, peer_step, subject::invalid};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod trust_step;
pub use trust_step::Usage;

#[derive(Clone)]
pub struct Trust {
    pub(crate) verifier: Arc<PeerChainVerifier>,
    codec: Arc<dyn SubjectCodec>,
    roots: Arc<[CertificateDer<'static>]>,
}

impl Trust {
    pub fn new(roots: &[CertificateDer<'_>], codec: Arc<dyn SubjectCodec>) -> Result<Self> {
        if !trust_step::has_anchor(roots.len()) {
            return Err(invalid("No trust anchors"));
        }
        let verifier = PeerChainVerifier::new(roots).map_err(|_| invalid("Invalid trust anchor"))?;
        let roots = roots.iter().map(|root| CertificateDer::from(root.as_ref().to_vec())).collect();
        Ok(Self { verifier: Arc::new(verifier), codec, roots })
    }

    pub fn from_pem(pem: &[u8], codec: Arc<dyn SubjectCodec>) -> Result<Self> {
        let roots = CertificateDer::pem_slice_iter(pem)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| invalid("Invalid trust anchor PEM"))?;
        Self::new(&roots, codec)
    }

    pub fn root_store(&self) -> rustls::RootCertStore {
        self.verifier.root_store()
    }

    pub fn anchors(&self) -> &[CertificateDer<'static>] {
        &self.roots
    }

    pub fn provider(&self) -> &Arc<CryptoProvider> {
        self.verifier.provider()
    }

    pub fn verify(&self, chain: &[CertificateDer<'_>], now: SystemTime, usage: Usage) -> Result<Certified> {
        let not_after = self.validate(chain, now, usage)?;
        let mut peer = certified(leaf(chain)?, self.codec.as_ref())?;
        peer.not_after = not_after;
        Ok(peer)
    }

    /// Whom a chain names that the TLS handshake already verified; it proves nothing about any other chain.
    pub fn named(&self, chain: &[CertificateDer<'_>]) -> Result<Certified> {
        certified(leaf(chain)?, self.codec.as_ref())
    }

    pub(crate) fn validate(&self, chain: &[CertificateDer<'_>], now: SystemTime, usage: Usage) -> Result<SystemTime> {
        let since = now.duration_since(UNIX_EPOCH).map_err(|_| invalid("The clock precedes 1970"))?;
        let at = WallTime::from_system_time(now);
        let now = UnixTime::since_unix_epoch(since);
        let (leaf, intermediates) = chain.split_first().ok_or_else(|| invalid("An empty certificate chain"))?;
        let verified = if trust_step::checks_client(usage) {
            self.verifier.verify_client(leaf, intermediates, now)
        } else {
            self.verifier.verify_server(leaf, intermediates, now, None)
        };
        verified.map_err(|_| invalid("The certificate does not chain to the regional root"))?;
        let cutoff = chain_end(chain)?;
        if !peer_step::is_valid_until(at.as_micros(), WallTime::from_system_time(cutoff).as_micros()) {
            return Err(invalid("The peer certificate lifetime has ended"));
        }
        Ok(cutoff)
    }

    /// Whether `chain` reaches one of these anchors at `at` for `usage`, whomever it names.
    pub fn certifies(&self, chain: &[Vec<u8>], at: SystemTime, usage: Usage) -> bool {
        let chain: Vec<_> = chain.iter().map(|certificate| CertificateDer::from(certificate.as_slice())).collect();
        self.validate(&chain, at, usage).is_ok()
    }

    /// Whether an anchor of `other` has the key of an anchor of this trust, under whatever name.
    pub fn shares_a_key_with(&self, other: &Self) -> bool {
        let (own, other) = (self.root_store(), other.root_store());
        trust_step::shares_key(&anchor_keys(&own), &anchor_keys(&other))
    }

    /// Authenticates the signer of an already committed record.
    /// The caller must establish the record's authority independently of the certificate.
    pub fn historical_client(&self, chain: &[CertificateDer<'_>]) -> Result<Certified> {
        let mut valid_from_all = UNIX_EPOCH;
        for certificate in chain {
            let start = valid_from(certificate)?;
            if trust_step::starts_later(valid_from_all.cmp(&start)) { valid_from_all = start; }
        }
        self.verify(chain, valid_from_all, Usage::Client)
    }

    pub(crate) fn client_verifier(&self, admit: PeerPolicy) -> Arc<dyn rustls::server::danger::ClientCertVerifier> {
        self.verifier.client_verifier(peer_admission(admit, Arc::clone(&self.codec)), true)
    }

    pub(crate) fn server_verifier(&self, admit: PeerPolicy) -> Arc<dyn rustls::client::danger::ServerCertVerifier> {
        self.verifier.server_verifier(peer_admission(admit, Arc::clone(&self.codec)))
    }
}

/// The public keys of the anchors, as each states its own.
fn anchor_keys(store: &rustls::RootCertStore) -> Vec<&[u8]> {
    store.roots.iter().map(|anchor| anchor.subject_public_key_info.as_ref()).collect()
}

/// The name of the CA that a chain ends under, as its last certificate states it. Nothing is verified.
pub fn stated_issuer(chain: &[Vec<u8>]) -> Option<String> {
    let last = CertificateDer::from(chain.get(trust_step::last_place(chain.len())?)?.as_slice());
    let issuer = parse_certificate(&last).ok()?.issuer().to_string();
    Some(issuer)
}

fn certified(leaf: &CertificateDer<'_>, codec: &dyn SubjectCodec) -> Result<Certified> {
    let leaf = parse_leaf(leaf, codec)?;
    Ok(Certified::new(leaf.subject, leaf.not_after, leaf.key))
}

fn peer_admission(admit: PeerPolicy, codec: Arc<dyn SubjectCodec>) -> PeerAdmission {
    Arc::new(move |leaf| {
        let peer = certified(leaf, codec.as_ref()).map_err(|error| rustls::Error::General(error.message.unwrap_or_else(|| error.code.name.to_owned())))?;
        if admit.admits(&peer) {
            Ok(())
        } else {
            Err(rustls::Error::InvalidCertificate(rustls::CertificateError::ApplicationVerificationFailure))
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, SanType};
    use std::time::Duration;

    #[test]
    fn path_validation_requires_the_requested_use_before_mapping_a_node() {
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_key = KeyPair::generate().unwrap();
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);

        let node: uuid::Uuid = "01234567-89ab-cdef-0123-456789abcdef".parse().unwrap();
        let mut params = CertificateParams::default();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params.subject_alt_names = [
            format!("urn:logkeeper:node:{node}"),
            "urn:logkeeper:cell:cell".to_owned(),
            "urn:logkeeper:pool:pool".to_owned(),
            "urn:logkeeper:domain:blue".to_owned(),
            "urn:logkeeper:role:writer".to_owned(),
        ].into_iter().map(|name| SanType::URI(name.try_into().unwrap())).collect();
        let leaf_key = KeyPair::generate().unwrap();
        let leaf = params.signed_by(&leaf_key, &issuer).unwrap();
        let leaf_chain = [leaf.der().clone()];
        let trust = Trust::new(&[ca.der().clone()], Arc::new(crate::UrnSubjectCodec::logkeeper())).unwrap();
        let now = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        assert_eq!(trust.verify(&leaf_chain, now, Usage::Client).unwrap().node.as_uuid(), node);
        assert!(trust.verify(&leaf_chain, now, Usage::Server).is_err());
    }
}

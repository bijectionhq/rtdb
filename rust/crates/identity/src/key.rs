//! The process key. A process keeps one key for its life: the head records
//! its digest, so a renewal that rotated it would fence every holding
//! (C-SOUNDNESS-15). Renewal is a CSR over this same key.

use std::sync::Arc;

use rcgen::{CertificateParams, DistinguishedName, KeyPair, PublicKeyData};
use rtdb_value::error::{Anomaly, Result};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::KeyDigest;
use crate::sign::{KeySigner, SignatureAlgorithm, Signer};

pub struct NodeKey {
    pair: Arc<KeyPair>,
    algorithm: SignatureAlgorithm,
    pkcs8: Zeroizing<Vec<u8>>,
    spki: Vec<u8>,
}

impl NodeKey {
    /// A fresh ECDSA P-256 key, generated in process and never exported.
    pub fn generate() -> Result<Self> {
        Self::from_pair(KeyPair::generate().map_err(fault)?)
    }

    pub fn from_pkcs8(der: &[u8]) -> Result<Self> {
        Self::from_pair(KeyPair::try_from(der).map_err(fault)?)
    }

    /// Refuses a key that is not ECDSA P-256, ECDSA P-384 or Ed25519: the process key also signs grants
    /// ([`Signer`]), and only those are checked.
    fn from_pair(pair: KeyPair) -> Result<Self> {
        let algorithm = SignatureAlgorithm::of(&pair).ok_or_else(|| {
            Anomaly::incorrect("rtdb.identity/key-algorithm", "The process key must be ECDSA P-256, ECDSA P-384 or Ed25519")
        })?;
        Ok(Self {
            pkcs8: Zeroizing::new(pair.serialize_der()),
            spki: pair.subject_public_key_info(),
            pair: Arc::new(pair),
            algorithm,
        })
    }

    pub fn algorithm(&self) -> SignatureAlgorithm {
        self.algorithm
    }

    /// Signs with this key; the signer shares it.
    pub fn signer(&self) -> Arc<dyn Signer> {
        Arc::new(KeySigner { pair: Arc::clone(&self.pair), digest: self.digest(), algorithm: self.algorithm })
    }

    /// SubjectPublicKeyInfo DER.
    pub fn spki(&self) -> &[u8] {
        &self.spki
    }

    pub fn digest(&self) -> KeyDigest {
        spki_digest(&self.spki)
    }

    /// A PKCS #10 request over this key that names nothing: the issuance
    /// function chooses every name from the caller's task role.
    pub fn csr(&self) -> Result<Vec<u8>> {
        let mut params = CertificateParams::default();
        params.distinguished_name = DistinguishedName::new();
        let request = params.serialize_request(self.pair.as_ref()).map_err(fault)?;
        Ok(request.der().as_ref().to_vec())
    }

    pub fn private_key_der(&self) -> PrivateKeyDer<'static> {
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.pkcs8.to_vec()))
    }

    pub fn private_key_pem(&self) -> Zeroizing<String> {
        Zeroizing::new(crate::certificate::pem("PRIVATE KEY", &self.pkcs8))
    }
}

pub fn spki_digest(spki: &[u8]) -> KeyDigest {
    Sha256::digest(spki).into()
}

fn fault(error: rcgen::Error) -> Anomaly {
    Anomaly::fault("rtdb.identity/key", error.to_string())
}

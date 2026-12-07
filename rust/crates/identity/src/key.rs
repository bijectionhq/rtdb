//! The process key. A process keeps one key for its life: the head records
//! its digest, so a renewal that rotated it would fence every holding
//! (C-SOUNDNESS-15). Renewal is a CSR over this same key.

use std::sync::Arc;

use rcgen::{CertificateParams, DistinguishedName, KeyPair, PublicKeyData};
use rtdb_value::error::{Anomaly, Result};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use zeroize::Zeroizing;

use crate::KeyDigest;
use crate::sign::{KeySigner, PublicKey, SignatureAlgorithm, Signer};

pub struct NodeKey {
    pair: Arc<KeyPair>,
    pkcs8: Zeroizing<Vec<u8>>,
    public_key: PublicKey,
}

impl NodeKey {
    /// A fresh ECDSA P-256 key, generated in process and never exported.
    pub fn generate() -> Result<Self> {
        Self::from_pair(KeyPair::generate().map_err(fault)?)
    }

    pub fn from_pkcs8(der: &[u8]) -> Result<Self> {
        Self::from_pair(KeyPair::try_from(der).map_err(fault)?)
    }

    fn from_pair(pair: KeyPair) -> Result<Self> {
        let public_key = PublicKey::from_spki(&pair.subject_public_key_info()).map_err(|_| {
            Anomaly::incorrect("rtdb.identity/key-algorithm", "The process key must be ECDSA P-256 or Ed25519")
        })?;
        Ok(Self {
            pkcs8: Zeroizing::new(pair.serialize_der()),
            public_key,
            pair: Arc::new(pair),
        })
    }

    pub fn algorithm(&self) -> SignatureAlgorithm {
        self.public_key.algorithm()
    }

    pub fn signer(&self) -> Arc<dyn Signer> {
        Arc::new(KeySigner { pair: Arc::clone(&self.pair), public_key: self.public_key.clone() })
    }

    pub fn spki(&self) -> &[u8] {
        self.public_key.spki()
    }

    pub fn digest(&self) -> KeyDigest {
        self.public_key.digest()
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

fn fault(error: rcgen::Error) -> Anomaly {
    Anomaly::fault("rtdb.identity/key", error.to_string())
}

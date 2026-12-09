//! PEM key material, the one format the runtime reads for TLS certificates and private keys.
use rtdb_value::error::{Anomaly, Result};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};

/// Decodes a PEM certificate chain, leaf first, and its unencrypted PEM private key (PKCS#8, PKCS#1 or SEC1).
/// Whether the key matches the leaf is the TLS configuration's check, made when the identity is installed.
/// - Errors: `rtdb.tls/invalid-pem` when the chain is malformed or holds no certificate, or the key is absent or malformed.
pub fn identity(certificate: &[u8], private_key: &[u8]) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
    let chain = CertificateDer::pem_slice_iter(certificate)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| invalid("Invalid TLS certificate PEM"))?;
    if chain.is_empty() {
        return Err(invalid("TLS certificate PEM holds no certificate"));
    }
    let key = PrivateKeyDer::from_pem_slice(private_key).map_err(|_| invalid("Invalid TLS private key PEM"))?;
    Ok((chain, key))
}

fn invalid(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_PEM, message) }

#[cfg(test)]
mod tests {
    use super::*;

    fn generated() -> (String, String) {
        let key = rcgen::KeyPair::generate().unwrap();
        let certificate = rcgen::CertificateParams::new(vec!["node.example".into()]).unwrap().self_signed(&key).unwrap();
        (certificate.pem(), key.serialize_pem())
    }

    #[test]
    fn a_pem_chain_and_key_decode_leaf_first() {
        let (certificate, key) = generated();
        let (chain, _) = identity(certificate.as_bytes(), key.as_bytes()).unwrap();
        assert_eq!(chain.len(), 1);
    }

    #[test]
    fn material_that_is_not_pem_is_refused() {
        let (certificate, key) = generated();
        for (certificate, key) in [
            (b"".as_slice(), key.as_bytes()),
            (key.as_bytes(), key.as_bytes()),
            (certificate.as_bytes(), b"".as_slice()),
            (certificate.as_bytes(), certificate.as_bytes()),
        ] {
            assert_eq!(identity(certificate, key).unwrap_err().code.name, "rtdb.tls/invalid-pem");
        }
    }

    #[test]
    fn a_java_keystore_is_not_pem() {
        let keystore = [0xfe, 0xed, 0xfe, 0xed, 0, 0, 0, 2, 0, 0, 0, 0];
        assert_eq!(identity(&keystore, &keystore).unwrap_err().code.name, "rtdb.tls/invalid-pem");
    }
}

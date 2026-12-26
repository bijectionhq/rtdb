//! PEM key material, the one format the runtime reads for TLS certificates and private keys.
use base64::Engine;
use rtdb_value::error::{Anomaly, Result};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};

/// Decodes a PEM certificate chain, leaf first, and its unencrypted PEM private key (PKCS#8, PKCS#1 or SEC1).
/// Whether the key matches the leaf is the TLS configuration's check, made when the identity is installed.
/// - Errors: `rtdb.tls/invalid-pem` when the chain is malformed or holds no certificate, or the key is absent or malformed.
pub fn identity(certificate: &[u8], private_key: &[u8]) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
    let chain = CertificateDer::pem_slice_iter(certificate)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| invalid("Invalid TLS certificate PEM"))?;
    if !crate::net_step::has_leaf(chain.len()) {
        return Err(invalid("TLS certificate PEM holds no certificate"));
    }
    let key = PrivateKeyDer::from_pem_slice(private_key).map_err(|_| invalid("Invalid TLS private key PEM"))?;
    Ok((chain, key))
}

/// Encodes one DER object using the PEM label for its type.
pub fn encode(label: &str, der: &[u8]) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(der);
    let mut out = format!("-----BEGIN {label}-----\n");
    let mut rest = encoded.as_str();
    while !rest.is_empty() {
        let (line, after) = rest.split_at(crate::net_step::pem_width(rest.len()));
        out.push_str(line);
        out.push('\n');
        rest = after;
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}

fn invalid(message: &str) -> Anomaly { Anomaly::from_code(crate::tls::errors::INVALID_PEM, message) }

#[cfg(test)]
mod tests {
    use super::*;

    fn generated() -> (String, String) {
        let key = rcgen::KeyPair::generate().unwrap();
        let certificate = rcgen::CertificateParams::new(vec!["node.example".into()]).unwrap().self_signed(&key).unwrap();
        (certificate.pem(), key.serialize_pem())
    }

    #[test]
    fn pem_lines_end_at_the_last_base64_byte() {
        for (size, widths) in [(0, vec![]), (47, vec![64]), (48, vec![64]), (49, vec![64, 4]), (96, vec![64, 64])] {
            let text = encode("DATA", &vec![0; size]);
            let body = text.strip_prefix("-----BEGIN DATA-----\n").unwrap()
                .strip_suffix("-----END DATA-----\n").unwrap();
            assert_eq!(body.lines().map(str::len).collect::<Vec<_>>(), widths);
        }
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

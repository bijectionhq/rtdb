//! What a call is admitted under, beside the certificate of its connection.
use async_trait::async_trait;
use bytes::Bytes;
use rtdb_crypto::Signer;
use rtdb_trust::capability::{CAPABILITY_CHAIN_HEADER, MAX_CAPABILITY_CHAIN_HEADER_BYTES, Prefix, ReadGrant};
use rtdb_value::{error::{Anomaly, IncorrectKind, Kind, LimitKind}, timestamp::Timestamp};
use tonic::{Request, metadata::AsciiMetadataValue};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod credentials_step;
use credentials_step::Length;

/// The text of one capability chain, as its header carries it.
#[derive(Clone)]
pub struct Chain(AsciiMetadataValue);

impl std::fmt::Debug for Chain {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("Chain(..)") }
}

impl Chain {
    pub fn new(text: &str) -> Result<Self, Anomaly> {
        let refused = |kind, message: &str| Anomaly::from_code(Kind::Incorrect(kind).code(), message);
        match credentials_step::measured(text.len(), MAX_CAPABILITY_CHAIN_HEADER_BYTES) {
            Length::Empty => return Err(refused(IncorrectKind::Invalid, "A capability chain is not empty")),
            Length::TooLong => {
                return Err(refused(IncorrectKind::LimitExceeded(LimitKind::RequestSize), "The capability chain is too long"));
            }
            Length::Fits => {}
        }
        let mut value = AsciiMetadataValue::try_from(text)
            .map_err(|_| refused(IncorrectKind::Invalid, "A capability chain is ASCII text"))?;
        value.set_sensitive(true);
        Ok(Self(value))
    }

    pub(crate) fn bytes(&self) -> Bytes { Bytes::copy_from_slice(self.0.as_bytes()) }
}

/// Signs a token that permits only the reads of `grant`, out of the capability that `signer` holds as its last delegate.
///
/// `parent` is the canonical CBOR of that capability. The token lives for at most 270 s, so a read that lasts longer needs
/// [`Credentials`] that sign another one. A cell verifies the whole chain; nothing of it is taken on trust from here.
pub fn narrow_read_token(parent: &[u8], signer: &dyn Signer, grant: ReadGrant, now: Timestamp) -> Result<Chain, Anomaly> {
    Chain::new(&Prefix::decode_cbor(parent)?.narrow_to_read(signer, grant, now)?.encode_base64url())
}

/// Where the client takes the chain of each call, so that one that ends can be replaced while the database is in use.
///
/// Every chain of one source speaks for the same principal, because a handle has one authority.
#[async_trait]
pub trait Credentials: Send + Sync {
    /// `None` for a caller that its certificate alone admits.
    async fn chain(&self) -> Result<Option<Chain>, Anomaly>;
}

/// The same credentials for every call.
#[derive(Clone, Debug)]
pub struct FixedCredentials(pub Option<Chain>);

#[async_trait]
impl Credentials for FixedCredentials {
    async fn chain(&self) -> Result<Option<Chain>, Anomaly> { Ok(self.0.clone()) }
}

pub(crate) fn admit<T>(request: &mut Request<T>, chain: Option<&Chain>) {
    if let Some(Chain(value)) = chain { request.metadata_mut().insert(CAPABILITY_CHAIN_HEADER, value.clone()); }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_chain_is_sent_as_it_is_and_never_printed() {
        let chain = Chain::new("c2VjcmV0").unwrap();
        assert!(!format!("{chain:?}").contains("c2VjcmV0"));
        let mut request = Request::new(());
        admit(&mut request, Some(&chain));
        assert_eq!(request.metadata().get(CAPABILITY_CHAIN_HEADER).unwrap().as_bytes(), b"c2VjcmV0");
        assert_eq!(chain.bytes().as_ref(), b"c2VjcmV0");
    }

    #[test]
    fn bytes_that_are_no_capability_give_no_token() {
        let signer = rtdb_trust::capability::PoolSigner::new(1, &[2; 32]);
        let grant = ReadGrant {
            database: [7; 16], birth_key: Vec::new(), scopes: Default::default(), holder: [9; 32], deadline: Timestamp(10),
        };
        for parent in [&[][..], b"capability"] {
            assert!(narrow_read_token(parent, &signer, grant.clone(), Timestamp(1)).is_err());
        }
    }

    #[test]
    fn a_chain_that_no_server_would_read_is_refused_here() {
        for text in [String::new(), "é".into(), "a\nb".into(), "a".repeat(MAX_CAPABILITY_CHAIN_HEADER_BYTES + 1)] {
            assert!(Chain::new(&text).is_err());
        }
    }
}

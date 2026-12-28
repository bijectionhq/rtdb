//! Per-call database credentials. The connection owns the mTLS identity.
use async_trait::async_trait;
use rtdb_value::error::{Anomaly, IncorrectKind, Kind};
use tonic::{Request, metadata::AsciiMetadataValue};

#[allow(clippy::indexing_slicing, reason = "The token loop bounds its index by the byte length.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod token_step;

const MAX_TOKEN_TEXT: usize = rtdb_trust::capability::MAX_TOKEN_BYTES * 4 / 3 + 2;

#[derive(Clone)]
pub struct BearerToken(AsciiMetadataValue);

impl std::fmt::Debug for BearerToken {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { out.write_str("BearerToken([REDACTED])") }
}

impl BearerToken {
    /// Accepts the unpadded base64url representation of one signed database token.
    pub fn new(token: &str) -> Result<Self, Anomaly> {
        let invalid = || Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid database token");
        if !token_step::token_shape(token.as_bytes(), MAX_TOKEN_TEXT) { return Err(invalid()); }
        let mut value = AsciiMetadataValue::try_from(format!("Bearer {token}").as_str()).map_err(|_| invalid())?;
        value.set_sensitive(true);
        Ok(Self(value))
    }
}

#[async_trait]
pub trait Credentials: Send + Sync {
    /// Return a fresh bearer for this call, or None to authenticate with the client certificate.
    async fn bearer(&self) -> Result<Option<BearerToken>, Anomaly>;
}

#[derive(Clone, Debug)]
pub struct FixedCredentials(pub Option<BearerToken>);

#[async_trait]
impl Credentials for FixedCredentials {
    async fn bearer(&self) -> Result<Option<BearerToken>, Anomaly> { Ok(self.0.clone()) }
}

pub(crate) fn admit<T>(request: &mut Request<T>, token: Option<&BearerToken>) {
    if let Some(BearerToken(value)) = token { request.metadata_mut().insert("authorization", value.clone()); }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_bearer_adds_sensitive_metadata() {
        let mut request = Request::new(());
        admit(&mut request, None);
        assert!(request.metadata().is_empty());
        let token = BearerToken::new("c2VjcmV0").unwrap();
        assert!(!format!("{token:?}").contains("c2VjcmV0"));
        admit(&mut request, Some(&token));
        let header = request.metadata().get("authorization").unwrap();
        assert_eq!(header.as_bytes(), b"Bearer c2VjcmV0");
        assert!(header.is_sensitive());
        assert_eq!(request.metadata().len(), 1);
    }

    #[test]
    fn token_shape_accepts_the_exact_limit_and_only_unpadded_url_bytes() {
        assert!(BearerToken::new(&"a".repeat(MAX_TOKEN_TEXT)).is_ok());
        assert!(BearerToken::new(&"a".repeat(MAX_TOKEN_TEXT + 1)).is_err());
        for byte in u8::MIN..=u8::MAX {
            assert_eq!(token_step::token_shape(&[b'A', byte], 2), byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'));
        }
    }

    #[test]
    fn malformed_or_oversized_tokens_are_refused() {
        for token in ["", "Bearer abc", "bad\\nvalue", "é", &"a".repeat(4096)] {
            assert!(BearerToken::new(token).is_err());
        }
    }
}

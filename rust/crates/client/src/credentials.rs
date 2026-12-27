//! Per-call database credentials. The connection owns the mTLS identity.
use async_trait::async_trait;
use rtdb_value::error::{Anomaly, IncorrectKind, Kind};
use tonic::{Request, metadata::AsciiMetadataValue};

#[derive(Clone)]
pub struct BearerToken(AsciiMetadataValue);

impl std::fmt::Debug for BearerToken {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { out.write_str("BearerToken([REDACTED])") }
}

impl BearerToken {
    /// Accepts the unpadded base64url representation of one signed database token.
    pub fn new(token: &str) -> Result<Self, Anomaly> {
        let invalid = || Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid database token");
        if token.is_empty() || token.len() > rtdb_trust::capability::MAX_TOKEN_BYTES * 4 / 3 + 2
            || !token.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err(invalid());
        }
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
    fn malformed_or_oversized_tokens_are_refused() {
        for token in ["", "Bearer abc", "bad\\nvalue", "é", &"a".repeat(4096)] {
            assert!(BearerToken::new(token).is_err());
        }
    }
}

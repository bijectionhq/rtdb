use std::path::PathBuf;
use rtdb_azure::credential_port::{AzureAuth, AzureCredential, AzureCredentialPort};
use rtdb_gcs::credential_port::{GcsCredential, GcsCredentialPort};
use rtdb_value::error::{Anomaly, Result};
use tokio::io::AsyncReadExt;
use zeroize::Zeroizing;

/// A workload agent rotates this access token by atomically replacing the file.
pub(super) struct ObjectToken(pub PathBuf);

impl ObjectToken {
    async fn read(&self) -> Result<String> {
        let unavailable = |_| Anomaly::from_code(crate::errors::SECRET_FILE_UNREADABLE, "Object access token unavailable");
        let file = tokio::fs::File::open(&self.0).await.map_err(unavailable)?;
        let mut token = Zeroizing::new(String::new());
        file.take(65537).read_to_string(&mut token).await.map_err(unavailable)?;
        let value = token.trim_end_matches(['\r', '\n']);
        if token.len() > 65536 || value.is_empty() || !value.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(crate::deployment::invalid("Expected one bounded bearer access token"));
        }
        Ok(value.to_owned())
    }
}

#[async_trait::async_trait]
impl AzureCredentialPort for ObjectToken {
    async fn credential(&self) -> Result<AzureCredential> {
        Ok(AzureCredential { auth: AzureAuth::BearerToken(self.read().await?), expires_at: None })
    }
}

#[async_trait::async_trait]
impl GcsCredentialPort for ObjectToken {
    async fn credential(&self) -> Result<GcsCredential> {
        Ok(GcsCredential { bearer_token: self.read().await?, user_project: None, expires_at: None })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cloud_objects_reread_rotated_tokens_and_refuse_invalid_material() {
        let directory = tempfile::tempdir().unwrap();
        let token = ObjectToken(directory.path().join("token"));
        assert!(token.read().await.is_err());
        std::fs::write(&token.0, "first\n").unwrap();
        let first = AzureCredentialPort::credential(&token).await.unwrap();
        assert_eq!(first.auth, AzureAuth::BearerToken("first".into()));
        std::fs::write(&token.0, "second\r\n").unwrap();
        let second = GcsCredentialPort::credential(&token).await.unwrap();
        assert_eq!(second.bearer_token, "second");
        for value in [String::new(), "token\nheader".into(), "x".repeat(65537)] {
            std::fs::write(&token.0, value).unwrap();
            assert!(token.read().await.is_err());
        }
    }
}

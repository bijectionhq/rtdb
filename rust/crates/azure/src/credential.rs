use std::sync::Arc;

use async_trait::async_trait;
use object_store::{CredentialProvider, azure::AzureCredential as ObjectStoreAzureCredential};

use crate::credential_port::{AzureAuth, AzureCredentialPort};

/// Thin bridge adapting the host-supplied [`AzureCredentialPort`] to `object_store` until
/// Commit 6B replaces `object_store` with the native Azure Blob HTTP client.
/// Reads no environment, runs no subprocess, and contacts no IMDS.
pub(crate) struct PortBridge {
    port: Arc<dyn AzureCredentialPort>,
}

impl std::fmt::Debug for PortBridge {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("AzureCredentialPortBridge")
    }
}

impl PortBridge {
    pub(crate) fn new(port: Arc<dyn AzureCredentialPort>) -> Self {
        Self { port }
    }
}

#[async_trait]
impl CredentialProvider for PortBridge {
    type Credential = ObjectStoreAzureCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<ObjectStoreAzureCredential>> {
        let resolved = self
            .port
            .credential()
            .await
            .map_err(|error| object_store::Error::Generic {
                store: "Azure",
                source: error.to_string().into(),
            })?;
        let cred = match resolved.auth {
            AzureAuth::SharedKey { key, .. } => ObjectStoreAzureCredential::AccessKey(key),
            AzureAuth::BearerToken(token) => ObjectStoreAzureCredential::BearerToken(token),
        };
        Ok(Arc::new(cred))
    }
}

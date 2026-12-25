//! AWS KMS multi-Region domain keys (Pass L §3.1, §4).

use std::{collections::HashMap, fmt};

use async_trait::async_trait;
use aws_sdk_kms::{
    primitives::Blob,
    types::{KeySpec, KeyState, KeyUsageType},
};
use rtdb_keys::bucket::{DomainKey, EncryptionContext, KeyPosture};
use rtdb_value::error::{Anomaly, Code, Result};
use zeroize::Zeroizing;

fn unavailable(code: Code, error: impl fmt::Display) -> Anomaly {
    Anomaly::from_code(code, error.to_string())
}

/// One region's replica of a storage domain's multi-Region KMS key.
pub struct KmsDomainKey {
    client: aws_sdk_kms::Client,
    key_arn: String,
}

impl KmsDomainKey {
    /// `client` must be configured for the region `key_arn` names.
    pub fn new(client: aws_sdk_kms::Client, key_arn: impl rtdb_value::error::Wording) -> Self {
        Self {
            client,
            key_arn: key_arn.worded(),
        }
    }

    fn context(context: &EncryptionContext) -> HashMap<String, String> {
        context
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect()
    }
}

#[async_trait]
impl DomainKey for KmsDomainKey {
    async fn posture(&self) -> Result<KeyPosture> {
        let output = self
            .client
            .describe_key()
            .key_id(&self.key_arn)
            .send()
            .await
            .map_err(|error| unavailable(crate::errors::DOMAIN_KEY, error))?;
        let metadata = output.key_metadata().ok_or_else(|| {
            Anomaly::from_code(crate::errors::DOMAIN_KEY_ANSWER, "KMS described no key metadata")
        })?;
        let region = metadata
            .arn()
            .and_then(|arn| arn.split(':').nth(3))
            .unwrap_or_default()
            .to_owned();
        Ok(KeyPosture {
            key_id: metadata.key_id().to_owned(),
            region,
            multi_region: metadata.multi_region() == Some(true),
            enabled: metadata.enabled() && metadata.key_state() == Some(&KeyState::Enabled),
            symmetric: metadata.key_usage() == Some(&KeyUsageType::EncryptDecrypt)
                && metadata.key_spec() == Some(&KeySpec::SymmetricDefault),
        })
    }

    async fn encrypt(&self, plaintext: &[u8], context: &EncryptionContext) -> Result<Vec<u8>> {
        let output = self
            .client
            .encrypt()
            .key_id(&self.key_arn)
            .plaintext(Blob::new(plaintext.to_vec()))
            .set_encryption_context(Some(Self::context(context)))
            .send()
            .await
            .map_err(|error| unavailable(crate::errors::DOMAIN_KEY, error))?;
        output
            .ciphertext_blob()
            .map(|blob| blob.as_ref().to_vec())
            .ok_or_else(|| Anomaly::from_code(crate::errors::DOMAIN_KEY_ANSWER, "KMS returned no ciphertext"))
    }

    async fn decrypt(
        &self,
        ciphertext: &[u8],
        context: &EncryptionContext,
    ) -> Result<Zeroizing<Vec<u8>>> {
        let output = self
            .client
            .decrypt()
            .key_id(&self.key_arn)
            .ciphertext_blob(Blob::new(ciphertext.to_vec()))
            .set_encryption_context(Some(Self::context(context)))
            .send()
            .await
            .map_err(|error| unavailable(crate::errors::DOMAIN_KEY, error))?;
        output
            .plaintext()
            .map(|blob| Zeroizing::new(blob.as_ref().to_vec()))
            .ok_or_else(|| Anomaly::from_code(crate::errors::DOMAIN_KEY_ANSWER, "KMS returned no plaintext"))
    }
}

//! AWS KMS multi-Region domain keys (Pass L §3.1, §4).

#![allow(clippy::disallowed_types, reason = "The KMS request requires a hash map for its encryption context. RTDB only constructs it.")]

use std::{collections::HashMap, fmt};

use async_trait::async_trait;
use aws_sdk_kms::{
    primitives::Blob,
    types::{KeyMetadata, KeySpec, KeyState, KeyUsageType},
};
use rtdb_domain::keystore::{DataKey, KeyFailure, KeyPosture, Keystore, WrapContext, data_key};
use rtdb_value::error::{Anomaly, Code, Result};

use crate::acts;

#[path = "key_bucket_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_bucket_step;

fn unavailable(code: Code, error: impl fmt::Display) -> Anomaly {
    Anomaly::from_code(code, error.to_string())
}

/// The region that `arn` names, where it has one.
fn region_of(arn: &str) -> Option<&str> {
    let (start, end) = key_bucket_step::region_span(arn.as_bytes())?;
    arn.get(start..end)
}

fn posture_of(metadata: &KeyMetadata) -> KeyPosture {
    KeyPosture {
        key_id: metadata.key_id().to_owned(),
        region: metadata.arn().and_then(region_of).unwrap_or_default().to_owned(),
        multi_region: key_bucket_step::spans_regions(metadata.multi_region()),
        enabled: key_bucket_step::serves(metadata.enabled(), metadata.key_state() == Some(&KeyState::Enabled)),
        symmetric: key_bucket_step::is_symmetric(
            metadata.key_usage() == Some(&KeyUsageType::EncryptDecrypt),
            metadata.key_spec() == Some(&KeySpec::SymmetricDefault),
        ),
    }
}

/// A keystore over one region's replica of a storage domain's multi-Region KMS key.
pub struct KmsKeystore {
    client: aws_sdk_kms::Client,
    key_arn: String,
}

impl KmsKeystore {
    /// `client` must be configured for the region `key_arn` names.
    pub fn new(client: aws_sdk_kms::Client, key_arn: impl rtdb_value::error::Wording) -> Self {
        Self {
            client,
            key_arn: key_arn.worded(),
        }
    }

    fn context(context: &WrapContext) -> HashMap<String, String> {
        context
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect()
    }
}

#[async_trait]
impl Keystore for KmsKeystore {
    async fn posture(&self) -> Result<KeyPosture> {
        let output = acts::describe_key(&self.client)
            .key_id(&self.key_arn)
            .send()
            .await
            .map_err(|error| unavailable(crate::errors::DOMAIN_KEY, error))?;
        output
            .key_metadata()
            .map(posture_of)
            .ok_or_else(|| Anomaly::from_code(crate::errors::DOMAIN_KEY_ANSWER, "KMS described no key metadata"))
    }

    async fn wrap(&self, key: &DataKey, context: &WrapContext) -> Result<Vec<u8>> {
        let output = acts::encrypt(&self.client)
            .key_id(&self.key_arn)
            .plaintext(Blob::new(key.to_vec()))
            .set_encryption_context(Some(Self::context(context)))
            .send()
            .await
            .map_err(|error| unavailable(crate::errors::DOMAIN_KEY, error))?;
        output
            .ciphertext_blob()
            .map(|blob| blob.as_ref().to_vec())
            .ok_or_else(|| Anomaly::from_code(crate::errors::DOMAIN_KEY_ANSWER, "KMS returned no ciphertext"))
    }

    async fn unwrap(&self, wrapped: &[u8], context: &WrapContext) -> std::result::Result<DataKey, KeyFailure> {
        let output = acts::decrypt(&self.client)
            .key_id(&self.key_arn)
            .ciphertext_blob(Blob::new(wrapped.to_vec()))
            .set_encryption_context(Some(Self::context(context)))
            .send()
            .await
            .map_err(|error| KeyFailure::Unavailable(unavailable(crate::errors::DOMAIN_KEY, error)))?;
        let plaintext = output.plaintext().ok_or_else(|| {
            KeyFailure::Unavailable(Anomaly::from_code(crate::errors::DOMAIN_KEY_ANSWER, "KMS returned no plaintext"))
        })?;
        data_key(plaintext.as_ref())
    }
}

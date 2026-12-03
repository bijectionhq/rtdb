use std::collections::HashMap;

use aws_sdk_kms::primitives::Blob;
use futures::future::BoxFuture;

use crate::{Error, Key32, Kms, Result};

/// [`Kms`] over one AWS KMS symmetric key: `Encrypt` and `Decrypt`, with an encryption context naming the key home's
/// domain beside the wrapping context, so an IAM policy can scope a role by `kms:EncryptionContext:domain`.
pub struct AwsKms {
    client: aws_sdk_kms::Client,
    key_id: String,
    domain: String,
}

impl AwsKms {
    /// `client` must be configured for the region `key_id` names; `domain` is the domain of the key home it wraps for.
    pub fn new(client: aws_sdk_kms::Client, key_id: impl Into<String>, domain: impl Into<String>) -> Self {
        Self { client, key_id: key_id.into(), domain: domain.into() }
    }
}

const DOMAIN: &str = "domain";
const CONTEXT: &str = "keyhome-context";

/// The encryption context of a wrap or unwrap of `context` for `domain`: `{"domain": domain, "keyhome-context": hex}`.
fn encryption_context(domain: &str, context: &[u8]) -> HashMap<String, String> {
    HashMap::from([(DOMAIN.to_owned(), domain.to_owned()), (CONTEXT.to_owned(), hex(context))])
}

fn hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

fn unavailable(error: impl std::fmt::Display) -> Error { Error::Unavailable(format!("KMS: {error}")) }

impl Kms for AwsKms {
    fn wrap<'a>(&'a self, context: &'a [u8], key: &'a Key32) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            let output = self.client.encrypt()
                .key_id(&self.key_id)
                .plaintext(Blob::new(key.as_bytes().to_vec()))
                .set_encryption_context(Some(encryption_context(&self.domain, context)))
                .send().await.map_err(unavailable)?;
            output.ciphertext_blob().map(|blob| blob.as_ref().to_vec())
                .ok_or_else(|| Error::Unavailable("KMS returned no ciphertext".into()))
        })
    }

    fn unwrap<'a>(&'a self, context: &'a [u8], wrapped: &'a [u8]) -> BoxFuture<'a, Result<Key32>> {
        Box::pin(async move {
            let output = self.client.decrypt()
                .key_id(&self.key_id)
                .ciphertext_blob(Blob::new(wrapped.to_vec()))
                .set_encryption_context(Some(encryption_context(&self.domain, context)))
                .send().await.map_err(unavailable)?;
            let plaintext = output.plaintext().ok_or_else(|| Error::Unavailable("KMS returned no plaintext".into()))?;
            let bytes: [u8; 32] = plaintext.as_ref().try_into()
                .map_err(|_| Error::Corrupt("KMS unwrapped a key that is not 32 bytes".into()))?;
            Ok(Key32::new(bytes))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_encryption_context_names_the_domain_beside_the_wrapping_context() {
        assert_eq!(encryption_context("prod-eu", &[0x0a, 0xff]), HashMap::from([
            ("domain".to_owned(), "prod-eu".to_owned()),
            ("keyhome-context".to_owned(), "0aff".to_owned()),
        ]));
    }
}

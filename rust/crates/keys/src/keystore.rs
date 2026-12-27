//! The port to whoever holds a storage domain's wrapping key.
//!
//! RTDB makes, stores and destroys the keys of its generations itself. A keystore only wraps and unwraps such a key under
//! a key that never leaves it, as the `wrap` and `unwrap` callbacks of the C ABI do for a directory key. The context is
//! associated data: a wrapped key opens only under the context that it was wrapped under. It names the storage domain,
//! the space and the generation, and nothing of a tenant or of how the host came by its key.
//! A cloud deployment injects KMS, a local one a key file, and tests a key in memory.

use std::collections::BTreeMap;

use async_trait::async_trait;
use rtdb_value::error::Result;

use crate::{DataKey, KeyFailure};

/// What a keystore reports about its key in one region.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyPosture {
    /// Multi-Region keys share this id in every region.
    pub key_id: String,
    pub region: String,
    pub multi_region: bool,
    pub enabled: bool,
    /// A symmetric `ENCRYPT_DECRYPT` key.
    pub symmetric: bool,
}

/// What a wrapped key is for, bound to it as associated data.
pub type WrapContext = BTreeMap<&'static str, String>;

/// The wrapping key of a storage domain in one region.
#[async_trait]
pub trait Keystore: Send + Sync {
    async fn posture(&self) -> Result<KeyPosture>;

    async fn wrap(&self, key: &DataKey, context: &WrapContext) -> Result<Vec<u8>>;

    /// The key that [`Self::wrap`] was given under the same `context`. Bytes that open to anything but a key are
    /// [`KeyFailure::InvalidEnvelope`], and any other failure is [`KeyFailure::Unavailable`].
    async fn unwrap(&self, wrapped: &[u8], context: &WrapContext) -> std::result::Result<DataKey, KeyFailure>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bucket::MemoryKeystore, data_key, random_key};

    #[tokio::test]
    async fn a_wrapped_key_opens_in_either_region_and_only_under_its_own_context() {
        let entropy = rtdb_effects::system::entropy();
        let (serving, recovery) = MemoryKeystore::pair("k", "eu-north-1", "eu-west-1", entropy.clone()).unwrap();
        let context = |generation: &str| WrapContext::from([("domain", "d".to_owned()), ("generation", generation.to_owned())]);
        let key = random_key(entropy.as_ref()).unwrap();
        let wrapped = serving.wrap(&key, &context("1")).await.unwrap();
        for keystore in [&serving, &recovery] {
            assert_eq!(*keystore.unwrap(&wrapped, &context("1")).await.unwrap(), *key);
            assert!(keystore.unwrap(&wrapped, &context("2")).await.is_err());
        }
    }

    #[test]
    fn bytes_of_another_length_are_no_key() {
        for length in [0, 31, 33] {
            assert!(matches!(data_key(&vec![1; length]), Err(KeyFailure::InvalidEnvelope(_))), "{length}");
        }
        assert_eq!(*data_key(&[1; 32]).unwrap(), [1; 32]);
    }
}

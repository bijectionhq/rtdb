//! The port to whoever holds a storage domain's wrapping key.
//!
//! RTDB makes, stores and destroys the keys of its generations itself. A keystore only wraps and unwraps such a key under
//! a key that never leaves it, as the `wrap` and `unwrap` callbacks of the C ABI do for a directory key. The context is
//! associated data: a wrapped key opens only under the context that it was wrapped under. It names the storage domain,
//! the space and the generation, and nothing of a tenant or of how the host came by its key.
//! A cloud deployment injects KMS, a local one a key file, and tests a key in memory.

use std::collections::BTreeMap;

use async_trait::async_trait;
use rtdb_value::error::{Anomaly, Result};
use zeroize::Zeroizing;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_step;

/// A key as bytes: zeroed on drop and printed as its type alone. It cannot be serialized, because no crate of this
/// workspace enables `zeroize`'s `serde` feature.
pub type DataKey = Zeroizing<[u8; 32]>;

#[derive(Debug)]
pub enum KeyFailure {
    Destroyed,
    Unknown,
    Unavailable(Anomaly),
    InvalidEnvelope(Anomaly),
}

impl From<KeyFailure> for Anomaly {
    fn from(value: KeyFailure) -> Self {
        match value {
            KeyFailure::Destroyed => Anomaly::from_code(
                crate::errors::GENERATION_DESTROYED,
                "The key generation has been permanently destroyed",
            ),
            KeyFailure::Unknown => Anomaly::from_code(
                crate::errors::UNKNOWN_GENERATION,
                "The key generation is unknown to the key service",
            ),
            KeyFailure::Unavailable(error) | KeyFailure::InvalidEnvelope(error) => error,
        }
    }
}

/// The key that an unwrapped record holds. Bytes of any other length are no key.
pub fn data_key(bytes: &[u8]) -> std::result::Result<DataKey, KeyFailure> {
    let mut key = DataKey::new([0; 32]);
    if !key_step::fill_key(bytes, &mut key) {
        return Err(KeyFailure::InvalidEnvelope(
            Anomaly::from_code(crate::errors::KEY_OBJECT, "A wrapped data key must contain 32 bytes"),
        ));
    }
    Ok(key)
}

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

    #[test]
    fn bytes_of_another_length_are_no_key() {
        for length in [0, 31, 33] {
            assert!(matches!(data_key(&vec![1; length]), Err(KeyFailure::InvalidEnvelope(_))), "{length}");
        }
        assert_eq!(*data_key(&[1; 32]).unwrap(), [1; 32]);
    }
}

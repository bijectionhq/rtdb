//! The discriminator of a retired placed hold pre-copy receipt.

use sha2::{Digest as _, Sha256};

pub(crate) fn hold_copy_namespace() -> [u8; 32] {
    Sha256::digest(b"rtdb/hold-copy-namespace/v1").into()
}

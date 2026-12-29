use sha2::{Digest, Sha256};

use crate::encoding_step as step;

pub(crate) fn hash_field(digest: &mut Sha256, bytes: impl AsRef<[u8]>) {
    let bytes = bytes.as_ref();
    digest.update(step::length_word(bytes.len()).to_be_bytes());
    digest.update(bytes);
}

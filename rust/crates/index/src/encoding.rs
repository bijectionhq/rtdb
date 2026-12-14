use sha2::{Digest, Sha256};

pub(crate) fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (part, rest) = bytes.split_first_chunk::<N>()?;
    *bytes = rest;
    Some(*part)
}

pub(crate) fn hash_field(digest: &mut Sha256, bytes: impl AsRef<[u8]>) {
    let bytes = bytes.as_ref();
    digest.update((bytes.len() as u64).to_be_bytes());
    digest.update(bytes);
}

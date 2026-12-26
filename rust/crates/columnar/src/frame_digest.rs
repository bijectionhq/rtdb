use sha2::{Digest, Sha256};

pub const FRAME_DIGEST_LEN: usize = 32;

pub fn frame_digest<'a>(parts: impl IntoIterator<Item = &'a [u8]>) -> [u8; FRAME_DIGEST_LEN] {
    let mut digest = Sha256::new();
    for part in parts { digest.update(part); }
    digest.finalize().into()
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_frame_keeps_part_order_across_empty_slices() {
        use sha2::{Digest, Sha256};

        let expected: [u8; 32] = Sha256::digest(b"headerbodyfooter").into();
        let parts: [&[u8]; 4] = [b"header", b"", b"body", b"footer"];
        assert_eq!(super::frame_digest(parts), expected);
    }

    #[test]
    fn page_frame_hash_matches_the_legacy_backend_across_chunks() {
        use sha2::{Digest, Sha256};

        let bytes = vec![0x6d; 19_321];
        let expected: [u8; 32] = Sha256::digest(&bytes).into();
        assert_eq!(super::frame_digest(bytes.chunks(8192)), expected);
        assert_eq!(super::frame_digest([bytes.as_slice()]), expected);
    }
}

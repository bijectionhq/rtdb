use prost::Message;
use rtdb_types::{Anomaly, Result, kernel::Digest};
use sha2::{Digest as _, Sha256};

use crate::log::proto::publication;

impl publication::File {
    /// The exact descriptor bytes retained by a catalog image.
    pub fn descriptor_body(&self) -> Vec<u8> {
        self.encode_to_vec()
    }

    /// Decodes the canonical file body stored by a catalog image.
    pub fn decode_descriptor_body(bytes: &[u8]) -> Result<Self> {
        let file = Self::decode(bytes).map_err(invalid_descriptor)?;
        if file.descriptor_body() != bytes {
            return Err(invalid_descriptor(
                "Noncanonical publication file descriptor",
            ));
        }
        Ok(file)
    }

    /// Commits to the canonical Rust protobuf body of one published file descriptor.
    pub fn descriptor_digest(&self) -> Digest {
        Sha256::digest(self.descriptor_body()).into()
    }
}

fn invalid_descriptor(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.format/publication-descriptor", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publication_descriptor_digest_hashes_only_the_file_body() {
        let file = publication::File {
            trie_key: Some("test".into()),
            ..Default::default()
        };
        let body = file.descriptor_body();
        assert_eq!(body.as_slice(), b"\x22\x04test");
        assert_eq!(
            publication::File::decode_descriptor_body(&body).unwrap(),
            file
        );
        assert_eq!(
            file.descriptor_digest(),
            [
                0xce, 0xd4, 0xdd, 0x9c, 0xbb, 0xcc, 0x37, 0x14, 0xf7, 0x18, 0x46, 0x2b, 0xb5, 0x78,
                0x7a, 0x6a, 0x6d, 0x7e, 0x70, 0xd0, 0x3c, 0x56, 0xe7, 0x99, 0xfb, 0x0c, 0xd1, 0x7f,
                0x41, 0x99, 0xde, 0x47,
            ]
        );
        let metadata = publication::PhysicalObject {
            sha256: Some(vec![1; 32]),
            ..Default::default()
        };
        assert_ne!(
            publication::File {
                metadata: Some(metadata),
                ..file.clone()
            }
            .descriptor_digest(),
            file.descriptor_digest(),
        );
    }

    #[test]
    fn publication_descriptor_decode_requires_the_exact_canonical_body() {
        let file = publication::File {
            trie_key: Some("test".into()),
            ..Default::default()
        };
        let body = file.descriptor_body();
        for suffix in [body.as_slice(), b"\xa0\x06\x01".as_slice()] {
            let reencoded = [body.as_slice(), suffix].concat();
            assert_eq!(
                publication::File::decode(reencoded.as_slice()).unwrap(),
                file
            );
            assert!(publication::File::decode_descriptor_body(&reencoded).is_err());
        }
        let truncated = &body[..body.len() - 1];
        assert!(publication::File::decode_descriptor_body(truncated).is_err());
    }
}

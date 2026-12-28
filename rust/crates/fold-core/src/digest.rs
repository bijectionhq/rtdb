use rtdb_storage_encoding::hash::Digest;
use rtdb_storage_encoding::coord::SpaceId;
use sha2::{Digest as _, Sha256};

pub fn stored_frame_digest(stored: &[u8]) -> Digest {
    Sha256::digest(stored).into()
}

pub fn chain_seed(database_id: SpaceId) -> Digest {
    hash_digests(b"rtdb.fold.chain.seed.v1", [database_id.0])
}

pub fn chain_link(previous: Digest, stored: Digest) -> Digest {
    hash_digests(b"rtdb.fold.chain.link.v1", [previous, stored])
}

fn hash_digests<const N: usize>(domain: &[u8], fields: [Digest; N]) -> Digest {
    let mut hash = Sha256::new();
    hash.update(domain);
    for field in fields {
        hash.update(field);
    }
    hash.finalize().into()
}

/// What a root's publication names as its fold: the digest of the catalog's top page, which holds the whole fold image,
/// under a domain of its own.
pub fn sigma_cat(catalog: Digest) -> Digest { hash_digests(b"rtdb.fold.catalog.v3", [catalog]) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_fold_digest_hashes_the_top_page_under_its_own_domain() {
        let expected: Digest = Sha256::digest([&b"rtdb.fold.catalog.v3"[..], &[1; 32]].concat()).into();
        assert_eq!(sigma_cat([1; 32]), expected);
        assert_ne!(sigma_cat([1; 32]), sigma_cat([2; 32]));
    }
}

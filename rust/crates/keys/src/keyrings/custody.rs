//! Custody group keys (IDEAL §6.1): the only value-level keys, each covering a declared set of values that must be
//! revocable by destroying its key alone.
//!
//! A group's key is stored under its fork family's lineage, at `lineage/<lineage>/custody/<origin>/<group>`, sealed
//! under the lineage key, so every fork of the family reads the groups it inherits without a copy. `origin` is the
//! database that created the group: a fork child that creates a group of the same id keys it apart. Revocation
//! overwrites the key with a tombstone in both buckets, after which no fork of the family derives it again.

use rtdb_storage_encoding::ordered_hex::hex_bytes;

use crate::names::directory::{CUSTODY, LINEAGES};

pub(super) fn path(lineage_hex: &str, origin: [u8; 16], group: [u8; 16]) -> String {
    format!(
        "{LINEAGES}/{lineage_hex}/{CUSTODY}/{}/{}",
        hex_bytes(&origin),
        hex_bytes(&group)
    )
}

pub(super) fn context(lineage: [u8; 16], origin: [u8; 16], group: [u8; 16]) -> Vec<u8> {
    [&b"rtdb/keyhome/custody/v1/"[..], &lineage, &origin, &group].concat()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use {keyhome::{Error, MemoryKeyBucket, MemoryKms}, logkeeper_primitives::Key32};

    use super::super::{LineageId, LineageSecrets, PublicationKeyHome};

    #[tokio::test]
    async fn a_revoked_group_is_punctured_for_every_fork_and_is_never_created_again() {
        let home = Arc::new(
            PublicationKeyHome::open(
                "domain",
                Arc::new(MemoryKeyBucket::new("primary")),
                Arc::new(MemoryKeyBucket::new("secondary")),
                keyhome::KeyRuntime::host(),
            )
            .await
            .unwrap(),
        );
        let keys = LineageSecrets::new(home, Arc::new(MemoryKms::new(Key32::new([5; 32]), rtdb_effects::system::entropy())));
        let lineage = LineageId([1; 16]);
        keys.create(lineage).await.unwrap();
        let (parent, child, group) = ([1; 16], [2; 16], [7; 16]);
        assert!(
            keys.custody_key(lineage, parent, group)
                .await
                .unwrap()
                .is_none()
        );

        keys.create_custody(lineage, parent, group).await.unwrap();
        keys.create_custody(lineage, child, group).await.unwrap();
        let key = keys
            .custody_key(lineage, parent, group)
            .await
            .unwrap()
            .unwrap();
        keys.create_custody(lineage, parent, group).await.unwrap();
        assert_eq!(
            keys.custody_key(lineage, parent, group)
                .await
                .unwrap()
                .unwrap()
                .as_bytes(),
            key.as_bytes(),
            "a create keeps the stored key"
        );
        assert_ne!(
            keys.custody_key(lineage, child, group)
                .await
                .unwrap()
                .unwrap()
                .as_bytes(),
            key.as_bytes(),
            "a group id two databases create apart is two keys"
        );

        keys.revoke_custody(lineage, parent, group).await.unwrap();
        keys.revoke_custody(lineage, parent, group).await.unwrap();
        assert!(matches!(
            keys.custody_key(lineage, parent, group).await,
            Err(Error::Punctured)
        ));
        assert!(matches!(
            keys.create_custody(lineage, parent, group).await,
            Err(Error::Punctured)
        ));
        assert!(
            keys.custody_key(lineage, child, group)
                .await
                .unwrap()
                .is_some(),
            "the child's own group stays"
        );
    }
}

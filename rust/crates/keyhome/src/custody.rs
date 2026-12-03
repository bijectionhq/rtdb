//! Custody group keys (IDEAL §6.1): the only value-level keys, each covering a declared set of values that must be
//! revocable by destroying its key alone.
//!
//! A group's key is stored under its fork family's lineage, at `lineage/<lineage>/custody/<origin>/<group>`, sealed
//! under the lineage key, so every fork of the family reads the groups it inherits without a copy. `origin` is the
//! database that created the group: a fork child that creates a group of the same id keys it apart. Revocation
//! overwrites the key with a tombstone in both buckets, after which no fork of the family derives it again.

use crate::{Error, Key32, LineageId, LineageSecrets, Result};

fn hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

fn path(lineage: LineageId, origin: [u8; 16], group: [u8; 16]) -> String {
    format!("lineage/{}/custody/{}/{}", lineage.hex(), hex(&origin), hex(&group))
}

fn context(lineage: LineageId, origin: [u8; 16], group: [u8; 16]) -> Vec<u8> {
    [&b"rtdb/keyhome/custody/v1/"[..], &lineage.0, &origin, &group].concat()
}

impl LineageSecrets {
    /// Creates `group`'s key, or keeps the one a concurrent creator stored first; refuses [`Error::Punctured`] for a
    /// revoked group.
    pub async fn create_custody(&self, lineage: LineageId, origin: [u8; 16], group: [u8; 16]) -> Result<()> {
        let path = path(lineage, origin, group);
        if self.home().read(&path).await?.is_some() { return Ok(()); }
        let lineage_key = self.key(lineage).await?;
        let sealed = crate::seal(&lineage_key, &context(lineage, origin, group), Key32::random()?.as_bytes())?;
        match self.home().write(&path, None, &sealed).await {
            Ok(()) | Err(Error::Conflict) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// `group`'s key; [`Error::Punctured`] once it was revoked, and `None` where it was never created.
    pub async fn custody_key(&self, lineage: LineageId, origin: [u8; 16], group: [u8; 16]) -> Result<Option<Key32>> {
        let Some(stored) = self.home().read(&path(lineage, origin, group)).await? else { return Ok(None) };
        let lineage_key = self.key(lineage).await?;
        let bytes = crate::open(&lineage_key, &context(lineage, origin, group), &stored.payload)?;
        let bytes: [u8; 32] = bytes.try_into().map_err(|_| Error::Corrupt("a custody key is 32 bytes".into()))?;
        Ok(Some(Key32::new(bytes)))
    }

    /// Revokes `group`: its key is overwritten by a tombstone in both buckets. Revoking a revoked group succeeds.
    pub async fn revoke_custody(&self, lineage: LineageId, origin: [u8; 16], group: [u8; 16]) -> Result<()> {
        self.home().tombstone(&path(lineage, origin, group)).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::{KeyHome, MemoryKeyBucket, MemoryKms};

    use super::*;

    #[tokio::test]
    async fn a_revoked_group_is_punctured_for_every_fork_and_is_never_created_again() {
        let home = Arc::new(KeyHome::open("domain", Arc::new(MemoryKeyBucket::new("primary")), Arc::new(MemoryKeyBucket::new("secondary")))
            .await.unwrap());
        let keys = LineageSecrets::new(home, Arc::new(MemoryKms::new(Key32::new([5; 32]))));
        let lineage = LineageId([1; 16]);
        keys.create(lineage).await.unwrap();
        let (parent, child, group) = ([1; 16], [2; 16], [7; 16]);
        assert!(keys.custody_key(lineage, parent, group).await.unwrap().is_none());

        keys.create_custody(lineage, parent, group).await.unwrap();
        keys.create_custody(lineage, child, group).await.unwrap();
        let key = keys.custody_key(lineage, parent, group).await.unwrap().unwrap();
        keys.create_custody(lineage, parent, group).await.unwrap();
        assert_eq!(keys.custody_key(lineage, parent, group).await.unwrap().unwrap().as_bytes(), key.as_bytes(), "a create keeps the stored key");
        assert_ne!(keys.custody_key(lineage, child, group).await.unwrap().unwrap().as_bytes(), key.as_bytes(),
            "a group id two databases create apart is two keys");

        keys.revoke_custody(lineage, parent, group).await.unwrap();
        keys.revoke_custody(lineage, parent, group).await.unwrap();
        assert!(matches!(keys.custody_key(lineage, parent, group).await, Err(Error::Punctured)));
        assert!(matches!(keys.create_custody(lineage, parent, group).await, Err(Error::Punctured)));
        assert!(keys.custody_key(lineage, child, group).await.unwrap().is_some(), "the child's own group stays");
    }
}

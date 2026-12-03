use std::{collections::BTreeMap, sync::Arc};

use rtdb_types::{Anomaly, Result, kernel::Incarnation};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    Context, Destroyed, DestructionGrant, KeyService, Plaintext, SealedRecord, ServiceGeneration,
    condemned_generation, erased_under_view, open_in_generation, record_key_failure,
    seal_with_service,
};

/// A custody group's key belongs to the incarnation that created the group, its origin, so a fork child reads the
/// groups it inherits under its ancestor's key and seals its own new groups under its own.
/// A group's key is its own P5 generation, so destroying it erases that group alone.
#[derive(Clone)]
pub struct CustodyVault {
    incarnation: Uuid,
    keys: Arc<dyn KeyService>,
    /// The groups an ancestor created, by origin; every other group is this incarnation's own.
    inherited: Arc<BTreeMap<[u8; 16], Uuid>>,
}

impl CustodyVault {
    pub fn new(incarnation: Uuid, keys: Arc<dyn KeyService>) -> Self {
        Self { incarnation, keys, inherited: Arc::default() }
    }

    /// This vault as a fold with these `(group, origin)` custody groups resolves them; a vault that never learns a
    /// group's origin derives it from its own incarnation.
    pub fn with_origins(self, origins: impl IntoIterator<Item = ([u8; 16], [u8; 16])>) -> Self {
        let own = *self.incarnation.as_bytes();
        let inherited = origins.into_iter().filter(|(_, origin)| *origin != own)
            .map(|(group, origin)| (group, Uuid::from_bytes(origin))).collect();
        Self { inherited: Arc::new(inherited), ..self }
    }

    /// Whether `group`'s key is this incarnation's, which only its own revocation may destroy.
    pub fn owns(&self, group: [u8; 16]) -> bool {
        !self.inherited.contains_key(&group)
    }

    pub async fn create(&self, group: [u8; 16]) -> Result<()> {
        self.keys.create(self.generation(group)).await
    }

    pub async fn seal(&self, group: [u8; 16], binding: [u8; 32], payload: &[u8]) -> Result<Vec<u8>> {
        seal_with_service(
            self.keys.as_ref(),
            self.generation(group),
            Context::CustodyValue { binding },
            payload,
        )
        .await
        .map(SealedRecord::into_bytes)
    }

    pub async fn open(&self, group: [u8; 16], binding: [u8; 32], envelope: &[u8]) -> Result<Plaintext> {
        open_in_generation(
            self.keys.as_ref(),
            self.generation(group),
            Context::CustodyValue { binding },
            envelope,
        )
        .await
        .map_err(record_key_failure)
    }

    /// Fails with `erased_under_view` once the group's generation is destroyed.
    pub async fn check_readable(&self, group: [u8; 16]) -> Result<()> {
        if self.keys.destroyed(self.generation(group)).await? {
            return Err(erased_under_view());
        }
        Ok(())
    }

    /// Destroys the group's generation. The grant must condemn exactly that generation.
    pub async fn destroy(&self, group: [u8; 16], grant: &DestructionGrant) -> Result<Destroyed> {
        if condemned_generation(grant) != self.generation(group) {
            return Err(Anomaly::incorrect(
                "rtdb.crypt/custody-grant",
                "The destruction grant does not condemn this custody group's generation",
            ));
        }
        self.keys.destroy(grant).await
    }

    /// The P5 generation that holds `group`'s key, named by the group's origin.
    pub fn generation(&self, group: [u8; 16]) -> ServiceGeneration {
        let origin = self.inherited.get(&group).unwrap_or(&self.incarnation);
        let mut digest = Sha256::new();
        digest.update(b"rtdb/v3/custody-group\0");
        digest.update(origin.as_bytes());
        digest.update(group);
        ServiceGeneration {
            domain: Incarnation(digest.finalize().into()),
            generation: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::LocalKeyService;

    const PARENT: [u8; 16] = [1; 16];
    const CHILD: [u8; 16] = [2; 16];

    #[tokio::test]
    async fn a_fork_child_opens_an_inherited_group_under_its_ancestors_key_and_keys_its_own_groups_itself() {
        let keys: Arc<dyn KeyService> = Arc::new(LocalKeyService::default());
        let parent = CustodyVault::new(Uuid::from_bytes(PARENT), Arc::clone(&keys));
        parent.create([5; 16]).await.unwrap();
        let sealed = parent.seal([5; 16], [9; 32], b"inherited").await.unwrap();

        let child = CustodyVault::new(Uuid::from_bytes(CHILD), Arc::clone(&keys)).with_origins([([5; 16], PARENT), ([7; 16], CHILD)]);
        assert_eq!(&child.open([5; 16], [9; 32], &sealed).await.unwrap().bytes[..], b"inherited");
        assert!(!child.owns([5; 16]), "only the parent's revocation destroys an inherited group's key");
        assert!(child.owns([7; 16]));
        assert_ne!(child.generation([7; 16]), parent.generation([7; 16]), "a group id the two create apart is two keys");
    }
}

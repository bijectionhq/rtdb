use std::future::Future;

use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    names::{CellName, PoolName},
};

use crate::{
    capability::{RootSet, RootTransition, SignerActivation, SignerCustody},
    rotation::Rotation,
};

pub struct Held<Tag> {
    roots: RootSet,
    tag: Tag,
}

impl<Tag> Held<Tag> {
    pub fn new(roots: RootSet, tag: Tag) -> Self {
        Self { roots, tag }
    }

    fn successor(self, next: Result<RootSet>) -> Result<Successor<Tag>> {
        Ok(Successor { roots: next?, tag: self.tag })
    }
}

pub struct Successor<Tag> {
    roots: RootSet,
    tag: Tag,
}

impl<Tag> Successor<Tag> {
    pub fn into_parts(self) -> (RootSet, Tag) {
        (self.roots, self.tag)
    }
}

pub trait RootRegisterWrite: Send + Sync {
    type Tag: Send;

    fn current(&self) -> impl Future<Output = Result<Held<Self::Tag>>> + Send;
    fn publish(&self, successor: Successor<Self::Tag>) -> impl Future<Output = Result<()>> + Send;
}

pub struct TrustRootAdmin<R> {
    register: R,
}

impl<R: RootRegisterWrite> TrustRootAdmin<R> {
    pub fn new(register: R) -> Self {
        Self { register }
    }

    pub async fn apply(&self, expected_version: u64, transition: RootTransition) -> Result<()> {
        let held = self.register.current().await?;
        if held.roots.version().checked_add(1) != Some(expected_version) {
            return Err(invalid_transition());
        }
        let next = held.roots.apply(transition);
        self.register.publish(held.successor(next)?).await
    }

    pub async fn rotate(&self, cell: &CellName, pool: &PoolName, rotation: Rotation) -> Result<()> {
        let held = self.register.current().await?;
        let next = held.roots.apply(RootTransition::Rotate {
            cell: cell.clone(),
            pool: pool.clone(),
            rotation,
        });
        self.register.publish(held.successor(next)?).await
    }

    pub async fn activate_signer(&self, version: u64, custody: &impl SignerCustody) -> Result<()> {
        let held = self.register.current().await?;
        if held.roots.pool_signer().is_some_and(|slot| slot.version() == version) {
            return Ok(());
        }
        if held.roots.version().checked_add(1) != Some(version) {
            return Err(invalid_transition());
        }
        let staged = custody.stage(version).await?.slot();
        let opened = custody.open(version).await?.slot();
        if staged != opened || opened.version() != version {
            return Err(Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.multi/grant-roots",
                "The staged signing key changed when opened from custody",
            ));
        }
        let next = held.roots.apply(RootTransition::ActivateSigner(SignerActivation::new(opened)));
        self.register.publish(held.successor(next)?).await
    }
}

fn invalid_transition() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Forbidden,
        "rtdb.cell/grant-root-change",
        "The requested grant root change is not authorized at the current version",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capability::PoolSigner;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Register(Mutex<RootSet>);

    impl RootRegisterWrite for Register {
        type Tag = u64;

        async fn current(&self) -> Result<Held<u64>> {
            let roots = self.0.lock().unwrap();
            Ok(Held::new(roots.clone(), roots.version()))
        }

        async fn publish(&self, successor: Successor<u64>) -> Result<()> {
            let (next, previous) = successor.into_parts();
            let mut roots = self.0.lock().unwrap();
            if roots.version() != previous {
                return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.cell/grant-root-write", "Register changed"));
            }
            *roots = next;
            Ok(())
        }
    }

    struct Custody {
        staged: u8,
        opened: u8,
    }

    impl SignerCustody for Custody {
        async fn stage(&self, version: u64) -> Result<PoolSigner> {
            Ok(PoolSigner::new(version, &[self.staged; 32]))
        }

        async fn open(&self, version: u64) -> Result<PoolSigner> {
            Ok(PoolSigner::new(version, &[self.opened; 32]))
        }
    }

    #[tokio::test]
    async fn signer_activation_publishes_only_the_key_reopened_from_custody() {
        let admin = TrustRootAdmin::new(Register::default());
        let disagree = Custody { staged: 1, opened: 2 };
        assert!(admin.activate_signer(1, &disagree).await.is_err());
        assert_eq!(admin.register.current().await.unwrap().roots.version(), 0);

        let matching = Custody { staged: 2, opened: 2 };
        admin.activate_signer(1, &matching).await.unwrap();
        admin.activate_signer(1, &matching).await.unwrap();
        let held = admin.register.current().await.unwrap();
        assert_eq!(held.roots.version(), 1);
        assert_eq!(held.roots.pool_signer(), Some(&PoolSigner::new(1, &[2; 32]).slot()));
        assert!(held.roots.roots().is_empty());
    }
}

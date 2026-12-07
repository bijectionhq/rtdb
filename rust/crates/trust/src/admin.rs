use std::future::Future;

use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::rotation::Rotation;
use crate::capability::{DUE_ROOT_ID, RootEdit, RootSet, RootTransition, Scope, SignerCustody};

pub struct Held<Tag> {
    roots: RootSet,
    tag: Tag,
}

impl<Tag> Held<Tag> {
    pub fn new(roots: RootSet, tag: Tag) -> Self {
        Self { roots, tag }
    }

    fn successor(self, next: Option<RootSet>) -> Result<Successor<Tag>> {
        let roots = next.ok_or_else(invalid_transition)?;
        Ok(Successor { roots, tag: self.tag })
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

    pub async fn edit<F>(
        &self, version: u64, edit: RootEdit, birth_key: impl FnOnce([u8; 16]) -> F + Send,
    ) -> Result<()>
    where
        F: Future<Output = Result<Option<Vec<u8>>>> + Send,
    {
        let held = self.register.current().await?;
        let database = match &edit {
            RootEdit::Widen { root_id, maximum_scope } if matches!(maximum_scope.coverage(), Scope::FeedKey { .. }) => {
                match held.roots.roots.get(root_id).map(|root| root.definition.maximum_scope.coverage()) {
                    Some(Scope::DatabaseId { database_id }) => {
                        birth_key(*database_id).await?.map(|key| (*database_id, key))
                    }
                    _ => None,
                }
            }
            _ => None,
        };
        let database = database.as_ref().map(|(id, key)| (*id, key.as_slice()));
        let next = held.roots.apply(RootTransition::Edit { version, edit, database });
        self.register.publish(held.successor(next)?).await
    }

    pub async fn rotate(&self, cell: &str, pool: &str, rotation: &Rotation) -> Result<()> {
        let held = self.register.current().await?;
        let next = held.roots.apply(RootTransition::Rotate { cell, pool, rotation });
        self.register.publish(held.successor(next)?).await
    }

    pub async fn activate_signer(&self, version: u64, custody: &impl SignerCustody) -> Result<()> {
        let held = self.register.current().await?;
        if held.roots.roots.get(DUE_ROOT_ID).is_some_and(|root| root.version == version) {
            return Ok(());
        }
        if held.roots.version.checked_add(1) != Some(version) {
            return Err(invalid_transition());
        }
        let staged = custody.stage(version).await?.root();
        let opened = custody.open(version).await?.root();
        if staged != opened || opened.version != version {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/grant-roots",
                "The staged signing key changed when opened from custody"));
        }
        let next = held.roots.activate_signer(opened);
        self.register.publish(held.successor(next)?).await
    }
}

fn invalid_transition() -> Anomaly {
    Anomaly::new(AnomalyCategory::Forbidden, "rtdb.cell/grant-root-change",
        "The requested grant root change is not authorized at the current version")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rotation::Rotation;
use crate::capability::PoolSigner;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Register(Mutex<RootSet>);

    impl RootRegisterWrite for Register {
        type Tag = u64;

        async fn current(&self) -> Result<Held<u64>> {
            let roots = self.0.lock().unwrap();
            Ok(Held::new(roots.clone(), roots.version))
        }

        async fn publish(&self, successor: Successor<u64>) -> Result<()> {
            let (next, previous) = successor.into_parts();
            let mut roots = self.0.lock().unwrap();
            if roots.version != previous {
                return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.cell/grant-root-write", "Register changed"));
            }
            *roots = next;
            Ok(())
        }
    }

    struct Custody { staged: u8, opened: u8 }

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
        assert_eq!(admin.register.current().await.unwrap().roots.version, 0);

        let matching = Custody { staged: 2, opened: 2 };
        admin.activate_signer(1, &matching).await.unwrap();
        admin.activate_signer(1, &matching).await.unwrap();
        let held = admin.register.current().await.unwrap();
        assert_eq!(held.roots.version, 1);
        assert_eq!(held.roots.roots[DUE_ROOT_ID], PoolSigner::new(1, &[2; 32]).root());
    }
}

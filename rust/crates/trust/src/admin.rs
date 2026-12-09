use std::future::Future;

use rtdb_value::{
    error::{Anomaly, Result},
    names::CellName,
};

use crate::{
    capability::{PoolSignerSlot, RootSet, RootTransition, SignerActivation, SignerCustody},
    rotation::Rotation,
};

/// A register's value as read, with the tag its conditional publish names.
pub struct Held<V, Tag> {
    value: V,
    tag: Tag,
}

impl<V, Tag> Held<V, Tag> {
    pub fn new(value: V, tag: Tag) -> Self {
        Self { value, tag }
    }

    fn successor(self, next: Result<V>) -> Result<Successor<V, Tag>> {
        Ok(Successor { value: next?, tag: self.tag })
    }
}

/// A value only a transition of the held value produces, to publish under the tag it was read at.
pub struct Successor<V, Tag> {
    value: V,
    tag: Tag,
}

impl<V, Tag> Successor<V, Tag> {
    pub fn into_parts(self) -> (V, Tag) {
        (self.value, self.tag)
    }
}

/// The write half of the cell's grant root register.
pub trait RootRegisterWrite: Send + Sync {
    type Tag: Send;

    fn current(&self) -> impl Future<Output = Result<Held<RootSet, Self::Tag>>> + Send;
    fn publish(&self, successor: Successor<RootSet, Self::Tag>) -> impl Future<Output = Result<()>> + Send;
}

/// The write half of one pool's signer register.
pub trait SignerRegisterWrite: Send + Sync {
    type Tag: Send;

    fn current(&self) -> impl Future<Output = Result<Held<Option<PoolSignerSlot>, Self::Tag>>> + Send;
    fn publish(&self, successor: Successor<Option<PoolSignerSlot>, Self::Tag>) -> impl Future<Output = Result<()>> + Send;
}

/// Every edit, rotation and signer activation: read, apply the pure transition, publish conditionally.
pub struct TrustRootAdmin<R> {
    register: R,
}

impl<R> TrustRootAdmin<R> {
    pub fn new(register: R) -> Self {
        Self { register }
    }
}

impl<R: RootRegisterWrite> TrustRootAdmin<R> {
    /// Applies an operator edit of the cell's grant root set as its version `expected_version`.
    pub async fn apply(&self, expected_version: u64, transition: RootTransition) -> Result<()> {
        let held = self.register.current().await?;
        if held.value.version().checked_add(1) != Some(expected_version) {
            return Err(invalid_transition());
        }
        let next = held.value.apply(transition);
        self.register.publish(held.successor(next)?).await
    }

    /// Applies an in-band rotation of one cell root, signed under its current rule.
    pub async fn rotate(&self, cell: &CellName, rotation: Rotation) -> Result<()> {
        let held = self.register.current().await?;
        let next = held.value.apply(RootTransition::Rotate { cell: cell.clone(), rotation });
        self.register.publish(held.successor(next)?).await
    }
}

impl<R: SignerRegisterWrite> TrustRootAdmin<R> {
    /// Activates the pool signer key `custody` stages and re-opens as activation `version`; repeating the activation
    /// that is installed is a no-op.
    pub async fn activate_signer(&self, version: u64, custody: &impl SignerCustody) -> Result<()> {
        let held = self.register.current().await?;
        if held.value.as_ref().is_some_and(|slot| slot.version() == version) {
            return Ok(());
        }
        if held.value.as_ref().map_or(0, PoolSignerSlot::version).checked_add(1) != Some(version) {
            return Err(invalid_transition());
        }
        let staged = custody.stage(version).await?.slot();
        let opened = custody.open(version).await?.slot();
        if staged != opened || opened.version() != version {
            return Err(Anomaly::from_code(crate::errors::GRANT_ROOTS, "The staged signing key changed when opened from custody"));
        }
        let next = SignerActivation::new(opened).after(held.value.as_ref()).map(Some);
        self.register.publish(held.successor(next)?).await
    }
}

fn invalid_transition() -> Anomaly {
    Anomaly::from_code(crate::errors::GRANT_ROOT_CHANGE, "The requested grant root change is not authorized at the current version")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capability::PoolSigner;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Register(Mutex<(u64, Option<PoolSignerSlot>)>);

    impl SignerRegisterWrite for Register {
        type Tag = u64;

        async fn current(&self) -> Result<Held<Option<PoolSignerSlot>, u64>> {
            let held = self.0.lock().unwrap();
            Ok(Held::new(held.1.clone(), held.0))
        }

        async fn publish(&self, successor: Successor<Option<PoolSignerSlot>, u64>) -> Result<()> {
            let (next, previous) = successor.into_parts();
            let mut held = self.0.lock().unwrap();
            if held.0 != previous {
                return Err(Anomaly::from_code(rtdb_value::error::Code::new("rtdb.cell/grant-root-write", rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Busy)), "Register changed"));
            }
            *held = (previous + 1, next);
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
        assert!(admin.register.current().await.unwrap().value.is_none());

        let matching = Custody { staged: 2, opened: 2 };
        admin.activate_signer(1, &matching).await.unwrap();
        admin.activate_signer(1, &matching).await.unwrap();
        assert!(admin.activate_signer(3, &matching).await.is_err());
        assert!(admin.activate_signer(2, &matching).await.is_err(), "a reactivation takes a new key");
        let held = admin.register.current().await.unwrap();
        assert_eq!(held.value, Some(PoolSigner::new(1, &[2; 32]).slot()));
    }
}

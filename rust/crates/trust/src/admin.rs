use std::future::Future;

use rtdb_value::{
    error::{Anomaly, Result},
};
use rtdb_domain::{
    names::CellName,
};

use crate::{
    access::AssignmentRoot,
    capability::{root_change::{self, Activation}, PoolSignerSlot, RootSet, RootTransition, RotationDecision, SignerActivation, SignerCustody},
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

/// What the genesis registration of the cell's assignment root found.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Genesis {
    /// The cell had published no root set, and its first version now holds the assignment root.
    Registered,
    /// The cell had published its root set already: genesis is past and nothing changed.
    Past,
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
        if !root_change::follows(held.value.version(), expected_version) {
            return Err(invalid_transition());
        }
        let next = held.value.apply(transition);
        self.register.publish(held.successor(next)?).await
    }

    /// Registers the deployment's assignment root as the cell's first root, once: when the set has never been
    /// published, its first version holds exactly that root. Once any version is published genesis is past, and the
    /// set changes only by in-band rotation or an operator edit, so a later start, a changed deployment key or a
    /// concurrent control process leaves the set as it is.
    pub async fn genesis(&self, root: &AssignmentRoot) -> Result<Genesis> {
        let held = self.register.current().await?;
        if !root_change::genesis_needed(held.value.version()) {
            return Ok(Genesis::Past);
        }
        let next = held.value.apply(root.registration()?);
        match self.register.publish(held.successor(next)?).await {
            Ok(()) => Ok(Genesis::Registered),
            Err(error) if self.register.current().await?.value.version() == 0 => Err(error),
            Err(_) => Ok(Genesis::Past),
        }
    }

    /// Records `digest` as the cell's configured access policy unless it is already the latest revision. A concurrent
    /// recorder of the same digest settles the call.
    pub async fn record_policy(&self, digest: [u8; 32]) -> Result<()> {
        let held = self.register.current().await?;
        if held.value.configured_policy().is_some_and(|policy| *policy.digest() == digest) {
            return Ok(());
        }
        let next = held.value.record_policy(digest);
        match self.register.publish(held.successor(next)?).await {
            Ok(()) => Ok(()),
            Err(error) => match self.register.current().await?.value.configured_policy() {
                Some(policy) if *policy.digest() == digest => Ok(()),
                _ => Err(error),
            },
        }
    }

    /// Carries Control's accepted terminal revocation snapshot `accepted` in the root set unless the latest set
    /// already carries every row. A publication that lost to another one is repeated over the set that won, until the set
    /// carries every row: nothing else carries them before the next revocation or the next start of Control.
    pub async fn record_revocations(&self, accepted: &rtdb_domain::principal_revocation::PrincipalRevocations) -> Result<()> {
        let carries = |set: &crate::capability::RootSet| -> Result<bool> {
            let mut carried = rtdb_domain::principal_revocation::PrincipalRevocations::empty(accepted.cell().to_owned());
            for row in set.revocations() {
                carried.observe(row.clone())?;
            }
            Ok(carried.covers(accepted))
        };
        let mut held = self.register.current().await?;
        loop {
            if carries(&held.value)? {
                return Ok(());
            }
            let lost_to = held.value.version();
            let next = held.value.record_revocations(accepted);
            let Err(error) = self.register.publish(held.successor(next)?).await else {
                return Ok(());
            };
            held = self.register.current().await?;
            if held.value.version() == lost_to {
                return Err(error);
            }
        }
    }

    /// Applies an in-band rotation of one cell root, signed under its current rule.
    pub async fn rotate(&self, cell: &CellName, rotation: Rotation) -> Result<u64> {
        let held = self.register.current().await?;
        let next = match held.value.rotate(cell, &rotation)? {
            RotationDecision::Replay(version) => return Ok(version),
            RotationDecision::Publish(next) => next,
        };
        let version = next.version();
        match self.register.publish(held.successor(Ok(next))?).await {
            Ok(()) => Ok(version),
            Err(error) => {
                let observed = self.register.current().await?;
                match observed.value.rotate(cell, &rotation) {
                    Ok(RotationDecision::Replay(version)) => Ok(version),
                    Ok(RotationDecision::Publish(_)) | Err(_) => Err(error),
                }
            }
        }
    }
}

impl<R: SignerRegisterWrite> TrustRootAdmin<R> {
    /// Activates the pool signer key `custody` stages and re-opens as activation `version`; repeating the activation
    /// that is installed is a no-op. `still_home` is asked once the key is stored, and refuses when the pool no longer keeps
    /// its keys where `custody` does: nobody would find the key of the activation there.
    pub async fn activate_signer(
        &self, version: u64, custody: &impl SignerCustody, still_home: impl Future<Output = Result<()>> + Send,
    ) -> Result<()> {
        let held = self.register.current().await?;
        match root_change::activation(held.value.as_ref().map(PoolSignerSlot::version), version) {
            Activation::Installed => return Ok(()),
            Activation::Refused => return Err(invalid_transition()),
            Activation::Next => {}
        }
        let staged = custody.stage(version).await?.slot();
        let opened = custody.open(version).await?.slot();
        if !root_change::signer_custody_matches(staged == opened, opened.version(), version) {
            return Err(Anomaly::from_code(crate::errors::GRANT_ROOTS, "The staged signing key changed when opened from custody"));
        }
        still_home.await?;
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

    #[derive(Default)]
    struct Roots(Mutex<(u64, RootSet)>, Mutex<Option<RootSet>>);

    impl RootRegisterWrite for Roots {
        type Tag = u64;

        async fn current(&self) -> Result<Held<RootSet, u64>> {
            let held = self.0.lock().unwrap();
            Ok(Held::new(held.1.clone(), held.0))
        }

        async fn publish(&self, successor: Successor<RootSet, u64>) -> Result<()> {
            let (next, previous) = successor.into_parts();
            let mut held = self.0.lock().unwrap();
            if let Some(racing) = self.1.lock().unwrap().take() {
                *held = (held.0 + 1, racing);
            }
            if held.0 != previous {
                return Err(Anomaly::from_code(rtdb_value::error::Code::new("rtdb.cell/grant-root-write", rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Busy)), "Register changed"));
            }
            *held = (previous + 1, next);
            Ok(())
        }
    }

    fn assignment(seed: u8) -> AssignmentRoot {
        AssignmentRoot::new(PoolSigner::new(1, &[seed; 32]).slot().key().clone())
    }

    #[tokio::test]
    async fn genesis_registers_the_assignment_root_once_and_never_again() {
        let admin = TrustRootAdmin::new(Roots::default());
        assert_eq!(admin.genesis(&assignment(1)).await.unwrap(), Genesis::Registered);
        let first = admin.register.current().await.unwrap().value;
        assert_eq!(first.version(), 1);
        let id = rtdb_domain::names::RootId::try_from(crate::access::ASSIGNMENT_ROOT.to_owned()).unwrap();
        assert_eq!(first.root(&id).unwrap().rule(), &crate::capability::RootRule::Single { key: assignment(1).key().clone() });
        assert_eq!(first.root(&id).unwrap().ceiling(), &AssignmentRoot::ceiling());

        assert_eq!(admin.genesis(&assignment(1)).await.unwrap(), Genesis::Past);
        assert_eq!(admin.genesis(&assignment(2)).await.unwrap(), Genesis::Past, "a changed deployment key rotates in-band");
        assert_eq!(admin.register.current().await.unwrap().value, first);

        admin.apply(2, RootTransition::Remove { id }).await.unwrap();
        assert_eq!(admin.genesis(&assignment(1)).await.unwrap(), Genesis::Past, "a removed root stays removed");
        assert!(admin.register.current().await.unwrap().value.roots().is_empty());
    }

    #[tokio::test]
    async fn genesis_that_loses_a_race_to_another_publication_is_past() {
        let racing = RootSet::genesis().apply(assignment(3).registration().unwrap()).unwrap();
        let admin = TrustRootAdmin::new(Roots(Mutex::default(), Mutex::new(Some(racing.clone()))));
        assert_eq!(admin.genesis(&assignment(1)).await.unwrap(), Genesis::Past);
        assert_eq!(admin.register.current().await.unwrap().value, racing);
    }

    #[tokio::test]
    async fn revocations_that_lose_a_race_are_carried_over_the_set_that_won() {
        use rtdb_domain::principal_revocation::{PrincipalRevocations, TerminalPrincipalRevocation};

        let mut accepted = PrincipalRevocations::empty("cell-one".to_owned());
        accepted.observe(TerminalPrincipalRevocation::new(
            "cell-one".to_owned(), [7; 32], uuid::Uuid::from_bytes([9; 16]),
        ).unwrap()).unwrap();
        let racing = RootSet::genesis().record_policy([3; 32]).unwrap();
        let admin = TrustRootAdmin::new(Roots(Mutex::default(), Mutex::new(Some(racing))));
        admin.record_revocations(&accepted).await.unwrap();
        let held = admin.register.current().await.unwrap().value;
        assert_eq!(*held.configured_policy().unwrap().digest(), [3; 32], "the set that won stands");
        assert_eq!(held.revocations().len(), 1);
    }

    #[tokio::test]
    async fn signer_activation_publishes_only_the_key_reopened_from_custody() {
        let admin = TrustRootAdmin::new(Register::default());
        let disagree = Custody { staged: 1, opened: 2 };
        assert!(admin.activate_signer(1, &disagree, std::future::ready(Ok(()))).await.is_err());
        assert!(admin.register.current().await.unwrap().value.is_none());

        let matching = Custody { staged: 2, opened: 2 };
        let moved = Anomaly::from_code(crate::errors::GRANT_ROOTS, "The keys moved");
        assert!(admin.activate_signer(1, &matching, std::future::ready(Err(moved))).await.is_err());
        assert!(admin.register.current().await.unwrap().value.is_none(), "a key that was stored in the old key home is not active");
        admin.activate_signer(1, &matching, std::future::ready(Ok(()))).await.unwrap();
        admin.activate_signer(1, &matching, std::future::ready(Ok(()))).await.unwrap();
        assert!(admin.activate_signer(3, &matching, std::future::ready(Ok(()))).await.is_err());
        assert!(admin.activate_signer(2, &matching, std::future::ready(Ok(()))).await.is_err(), "a reactivation takes a new key");
        let held = admin.register.current().await.unwrap();
        assert_eq!(held.value, Some(PoolSigner::new(1, &[2; 32]).slot()));
    }
}

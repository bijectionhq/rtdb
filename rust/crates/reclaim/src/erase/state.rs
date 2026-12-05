use std::collections::{BTreeMap, BTreeSet};
use rtdb_value::id::{Iid, TableRef};
use rtdb_budget::kernel::{ErasureProfile, KeyName};
use super::arm::{ArmedErase, DeadlineImage};
use super::rotation::Rotation;
use super::clip::{ClippedErase, predecessor_generations};
use super::receipt::CommittedReceipt;
use super::disposal::{ArmedDisposal, DisposalArmImage, DisposalRecord, disposal_inventory_matches, disposal_receipt};
use super::inherit::InheritedErase;
use rtdb_budget::kernel::DatabaseId as HistoryDatabaseId;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Scope {
    tables: BTreeMap<TableRef, BTreeSet<Iid>>,
}

impl Scope {
    pub fn from_entities(entities: impl IntoIterator<Item = (TableRef, Iid)>) -> Self {
        let mut tables = BTreeMap::<_, BTreeSet<_>>::new();
        for (table, iid) in entities {
            tables.entry(table).or_default().insert(iid);
        }
        Self { tables }
    }

    pub fn tables(&self) -> impl Iterator<Item = (&TableRef, &BTreeSet<Iid>)> {
        self.tables.iter()
    }

    pub fn iids(&self, table: &TableRef) -> Option<&BTreeSet<Iid>> {
        self.tables.get(table)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Erase {
    pub at: u64,
    pub scope: Scope,
    pub bound: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ErasureState {
    pub(super) identity: ErasureIdentity,
    pub(super) current: u64,
    pub(super) profile: ErasureProfile,
    pub(super) armed: BTreeMap<u64, ArmedErase>,
    pub(super) inherited: Vec<InheritedErase>,
    pub(super) disposal: Option<ArmedDisposal>,
}

pub type ErasureIdentity = HistoryDatabaseId;

pub(super) fn key_name(domain: HistoryDatabaseId, generation: u64) -> rtdb_budget::kernel::Name {
    rtdb_budget::kernel::Name::Key(KeyName { domain, generation })
}

impl ErasureState {
    /// Use the database id from the authenticated database opening.
    pub fn new(identity: ErasureIdentity, current: u64, profile: ErasureProfile) -> Self {
        Self {
            identity,
            current,
            profile,
            armed: BTreeMap::new(),
            inherited: Vec::new(),
            disposal: None,
        }
    }

    pub fn identity(&self) -> ErasureIdentity {
        self.identity
    }

    pub fn profile(&self) -> ErasureProfile {
        self.profile
    }

    pub fn current(&self) -> u64 {
        self.current
    }

    pub fn armed(&self) -> &BTreeMap<u64, ArmedErase> {
        &self.armed
    }

    pub fn inherited(&self) -> &[InheritedErase] {
        &self.inherited
    }

    pub fn disposal(&self) -> Option<&ArmedDisposal> {
        self.disposal.as_ref()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ErasureStateImage {
    pub identity: ErasureIdentity,
    pub current: u64,
    pub profile: ErasureProfile,
    pub armed: BTreeMap<u64, ErasureArmImage>,
    pub inherited: Vec<InheritedErase>,
    pub disposal: Option<DisposalArmImage>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ErasureArmImage {
    pub erase: Erase,
    pub deadline: DeadlineImage,
    pub from: u64,
    pub to: u64,
    pub rotation_cut_and_generation: Option<(u64, u64)>,
    pub scoped_generations: Option<BTreeSet<u64>>,
    pub receipt: Option<CommittedReceipt>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EraseRestoreError {
    Identity,
    MissingCurrentGeneration,
    InvalidArm(u64),
    InvalidInherited,
    InvalidDisposal,
}

impl ErasureState {
    pub fn erasure_image(&self) -> ErasureStateImage {
        let armed = self
            .armed
            .iter()
            .map(|(&at, arm)| {
                (
                    at,
                    ErasureArmImage {
                        erase: arm.erase.clone(),
                        deadline: arm.deadline.deadline_image(),
                        from: arm.from,
                        to: arm.to,
                        rotation_cut_and_generation: arm
                            .rotation
                            .map(|r| (r.cut, r.generation)),
                        scoped_generations: arm
                            .clip
                            .as_ref()
                            .map(|clip| clip.scoped_generations.clone()),
                        receipt: arm.receipt,
                    },
                )
            })
            .collect();
        let disposal = self.disposal.as_ref().map(|arm| DisposalArmImage {
            plan: arm.receipt.plan.clone(),
            plan_record_position: arm.receipt.position,
            plan_record_digest: arm.receipt.digest,
            terminal: arm.terminal,
            deadline: arm.deadline.deadline_image(),
        });
        ErasureStateImage {
            identity: self.identity,
            current: self.current,
            profile: self.profile,
            armed,
            inherited: self.inherited.clone(),
            disposal,
        }
    }

    /// Both images are decoded from the same authenticated ledger revision.
    pub fn restore_erasure(
        ledger: &crate::State,
        identity: ErasureIdentity,
        image: ErasureStateImage,
    ) -> Result<Self, EraseRestoreError> {
        if identity != image.identity || identity != ledger.database() {
            return Err(EraseRestoreError::Identity);
        }
        let allocated = |generation| {
            ledger
                .allocations
                .contains_key(&key_name(identity, generation))
        };
        if !allocated(image.current) {
            return Err(EraseRestoreError::MissingCurrentGeneration);
        }
        let mut armed = BTreeMap::new();
        for (at, arm) in image.armed {
            if arm.erase.at != at
                || arm.erase.bound > at
                || at > ledger.head()
                || arm.deadline.identity.position != at
                || arm.deadline.identity.database_id != identity
                || arm.from.checked_add(1) != Some(arm.to)
                || arm.to > image.current
                || !allocated(arm.from)
                || !allocated(arm.to)
            {
                return Err(EraseRestoreError::InvalidArm(at));
            }
            let rotation = arm
                .rotation_cut_and_generation
                .map(|(cut, generation)| Rotation { cut, generation });
            if rotation.is_some_and(|r| {
                !(at..=ledger.head()).contains(&r.cut)
                    || !(arm.to..=image.current).contains(&r.generation)
                    || !allocated(r.generation)
            }) {
                return Err(EraseRestoreError::InvalidArm(at));
            }
            let clip = arm
                .scoped_generations
                .map(|scoped_generations| ClippedErase { scoped_generations });
            if clip.as_ref().is_some_and(|clip| {
                !arm.deadline.acknowledged
                    || rotation.is_none_or(|r| ledger.cut_floor() < r.cut)
                    || clip
                        .scoped_generations
                        .iter()
                        .copied()
                        .ne(predecessor_generations(ledger, arm.to))
            }) || arm.receipt.is_some_and(|receipt| {
                clip.as_ref().is_none_or(|clip| {
                    clip.scoped_generations
                        .iter()
                        .any(|&key| !ledger.is_settled(key_name(identity, key)))
                }) || receipt.erase != arm.deadline.identity
                    || rotation.is_none_or(|r| {
                        receipt.rotation_cut != r.cut
                            || receipt.rotation_generation != r.generation
                    })
                    || !(receipt.rotation_cut < receipt.receipt_position
                        && receipt.receipt_position <= ledger.head())
            }) {
                return Err(EraseRestoreError::InvalidArm(at));
            }
            armed.insert(
                at,
                ArmedErase {
                    erase: arm.erase,
                    deadline: arm.deadline.restored_deadline(),
                    from: arm.from,
                    to: arm.to,
                    rotation,
                    clip,
                    receipt: arm.receipt,
                },
            );
        }
        let mut inherited = BTreeSet::new();
        if image.inherited.iter().any(|pending| {
            let origin = pending.op.origin;
            origin.database_id == identity
                || pending.op.bound > origin.position
                || !inherited.insert((origin.database_id, origin.position))
        }) {
            return Err(EraseRestoreError::InvalidInherited);
        }
        let disposal = image
            .disposal
            .map(|arm| {
                let source = arm.deadline.identity;
                let terminal = arm.terminal;
                let receipt = DisposalRecord {
                    plan: arm.plan,
                    database_id: identity,
                    position: arm.plan_record_position,
                    digest: arm.plan_record_digest,
                };
                if terminal.database_id != identity
                    || source.database_id != identity
                    || source.position != terminal.final_database_position
                    || source.digest != terminal.terminal_digest
                    || terminal.final_database_position != ledger.head()
                    || disposal_receipt(&receipt, terminal).is_none()
                    || !disposal_inventory_matches(ledger, receipt.plan())
                {
                    return Err(EraseRestoreError::InvalidDisposal);
                }
                Ok(ArmedDisposal {
                    receipt,
                    terminal,
                    deadline: arm.deadline.restored_deadline(),
                })
            })
            .transpose()?;
        Ok(Self {
            identity,
            current: image.current,
            profile: image.profile,
            armed,
            inherited: image.inherited,
            disposal,
        })
    }
}

//! Durable state of the one-way root authorization cut.

use std::collections::BTreeMap;

use rtdb_value::{error::{Anomaly, Result}, hash::Digest, names::CellName};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Register, RegisterKey};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Family {
    Issuance,
    Grants,
    Births,
    Publications,
    Revocations,
    RevocationFolds,
    Receipts,
    Staging,
    Pins,
    Tickets,
    HeldAnswers,
    Logs,
    Checkpoints,
    Backups,
    Ingress,
    Egress,
    Relays,
    Writers,
    Homes,
    Lifecycle,
}

impl Family {
    const ALL: [Self; 20] = [
        Self::Issuance, Self::Grants, Self::Births, Self::Publications, Self::Revocations,
        Self::RevocationFolds, Self::Receipts, Self::Staging, Self::Pins, Self::Tickets,
        Self::HeldAnswers, Self::Logs, Self::Checkpoints, Self::Backups, Self::Ingress,
        Self::Egress, Self::Relays, Self::Writers, Self::Homes, Self::Lifecycle,
    ];

    fn holder(self) -> bool {
        matches!(self, Self::Issuance | Self::Ingress | Self::Egress | Self::Relays | Self::Writers | Self::Homes | Self::Lifecycle)
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InventoryItem {
    pub family: Family,
    pub owner: Digest,
    pub resource: Digest,
    pub predecessor: Digest,
}

/// Authenticated complete scans include empty families. Each identity selects one immutable predecessor.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CutPlan {
    pub cell: CellName,
    pub successor: Uuid,
    pub complete_scans: BTreeMap<Family, Digest>,
    pub legacy: Vec<InventoryItem>,
    pub successor_owners: Vec<Digest>,
}

impl CutPlan {
    fn validate(&self, cell: &Cell) -> Result<()> {
        let address = |item: &InventoryItem| (item.family, item.owner, item.resource);
        if self.cell.as_str() != cell.as_str() || self.successor.is_nil()
            || !Family::ALL.iter().all(|family| self.complete_scans.get(family).is_some_and(nonzero))
            || !self.legacy.windows(2).all(|pair| address(&pair[0]) < address(&pair[1]))
            || self.legacy.iter().any(|item| !nonzero(&item.owner) || !nonzero(&item.resource) || !nonzero(&item.predecessor))
            || self.successor_owners.is_empty() || !self.successor_owners.windows(2).all(|pair| pair[0] < pair[1])
            || !self.successor_owners.iter().all(nonzero)
        {
            return Err(unavailable());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Disposition {
    Fenced(Digest),
    Retired(Digest),
    Imported(Digest),
    Quarantined(Digest),
}

impl Disposition {
    fn valid(self, family: Family) -> bool {
        match self {
            Self::Fenced(proof) => family.holder() && nonzero(&proof),
            Self::Retired(proof) => !family.holder() && !matches!(family, Family::Revocations | Family::RevocationFolds) && nonzero(&proof),
            Self::Imported(proof) | Self::Quarantined(proof) => !family.holder() && nonzero(&proof),
        }
    }
}

/// The corresponding authority has authenticated each disposition and the installed successor folds.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CutClosure {
    pub legacy: Vec<(InventoryItem, Disposition)>,
    pub installed: Vec<(Digest, Digest)>,
}

impl CutClosure {
    fn validate(&self, plan: &CutPlan) -> Result<()> {
        if !self.legacy.iter().map(|(item, _)| item).eq(plan.legacy.iter())
            || !self.legacy.iter().all(|(item, disposition)| disposition.valid(item.family))
            || !self.installed.iter().map(|(owner, _)| owner).eq(plan.successor_owners.iter())
            || !self.installed.iter().all(|(_, predecessor)| nonzero(predecessor))
        {
            return Err(unavailable());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
enum CutState {
    Closing { plan: CutPlan },
    Active { plan: CutPlan, closure: CutClosure },
}

/// The exact owning node can use the active incarnation only after opening its installed predecessor.
pub(super) struct ActiveAuthority {
    incarnation: Uuid,
}

impl ActiveAuthority {
    pub fn incarnation(&self) -> Uuid { self.incarnation }
}

impl ControlRecords {
    fn authority_cut(&self, cell: &Cell) -> Result<(Register<CutState>, RegisterKey)> {
        let family = ControlFamily::AuthorityCut;
        Ok((self.store().family(family.declaration()), family.key(cell.as_str(), &["current"])?))
    }

    pub(super) async fn begin_authority_cut(&self, cell: &Cell, plan: &CutPlan) -> Result<()> {
        plan.validate(cell)?;
        let (register, key) = self.authority_cut(cell)?;
        register.cas_update(&key, DEFAULT_CAS_BUDGET, |existing| match existing {
            None => Ok(Some(CutState::Closing { plan: plan.clone() })),
            Some(CutState::Closing { plan: current } | CutState::Active { plan: current, .. }) if current == plan => Ok(None),
            Some(_) => Err(unavailable()),
        }).await?.or_contended(&key)?;
        Ok(())
    }

    pub(super) async fn activate_authority_cut(&self, cell: &Cell, plan: &CutPlan, closure: &CutClosure) -> Result<()> {
        plan.validate(cell)?;
        closure.validate(plan)?;
        let (register, key) = self.authority_cut(cell)?;
        register.cas_update(&key, DEFAULT_CAS_BUDGET, |existing| match existing {
            Some(CutState::Closing { plan: current }) if current == plan => {
                Ok(Some(CutState::Active { plan: plan.clone(), closure: closure.clone() }))
            }
            Some(CutState::Active { plan: current, closure: evidence }) if current == plan && evidence == closure => Ok(None),
            _ => Err(unavailable()),
        }).await?.or_contended(&key)?;
        Ok(())
    }

    pub(super) async fn open_active_authority(
        &self, cell: &Cell, incarnation: Uuid, owner: Digest, restored_predecessor: Digest,
    ) -> Result<ActiveAuthority> {
        let (plan, closure) = self.active_authority_cut(cell).await?;
        if incarnation != plan.successor || closure.installed.binary_search(&(owner, restored_predecessor)).is_err() {
            return Err(unavailable());
        }
        Ok(ActiveAuthority { incarnation })
    }

    pub(crate) async fn require_active_authority_cut(&self, cell: &Cell) -> Result<()> {
        self.active_authority_cut(cell).await.map(drop)
    }

    pub(crate) async fn active_authority_incarnation(&self, cell: &Cell) -> Result<Uuid> {
        self.active_authority_cut(cell).await.map(|(plan, _)| plan.successor)
    }

    async fn active_authority_cut(&self, cell: &Cell) -> Result<(CutPlan, CutClosure)> {
        let (register, key) = self.authority_cut(cell)?;
        let Some(CutState::Active { plan, closure }) = register.read(&key).await?.map(|row| row.value) else {
            return Err(unavailable());
        };
        plan.validate(cell)?;
        closure.validate(&plan)?;
        Ok((plan, closure))
    }
}

fn nonzero(digest: &Digest) -> bool { *digest != [0; 32] }

fn unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::STORE, "The requested authority epoch is unavailable")
}

#[cfg(test)]
mod tests {
    use rtdb_store::register::RegisterStore;

    use super::*;

    #[test]
    fn terminal_rows_and_folds_can_only_be_imported_or_quarantined() {
        for family in [Family::Revocations, Family::RevocationFolds] {
            assert!(!Disposition::Retired([1; 32]).valid(family));
            assert!(!Disposition::Fenced([1; 32]).valid(family));
            assert!(Disposition::Imported([1; 32]).valid(family));
            assert!(Disposition::Quarantined([1; 32]).valid(family));
        }
    }

    #[tokio::test]
    async fn restart_requires_the_same_complete_cut_and_the_exact_installed_predecessor() {
        let store = RegisterStore::in_memory();
        let cell = Cell::new("home");
        let incarnation = Uuid::from_u128(42);
        let item = InventoryItem { family: Family::Writers, owner: [1; 32], resource: [2; 32], predecessor: [3; 32] };
        let plan = CutPlan {
            cell: CellName::try_from("home".to_owned()).unwrap(), successor: incarnation,
            complete_scans: Family::ALL.into_iter().map(|family| (family, [4; 32])).collect(),
            legacy: vec![item], successor_owners: vec![[5; 32]],
        };
        let closed = CutClosure { legacy: vec![(item, Disposition::Fenced([6; 32]))], installed: vec![([5; 32], [7; 32])] };

        let records = ControlRecords::on(store.clone());
        assert!(records.activate_authority_cut(&cell, &plan, &closed).await.is_err());
        assert!(records.open_active_authority(&cell, incarnation, [5; 32], [7; 32]).await.is_err());
        let mut partial = plan.clone();
        partial.complete_scans.remove(&Family::Backups);
        assert!(records.begin_authority_cut(&cell, &partial).await.is_err());
        records.begin_authority_cut(&cell, &plan).await.unwrap();

        let records = ControlRecords::on(store.clone());
        assert!(records.open_active_authority(&cell, incarnation, [5; 32], [7; 32]).await.is_err());
        let mut incomplete = closed.clone();
        incomplete.legacy[0].1 = Disposition::Imported([6; 32]);
        assert!(records.activate_authority_cut(&cell, &plan, &incomplete).await.is_err());
        incomplete.legacy.clear();
        assert!(records.activate_authority_cut(&cell, &plan, &incomplete).await.is_err());
        records.activate_authority_cut(&cell, &plan, &closed).await.unwrap();
        records.activate_authority_cut(&cell, &plan, &closed).await.unwrap();

        let records = ControlRecords::on(store);
        let active = records.open_active_authority(&cell, incarnation, [5; 32], [7; 32]).await.unwrap();
        assert_eq!(active.incarnation(), incarnation);
        assert!(records.open_active_authority(&cell, incarnation, [5; 32], [3; 32]).await.is_err());
        assert!(records.open_active_authority(&cell, Uuid::from_u128(41), [5; 32], [7; 32]).await.is_err());
        assert!(records.open_active_authority(&Cell::new("other"), incarnation, [5; 32], [7; 32]).await.is_err());
        let mut replacement = plan.clone();
        replacement.successor = Uuid::from_u128(43);
        assert!(records.begin_authority_cut(&cell, &replacement).await.is_err());
        assert!(records.activate_authority_cut(&cell, &replacement, &closed).await.is_err());
    }
}

//! Durable state of the one-way root authorization cut.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_store::register::{Attempts, RegisterNamespace, ScopeKind};
use rtdb_value::{error::{Anomaly, Result}, hash::Digest};
use rtdb_domain::names::CellName;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::{Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Register, RegisterKey, cut_step::{HeldCut, activating, beginning}, witness_step::{Disposed, Family, disposes}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_rule_step;

const SCAN_DOMAIN: &[u8] = b"rtdb.authz/authority-cut-scan/v1\0";
const GRANT_ROOT_OWNER_DOMAIN: &[u8] = b"rtdb.authz/authority-cut-owner/grant-roots/v1\0";
const EMPTY_PREDECESSOR_DOMAIN: &[u8] = b"rtdb.authz/authority-cut-predecessor/empty/v1\0";

impl Family {
    const ALL: [Self; 20] = [
        Self::Issuance, Self::Grants, Self::Births, Self::Publications, Self::Revocations,
        Self::RevocationFolds, Self::Receipts, Self::Staging, Self::Pins, Self::Tickets,
        Self::HeldAnswers, Self::Logs, Self::Checkpoints, Self::Backups, Self::Ingress,
        Self::Egress, Self::Relays, Self::Writers, Self::Homes, Self::Lifecycle,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Issuance => "issuance",
            Self::Grants => "grants",
            Self::Births => "births",
            Self::Publications => "publications",
            Self::Revocations => "revocations",
            Self::RevocationFolds => "revocation-folds",
            Self::Receipts => "receipts",
            Self::Staging => "staging",
            Self::Pins => "pins",
            Self::Tickets => "tickets",
            Self::HeldAnswers => "held-answers",
            Self::Logs => "logs",
            Self::Checkpoints => "checkpoints",
            Self::Backups => "backups",
            Self::Ingress => "ingress",
            Self::Egress => "egress",
            Self::Relays => "relays",
            Self::Writers => "writers",
            Self::Homes => "homes",
            Self::Lifecycle => "lifecycle",
        }
    }

    /// The Control register families whose authenticated emptiness proves this family holds no legacy item.
    /// Data-host resources, ordered folds and serving holders exist only under a routed birth or a published grant
    /// root, so their evidence is those Control registers. A pool signer provisioned before the first Control start
    /// is issuance material with no use: nothing it signs can reach a database before a routed birth.
    fn evidence(self) -> &'static [ControlFamily] {
        use ControlFamily as C;
        const BORN: &[ControlFamily] = &[C::Route, C::NameBinding, C::GenesisDatabase];
        match self {
            Self::Issuance => &[C::GrantRoots, C::Route, C::NameBinding],
            Self::Grants => &[C::GrantRoots, C::FounderAuthority, C::FounderTrust],
            Self::Births => &[C::GenesisDatabase, C::Name, C::NameBinding, C::NameIndex, C::RouteName],
            Self::Publications => &[C::ForkDisposition],
            Self::Revocations => &[C::TerminalPrincipalRevocation],
            Self::Receipts => &[
                C::Receipt, C::ReceiptWatermark, C::ReceiptSweep, C::PrincipalReceiptBirth,
                C::PrincipalReceiptBirthFloor, C::LifecycleRetry,
            ],
            Self::RevocationFolds | Self::Staging | Self::Pins | Self::Tickets | Self::HeldAnswers | Self::Logs
            | Self::Checkpoints | Self::Backups => BORN,
            Self::Ingress | Self::Egress | Self::Relays => &[C::GrantRoots, C::Route, C::NameBinding],
            Self::Writers | Self::Homes => &[C::Route, C::RoutePoolReference, C::Quarantine],
            Self::Lifecycle => &[
                C::RouteJournal, C::RoutePoolClosure, C::RoutePoolDrain, C::PoolSegmentHold, C::DropEvidence, C::TerminalSealEvidence,
                C::QuarantineEvidence, C::ParkedSeal, C::FenceEnrollment, C::FenceLineage, C::FenceInstallation,
                C::FenceRebuild,
            ],
        }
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
        let named = self.cell.as_str() == cell.as_str() && !self.successor.is_nil();
        let unscanned = !Family::ALL.iter().all(|family| self.complete_scans.get(family).is_some_and(nonzero));
        let address = |item: &InventoryItem| (item.family, item.owner, item.resource);
        let valid = cut_rule_step::plan_stands(
            named, unscanned,
            self.legacy.is_sorted_by(|left, right| address(left) < address(right)),
            self.legacy.iter().all(|item| cut_rule_step::complete_item(&item.owner, &item.resource, &item.predecessor)),
            self.successor_owners.len(),
            self.successor_owners.is_sorted_by(|left, right| left < right),
            self.successor_owners.iter().all(nonzero),
        );
        if valid { Ok(()) } else { Err(unavailable()) }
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
        let (how, proof) = match self {
            Self::Fenced(proof) => (Disposed::Fenced, proof),
            Self::Retired(proof) => (Disposed::Retired, proof),
            Self::Imported(proof) | Self::Quarantined(proof) => (Disposed::CarriedOn, proof),
        };
        disposes(how, family, nonzero(&proof))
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
        let complete = cut_rule_step::closure_stands(
            self.legacy.iter().map(|(item, _)| item).eq(plan.legacy.iter()),
            self.legacy.iter().all(|(item, disposition)| disposition.valid(item.family)),
            self.installed.iter().map(|(owner, _)| owner).eq(plan.successor_owners.iter()),
            self.installed.iter().all(|(_, predecessor)| nonzero(predecessor)),
        );
        if complete { Ok(()) } else { Err(unavailable()) }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
enum CutState {
    Closing { plan: CutPlan },
    Active { plan: CutPlan, closure: CutClosure },
}

impl CutState {
    /// This cut, compared with the plan and the closure of a caller.
    fn compared(&self, plan: &CutPlan, closure: Option<&CutClosure>) -> HeldCut {
        match self {
            Self::Closing { plan: held } => HeldCut::Closing { same_plan: held == plan },
            Self::Active { plan: held, closure: evidence } => {
                HeldCut::Active { same_plan: held == plan, same_closure: closure == Some(evidence) }
            }
        }
    }
}

/// Control's answer to opening the cell's authority epoch at start.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthorityEpoch {
    /// The cut is active under this successor incarnation.
    Active(Uuid),
    /// The cell holds legacy authority and no closed cut; it stays closed until its owners settle the inventory.
    LegacyClosed,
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
        register.exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |held| {
            beginning(held.map(|cut| cut.compared(plan, None)), unavailable()).map(|()| CutState::Closing { plan: plan.clone() })
        }).await?.into_update(&key)?.or_contended(&key)?;
        Ok(())
    }

    pub(super) async fn activate_authority_cut(&self, cell: &Cell, plan: &CutPlan, closure: &CutClosure) -> Result<()> {
        plan.validate(cell)?;
        closure.validate(plan)?;
        let (register, key) = self.authority_cut(cell)?;
        register.exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |held| {
            activating(held.map(|cut| cut.compared(plan, Some(closure))), unavailable())
                .map(|()| CutState::Active { plan: plan.clone(), closure: closure.clone() })
        }).await?.into_update(&key)?.or_contended(&key)?;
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

    /// Opens the cell's authority epoch at Control start.
    /// A cell whose two complete scans find no authority record in any family begins and activates its first cut
    /// in one owner step, with the grant-root stream as its successor owner installed on an empty predecessor.
    /// A crash after the durable fresh plan completes that same plan. Any other cell stays closed.
    pub async fn open_authority_epoch(&self, cell: &Cell) -> Result<AuthorityEpoch> {
        let (register, key) = self.authority_cut(cell)?;
        for _ in 0..2 {
            match register.read(&key).await?.map(|row| row.value) {
                Some(CutState::Active { plan, closure }) => {
                    plan.validate(cell)?;
                    closure.validate(&plan)?;
                    return Ok(AuthorityEpoch::Active(plan.successor));
                }
                Some(CutState::Closing { plan }) => {
                    let Some(closure) = fresh_closure(cell, &plan) else { return Ok(AuthorityEpoch::LegacyClosed) };
                    return self.activate_fresh(cell, &plan, &closure).await;
                }
                None => {
                    let Some(plan) = self.fresh_plan(cell).await? else { return Ok(AuthorityEpoch::LegacyClosed) };
                    if self.begin_authority_cut(cell, &plan).await.is_ok() {
                        let closure = fresh_closure(cell, &plan).ok_or_else(unavailable)?;
                        return self.activate_fresh(cell, &plan, &closure).await;
                    }
                }
            }
        }
        Err(unavailable())
    }

    /// The successor grant-root stream installs its empty predecessor under the plan's incarnation before activation.
    async fn activate_fresh(&self, cell: &Cell, plan: &CutPlan, closure: &CutClosure) -> Result<AuthorityEpoch> {
        crate::grant_roots::GrantRootRegisters::new(self.store()).install_epoch(cell, plan.successor).await?;
        self.activate_authority_cut(cell, plan, closure).await?;
        Ok(AuthorityEpoch::Active(plan.successor))
    }

    /// The fresh plan when two complete scans of every family's evidence find no record.
    async fn fresh_plan(&self, cell: &Cell) -> Result<Option<CutPlan>> {
        for _ in 0..2 {
            if !self.scan_authority_records(cell).await?.is_empty() {
                return Ok(None);
            }
        }
        Ok(Some(CutPlan {
            cell: CellName::try_from(cell.as_str().to_owned())?,
            successor: Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()),
            complete_scans: Family::ALL.into_iter().map(|family| (family, empty_scan(cell, family))).collect(),
            legacy: Vec::new(),
            successor_owners: vec![grant_root_owner(cell)],
        }))
    }

    /// Every key of an evidence family, across the cell scope and every pool scope.
    async fn scan_authority_records(&self, cell: &Cell) -> Result<BTreeSet<String>> {
        let families: BTreeSet<ControlFamily> =
            Family::ALL.into_iter().flat_map(|family| family.evidence().iter().copied()).collect();
        let mut found = BTreeSet::new();
        let pool_keys = self.store().list_all(&format!("{}/{}/", RegisterNamespace::ROOT, ScopeKind::Pool)).await?;
        for family in families {
            let declaration = family.declaration();
            match declaration.scope_kind() {
                ScopeKind::Cell => {
                    let prefix = declaration.prefix(cell.as_str(), &[])?;
                    found.extend(self.store().list_all(prefix.as_str()).await?);
                }
                ScopeKind::Pool => {
                    let (head, tail) = RegisterNamespace::Family(declaration).path_parts();
                    let tail = tail.trim_start_matches('/');
                    found.extend(pool_keys.iter().filter(|key| in_pool_family(key, &head, tail)).cloned());
                }
                ScopeKind::Domain => return Err(unavailable()),
            }
        }
        Ok(found)
    }

    pub async fn require_active_authority_cut(&self, cell: &Cell) -> Result<()> {
        self.active_authority_cut(cell).await.map(drop)
    }

    pub async fn active_authority_incarnation(&self, cell: &Cell) -> Result<Uuid> {
        self.active_authority_cut(cell).await.map(|(plan, _)| plan.successor)
    }

    #[cfg(test)]
    pub(super) async fn rotate_authority_incarnation_for_test(&self, cell: &Cell, next: Uuid) -> Result<()> {
        let (register, key) = self.authority_cut(cell)?;
        let Some(current) = register.read_identified(&key).await? else {
            return Err(unavailable());
        };
        let CutState::Active { mut plan, closure } = current.value.clone() else {
            return Err(unavailable());
        };
        plan.successor = next;
        let mut prepared = register.prepare_replace(&current, &CutState::Active { plan, closure })?;
        match register.send(&mut prepared).await? {
            super::SendOutcome::Applied(_) => Ok(()),
            _ => Err(unavailable()),
        }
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

/// The closure of a fresh plan: no legacy item and the grant-root stream installed on its empty predecessor.
fn fresh_closure(cell: &Cell, plan: &CutPlan) -> Option<CutClosure> {
    let owner = grant_root_owner(cell);
    let fresh = cut_rule_step::can_bootstrap(
        plan.legacy.len(),
        plan.successor_owners == [owner],
        Family::ALL.iter().all(|family| plan.complete_scans.get(family) == Some(&empty_scan(cell, *family))),
    );
    fresh.then(|| CutClosure { legacy: Vec::new(), installed: vec![(owner, empty_predecessor(cell))] })
}

/// Commits the family and the exact Control namespaces whose complete scans were empty.
fn empty_scan(cell: &Cell, family: Family) -> Digest {
    let mut digest = framed(SCAN_DOMAIN, cell);
    frame(&mut digest, family.name().as_bytes());
    digest.update((family.evidence().len() as u64).to_be_bytes());
    for evidence in family.evidence() {
        let (head, tail) = RegisterNamespace::Family(evidence.declaration()).path_parts();
        frame(&mut digest, head.as_bytes());
        frame(&mut digest, tail.as_bytes());
        digest.update(0_u64.to_be_bytes());
    }
    digest.finalize().into()
}

/// The cell's grant-root stream, the successor owner whose incarnation every data host observes.
pub(crate) fn grant_root_owner(cell: &Cell) -> Digest { framed(GRANT_ROOT_OWNER_DOMAIN, cell).finalize().into() }

fn empty_predecessor(cell: &Cell) -> Digest { framed(EMPTY_PREDECESSOR_DOMAIN, cell).finalize().into() }

fn framed(domain: &[u8], cell: &Cell) -> Sha256 {
    let mut digest = Sha256::new();
    digest.update(domain);
    frame(&mut digest, cell.as_str().as_bytes());
    digest
}

fn frame(digest: &mut Sha256, bytes: &[u8]) {
    digest.update((bytes.len() as u64).to_be_bytes());
    digest.update(bytes);
}

fn nonzero(digest: &Digest) -> bool { cut_rule_step::any_set(digest) }

/// Whether `key` lies in the family `tail` of some scope under `head`.
fn in_pool_family(key: &str, head: &str, tail: &str) -> bool {
    let key = key.as_bytes();
    cut_rule_step::stands_at(key, 0, head.as_bytes())
        && cut_rule_step::holds_family(key, cut_rule_step::next_separator(key, head.len()), tail.as_bytes())
}

fn unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::STORE, "The requested authority epoch is unavailable")
}

#[cfg(test)]
mod tests {
    use rtdb_store::register::RegisterStore;

    use super::*;

    #[test]
    fn only_a_proved_fence_releases_a_holder_and_only_ordinary_records_retire() {
        for family in Family::ALL {
            let holder = matches!(family, Family::Issuance | Family::Ingress | Family::Egress | Family::Relays
                | Family::Writers | Family::Homes | Family::Lifecycle);
            let terminal = matches!(family, Family::Revocations | Family::RevocationFolds);
            assert_eq!(Disposition::Fenced([1; 32]).valid(family), holder);
            assert_eq!(Disposition::Retired([1; 32]).valid(family), !holder && !terminal);
            assert_eq!(Disposition::Imported([1; 32]).valid(family), !holder);
            assert_eq!(Disposition::Quarantined([1; 32]).valid(family), !holder);
            assert!(!Disposition::Fenced([0; 32]).valid(family));
            assert!(!Disposition::Retired([0; 32]).valid(family));
            assert!(!Disposition::Imported([0; 32]).valid(family));
            assert!(!Disposition::Quarantined([0; 32]).valid(family));
        }
    }

    #[test]
    fn terminal_rows_and_folds_can_only_be_imported_or_quarantined() {
        for family in [Family::Revocations, Family::RevocationFolds] {
            assert!(!Disposition::Retired([1; 32]).valid(family));
            assert!(!Disposition::Fenced([1; 32]).valid(family));
            assert!(Disposition::Imported([1; 32]).valid(family));
            assert!(Disposition::Quarantined([1; 32]).valid(family));
        }
    }

    async fn seed(store: &RegisterStore, family: ControlFamily, scope: &str) {
        let register = store.family::<u32>(family.declaration());
        assert!(register.create(&register.key(scope, &["seeded"]).unwrap(), &1).await.unwrap().applied().is_some());
    }

    #[tokio::test]
    async fn a_fresh_cell_activates_its_first_cut_once_and_reopens_the_same_incarnation() {
        let store = RegisterStore::in_memory();
        let cell = Cell::new("home");
        seed(&store, ControlFamily::Member, "data").await;
        seed(&store, ControlFamily::PoolSigner, "data").await;
        let records = ControlRecords::on(store.clone());
        let AuthorityEpoch::Active(incarnation) = records.open_authority_epoch(&cell).await.unwrap() else {
            panic!("a cell with only membership and provisioned signer records is fresh");
        };
        records.require_active_authority_cut(&cell).await.unwrap();
        assert_eq!(records.active_authority_incarnation(&cell).await.unwrap(), incarnation);
        records.open_active_authority(&cell, incarnation, grant_root_owner(&cell), empty_predecessor(&cell)).await.unwrap();
        let stream = crate::grant_roots::GrantRootRegisters::new(&store).current(&cell).await.unwrap().unwrap().value;
        assert_eq!((stream.incarnation, stream.roots.version()), (incarnation, 0));

        seed(&store, ControlFamily::GrantRoots, "home").await;
        let restarted = ControlRecords::on(store);
        assert_eq!(restarted.open_authority_epoch(&cell).await.unwrap(), AuthorityEpoch::Active(incarnation));
        assert!(restarted.open_authority_epoch(&Cell::new("other")).await.is_ok_and(|epoch| epoch != AuthorityEpoch::Active(incarnation)));
    }

    #[tokio::test]
    async fn a_cell_holding_legacy_authority_stays_closed() {
        let cell = Cell::new("home");
        for (family, scope) in [
            (ControlFamily::NameBinding, "home"),
            (ControlFamily::Receipt, "data"),
            (ControlFamily::TerminalPrincipalRevocation, "home"),
            (ControlFamily::GrantRoots, "home"),
            (ControlFamily::Route, "home"),
        ] {
            let store = RegisterStore::in_memory();
            seed(&store, family, scope).await;
            let records = ControlRecords::on(store);
            assert_eq!(records.open_authority_epoch(&cell).await.unwrap(), AuthorityEpoch::LegacyClosed, "{family:?}");
            assert!(records.require_active_authority_cut(&cell).await.is_err());
        }
    }

    #[tokio::test]
    async fn a_durable_fresh_plan_completes_after_a_crash_and_any_other_plan_stays_closing() {
        let cell = Cell::new("home");
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let plan = records.fresh_plan(&cell).await.unwrap().unwrap();
        records.begin_authority_cut(&cell, &plan).await.unwrap();
        seed(&store, ControlFamily::GrantRoots, "home").await;
        assert_eq!(ControlRecords::on(store).open_authority_epoch(&cell).await.unwrap(), AuthorityEpoch::Active(plan.successor));

        let mut legacy = plan.clone();
        legacy.legacy = vec![InventoryItem { family: Family::Writers, owner: [1; 32], resource: [2; 32], predecessor: [3; 32] }];
        let mut foreign_owner = plan.clone();
        foreign_owner.successor_owners = vec![[9; 32]];
        let mut unscanned = plan;
        unscanned.complete_scans.insert(Family::Backups, [9; 32]);
        for closing in [legacy, foreign_owner, unscanned] {
            let records = ControlRecords::on(RegisterStore::in_memory());
            records.begin_authority_cut(&cell, &closing).await.unwrap();
            assert_eq!(records.open_authority_epoch(&cell).await.unwrap(), AuthorityEpoch::LegacyClosed);
            assert!(records.require_active_authority_cut(&cell).await.is_err());
        }
    }

    #[tokio::test]
    async fn a_cut_needs_one_predecessor_per_address_and_a_nonempty_ordered_roster() {
        let cell = Cell::new("home");
        let records = ControlRecords::on(RegisterStore::in_memory());
        let mut plan = records.fresh_plan(&cell).await.unwrap().unwrap();
        let item = InventoryItem { family: Family::Writers, owner: [1; 32], resource: [2; 32], predecessor: [3; 32] };
        let later = InventoryItem { resource: [3; 32], ..item };
        plan.legacy = vec![item, later];
        plan.successor_owners = vec![[1; 32], [2; 32]];
        assert!(plan.validate(&cell).is_ok());
        for rows in [
            vec![item, InventoryItem { predecessor: [4; 32], ..item }],
            vec![later, item],
            vec![InventoryItem { predecessor: [0; 32], ..item }],
            vec![InventoryItem { resource: [0; 32], ..item }],
            vec![InventoryItem { owner: [0; 32], ..item }],
        ] {
            assert!(CutPlan { legacy: rows, ..plan.clone() }.validate(&cell).is_err());
        }
        for owners in [vec![], vec![[0; 32]], vec![[1; 32], [1; 32]], vec![[2; 32], [1; 32]]] {
            assert!(CutPlan { successor_owners: owners, ..plan.clone() }.validate(&cell).is_err());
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
        for installed in [vec![], vec![([8; 32], [7; 32])], vec![([5; 32], [0; 32])]] {
            let incomplete = CutClosure { installed, ..closed.clone() };
            assert!(records.activate_authority_cut(&cell, &plan, &incomplete).await.is_err());
        }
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

//! Cell Control's permanent trust facts, keyed by authenticated Submit principal.

use std::{collections::{BTreeMap, BTreeSet}, future::{Future, ready}, num::NonZeroUsize, sync::Arc};

use parking_lot::Mutex;
use rtdb_blob::{ChildCursor, ChildRequest, ChildTail};
use rtdb_value::{
    error::{Anomaly, Result}, hash::Digest, ordered_hex::hex_bytes,
};
use rtdb_domain::{
    principal_revocation::{PrincipalRevocations, TerminalPrincipalRevocation},
};
use uuid::Uuid;

use rtdb_store::register::Ruling;
use super::bounds_step::{LostRevocation, seeing};
use super::{
    Cell, ControlFamily, ControlRecords, Register, RegisterKey, RegisterPrefix, SendOutcome,
    WriteSettlement,
};

#[path = "revocations_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod revocations_step;
use revocations_step::Found;

#[allow(clippy::unwrap_used, reason = "The compiler evaluates it, so a zero page does not build.")]
const PAGE_LIMIT: NonZeroUsize = NonZeroUsize::new(1_000).unwrap();

/// Passive observations held by one register assembly, separately for each cell.
#[derive(Default)]
pub(crate) struct AcceptedRevocations {
    cells: Mutex<BTreeMap<String, Arc<AcceptedCell>>>,
}

type AcceptedCell = tokio::sync::Mutex<Option<Arc<PrincipalRevocations>>>;

impl AcceptedRevocations {
    fn cell(&self, name: &str) -> Arc<AcceptedCell> {
        Arc::clone(self.cells.lock().entry(name.to_owned()).or_default())
    }

    async fn accept(&self, observed: PrincipalRevocations) -> Result<Arc<PrincipalRevocations>> {
        let cell = self.cell(observed.cell());
        let mut held = cell.lock().await;
        if let Some(accepted) = held.as_ref() {
            match seeing(observed.covers(accepted), accepted.rows().len() == observed.rows().len()) {
                Ruling::Refuse(LostRevocation) => return Err(unavailable("The terminal revocation snapshot lost an accepted row")),
                Ruling::Keep => return Ok(Arc::clone(accepted)),
                Ruling::Write(()) => {}
            }
        }
        let observed = Arc::new(observed);
        *held = Some(Arc::clone(&observed));
        Ok(observed)
    }

    async fn claim<T>(&self, based_on: &PrincipalRevocations, use_current: impl FnOnce(&PrincipalRevocations) -> Result<T>) -> Result<T> {
        self.order(based_on, |current| Ok(ready(use_current(current)))).await
    }

    async fn order<T, F: Future<Output = Result<T>>>(
        &self, based_on: &PrincipalRevocations, use_current: impl FnOnce(&PrincipalRevocations) -> Result<F>,
    ) -> Result<T> {
        let cell = self.cell(based_on.cell());
        let held = cell.lock().await;
        let current = held.as_ref()
            .filter(|accepted| accepted.covers(based_on))
            .ok_or_else(|| unavailable("Terminal revocations cannot support this use"))?;
        let outcome = use_current(current)?.await;
        drop(held);
        outcome
    }
}

impl ControlRecords {
    fn revocations(&self) -> Register<TerminalPrincipalRevocation> {
        self.store().family(ControlFamily::TerminalPrincipalRevocation.declaration())
    }

    pub async fn revoke_principal(&self, cell: &Cell, principal: Digest) -> Result<TerminalPrincipalRevocation> {
        let register = self.revocations();
        let key = revocation_key(cell, principal)?;
        let proposed = TerminalPrincipalRevocation::new(cell.as_str().to_owned(), principal, Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()))?;
        let mut prepared = register.prepare_create(&key, &proposed)?;
        match register.send(&mut prepared).await? {
            SendOutcome::Applied(_) => Ok(proposed),
            SendOutcome::NotApplied => read_revocation(&register, cell, &key).await,
            SendOutcome::Unknown => {
                let row = revocations_step::settled_row(found(register.settle(&prepared).await)).ok_or_else(|| Anomaly::from_code(
                    rtdb_store::errors::OUTCOME_UNKNOWN,
                    format!("{key} terminal principal revocation outcome is unsettled"),
                ))?;
                verify_revocation_row(cell, &key, row)
            }
        }
    }

    /// Two complete strong scans of the create-only prefix agree at the boundary between the scans.
    /// The immutable rows may be read after that boundary.
    pub async fn terminal_principal_revocations(&self, cell: &Cell) -> Result<Arc<PrincipalRevocations>> {
        tokio::time::timeout(crate::timing::ACT_TIMEOUT, async {
            let register = self.revocations();
            let prefix = register.prefix(cell.as_str(), &[])?;
            let keys = scan(&register, &prefix).await?;
            if keys != scan(&register, &prefix).await? {
                return Err(unavailable("Terminal revocations changed during the scan"));
            }
            let mut rows = PrincipalRevocations::empty(cell.as_str().to_owned());
            for key in keys {
                tokio::task::consume_budget().await;
                rows.observe(read_revocation(&register, cell, &key).await?)?;
            }
            self.revocation_observations.accept(rows).await
        }).await.map_err(|_| unavailable("The terminal revocation snapshot exceeded its deadline"))?
    }

    pub async fn claim_with_terminal_revocations<T>(
        &self, cell: &Cell, use_current: impl FnOnce(&PrincipalRevocations) -> Result<T>,
    ) -> Result<T> {
        let observed = self.terminal_principal_revocations(cell).await?;
        tokio::time::timeout(crate::timing::ACT_TIMEOUT, self.revocation_observations.claim(&observed, use_current))
            .await.map_err(|_| unavailable("The terminal revocation claim exceeded its deadline"))?
    }

    /// Orders a private owner effect against the same cell's locally accepted revocations.
    pub async fn order_with_terminal_revocations<T, F: Future<Output = Result<T>>>(
        &self, cell: &Cell, use_current: impl FnOnce(&PrincipalRevocations) -> Result<F>,
    ) -> Result<T> {
        tokio::time::timeout(crate::timing::ACT_TIMEOUT, async {
            let observed = self.terminal_principal_revocations(cell).await?;
            self.revocation_observations.order(&observed, use_current).await
        }).await.map_err(|_| unavailable("The terminal revocation order exceeded its deadline"))?
    }

    /// Claims the current terminal observation for this exact, already authenticated application actor.
    pub async fn require_current_actor(&self, cell: &Cell, actor: &rtdb_domain::tenant::TenantSelector) -> Result<()> {
        let realm = rtdb_domain::names::CellName::try_from(cell.as_str().to_owned())?;
        let denied = || Anomaly::from_code(crate::errors::ACCESS_DENIED, "The installation authority is unavailable");
        let principal = actor.actor_key(&realm).map(|key| rtdb_trust::actor::terminal_revocation(&key));
        if !revocations_step::may_act(principal.is_some(), false) { return Err(denied()); }
        self.claim_with_terminal_revocations(cell, |snapshot| {
            let revoked = principal.is_some_and(|principal| snapshot.get(&principal).is_some());
            if revocations_step::may_act(principal.is_some(), revoked) { Ok(()) } else { Err(denied()) }
        }).await
    }
}

/// A settlement that could not be read settles nothing.
fn found(settlement: Result<WriteSettlement<TerminalPrincipalRevocation>>) -> Found<TerminalPrincipalRevocation> {
    match settlement {
        Ok(WriteSettlement::Applied(current)) => Found::Own(current.value),
        Ok(WriteSettlement::NotApplied(existing)) => Found::Other(existing.map(|existing| existing.value)),
        Ok(WriteSettlement::Pending(_) | WriteSettlement::Unknown(_)) | Err(_) => Found::Open,
    }
}

async fn scan(
    register: &Register<TerminalPrincipalRevocation>, prefix: &RegisterPrefix,
) -> Result<BTreeSet<RegisterKey>> {
    let mut keys = BTreeSet::new();
    let mut walk = rtdb_blob::ListingWalk::begin();
    let stuck = || unavailable("The terminal revocation scan has no advancing continuation");
    let mut cursor = None;
    loop {
        tokio::task::consume_budget().await;
        let page = register.list_children(prefix, ChildRequest { limit: PAGE_LIMIT, cursor }).await
            .map_err(|error| unavailable(format!("Cannot list terminal revocations: {error}")))?;
        if !revocations_step::complete_page(page.unreadable, page.missing_names, page.child_prefixes.len()) {
            return Err(unavailable("The terminal revocation prefix has incomplete or invalid coverage"));
        }
        keys = take_page(keys, page.keys)?;
        cursor = match page.tail {
            ChildTail::End => return Ok(keys),
            ChildTail::More(ChildCursor::Provider(token)) => {
                walk.advance(Some(token.clone()), None).map_err(|_| stuck())?;
                Some(ChildCursor::Provider(token))
            }
            ChildTail::More(cursor @ ChildCursor::Local(_)) => Some(cursor),
            ChildTail::Unknown => return Err(stuck()),
        };
    }
}

fn take_page(mut keys: BTreeSet<RegisterKey>, page: Vec<RegisterKey>) -> Result<BTreeSet<RegisterKey>> {
    let prior = keys.len();
    let supplied = page.len();
    keys.extend(page);
    if !revocations_step::distinct_page(prior, supplied, keys.len()) {
        return Err(unavailable("The terminal revocation scan repeated a key"));
    }
    Ok(keys)
}

fn verify_revocation_row(
    cell: &Cell,
    key: &RegisterKey,
    row: TerminalPrincipalRevocation,
) -> Result<TerminalPrincipalRevocation> {
    let identified = revocations_step::identified_row(row.revocation_id().as_u128(), row.cell() == cell.as_str(), row);
    if let Some(row) = identified && revocation_key(cell, row.principal())? == *key {
        return Ok(row);
    }
    Err(unavailable("A terminal revocation disagrees with its authenticated cell or key"))
}

async fn read_revocation(
    register: &Register<TerminalPrincipalRevocation>, cell: &Cell, key: &RegisterKey,
) -> Result<TerminalPrincipalRevocation> {
    let row = register.read(key).await
        .map_err(|error| unavailable(format!("Cannot verify a terminal revocation: {error}")))?
        .ok_or_else(|| unavailable("An observed terminal revocation disappeared"))?.value;
    verify_revocation_row(cell, key, row)
}

#[async_trait::async_trait]
impl rtdb_writer::PrincipalRevocationReader for ControlRecords {
    async fn read_principal_revocations(&self, cell: &Cell) -> Result<Arc<PrincipalRevocations>> {
        self.terminal_principal_revocations(cell).await
    }
}

fn revocation_key(cell: &Cell, principal: Digest) -> Result<RegisterKey> {
    ControlFamily::TerminalPrincipalRevocation.key(cell.as_str(), &[&hex_bytes(&principal)])
}

fn unavailable(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::STORE, message)
}

#[cfg(test)]
mod tests {
    use rtdb_blob::{StorageRoot, faulty::Faulty, memory::MemoryBlobStore};
    use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};
    use rtdb_store::register::RegisterStore;

    use super::*;

    #[test]
    fn a_repeated_key_invalidates_the_page_and_its_accumulated_prefix() {
        let cell = Cell::new("cell-one");
        let a = revocation_key(&cell, [1; 32]).unwrap();
        let b = revocation_key(&cell, [2; 32]).unwrap();
        let keys = take_page(BTreeSet::new(), vec![a.clone()]).unwrap();
        assert!(take_page(keys.clone(), vec![b.clone(), a]).is_err());
        assert!(take_page(keys.clone(), vec![b.clone(), b.clone()]).is_err());
        assert_eq!(take_page(keys, vec![b]).unwrap().len(), 2);
        assert!(!revocations_step::distinct_page(usize::MAX, 1, 0));
    }

    #[test]
    fn a_settlement_answers_only_with_the_observed_winner() {
        assert_eq!(revocations_step::settled_row(Found::Own(3)), Some(3));
        assert_eq!(revocations_step::settled_row(Found::Other(Some(7))), Some(7));
        assert_eq!(revocations_step::settled_row::<u8>(Found::Other(None)), None);
        assert_eq!(revocations_step::settled_row::<u8>(Found::Open), None);
    }

    #[test]
    fn no_partial_listing_or_foreign_row_certifies_a_terminal_observation() {
        assert!(revocations_step::complete_page(0, false, 0));
        assert!(!revocations_step::complete_page(1, false, 0));
        assert!(!revocations_step::complete_page(0, true, 0));
        assert!(!revocations_step::complete_page(0, false, 1));
        assert_eq!(revocations_step::identified_row(0, true, 7), None);
        assert_eq!(revocations_step::identified_row(1, false, 7), None);
        assert_eq!(revocations_step::identified_row(u128::MAX, true, 7), Some(7));
    }

    fn delayed_snapshot(faults: &[(&str, Occurrence)]) -> (ControlRecords, DeterministicEffects) {
        let plan = faults.iter().fold(FaultPlan::empty(), |plan, &(operation, occurrence)| {
            plan.with_call_rule(CallRule {
                process: None,
                domain: "blob".into(),
                operation: Some(operation.into()),
                detail: None,
                occurrence,
                fault: CallFault::Delay(crate::timing::ACT_TIMEOUT * 2 / 3),
            })
        });
        let effects = DeterministicEffects::new(Seed(1), plan).unwrap();
        let (opened, _) = MemoryBlobStore::new("terminal-trust")
            .open_decorated(&StorageRoot::root(), |inner| {
                Arc::new(Faulty::new(inner, effects.consultation(), ProcessIdentity::new("control")))
            }).unwrap();
        (ControlRecords::on(RegisterStore::new(opened.registers)), effects)
    }

    #[test]
    fn one_deadline_covers_both_complete_scans_even_for_an_empty_prefix() {
        let (control, effects) = delayed_snapshot(&[("list_children", Occurrence::Every)]);
        effects.block_on(async {
            let error = control.terminal_principal_revocations(&Cell::new("cell-one")).await.unwrap_err();
            assert_eq!(error.code, rtdb_store::errors::STORE);
        });
    }

    #[test]
    fn row_verification_cannot_use_a_fresh_deadline_after_the_two_scans() {
        let (control, effects) = delayed_snapshot(&[("list_children", Occurrence::At(0)), ("get_tagged", Occurrence::At(0))]);
        effects.block_on(async {
            let cell = Cell::new("cell-one");
            let row = control.revoke_principal(&cell, [1; 32]).await.unwrap();
            let error = control.terminal_principal_revocations(&cell).await.unwrap_err();
            assert_eq!(error.code, rtdb_store::errors::STORE);
            assert!(control.terminal_principal_revocations(&cell).await.unwrap().rows().eq([&row]));
        });
    }

    #[test]
    fn a_create_between_scans_makes_the_snapshot_unavailable_until_it_is_observed() {
        let (control, effects) = delayed_snapshot(&[("list_children", Occurrence::At(1))]);
        effects.block_on(async {
            let cell = Cell::new("cell-one");
            let create = async {
                tokio::time::sleep(crate::timing::ACT_TIMEOUT / 3).await;
                control.revoke_principal(&cell, [1; 32]).await.unwrap()
            };
            let (observed, row) = tokio::join!(control.terminal_principal_revocations(&cell), create);
            assert_eq!(observed.unwrap_err().code, rtdb_store::errors::STORE);
            assert!(control.terminal_principal_revocations(&cell).await.unwrap().rows().eq([&row]));
        });
    }

    #[tokio::test]
    async fn concurrent_revocation_retries_return_one_identity_and_the_snapshot_is_cell_scoped() {
        let control = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let cell = Cell::new("cell-one");
        let other = Cell::new("cell-two");
        assert!(control.terminal_principal_revocations(&cell).await.unwrap().is_empty());

        let (first, retry) = tokio::join!(control.revoke_principal(&cell, [2; 32]), control.revoke_principal(&cell, [2; 32]));
        let first = first.unwrap();
        assert_eq!(first, retry.unwrap());
        assert!(!first.revocation_id().is_nil());
        let earlier = control.revoke_principal(&cell, [1; 32]).await.unwrap();
        let separate = control.revoke_principal(&other, [2; 32]).await.unwrap();
        assert!(control.terminal_principal_revocations(&cell).await.unwrap().rows().eq([&earlier, &first]));
        assert!(control.terminal_principal_revocations(&other).await.unwrap().rows().eq([&separate]));
    }

    #[tokio::test]
    async fn delayed_or_conflicting_terminal_snapshots_cannot_replace_the_latest_observation() {
        let cell = "cell-one";
        let snapshot = |rows: &[(u8, u128)]| {
            let mut observed = PrincipalRevocations::empty(cell.into());
            for &(principal, id) in rows {
                observed.observe(TerminalPrincipalRevocation::new(cell.into(), [principal; 32], Uuid::from_u128(id)).unwrap())
                    .unwrap();
            }
            observed
        };
        let snapshots = AcceptedRevocations::default();
        let initial = snapshot(&[(1, 200)]);
        snapshots.accept(initial.clone()).await.unwrap();

        let advanced = snapshot(&[(1, 200), (2, 100)]);
        let accepted = snapshots.accept(advanced.clone()).await.unwrap();
        for invalid in [initial, snapshot(&[(2, 100), (3, 300)]), snapshot(&[(1, 200), (2, 999)])] {
            assert_eq!(snapshots.accept(invalid).await.unwrap_err().code, rtdb_store::errors::STORE);
        }
        assert!(Arc::ptr_eq(&accepted, &snapshots.accept(advanced).await.unwrap()));
    }

    #[tokio::test]
    async fn a_claim_prepared_before_advancement_checks_the_accepted_successor() {
        let cell = "cell-one";
        let snapshots = AcceptedRevocations::default();
        let before = snapshots.accept(PrincipalRevocations::empty(cell.into())).await.unwrap();
        let principal = [1; 32];
        let revoked = || Anomaly::from_code(crate::errors::ACCESS_DENIED, "The actor was revoked");
        let claim = |current: &PrincipalRevocations| {
            if current.get(&principal).is_some() { Err(revoked()) } else { Ok("prepared answer") }
        };
        assert_eq!(snapshots.claim(&before, claim).await.unwrap(), "prepared answer");
        let mut after = PrincipalRevocations::empty(cell.into());
        after.observe(TerminalPrincipalRevocation::new(cell.into(), principal, Uuid::from_u128(73)).unwrap()).unwrap();
        snapshots.accept(after).await.unwrap();
        assert_eq!(snapshots.claim(&before, claim).await.unwrap_err().code, revoked().code);
    }

    #[tokio::test]
    async fn a_cell_cannot_accept_a_new_snapshot_through_an_inflight_directory_order() {
        let cell = "cell-one";
        let snapshots = AcceptedRevocations::default();
        let before = snapshots.accept(PrincipalRevocations::empty(cell.into())).await.unwrap();
        let principal = [1; 32];
        let (settle, held) = tokio::sync::oneshot::channel();
        let mut order = std::pin::pin!(snapshots.order(&before, |current| {
            assert!(current.get(&principal).is_none());
            Ok(async { Ok(held.await.unwrap()) })
        }));
        assert!(futures::poll!(&mut order).is_pending());

        let mut after = PrincipalRevocations::empty(cell.into());
        after.observe(TerminalPrincipalRevocation::new(cell.into(), principal, Uuid::from_u128(73)).unwrap()).unwrap();
        let mut advance = std::pin::pin!(snapshots.accept(after));
        assert!(futures::poll!(&mut advance).is_pending());
        assert!(snapshots.accept(PrincipalRevocations::empty("cell-two".into())).await.unwrap().is_empty());

        settle.send(37).unwrap();
        assert_eq!(order.await.unwrap(), 37);
        assert!(advance.await.unwrap().get(&principal).is_some());
    }

    #[tokio::test]
    async fn snapshot_covers_multiple_pages_and_refuses_a_miskeyed_row() {
        let control = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let cell = Cell::new("cell-one");
        let mut expected = Vec::new();
        for id in 0..=PAGE_LIMIT.get() {
            let mut principal = [0; 32];
            principal[..8].copy_from_slice(&(id as u64).to_be_bytes());
            expected.push(control.revoke_principal(&cell, principal).await.unwrap());
        }
        assert!(control.terminal_principal_revocations(&cell).await.unwrap().rows().eq(&expected));

        let key = revocation_key(&cell, [0xff; 32]).unwrap();
        control.revocations().create(&key, &expected[0]).await.unwrap();
        assert_eq!(control.terminal_principal_revocations(&cell).await.unwrap_err().code, rtdb_store::errors::STORE);
    }
}

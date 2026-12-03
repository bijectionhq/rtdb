//! What a database owes while it may be parked (`rtdb_db::Obligation`): a key rotation an erase left unfinished, a
//! descendant that has not applied one of its erasure notices, and its retired key generation's retirement deadline and
//! legal erasure deadline δ_e. A parked database runs nothing, so the control plane arms one durable P4 due item per
//! obligation, `due#<domain>#<bucket>#<inc>#<reason>` holding `Obligation::Owed{pool, reason}`, and the deadlines class
//! sends `Activate` for it when it falls due. All four reasons are armed, fired and settled the same way.
//!
//! Every route that takes a holding to idle arms the items before the tenure goes:
//!
//! * an orderly park arms what `Parked` reports, and keeps serving without a release when an arm fails (`Agent::park`);
//! * a planned release, a drain, the serving watchdog, the certificate standing and a pool move fold the obligations
//!   from the closed holding (`DomainStorage::obligations` when the live database cannot answer) and arm them before the
//!   release, and send no release when an arm fails (`Agent::end_tenancy`, `Agent::extend_log`);
//! * a crash has no RTDB route: the holder's process is gone, Logkeeper's steward never tells RTDB, and the RT reconciler
//!   observes due items only, never idle incarnations. So a holder keeps its items armed while it serves
//!   ([`Agent::run_owed`], every [`TEND_EVERY`]), no sooner than [`COVER`] ahead, and a crash leaves them armed. They fire
//!   `Activate`, the activation fails the tenure over, and the new holder settles them. A commit that changes what the
//!   database owes arms the full set before it is acknowledged ([`OwedSink`]), so an obligation does not wait for the
//!   next pass; when that arm fails, storage raises an incident and the next pass arms it.
//!
//! The holder owns the items. A woken holder runs a reclaim pass (`reclaim_keys`: apply ancestors' notices, wake
//! laggards, destroy what is due), then re-arms or clears each item ([`Agent::tend`]); the reconciler only fires them, so
//! a wake that fails leaves its item to fire again. Items are timeliness only (EA15): one fired early or twice wakes a
//! database that then owes nothing, and is cleared.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use rtdb_db::{Obligation, ObligationReason};
use rtdb_directory::{Domain, DueItem, DueKey, Millis, Obligation as Due, OwedReason, Pool};
use rtdb_journal_logkeeper::{Epoch, LogHandle};
use rtdb_node::MultiServing;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::Agent;
use crate::application::port::Fut;
use crate::candidates::now_ms;
use crate::peer::{Inc, incarnation};

/// How often a holder re-folds what each of its holdings owes, reclaims what is due, and re-arms the items.
pub(crate) const TEND_EVERY: Duration = Duration::from_secs(60);
/// How far ahead a serving holder arms an obligation already due or about to be: it does the work itself while it
/// serves, so the item only covers its crash. A crash delays such an obligation by at most this plus `q_W`.
pub(crate) const COVER: Duration = Duration::from_secs(300);

/// How many times `tend` folds and writes again when commit-time arms keep overlapping it, before it leaves the
/// holding to the next pass.
const ARM_ATTEMPTS: usize = 3;

/// The due time this tenancy last wrote for each reason, as far as it knows. `None` on a `Tenancy` means unknown (a
/// fresh install): the next arm clears every reason not owed.
pub(crate) type Armed = BTreeMap<OwedReason, Millis>;

fn owed_reason(reason: ObligationReason) -> OwedReason {
    match reason {
        ObligationReason::FinishRotation => OwedReason::FinishRotation,
        ObligationReason::WakeLaggards => OwedReason::WakeLaggards,
        ObligationReason::RetirementDeadline => OwedReason::RetirementDeadline,
        ObligationReason::ErasureDeadline => OwedReason::ErasureDeadline,
    }
}

/// An obligation's time in the table's milliseconds (storage's are microseconds).
fn due_ms(obligation: &Obligation) -> Millis {
    obligation.at.0.div_euclid(1_000)
}

/// The writes that bring the items known as `stored` to `owed` at `now`: `Some(at)` arms a reason at `at`, `None`
/// clears it. Idle, each reason is armed at its earliest obligation exactly. Awake, an obligation due within `COVER`
/// is armed `COVER` ahead and left alone while its item still lies between half and all of `COVER` ahead.
pub(crate) fn plan(owed: &[Obligation], stored: Option<&Armed>, now: Millis, awake: bool) -> Vec<(OwedReason, Option<Millis>)> {
    let cover = i64::try_from(COVER.as_millis()).unwrap_or(i64::MAX);
    let mut writes = Vec::new();
    for reason in OwedReason::ALL {
        let wanted = owed.iter().filter(|obligation| owed_reason(obligation.reason) == reason).map(due_ms).min();
        let held = stored.and_then(|stored| stored.get(&reason).copied());
        match wanted {
            Some(at) if awake && at < now + cover => {
                if !held.is_some_and(|held| held >= now + cover / 2 && held <= now + cover) {
                    writes.push((reason, Some(now + cover)));
                }
            }
            Some(at) => if held != Some(at) { writes.push((reason, Some(at))) },
            None => if stored.is_none() || held.is_some() { writes.push((reason, None)) },
        }
    }
    writes
}

/// The holder's `rtdb_db::ObligationSink`: storage hands it a database's full obligations once a commit that changes
/// them is durable and before its reply (an erase, a rotation's start, a `KeyRetirement`, the end of a reclaim pass, a
/// custody revocation), and it arms them as [`Agent::arm_at_commit`]. This closes the crash window `tend` leaves: an
/// obligation is armed before anyone learns of the commit that made it.
///
/// The holders' residences are built before the agent (`process::start_node`), so the agent is bound late. Before it
/// is, an arm fails: storage logs the incident, and the install's `tend` arms the items.
pub struct OwedSink {
    agent: OnceLock<Weak<Agent>>,
}

impl OwedSink {
    pub fn new() -> Arc<Self> {
        Arc::new(Self { agent: OnceLock::new() })
    }

    /// Binds the agent whose holdings this sink arms for. Only the first call binds.
    pub fn bind(&self, agent: &Arc<Agent>) {
        let _ = self.agent.set(Arc::downgrade(agent));
    }
}

impl std::fmt::Debug for OwedSink {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("OwedSink") }
}

impl rtdb_db::ObligationSink for OwedSink {
    fn arm(&self, database: Uuid, set: &rtdb_db::ObligationSet) -> Fut<'_, ()> {
        let obligations = set.obligations.clone();
        Box::pin(async move {
            let agent = self.agent.get().and_then(Weak::upgrade).ok_or_else(|| {
                Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/owed-unbound", "The node's agent is not running yet")
            })?;
            agent.arm_at_commit(Inc(database), &obligations).await
        })
    }
}

/// `tend` kept giving way to commit-time arms; the next pass tends the holding.
pub(super) fn contended() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/owed-contended", "Commit-time arms kept overlapping this pass")
}

impl Agent {
    /// Tends every holding's obligations every `TEND_EVERY`, so that a crash leaves them armed.
    pub(crate) async fn run_owed(self: Arc<Self>, cancellation: CancellationToken) {
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(TEND_EVERY) => {}
            }
            let held: Vec<Inc> = self.holdings.lock().keys().copied().collect();
            for inc in held {
                if let Err(error) = self.tend(inc, false).await {
                    tracing::warn!(%inc, code = %error.code, "Could not tend what the holding owes; the next pass retries");
                }
            }
        }
    }

    /// One pass over a holding's obligations: fold them, run a reclaim pass when `reclaim` (a fresh install) or when one
    /// is due, then arm them as a serving holder does. Runs the reclaim outside the holding's turn, so activations keep
    /// answering; arms under it, so a park or release that ends the holding meanwhile has the last word.
    ///
    /// A commit-time arm ([`OwedSink`]) may run at any point of this, since it runs inside the commit, outside the turn.
    /// Its set is fresher than a fold taken before its commit, so this pass gives way to it: when one started after the
    /// fold, the pass folds again rather than write a set that may lack what the commit added; when one started while
    /// this pass was writing, its writes may have been overwritten, so the pass folds and writes again.
    pub(crate) async fn tend(&self, inc: Inc, reclaim: bool) -> Result<()> {
        for attempt in 0..ARM_ATTEMPTS {
            let Some((serving, epoch, mut seen)) = self.holdings.lock().get(&inc)
                .map(|tenancy| (Arc::clone(&tenancy.serving), tenancy.epoch, tenancy.arms))
            else { return Ok(()) };
            let database = Arc::clone(serving.database());
            drop(serving);
            let mut owed = database.lock().await.obligations().await?.obligations;
            if attempt == 0 && (reclaim || owed.iter().any(|obligation| due_ms(obligation) <= now_ms())) {
                // Applies ancestors' notices, wakes laggard descendants and destroys what is due; the obligations left are
                // what the next pass or the next park owes.
                let reclaimed = database.lock().await.reclaim_keys().await;
                match reclaimed {
                    Ok(reclaimed) => tracing::debug!(target: "rtdb_multi::owed", %inc, ?reclaimed, "Reclaim pass"),
                    Err(error) => tracing::warn!(%inc, code = %error.code, "A reclaim pass failed; the next pass retries it"),
                }
                // The reclaim pass armed its own result through the commit-time hook before it returned; the fold below
                // is at least as fresh, so this pass does not give way to that arm.
                let Some(arms) = self.holdings.lock().get(&inc).filter(|tenancy| tenancy.epoch == epoch).map(|tenancy| tenancy.arms)
                else { return Ok(()) };
                seen = arms;
                owed = database.lock().await.obligations().await?.obligations;
            }
            drop(database);
            let turn = self.turn(inc);
            let _turn = turn.lock().await;
            let Some(arms) = self.holdings.lock().get(&inc).filter(|tenancy| tenancy.epoch == epoch).map(|tenancy| tenancy.arms)
            else { return Ok(()) };
            if arms != seen {
                continue;
            }
            let Some((ticket, stored)) = self.begin_arm(inc, epoch) else { return Ok(()) };
            let armed = self.arm_owed(inc, &self.pool, &owed, stored, true).await;
            let last = self.end_arm(inc, epoch, ticket, armed.as_ref().ok().cloned());
            armed?;
            if last {
                return Ok(());
            }
        }
        Err(contended())
    }

    /// The commit-time arm ([`OwedSink`]): the holder has made a commit that changes what `inc` owes durable, and hands
    /// the full set before acknowledging it. The holding is held and serving, so this is `tend`'s arm with `awake`.
    /// Not held here, or held at another epoch than when it started: nothing to do, the holder of the tenure owns the
    /// items.
    ///
    /// It writes every reason (`stored = None`) rather than plan against the holding's cache. The cache is what this
    /// node last wrote; a `tend` running beside this arm writes too, so the cache can say `X` while the table holds `Y`,
    /// and a plan against it would skip the write this commit needs (a later item left armed when an earlier one is
    /// owed). The set it holds is the freshest there is, so writing all of it makes it the correct last writer, and
    /// `tend` gives way to it (see there). It does not serialize with `tend` under the holding's turn instead: it runs
    /// inside the commit, and the turn's holders wait on commits (`park` drains the writes, `owes_notices` and `tend`
    /// itself commit through `reclaim_keys`), so taking the turn here would deadlock. Two commit-time arms that overlap
    /// may land in either order, since storage folds each set before calling; the later one leaves the cache unknown
    /// (`end_arm`), so the next `tend` rewrites every reason from a fresh fold.
    pub(crate) async fn arm_at_commit(&self, inc: Inc, owed: &[Obligation]) -> Result<()> {
        let Some(epoch) = self.holdings.lock().get(&inc).map(|tenancy| tenancy.epoch) else { return Ok(()) };
        let Some((ticket, _)) = self.begin_arm(inc, epoch) else { return Ok(()) };
        let armed = self.arm_owed(inc, &self.pool, owed, None, true).await;
        self.end_arm(inc, epoch, ticket, armed.as_ref().ok().cloned());
        armed.map(|_| ())
    }

    /// Starts an arm of the holding of `inc` at `epoch`: takes the next ticket and the cache, leaving the cache unknown
    /// while the arm writes. A tenure end that snapshots the cache meanwhile then rewrites every reason. `None` when
    /// the holding is gone or held at another epoch.
    pub(super) fn begin_arm(&self, inc: Inc, epoch: Epoch) -> Option<(u64, Option<Armed>)> {
        let mut holdings = self.holdings.lock();
        let tenancy = holdings.get_mut(&inc).filter(|tenancy| tenancy.epoch == epoch)?;
        tenancy.arms += 1;
        Some((tenancy.arms, tenancy.armed.take()))
    }

    /// Ends the arm with `ticket`: stores `armed` as the cache when no other arm started since, and says whether none
    /// did. When one did, the cache stays unknown, so the next arm writes every reason.
    pub(super) fn end_arm(&self, inc: Inc, epoch: Epoch, ticket: u64, armed: Option<Armed>) -> bool {
        let mut holdings = self.holdings.lock();
        match holdings.get_mut(&inc).filter(|tenancy| tenancy.epoch == epoch) {
            Some(tenancy) if tenancy.arms == ticket => {
                tenancy.armed = armed;
                true
            }
            _ => false,
        }
    }

    /// What a holding owes at a tenure end that is not a park, once its view is closed and its writer stopped: folded by
    /// the live database, else from its newest root and journal tail by a scratch residence.
    pub(crate) async fn owed_at_end(&self, inc: Inc, serving: &MultiServing, log: &LogHandle) -> Result<Vec<Obligation>> {
        let live = serving.database().lock().await.obligations().await;
        match live {
            Ok(owed) => Ok(owed.obligations),
            Err(error) => {
                tracing::warn!(%inc, code = %error.code, "The closed holding could not fold its obligations; folding them from storage");
                Ok(self.residences.storage().obligations(inc.0, log.clone()).await?.obligations)
            }
        }
    }

    /// Brings `inc`'s owed items to `owed`, with `pool` as where `Activate` goes: at the exact times when it goes idle,
    /// or covering a crash when it keeps serving (`awake`). Returns what is armed now. Fails at the first write that
    /// fails; the items written before it stand.
    pub(crate) async fn arm_owed(&self, inc: Inc, pool: &Pool, owed: &[Obligation], stored: Option<Armed>, awake: bool) -> Result<Armed> {
        let domain = Domain::new(self.residences.storage().domain().as_str());
        let writes = plan(owed, stored.as_ref(), now_ms(), awake);
        let mut armed = stored.unwrap_or_default();
        for (reason, due_at) in writes {
            let key = DueKey::new(domain.clone(), incarnation(inc), reason.kind());
            match due_at {
                Some(due_at) => {
                    self.table.arm(&key, DueItem { obligation: Due::Owed { pool: pool.clone(), reason }, due_at }).await?;
                    tracing::debug!(target: "rtdb_multi::owed", %inc, reason = reason.kind().as_str(), due_at, awake, "Armed an owed item");
                    armed.insert(reason, due_at);
                }
                None => {
                    self.table.clear(&key).await?;
                    armed.remove(&reason);
                }
            }
        }
        Ok(armed)
    }

    /// Whether `inc` still owes an ancestor's erasure notice by its newest registered root: such a holding is not
    /// parked. A holding that owes one runs a reclaim pass to apply it; the next park's flush registers the root that
    /// shows it applied. A failed check counts as owing.
    pub(crate) async fn owes_notices(&self, inc: Inc, serving: &MultiServing) -> bool {
        match self.residences.storage().owes_notices(inc.0).await {
            Ok(false) => return false,
            Ok(true) => tracing::info!(%inc, "The holding owes an ancestor's erasure notice; applying it before parking"),
            Err(error) => tracing::warn!(%inc, code = %error.code, "Could not tell whether the holding owes erasure notices; not parking"),
        }
        if let Err(error) = serving.database().lock().await.reclaim_keys().await {
            tracing::warn!(%inc, code = %error.code, "A reclaim pass before parking failed");
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use rtdb_types::Timestamp;

    use super::*;

    fn obligation(at_ms: Millis, reason: ObligationReason) -> Obligation {
        Obligation { at: Timestamp(at_ms * 1_000), reason }
    }

    #[test]
    fn idle_arms_exact_times_and_clears_the_rest_once() {
        let now = 1_000_000;
        let owed = [obligation(now + 10, ObligationReason::ErasureDeadline), obligation(now + 5, ObligationReason::RetirementDeadline)];
        let writes = plan(&owed, None, now, false);
        assert!(writes.contains(&(OwedReason::ErasureDeadline, Some(now + 10))));
        assert!(writes.contains(&(OwedReason::RetirementDeadline, Some(now + 5))));
        assert!(writes.contains(&(OwedReason::FinishRotation, None)));
        assert!(writes.contains(&(OwedReason::WakeLaggards, None)));
        let armed: Armed = [(OwedReason::ErasureDeadline, now + 10), (OwedReason::RetirementDeadline, now + 5)].into();
        assert!(plan(&owed, Some(&armed), now, false).is_empty());
    }

    #[test]
    fn awake_covers_due_obligations_without_rewriting_every_pass() {
        let now = 1_000_000;
        let cover = COVER.as_millis() as i64;
        let owed = [obligation(now - 1, ObligationReason::FinishRotation)];
        assert_eq!(plan(&owed, Some(&Armed::new()), now, true), vec![(OwedReason::FinishRotation, Some(now + cover))]);
        let armed: Armed = [(OwedReason::FinishRotation, now + cover)].into();
        assert!(plan(&owed, Some(&armed), now + cover / 4, true).is_empty());
        assert_eq!(plan(&owed, Some(&armed), now + cover, true), vec![(OwedReason::FinishRotation, Some(now + 2 * cover))]);
    }
}

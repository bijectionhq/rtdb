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
//! Every write is conditioned on the fold's position (`ObligationSet::through`, which grows across epochs): an item is
//! armed or cleared only by a fold at least as new as the one that wrote it (`Table::arm_owed`, `Table::clear_owed`).
//! So the arms that race — a commit-time arm beside a `tend`, two commit-time arms, a park beside a reclaim pass's
//! commit, and a late writer of an ended tenure beside its successor — need no coordination: whichever lands last, the
//! table holds the newest fold. At one fold, an idle arm's exact times beat a serving holder's covering ones
//! (`rtdb_directory::owed_rank`), so a cover never delays a parked database's deadline. A write that loses its
//! condition is not an error; a newer fold, or an exact arm of the same fold, owns the item.
//!
//! The holder owns the items. A woken holder runs a reclaim pass (`reclaim_keys`: apply ancestors' notices, wake
//! laggards, destroy what is due), then re-arms or clears each item ([`Agent::tend`]); the reconciler only fires them, so
//! a wake that fails leaves its item to fire again. Items are timeliness only (EA15): one fired early or twice wakes a
//! database that then owes nothing, and is cleared.

use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use rtdb_db::{Obligation, ObligationReason, ObligationSet};
use rtdb_directory::{Domain, DueItem, DueKey, Millis, Obligation as Due, OwedReason, Pool, Written};
use rtdb_journal_logkeeper::LogHandle;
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

/// The write of every reason that brings its item to `set` at `now`: `Some(at)` arms it at `at`, `None` clears it.
/// Idle, each reason is armed at its earliest obligation exactly. Awake, an obligation due within `COVER` is armed
/// `COVER` ahead, so each pass moves the item on while the holder serves.
///
/// Every reason is written every time, from the full set: no cache of what was armed decides to skip one. Such a cache
/// is what this node last wrote, not what the table holds once concurrent arms land in either order, so skipping by it
/// could leave an older fold's item standing; the fold-position condition makes a full rewrite safe instead.
pub(crate) fn plan(set: &ObligationSet, now: Millis, awake: bool) -> Vec<(OwedReason, Option<Millis>)> {
    let cover = i64::try_from(COVER.as_millis()).unwrap_or(i64::MAX);
    OwedReason::ALL.into_iter().map(|reason| {
        let wanted = set.obligations.iter().filter(|obligation| owed_reason(obligation.reason) == reason).map(due_ms).min();
        match wanted {
            Some(at) if awake && at < now + cover => (reason, Some(now + cover)),
            wanted => (reason, wanted),
        }
    }).collect()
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
    fn arm(&self, database: Uuid, set: &ObligationSet) -> Fut<'_, ()> {
        let set = set.clone();
        Box::pin(async move {
            let agent = self.agent.get().and_then(Weak::upgrade).ok_or_else(|| {
                Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/owed-unbound", "The node's agent is not running yet")
            })?;
            agent.arm_at_commit(Inc(database), &set).await
        })
    }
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
    /// answering; arms under it, so a park or release that ends the holding meanwhile, at a fold no older than this
    /// one, writes after it.
    ///
    /// A commit-time arm ([`OwedSink`]) may run at any point of this, since it runs inside the commit, outside the turn.
    /// Its set was folded after its commit, so when that commit came after this pass's fold the commit-time arm's
    /// `through` is higher and the table keeps its writes whichever lands last; this pass's are no-ops.
    pub(crate) async fn tend(&self, inc: Inc, reclaim: bool) -> Result<()> {
        let Some((serving, epoch)) = self.holdings.lock().get(&inc).map(|tenancy| (Arc::clone(&tenancy.serving), tenancy.epoch))
        else { return Ok(()) };
        let database = Arc::clone(serving.database());
        drop(serving);
        let mut set = database.lock().await.obligations().await?;
        if reclaim || set.obligations.iter().any(|obligation| due_ms(obligation) <= now_ms()) {
            // Applies ancestors' notices, wakes laggard descendants and destroys what is due; the obligations left are
            // what the next pass or the next park owes.
            let reclaimed = database.lock().await.reclaim_keys().await;
            match reclaimed {
                Ok(reclaimed) => tracing::debug!(target: "rtdb_multi::owed", %inc, ?reclaimed, "Reclaim pass"),
                Err(error) => tracing::warn!(%inc, code = %error.code, "A reclaim pass failed; the next pass retries it"),
            }
            set = database.lock().await.obligations().await?;
        }
        drop(database);
        let turn = self.turn(inc);
        let _turn = turn.lock().await;
        if !self.holdings.lock().get(&inc).is_some_and(|tenancy| tenancy.epoch == epoch) {
            return Ok(());
        }
        self.arm_owed(inc, &self.pool, &set, true).await
    }

    /// The commit-time arm ([`OwedSink`]): the holder has made a commit that changes what `inc` owes durable, and hands
    /// the full set before acknowledging it. The holding is held and serving, so this is `tend`'s arm with `awake`.
    /// Not held here: nothing to do, the holder of the tenure owns the items.
    ///
    /// It does not take the holding's turn: it runs inside the commit, and the turn's holders wait on commits (`park`
    /// drains the writes, `owes_notices` and `tend` itself commit through `reclaim_keys`), so taking the turn here would
    /// deadlock. It needs none: its writes carry the set's `through`, so against a `tend` or another commit-time arm
    /// the newest fold wins whichever order the writes land in.
    pub(crate) async fn arm_at_commit(&self, inc: Inc, set: &ObligationSet) -> Result<()> {
        if !self.holdings.lock().contains_key(&inc) {
            return Ok(());
        }
        self.arm_owed(inc, &self.pool, set, true).await
    }

    /// What a holding owes at a tenure end that is not a park, once its view is closed and its writer stopped: folded by
    /// the live database, else from its newest root and journal tail by a scratch residence.
    pub(crate) async fn owed_at_end(&self, inc: Inc, serving: &MultiServing, log: &LogHandle) -> Result<ObligationSet> {
        let live = serving.database().lock().await.obligations().await;
        match live {
            Ok(set) => Ok(set),
            Err(error) => {
                tracing::warn!(%inc, code = %error.code, "The closed holding could not fold its obligations; folding them from storage");
                self.residences.storage().obligations(inc.0, log.clone()).await
            }
        }
    }

    /// Brings `inc`'s owed items to `set`, with `pool` as where `Activate` goes: at the exact times when it goes idle,
    /// or covering a crash when it keeps serving (`awake`). Each reason is armed or cleared at rank `(set.through,
    /// exact)`, `exact` for an idle arm, so a write that finds an item of a newer fold, or an exact item of the same
    /// fold under an awake write, leaves it, and that is success. Fails at the first write that fails; the items
    /// written before it stand.
    ///
    /// A cover re-armed at an equal `through` (the next pass with no commit between) applies and moves the item on, as
    /// it should: the set is the same, and only the time it covers from has moved. An awake write at the `through` of an
    /// exact arm cannot displace it, so a commit-time cover landing after a park's exact times leaves them standing. The
    /// exact times are never later than the covers, so this only ever fires sooner; a park whose arm failed and that
    /// keeps serving may see such an item fire at the holder until its next commit moves `through` on.
    pub(crate) async fn arm_owed(&self, inc: Inc, pool: &Pool, set: &ObligationSet, awake: bool) -> Result<()> {
        let domain = Domain::new(self.residences.storage().domain().as_str());
        for (reason, due_at) in plan(set, now_ms(), awake) {
            let key = DueKey::new(domain.clone(), incarnation(inc), reason.kind());
            let exact = !awake;
            let written = match due_at {
                Some(due_at) => {
                    let obligation = Due::Owed { pool: pool.clone(), reason, through: set.through, exact };
                    self.table.arm_owed(&key, DueItem { obligation, due_at }).await?
                }
                None => self.table.clear_owed(&key, set.through, exact).await?,
            };
            match written {
                Written::Applied(_) => tracing::debug!(target: "rtdb_multi::owed", %inc, reason = reason.kind().as_str(), ?due_at,
                    through = set.through, awake, "Wrote an owed item"),
                Written::Conflict(_) => tracing::debug!(target: "rtdb_multi::owed", %inc, reason = reason.kind().as_str(),
                    through = set.through, awake, "A newer fold or an exact arm owns the owed item; left it"),
            }
        }
        Ok(())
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

    fn set(through: u64, obligations: Vec<Obligation>) -> ObligationSet {
        ObligationSet { through, obligations }
    }

    #[test]
    fn idle_arms_each_reason_at_its_earliest_time_and_clears_the_rest() {
        let now = 1_000_000;
        let owed = set(7, vec![
            obligation(now + 10, ObligationReason::ErasureDeadline),
            obligation(now + 20, ObligationReason::ErasureDeadline),
            obligation(now + 5, ObligationReason::RetirementDeadline),
        ]);
        let writes = plan(&owed, now, false);
        assert_eq!(writes.len(), OwedReason::ALL.len());
        assert!(writes.contains(&(OwedReason::ErasureDeadline, Some(now + 10))));
        assert!(writes.contains(&(OwedReason::RetirementDeadline, Some(now + 5))));
        assert!(writes.contains(&(OwedReason::FinishRotation, None)));
        assert!(writes.contains(&(OwedReason::WakeLaggards, None)));
        // Every reason is written every time: the same set plans the same writes again.
        assert_eq!(plan(&owed, now, false), writes);
    }

    #[test]
    fn awake_covers_due_obligations_and_moves_the_cover_each_pass() {
        let now = 1_000_000;
        let cover = COVER.as_millis() as i64;
        let owed = set(7, vec![obligation(now - 1, ObligationReason::FinishRotation), obligation(now + 2 * cover, ObligationReason::ErasureDeadline)]);
        let writes = plan(&owed, now, true);
        assert!(writes.contains(&(OwedReason::FinishRotation, Some(now + cover))));
        assert!(writes.contains(&(OwedReason::ErasureDeadline, Some(now + 2 * cover))));
        // The next pass at the same fold position re-arms the cover from its own time.
        assert!(plan(&owed, now + cover / 4, true).contains(&(OwedReason::FinishRotation, Some(now + cover / 4 + cover))));
    }
}

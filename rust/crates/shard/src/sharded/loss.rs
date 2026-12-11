//! A declared loss of owners while home survives (SHARD-v2 R60 §2 L1–L8): the whole database rolls back, in place, to one version
//! `C` of home's line, and each lost owner continues in a successor database from its durable root. One durable procedure, each step
//! a record of home's stream that a resumed home reads back:
//!
//! 1. **L1, declare.** For each lost owner `s`: its successor `s′` is born and its database's head is sealed `End{Lost{s′}}`
//!    ([`ShardDatabases::declare_lost`]); `c_s` is the line's head where `issued_s ≤ f_s` (nothing of `s` lies above its durable
//!    root), else `f_s`, the frontier of the durable root `s′` continues; `c0`, the lowest `c_s` snapped below the ties home's
//!    ledger knows (RC6), goes into `ShardLossDeclared`. Home is *Restoring* from it on.
//! 2. **L1, keyed completion (M1).** Every surviving owner, home included, settles what it was granted before the declaration: an
//!    acknowledgement above `c0` is held at admission, which is that owner's keyed answer. From here no acknowledged version is
//!    undone.
//! 3. **The cut.** Survivors flush (A2); `C` is the lowest `c0` declared (and a joined restore's time, L7), snapped below the ties
//!    of the owners' durable batch times (RC6) and below any earlier restore's undone interval, and at or above the history floor
//!    (RC5). Fixing it answers every held acknowledgement (L1): committed at or below `C`, otherwise not applied, naming `C`.
//! 4. **L2, succession.** `ShardSuccession{s, s′, e + 1, C}` for each lost owner: undone by cut, the old epoch's grants discharged,
//!    the stream moved to `s′`. It takes no `Place`, so no slot holds it.
//! 5. **L4, `s′` opens** through the writer path a failover opens with: taken over, opened from the durable root home lists, home's
//!    globals above it caught up, the inherited root re-purged before it serves (RE5(b)).
//! 6. **L-a, a giver lost mid-merge rolls forward** (R60 P1 §3). A lost owner whose merge into home is pending (its `Place`
//!    folded, its `Stream{-> nil}` not yet) has its merge completed by its successor `s′` before `Restored`: `s′` opened from the
//!    durable root home's root of roots lists under the merge's shard entry (the giver's `R_g`, `f_s := f_g`, since an owner's
//!    own database keeps no other root), so home's `Adopted` names a listed root and its digest, and a replay finds it. The merge
//!    is never abandoned after its `Place` ([`Sharded::complete_lost_merge`]).
//! 7. **L6, restore.** `Restored{cap: t(C), position: C}` with its `RestoreCause` naming every lost owner; the losses end and
//!    *Restoring* with them.
//!
//! A step that fails leaves the declaration standing and home *Restoring*: a repeat of the declaration, or a restore to a time,
//! joins the procedure and finishes it (L7). At N = 1 no home runs, and nothing here exists.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::{catalog::ShardRoot, head::HeadState};
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::lineage::Cause;
use rtdb_tx::transact::TransactState;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};

use super::restore::{RestoreContext, RestoredShards, line_batch_at, line_time, snap_ties, surviving};
use super::{OwnLogPort, ShardWriter, Sharded, invalid};
use crate::failover_driver::DETECTION_INTERVAL;

/// One owner declared lost (R60 S4): its shard, the database its successor is born as, and the operator's evidence that the lost
/// database's keepers are gone.
#[derive(Clone, Debug)]
pub struct OwnerLoss {
    pub shard: ShardId,
    pub successor: uuid::Uuid,
    pub evidence: logkeeper_contract::LossEvidence,
}

/// The refusal of a loss path this build does not take yet, before any effect.
fn unsupported(message: &str) -> Anomaly { Anomaly::from_code(rtdb_writer::errors::RESTORE_UNSUPPORTED_SHARDED, message.to_owned()) }

impl Sharded {
    /// The durable root `shard`'s successor continues: the newest root of it that home's durable root of roots lists. An owner's
    /// own database keeps root objects only as its trim's checkpoints of that same root (`LogShardDatabases::trim`), and nothing
    /// opens a shard from them, so this root's frontier is `f_s` (R60 §1).
    fn durable_root(&self, home: &HeadState, shard: ShardId) -> Result<ShardRoot> {
        home.catalog().shard_roots().iter().filter(|root| root.shard == shard).max_by_key(|root| root.frontier).cloned()
            // L8: an owner no listed root holds re-adopts from its giver's retained tail, which this build does not take yet.
            .ok_or_else(|| unsupported("An owner declared lost before any root of it was listed re-adopts from its giver, which is not supported yet"))
    }

    /// `c_s` of a lost owner (R60 §1): `None`, the line's head, where its durable issued bound is at or below `f_s`, so nothing of
    /// it lies above its durable root; else `f_s`. An owner with no issued bound writes no database of its own and is no owner a
    /// loss names.
    fn loss_bound(&self, shard: ShardId, frontier: Version) -> Result<Option<Version>> {
        match self.home.issued(shard) {
            Some(issued) if issued <= frontier => Ok(None),
            Some(_) => Ok(Some(frontier)),
            None => Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Only an owner writing a database of its own is declared lost")
                .with_context("shard", shard.0.into())),
        }
    }

    /// Declares `losses` lost while home survives and restores the database in place to their cut (R60 §2 L1–L6), joined by a
    /// restore to `time` if one is asked (L7). A repeat, or a restore asked while a declaration stands, finishes the procedure.
    pub(crate) async fn lose_owners(
        &mut self, context: RestoreContext, losses: Vec<OwnerLoss>, time: Option<Timestamp>,
    ) -> Result<RestoredShards> {
        self.rest().await?;
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let placement = self.home.placement();
        // Every check first: nothing is sealed or written for a loss this build refuses.
        let mut planned = Vec::with_capacity(losses.len());
        for loss in &losses {
            // Home's own loss is no owner's (R60 §2 "Home lost"): it is the database's, declared on the database itself (the desk's
            // `DeclareLost`), and its successor D′ is a new database born at one shard (H1–H5), never a successor seat of home here.
            if loss.shard == ShardId::HOME {
                return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                    "Home's loss is the database's own: declare the database lost (DeclareLost), and its successor is born at one shard"));
            }
            let lost = placement.stream_of(loss.shard).map(|stream| stream.database())
                .ok_or_else(|| Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Only an owner writing a database of its own is declared lost"))?;
            if self.runs_elsewhere(&placement, loss.shard) {
                return Err(unsupported("An owner seated on another node is declared lost by a successor seat there, which is not supported yet"));
            }
            let root = self.durable_root(&home_head, loss.shard)?;
            let bound = self.loss_bound(loss.shard, root.frontier)?;
            planned.push((loss.clone(), lost, bound));
        }
        // L1 steps 2 and 3: each successor born, each lost head sealed `End{Lost{successor}}`. Idempotent.
        for (loss, lost, _) in &planned {
            self.own.declare_lost(*lost, loss.successor, loss.evidence.clone()).await?;
        }
        // L1 step 4: `c0`, the lowest bound, snapped below the ties home's ledger of timed grants holds (RC6), so the hold covers them.
        // Where no lost owner bounds anything the line's head bounds it: nothing is held, and the cut is fixed at the head.
        let bounded = planned.iter().filter_map(|(_, _, bound)| *bound).min();
        let c0 = bounded.map_or(Version(u64::MAX), |c0| self.home.snap_ties(c0));
        if bounded.is_some() {
            home_head.meta.check_retained_version(c0)?;
        }
        for (loss, lost, _) in &planned {
            self.home.declare_owner_lost(loss.shard, *lost, loss.successor, c0).await?;
        }
        self.lose_declared(&context, time).await
    }

    /// The procedure after the declarations (R60 L1 step 5 to L6), over every owner home holds declared lost.
    async fn lose_declared(&mut self, context: &RestoreContext, time: Option<Timestamp>) -> Result<RestoredShards> {
        let declared = self.home.declared_losses();
        if declared.is_empty() {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "No owner is declared lost"));
        }
        if let Some(time) = time {
            let floor = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?.catalog().fold().read_floor();
            if time < floor {
                return Err(rtdb_fold_persisted::persisted::history::before_history(floor));
            }
        }
        let lost: BTreeSet<ShardId> = declared.iter().map(|(shard, ..)| *shard).collect();
        let placement = self.home.placement();
        let survivors: BTreeSet<ShardId> = placement.shards()
            .filter(|shard| !lost.contains(shard) && (*shard == ShardId::HOME || !placement.ranges_of(*shard).is_empty())).collect();
        // L1 step 5 (M1): every survivor's keyed answer. A held acknowledgement is one; one that never answers is unreachable (M2).
        self.home.await_owners_settled(&survivors, DETECTION_INTERVAL).await?;
        // The lost owners' writers here hold state above their durable roots that the loss undoes: none of it survives, and L4 opens
        // each successor from its durable root. Their ports appended to a database now ended.
        for shard in &lost {
            self.writers.remove(shard);
            self.own_ports.remove(shard);
            self.trimmed.remove(shard);
            self.gates().remove(shard);
        }
        let owners: BTreeSet<ShardId> = survivors.iter().copied().filter(|shard| *shard != ShardId::HOME).collect();
        let (home_root, mut heads) = self.flush_owners(&owners).await?;
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;

        // The cut: the lowest bound declared, joined by a restore's time (L7), and where none bounds anything the line's head.
        let mut cut = declared.iter().map(|(_, _, _, c0, _)| *c0).min().unwrap_or(Version(u64::MAX));
        let time_cut = match time {
            Some(time) => line_batch_at(&heads, &context.buffers, time).await?,
            None => None,
        };
        if let Some(at) = time_cut {
            cut = cut.min(at);
        }
        if cut == Version(u64::MAX) {
            cut = heads.iter().map(|(_, head)| Version(head.cut().basis.position())).max().unwrap_or(Version(0));
        }
        let cut = surviving(&home_head.meta, snap_ties(&heads, &context.buffers, cut).await?);
        home_head.meta.check_retained_version(cut)?;
        // L1: every acknowledgement held at admission is answered from here on.
        self.home.fix_cut(cut);

        // L2 and L4, per lost owner: the succession at the cut, then the successor opened from its durable root.
        let mut causes = Vec::with_capacity(declared.len() + 1);
        let mut above = Vec::new();
        for (shard, lost_database, successor, _, succeeded) in &declared {
            if self.home.stream_head(*shard).is_some_and(|head| head > cut) {
                above.push(*shard);
            }
            // L-a: a lost giver whose merge an earlier attempt of this procedure completed is home's: its rows are in home's head, it
            // runs nowhere, and its root left the root of roots with the merge. Its cause names the cut, a bound below its `f_s`.
            if self.home.placement().merged_stream(*successor).is_some_and(|merged| merged.ended().is_some()) {
                causes.push(Cause::OwnerLost { shard: shard.0, lost: *lost_database, successor: *successor, frontier: cut.0 });
                continue;
            }
            let root = self.durable_root(&home_head, *shard)?;
            if succeeded.is_none_or(|at| at > cut) {
                // L7: a cut lowered after a succession supersedes it under a further epoch, and the successor opens again.
                let epoch = self.home.placement().epoch(*shard).and_then(|epoch| epoch.checked_add(1))
                    .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_INVALID, "A lost owner's epoch is exhausted"))?;
                self.home.succeed_owner(*shard, *successor, epoch, cut).await?;
                self.open_successor(*shard, *lost_database, *successor, epoch, root.clone()).await?;
            }
            causes.push(Cause::OwnerLost { shard: shard.0, lost: *lost_database, successor: *successor, frontier: root.frontier.0 });
            let opened = self.writers.get(shard).ok_or_else(|| invalid("A lost owner's successor runs here once it succeeded"))?;
            heads.push((*shard, opened.head().clone()));
        }
        // L-a (R60 P1 §3): every lost giver whose merge into home is pending has it completed by its successor before `Restored`,
        // its `Adopted` naming the successor's root, listed under the merge's shard entry. Its head leaves the restore's owners: home
        // holds what it gave back.
        for (shard, _, successor, _, _) in &declared {
            if self.home.placement().merged_stream(*successor).is_some_and(|merged| merged.ended().is_none()) {
                self.complete_lost_merge(*shard, *successor).await?;
                heads.retain(|(owner, _)| owner != shard);
            }
        }
        if let Some(time) = time {
            causes.push(Cause::Restore { to_micros: time.0 });
        }
        // L6: `Restored{cap: t(C), position: C}`, or the time asked where the cut is the restore's.
        let cap = match (time, time_cut) {
            (Some(time), Some(at)) if at == cut => time,
            _ => line_time(&heads, &context.buffers, cut).await?,
        };
        let restored = self.commit_restore(context, cut, cap, &home_root, &heads, causes, &above).await?;
        self.home.end_losses();
        Ok(restored)
    }

    /// Completes the merge of `shard`, a giver lost between its merge's `Place` and its `Adopted`, through its successor, whose
    /// database `successor` the merge now retires (SHARD-v2 R60 P1 §3, L-a; the placement moved the merge to it at the succession).
    ///
    /// The successor runs here from the durable root home's root of roots lists for `shard` ([`Sharded::open_successor`]): `R_g`,
    /// at `f_s := f_g`, since an owner's own database keeps no root but the one home lists. That root is listed under the merge's
    /// shard entry before the `Adopted`, which names it by `from` and digest, so a replay finds it (`replay.rs`). Its frontier is
    /// at or above the giver's last adopted `Place` (M0) and the giver wrote nothing to the moved cells above the merge's `Place`,
    /// so the root answers them as at `min(f_s, v_m)`. The successor's own log is new, so the tail above the root is empty and no
    /// `SHARD_TAIL_OVER_U` arises; home adopts it, composes the root at its `Adopted`, ends the successor and appends
    /// `Stream{shard -> nil}`. Roll forward only: the `Place` is never abandoned, and a repeat after any step finishes what is left.
    pub(super) async fn complete_lost_merge(&mut self, shard: ShardId, successor: uuid::Uuid) -> Result<()> {
        let placement = self.home.placement();
        let merged = placement.merged_stream(successor)
            .ok_or_else(|| invalid("A lost giver's successor completes only the merge its placement records"))?;
        let place = Version(merged.place());
        let change = placement.changes(0, place.0).into_iter().find(|change| change.version == place.0)
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_TRIMMED,
                "The Place of a lost giver's pending merge lies below the placement trail; resume home from an older root"))?;
        let handoff = crate::Handoff {
            giver: shard, receiver: ShardId::HOME, places: change.places.iter().map(crate::topology::place_range).collect(),
            epoch: self.home.home_epoch().0, place,
        };
        let root = self.roots.get(&shard).cloned()
            .ok_or_else(|| invalid("A lost giver's successor runs on the root home's root of roots lists"))?;
        crate::own_log::merge_root(&self.home, shard, Some(&root))?;
        let giver = self.writers.remove(&shard).ok_or_else(|| invalid("A lost giver's successor runs here once it succeeded"))?;
        let port = self.own_ports.remove(&shard).ok_or_else(|| invalid("A lost giver's successor writes a database of its own"))?;
        self.roots.remove(&shard);
        self.born.remove(&shard);
        self.gates().remove(&shard);
        self.trimmed.remove(&shard);
        let unpublished = self.limits.unpublished_bytes;
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        // The giver's staged parts come back to home on the ground the writer supplied for this operation (SHARD-v2 R57 §7).
        home_writer.supply_staging(self.staging.clone());
        crate::own_log::finish_merge_own(&self.home, &port, giver, home_writer, root, unpublished, handoff, Some(&self.flush)).await?;
        self.publish().await?;
        Ok(())
    }

    /// Opens `shard`'s successor `successor`, which continues the owner lost in `lost`, under `epoch` from `root`, its durable root
    /// (R60 L4): through the writer path a failover opens a shard's own database with ([`Sharded::fail_over`]), taken over so no
    /// earlier seat of it appends, its state the root's, home's global records above the root caught up. Before it serves anything
    /// the inherited root is re-purged of every erase whose rewrite it may predate (RE5(b)); while that fails the successor does
    /// not open. The successor serves nothing before the `Restored` the procedure appends next.
    async fn open_successor(&mut self, shard: ShardId, lost: uuid::Uuid, successor: uuid::Uuid, epoch: u64, root: ShardRoot) -> Result<()> {
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let head = home_head.shard_root_head(&root).await?;
        // RE5(b): the inherited files are re-purged before the successor serves. A shard's catalog is keyed by home's lineage keys,
        // and home's erase ledger is the one every erase that reaches it is issued from.
        let time = rtdb_log::KeeperTime::new(&self.own.database_log(successor).await?.ok_or_else(rtdb_log::no_writer)?);
        let inherited = rtdb_writer::reclaim::InheritedRoot {
            predecessor: lost, successor, root: root.root.clone(), keys: self.database, chain: vec![self.database], placed: true,
        };
        self.reclaim.repurge_inherited(&time, &inherited).await?;
        let image = Arc::clone(head.catalog());
        let log = self.own.take_over(successor).await?;
        let globals_through = self.home.stream_head(ShardId::HOME).unwrap_or(Version(0));
        let globals = crate::topology::global_records(self.log.as_ref(), root.frontier, globals_through).await?;
        let port = Arc::new(OwnLogPort::new(shard, Arc::clone(&self.home), Arc::clone(&self.own), successor, log));
        let durable = TransactState::new(head, Arc::clone(&self.memory));
        let parts = self.own_parts(shard, epoch, durable, root.frontier, &port)?;
        let mut writer = ShardWriter::new(parts)?;
        // Every `Place` below the root's frontier was adopted before the root was written (SHARD-v2 R63). The root's `through` is a
        // position of the lost database's log, never the successor's, so no frame of the successor's own log is noted from it.
        writer.note_rooted(root.frontier);
        writer.replay_stream(&[], globals, globals_through).await?;
        self.home.raise_time(writer.head().cut().system_time);
        self.home.raise_commit_ts(writer.head().meta.census_fold().moment_time());
        self.home.resumed_own(shard, writer.stream_through());
        // The root's own image, exactly: the base its next root's page delta is written against.
        self.flush.rooted(shard, root.root.clone(), image);
        self.roots.insert(shard, root);
        // The successor's database was taken over and its writer opened under the successor's epoch: it registered (SHARD-v2 §7).
        self.home.successor_registered(shard)?;
        self.writers.insert(shard, writer);
        self.own_ports.insert(shard, port);
        Ok(())
    }
}

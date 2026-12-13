//! Home's staging mail (SHARD-v2 R37, R57 §7): the staging-root edits home builds on its own ground for an owner seated on
//! another node, which the owner's seat pulls and appends to its own stream.
//!
//! `rtdb.shard.v1` is seat-to-home only, so home never calls a seat. A Stage or an Abandon of a part whose owner is seated
//! elsewhere is built by home from that owner's durable head ([`crate::ParticipantHeads`]), as a Publish's settlement is, and
//! posted here. The seat pulls it with `StagingWork`, appends it as a control entry of its own stream
//! ([`crate::ShardWriter::commit_staging_edit`]) and acknowledges it with `StagingDone`; only then does the verb that posted it
//! answer.
//!
//! **Idempotent by edit.** An edit is named by the digest of its entry, so a post of the same edit is the one already pending, a
//! delivery repeated after a lost reply or a seat that crashed before it acknowledged is the same delivery, and an
//! acknowledgement of an edit already settled finds nothing. The seat applies an edit whose result its root already is as a
//! no-op, so an edit redelivered after its append lands once.
//!
//! **Soft state, durable truth.** The queue holds no fact the owner's stream does not: an edit lost with a home that stopped was
//! not acknowledged, its verb did not answer, and the caller repeats the verb, which rebuilds the edit from the owner's durable
//! head (the part is held or it is not). An edit that no longer applies, because the root moved, is acknowledged by the seat as
//! settled without being appended; the verb reads the owner's head again and refuses retryably if its edit is not there.

use crate::HeadPlacement as _;
use std::{collections::BTreeMap, sync::Mutex, time::Duration};

use rtdb_fold_persisted::history::StagingRootEdit;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, schema::Schema, timestamp::Timestamp};
use sha2::Digest as _;
use tokio::sync::Notify;

use super::Home;

/// How long a verb waits for an owner's seat to append and acknowledge an edit before it answers
/// [`STAGING_UNDELIVERED`](crate::errors::STAGING_UNDELIVERED): the edit stays posted and the caller repeats the verb.
pub const STAGING_WAIT: Duration = Duration::from_secs(30);

/// One staging-root edit home owes an owner's seat: `sections` is the entry that carries it, which the seat folds as it would an
/// edit it ordered itself, and `id` the digest of that entry's encoding (and of the cutoff, where there is one), which names the
/// delivery.
///
/// `lease_cutoff` is the strict bound of a lease-bearing Stage or renewal (SHARD-v2 R37, R71): the instant at or after which the
/// owner's append no longer admits the edit, because the lease it extends, or the one it installs, lapsed. The seat asks home for
/// the grant of its append within `[.., lease_cutoff)`, so the keepers' witnessed time at the grant, never the seat's clock, judges
/// it; an append granted at or past the cutoff is refused and the edit settles without landing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagingWork {
    pub id: Digest,
    pub sections: rtdb_history::Entry,
    pub lease_cutoff: Option<Timestamp>,
}

impl StagingWork {
    /// The delivery of `edit`, bounded by `lease_cutoff` where it is a lease-bearing Stage.
    pub fn of(edit: &StagingRootEdit, lease_cutoff: Option<Timestamp>) -> Result<Self> {
        let sections = rtdb_history::Entry::single(edit)?;
        let mut digest = sha2::Sha256::new();
        digest.update(Schema::encode(&sections)?);
        if let Some(cutoff) = lease_cutoff {
            digest.update(cutoff.0.to_be_bytes());
        }
        Ok(Self { id: digest.finalize().into(), sections, lease_cutoff })
    }

    /// The edit this delivery carries.
    pub fn edit(&self) -> Result<StagingRootEdit> {
        self.sections.decode_section::<StagingRootEdit>()?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A staging delivery carries a staging-root edit")
        })
    }
}

/// The edits home owes each seat, in the order they were posted.
#[derive(Default)]
pub(super) struct StagingMail {
    pending: Mutex<BTreeMap<ShardId, Vec<StagingWork>>>,
    /// Woken whenever a seat settled edits.
    settled: Notify,
}

impl StagingMail {
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<ShardId, Vec<StagingWork>>> {
        self.pending.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// Posts `work` for `shard`'s seat unless it is pending already.
    fn post(&self, shard: ShardId, work: StagingWork) {
        let mut pending = self.lock();
        let queue = pending.entry(shard).or_default();
        if !queue.iter().any(|held| held.id == work.id) {
            queue.push(work);
        }
    }

    fn pending(&self, shard: ShardId) -> Vec<StagingWork> { self.lock().get(&shard).cloned().unwrap_or_default() }

    /// Settles the edits named `ids`: an id not pending was settled already.
    fn settle(&self, shard: ShardId, ids: &[Digest]) {
        {
            let mut pending = self.lock();
            if let Some(queue) = pending.get_mut(&shard) {
                queue.retain(|held| !ids.contains(&held.id));
                if queue.is_empty() {
                    pending.remove(&shard);
                }
            }
        }
        self.settled.notify_waiters();
    }

    /// Waits until `done` holds of what `shard`'s seat still owes, or [`STAGING_WAIT`] passes.
    async fn until(&self, shard: ShardId, done: impl Fn(&[StagingWork]) -> bool) -> Result<()> {
        let wait = async {
            loop {
                let notified = self.settled.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if done(&self.pending(shard)) {
                    return;
                }
                notified.await;
            }
        };
        tokio::time::timeout(STAGING_WAIT, wait).await.map_err(|_| {
            Anomaly::from_code(crate::errors::STAGING_UNDELIVERED, "The owner's seat did not append a staging edit in time")
                .with_context("shard", shard.0.into())
        })
    }
}

impl Home {
    /// Posts `edit`, an edit of the staging root of `shard`, an owner seated on another node, for that seat to append, and wakes
    /// the seats. Posting the same edit twice is one post. Answers the delivery's id. A lease-bearing Stage or renewal carries its
    /// `lease_cutoff`, which the seat's append is granted strictly before (see [`StagingWork`]).
    pub fn post_staging(&self, shard: ShardId, edit: &StagingRootEdit, lease_cutoff: Option<Timestamp>) -> Result<Digest> {
        let work = StagingWork::of(edit, lease_cutoff)?;
        let id = work.id;
        self.staging_mail.post(shard, work);
        self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        Ok(id)
    }

    /// The edits home owes `shard`'s seat, in order, which the seat holding it under `epoch` pulls (`HomeSide::staging_work`).
    /// A seat that is not the shard's now is refused `stale`.
    pub fn staging_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<StagingWork>> {
        self.require_seat(shard, epoch)?;
        Ok(self.staging_mail.pending(shard))
    }

    /// Settles what the seat of `shard` under `epoch` acknowledged: each edit was appended to its stream, or no longer applies.
    pub fn staging_done(&self, shard: ShardId, epoch: u64, ids: &[Digest]) -> Result<()> {
        self.require_seat(shard, epoch)?;
        self.staging_mail.settle(shard, ids);
        Ok(())
    }

    /// Waits until the seat of `shard` acknowledged the edit `id`.
    pub async fn staging_settled(&self, shard: ShardId, id: Digest) -> Result<()> {
        self.staging_mail.until(shard, |pending| !pending.iter().any(|held| held.id == id)).await
    }

    /// Waits until the seat of `shard` owes nothing: a verb builds its edit over the owner's head only once every edit posted
    /// before it is on that head.
    pub async fn staging_drained(&self, shard: ShardId) -> Result<()> {
        self.staging_mail.until(shard, <[StagingWork]>::is_empty).await
    }

    /// Whether `shard` is seated under `epoch` now, the one the placement map holds for it.
    pub(super) fn require_seat(&self, shard: ShardId, epoch: u64) -> Result<()> {
        let state = self.lock();
        let placement = state.meta.shard_placement();
        if shard == ShardId::HOME || placement.epoch(shard) != Some(epoch) || placement.seat_of(shard).is_none() {
            return Err(crate::stale("Home's placement no longer seats the shard's writer under this epoch"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rtdb_fold_persisted::history::StagingRoot;

    use super::*;

    /// A guessed fixture: the mail never applies an edit, so any edit names a delivery.
    fn edit() -> StagingRootEdit { StagingRootEdit { predecessor: StagingRoot::EMPTY, next: StagingRoot::EMPTY } }

    #[test]
    fn a_delivery_is_named_by_its_edit_and_decodes_to_it() {
        let work = StagingWork::of(&edit(), None).unwrap();
        assert_eq!(work.edit().unwrap(), edit());
        assert_eq!(work.id, StagingWork::of(&edit(), None).unwrap().id);
    }

    #[test]
    fn an_edit_posted_twice_is_pending_once_and_settles_once() {
        let mail = StagingMail::default();
        let work = StagingWork::of(&edit(), None).unwrap();
        mail.post(ShardId(1), work.clone());
        mail.post(ShardId(1), work.clone());
        assert_eq!(mail.pending(ShardId(1)), vec![work.clone()]);
        assert!(mail.pending(ShardId(2)).is_empty(), "an edit is owed one seat");
        mail.settle(ShardId(1), &[work.id]);
        mail.settle(ShardId(1), &[work.id]);
        assert!(mail.pending(ShardId(1)).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_verb_waits_for_the_seat_and_refuses_busy_when_it_never_answers() {
        let mail = std::sync::Arc::new(StagingMail::default());
        let work = StagingWork::of(&edit(), None).unwrap();
        mail.post(ShardId(1), work.clone());
        let waiting = {
            let (mail, id) = (std::sync::Arc::clone(&mail), work.id);
            tokio::spawn(async move { mail.until(ShardId(1), |pending| !pending.iter().any(|held| held.id == id)).await })
        };
        tokio::task::yield_now().await;
        mail.settle(ShardId(1), &[work.id]);
        waiting.await.unwrap().expect("the seat's acknowledgement ends the wait");

        mail.post(ShardId(1), work);
        let error = mail.until(ShardId(1), <[StagingWork]>::is_empty).await.unwrap_err();
        assert_eq!(error.kind, crate::errors::STAGING_UNDELIVERED.kind, "the edit stays posted for the caller's repeat");
        assert_eq!(mail.pending(ShardId(1)).len(), 1);
    }
}

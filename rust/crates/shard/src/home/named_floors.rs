//! Home's floor mail (R76): the named holds every owner of the database keeps as a durable floor of its own, and which owner took
//! which set.
//!
//! A named `Hold` (and a time pin) is the writer's ordered record on home's line; at home that record is the floor. Every other owner
//! covering the database keeps it too, **in its own stream**: it appends the holds it lacks, and the releases of those the set no
//! longer names, as control entries its own head folds ([`crate::ShardWriter::take_named_floors`]). Its trim, its compaction horizon
//! and its collection then read the floor from its own durable head, so a seated owner keeps it whatever home answers later, past the
//! 600 s a read lease lasts, across a re-seat or a failover of its writer.
//!
//! - **Level-triggered, never a delta.** Home holds the whole set ([`NamedFloors`]) stamped with a version of its line that only moves
//!   up, across home's own restarts included (the sequencer resumes above every version it granted). A seat pulls the whole set with
//!   `FloorWork` and acknowledges the stamp with `FloorDone` once its stream holds it, so a lost reply, a repeated delivery or a seat
//!   that crashed in between is the same delivery, and an owner that missed a release lets the hold go at its next pull.
//! - **Seat-to-home only.** `rtdb.shard.v1` is pulled, as the staging and scope mail are: home wakes the seats ([`Home::post_named_floors`])
//!   and never calls one. An owner that runs in home's process takes the set on the writer's task ([`Home::floors_taken`]).
//! - **Certified admission.** The verb that changed the set answers only once every owner the placement covers acknowledged a stamp at
//!   or above the one it posted ([`Home::await_floors`]); one that does not in time refuses it Busy
//!   [`FLOOR_UNTAKEN`](crate::errors::FLOOR_UNTAKEN), and the set stays posted.
//! - **Soft acknowledgements, durable truth.** Which owner took which stamp is held in memory: a home that resumed knows none, so every
//!   owner takes the resumed set again (a no-op where its stream holds it) before the next admission answers.

use std::{collections::BTreeMap, sync::Mutex, time::Duration};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use rtdb_writer::plane::NamedFloors;
use tokio::sync::Notify;

use super::Home;

/// How long the verb that changed the set waits for every owner to take it before it answers [`FLOOR_UNTAKEN`](crate::errors::FLOOR_UNTAKEN).
pub const FLOOR_WAIT: Duration = Duration::from_secs(30);

struct Book {
    /// The whole set, `through` its stamp.
    floors: NamedFloors,
    /// The newest stamp each owner acknowledged holding in its own stream.
    taken: BTreeMap<ShardId, Version>,
}

/// The named floors home owes every owner, and which stamp each took.
pub(super) struct FloorMail {
    book: Mutex<Book>,
    /// Woken whenever an owner acknowledged a stamp.
    taken: Notify,
}

impl FloorMail {
    /// The set a home holds as it starts or takes over: its head's live named holds, stamped at `last`, the newest version it resumes
    /// above. No owner has acknowledged it yet.
    pub(super) fn resumed(floors: NamedFloors) -> Self {
        Self { book: Mutex::new(Book { floors, taken: BTreeMap::new() }), taken: Notify::new() }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Book> { self.book.lock().unwrap_or_else(|error| error.into_inner()) }

    /// Replaces the set with `floors`, stamped at the greater of `granted` and the stamp held, which only moves up. Answers the stamp.
    fn post(&self, floors: NamedFloors, granted: Version) -> Version {
        let mut book = self.lock();
        let through = granted.max(floors.through).max(book.floors.through);
        book.floors = NamedFloors { through, ..floors };
        through
    }

    fn current(&self) -> NamedFloors { self.lock().floors.clone() }

    /// Records that `shard` holds the set stamped `through` in its own stream; an older acknowledgement changes nothing.
    fn take(&self, shard: ShardId, through: Version) {
        {
            let mut book = self.lock();
            let held = book.taken.entry(shard).or_insert(through);
            *held = (*held).max(through);
        }
        self.taken.notify_waiters();
    }

    /// The first of `owners` that has not acknowledged `through`, `None` once every one has.
    fn untaken(&self, owners: &[ShardId], through: Version) -> Option<ShardId> {
        let book = self.lock();
        owners.iter().copied().find(|shard| book.taken.get(shard).is_none_or(|taken| *taken < through))
    }

    /// Waits until every one of `owners` acknowledged `through`, or `wait` passes: the first owner that did not, `None` once all did.
    async fn until(&self, owners: &[ShardId], through: Version, wait: Duration) -> Option<ShardId> {
        let all = async {
            loop {
                let notified = self.taken.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.untaken(owners, through).is_none() {
                    return;
                }
                notified.await;
            }
        };
        match tokio::time::timeout(wait, all).await {
            Ok(()) => None,
            Err(_) => self.untaken(owners, through),
        }
    }
}

impl Home {
    /// Posts `floors`, the whole set of the database's live named holds as home's writer just recorded them (R76), for every owner to
    /// take, and wakes the seats. Answers the set's stamp, which only moves up: what [`Home::await_floors`] waits for.
    pub fn post_named_floors(&self, floors: NamedFloors) -> Version {
        let granted = self.lock().sequencer.last();
        let through = self.named_floors.post(floors, granted);
        self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        through
    }

    /// The set every owner keeps now: what an owner pulls, and what a receiver takes before its `Adopted`.
    pub fn named_floors(&self) -> NamedFloors { self.named_floors.current() }

    /// The set `shard`'s seat under `epoch` pulls (`HomeSide::floor_work`). A seat that is not the shard's now is refused `stale`.
    pub fn floor_work(&self, shard: ShardId, epoch: u64) -> Result<NamedFloors> {
        self.require_seat(shard, epoch)?;
        Ok(self.named_floors.current())
    }

    /// Settles that the seat of `shard` under `epoch` holds the set stamped `through` in its own stream (`HomeSide::floor_done`).
    pub fn floor_done(&self, shard: ShardId, epoch: u64, through: Version) -> Result<()> {
        self.require_seat(shard, epoch)?;
        self.named_floors.take(shard, through);
        Ok(())
    }

    /// Settles that `shard`, an owner whose writer runs in home's process, holds the set stamped `through` in its own stream.
    pub fn floors_taken(&self, shard: ShardId, through: Version) { self.named_floors.take(shard, through); }

    /// Waits, at most `wait`, until every owner the placement covers other than home acknowledged holding the set stamped `through`
    /// (R76): every shard with a stream of its own, quiet, co-located and seated alike. Refused Busy
    /// [`FLOOR_UNTAKEN`](crate::errors::FLOOR_UNTAKEN) naming the first that did not.
    pub async fn await_floors(&self, through: Version, wait: Duration) -> Result<()> {
        let owners: Vec<ShardId> = self.placement().own_streams().map(|(shard, _)| shard).filter(|shard| *shard != ShardId::HOME).collect();
        match self.named_floors.until(&owners, through, wait).await {
            None => Ok(()),
            Some(shard) => Err(Anomaly::from_code(crate::errors::FLOOR_UNTAKEN,
                "An owner of the database did not take its named history holds in time; repeat the call to finish it")
                .with_context("shard", shard.0.into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::sections::HistoryPin;

    // Fixtures are guesses (unrun): a feed hold `feed` from cursor 7, recorded at 9, ending at keeper time 1_000.
    fn feed(through: u64) -> NamedFloors {
        NamedFloors { through: Version(through), floors: vec![HistoryPin {
            name: "feed".into(), time: 70, expires: 1_000, after: Some(Version(7)), original_at: Some(Version(9)), cursor_started: None,
        }] }
    }

    #[test]
    fn a_stamp_only_moves_up_and_covers_what_home_granted() {
        let mail = FloorMail::resumed(NamedFloors::none());
        assert_eq!(mail.post(feed(9), Version(12)), Version(12), "stamped at the newest grant");
        assert_eq!(mail.post(NamedFloors::none(), Version(5)), Version(12), "never below the stamp held");
        assert!(mail.current().floors.is_empty(), "the newer set replaced the whole set");
    }

    #[tokio::test]
    async fn the_verb_waits_until_every_owner_took_the_stamp_and_names_one_that_did_not() {
        let mail = FloorMail::resumed(NamedFloors::none());
        let through = mail.post(feed(9), Version(9));
        let owners = [ShardId(1), ShardId(2)];
        mail.take(ShardId(1), through);
        assert_eq!(mail.until(&owners, through, Duration::from_millis(10)).await, Some(ShardId(2)));
        mail.take(ShardId(2), Version(8));
        assert_eq!(mail.untaken(&owners, through), Some(ShardId(2)), "an older stamp is not this set");
        mail.take(ShardId(2), through);
        assert_eq!(mail.until(&owners, through, Duration::from_millis(10)).await, None);
        mail.take(ShardId(2), Version(3));
        assert_eq!(mail.untaken(&owners, through), None, "an acknowledgement never moves down");
    }

    #[test]
    fn a_resumed_home_knows_no_acknowledgement_so_every_owner_takes_the_set_again() {
        let mail = FloorMail::resumed(feed(40));
        assert_eq!(mail.untaken(&[ShardId(1)], Version(40)), Some(ShardId(1)));
        assert_eq!(mail.current(), feed(40));
    }
}

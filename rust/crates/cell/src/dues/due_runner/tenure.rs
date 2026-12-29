//! What one tenure of a due shard does next.
//!
//! A tenure keeps the shard's invitations in memory, fires those that are due, and pages the shard's queue to find what it
//! was not told of. One of its acts uses the queue at a time. A stop ends it. Pressure for its node slot ends it too,
//! after one finite sweep of what is due already: nothing is read, merged or split from there on.
//!
//! A repair page that is owed goes before new dues after any other turn, and yields to them after one page. So neither a
//! busy queue nor a long listing holds the other back.
//!
//! `verification/verus/due_tenure` proves the step, and `verification/tla/Tenure` checks its liveness.

#![allow(unexpected_cfgs)]

#[path = "tenure_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tenure_step;
use tenure_step as step;
use tenure_step::Repair;

use rtdb_effects::actor::exclusive::{ExclusiveCore, ExclusiveLaw, Posture};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Phase {
    /// Waits for whatever comes.
    Waiting,
    Merging,
    Splitting,
    /// Between two fires of one batch.
    Batch,
    Firing,
    Paging,
    /// Takes in a listing that is complete. `prune`: what it did not show is gone.
    Closing { prune: bool },
    Ended,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Tenure<T> {
    phase: Phase,
    repair: Repair<T>,
    /// An owed page goes before new dues.
    repair_first: bool,
    /// The listing is between two pages.
    open: bool,
    /// Something changed under the open listing, so a fresh one has to follow it.
    rescan: bool,
    /// A page of the open listing left announced work that has to be tried again.
    retry: bool,
    /// The next listing is the first one, or repeats what the first one does.
    acquire: bool,
    split: bool,
    sweeping: bool,
    scanned: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TenureSource {
    Stop,
    Pressure,
    Repair,
    /// The child that took a slow fire over.
    Child,
    /// The time of the first cached invitation.
    Dues,
    /// What is due already.
    Sweep,
    Ranges,
    Invitations,
    /// The rest of the batch.
    Batch,
}

/// `empty`: the tenure caches no invitation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TenureNews<T> {
    Stop,
    Pressure,
    RepairDue,
    ChildEnded,
    /// The clock reached the first invitation. `ranks`: the node still ranks first for the shard. `taken`: a batch waits
    /// now. `more`: it left due invitations behind.
    Woke { ranks: bool, taken: bool, more: bool },
    /// `own`: this shard's announcements changed. `children`: those of the shards it could split into did.
    Ranges { own: bool, children: bool, empty: bool },
    Armed,
    Removed { empty: bool },
    /// Notices were lost.
    Missed,
    /// No notice comes any more.
    Unlinked,
    /// Another invitation of the batch waits, and the node still ranks first.
    Next,
    Outranked,
    BatchDone { empty: bool },
    /// `retry`: when to look at the queue again after a failure.
    Merged { retry: Option<T> },
    Split { split: bool },
    Fired { retry: Option<T> },
    Page { more: bool, rescan: bool, retry: bool },
    PageFailed { retry: T },
    Closed { empty: bool, retry: T },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TenureAct {
    Merge,
    Split,
    Fire { split: bool },
    ReadPage { acquire: bool },
    CloseListing { prune: bool },
}

#[cfg(verus_keep_ghost)]
verus! {
    impl<T> Tenure<T> {
        /// The acts that a tenure under pressure does no more.
        pub closed spec fn works_on_the_queue(&self) -> bool {
            self.phase is Merging || self.phase is Splitting || self.phase is Paging || self.phase is Closing
        }

        pub closed spec fn sweeps(&self) -> bool { self.sweeping }

        pub closed spec fn has_ended(&self) -> bool { self.phase is Ended }

        pub closed spec fn hears_a_stop(&self) -> bool {
            !(self.phase is Firing || self.phase is Closing || self.phase is Ended)
        }

        pub closed spec fn owes_a_page(&self) -> bool { !(self.repair is Settled) }

        /// The time of the owed page, where one is set.
        pub closed spec fn owed_at(&self) -> Option<T> {
            match self.repair { Repair::At(at) => Some(at), _ => None }
        }

        pub closed spec fn has_listed(&self) -> bool { self.scanned }

        pub closed spec fn waits(&self) -> bool { self.phase is Waiting }

        pub closed spec fn pages(&self) -> bool { self.phase is Paging }

        /// The next owed page goes before new dues.
        pub closed spec fn puts_the_page_first(&self) -> bool { self.repair_first }
    }

    impl<T> ExclusiveLaw for Tenure<T> {
        closed spec fn holds(&self) -> bool {
            &&& self.sweeping ==> !self.works_on_the_queue()
            &&& self.phase is Merging ==> self.split && !self.open
            // What was cached may only be dropped after a listing that nothing changed under.
            &&& self.phase matches Phase::Closing { prune } ==> !self.open && (prune == !self.rescan)
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Tenure<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.holds(), out.owes_a_page(), out.waits()))]
    pub(super) fn new(split: bool) -> Self {
        Self {
            phase: Phase::Waiting, repair: Repair::AtOnce, repair_first: false,
            open: false, rescan: false, retry: false, acquire: true,
            split, sweeping: false, scanned: false,
        }
    }

    /// A listing of the shard was read to its end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has_listed()))]
    pub(super) fn scanned(&self) -> bool {
        self.scanned
    }

    /// Pressure ended the tenure.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.sweeps()))]
    pub(super) fn swept(&self) -> bool {
        self.sweeping
    }

    /// The time of the owed page, where it is not owed at once.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(at) => self.owed_at() == Some(*at) && self.owes_a_page(),
        None => self.owed_at() is None,
    }))]
    pub(super) fn repair_at(&self) -> Option<&T> {
        match &self.repair {
            Repair::At(at) => Some(at),
            Repair::Settled | Repair::AtOnce => None,
        }
    }

    /// The queue changed in a way that only a listing shows. An open listing may have passed the change.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.waits(), out.owes_a_page(), out.repair_first, out.open ==> out.rescan,
            out.sweeping == self.sweeping, out.split == self.split, out.open == self.open,
    ))]
    fn relisting(self) -> Self {
        Self { phase: Phase::Waiting, repair: Repair::AtOnce, repair_first: true, rescan: self.rescan || self.open, ..self }
    }

    /// Waits, or first merges the halves of a shard that may have nothing left.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.waits() || (out.phase is Merging && empty && out.split && !out.open && !out.sweeping),
            out.repair == self.repair, out.repair_first == self.repair_first,
            out.sweeping == self.sweeping, out.split == self.split, out.open == self.open, out.rescan == self.rescan,
    ))]
    fn settling(self, empty: bool) -> Self {
        let merges = empty && self.split && !self.open && !self.sweeping;
        Self { phase: if merges { Phase::Merging } else { Phase::Waiting }, ..self }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.holds() ==> out.holds(),
            news is Stop && self.hears_a_stop() ==> out.has_ended(),
            self.has_ended() ==> out.has_ended(),
            // Pressure is final: the tenure ends at once, or sweeps from here on and works on the queue no more.
            self.sweeps() ==> out.sweeps(),
            news is Pressure && self.works_on_the_queue() && !(self.phase is Closing) ==> out.has_ended() || out.sweeps(),
            news is Pressure && self.waits() ==> out.sweeps(),
            self.sweeps() && self.waits() && news == (TenureNews::<T>::Woke { ranks: true, taken: false, more: false })
                ==> out.has_ended(),
            // An owed page is dropped by nothing but reading it, and goes first after any other turn.
            self.waits() && self.owes_a_page() && !out.pages() && !out.has_ended() ==> out.owes_a_page(),
            self.waits() && (news is Woke || news is Armed || news is Removed || news is Ranges) && !out.has_ended()
                ==> out.puts_the_page_first(),
            self.waits() && !self.sweeps() && self.owes_a_page() && news is RepairDue ==> out.pages(),
    ))]
    fn turn(self, news: TenureNews<T>) -> Self {
        let phase = self.phase;
        match (phase, news) {
            (Phase::Waiting | Phase::Merging | Phase::Splitting | Phase::Batch | Phase::Paging, TenureNews::Stop) => {
                Self { phase: Phase::Ended, ..self }
            }
            (Phase::Merging, TenureNews::Pressure) => Self { phase: Phase::Ended, ..self },
            (Phase::Waiting | Phase::Paging, TenureNews::Pressure) => {
                Self { phase: Phase::Waiting, sweeping: true, repair_first: true, ..self }
            }
            (Phase::Splitting, TenureNews::Pressure) => Self { phase: Phase::Batch, sweeping: true, ..self },

            (Phase::Waiting, TenureNews::RepairDue) => {
                if step::pages_now(self.sweeping, &self.repair) {
                    Self { phase: Phase::Paging, repair_first: false, ..self }
                } else {
                    Self { repair_first: true, ..self }
                }
            }
            (Phase::Waiting, TenureNews::ChildEnded | TenureNews::Missed) => self.relisting(),
            (Phase::Waiting, TenureNews::Armed) => Self { repair_first: true, ..self },
            (Phase::Waiting, TenureNews::Removed { empty }) => Self { repair_first: true, ..self }.settling(empty),
            (Phase::Waiting, TenureNews::Ranges { own, children, empty }) => {
                let told = if own { self.relisting() } else { Self { repair_first: true, ..self } };
                if children { told.settling(empty) } else { told }
            }
            (Phase::Waiting, TenureNews::Unlinked) => Self { phase: Phase::Ended, ..self },
            (Phase::Waiting, TenureNews::Woke { ranks, taken, more }) => {
                let phase = if !ranks || (self.sweeping && !taken) {
                    Phase::Ended
                } else if more && !self.split && !self.sweeping {
                    Phase::Splitting
                } else {
                    Phase::Batch
                };
                Self { phase, repair_first: true, ..self }
            }

            (Phase::Splitting, TenureNews::Split { split }) => Self { phase: Phase::Batch, split, ..self },
            (Phase::Batch, TenureNews::Next) => Self { phase: Phase::Firing, ..self },
            (Phase::Batch, TenureNews::Outranked) => Self { phase: Phase::Ended, ..self },
            // A fire can leave the summary early, also where it only deleted a stale generation. So a listing follows every
            // batch, and an open one is repeated.
            (Phase::Batch, TenureNews::BatchDone { empty }) => {
                if matches!(self.repair, Repair::Settled) {
                    self.relisting().settling(empty)
                } else {
                    Self { phase: Phase::Waiting, rescan: self.rescan || self.open, ..self }.settling(empty)
                }
            }
            (Phase::Firing, TenureNews::Fired { retry }) => {
                let repair = step::after_fire(self.repair, retry);
                Self { phase: Phase::Batch, repair, ..self }
            }
            (Phase::Merging, TenureNews::Merged { retry }) => {
                let repair = step::after_merge(self.repair, retry);
                Self { phase: Phase::Waiting, repair, ..self }
            }

            (Phase::Paging, TenureNews::Page { more, rescan, retry }) => {
                let rescan = self.rescan || rescan;
                let retry = step::leaves_retry(self.retry, retry);
                if more {
                    Self { phase: Phase::Waiting, repair: Repair::AtOnce, open: true, rescan, retry, ..self }
                } else {
                    Self { phase: Phase::Closing { prune: !rescan }, open: false, rescan, retry, scanned: true, ..self }
                }
            }
            (Phase::Paging, TenureNews::PageFailed { retry }) => {
                Self { phase: Phase::Waiting, repair: Repair::At(retry), open: false, ..self }
            }
            (Phase::Closing { prune: _ }, TenureNews::Closed { empty, retry }) => {
                let repair = step::after_listing(self.retry, self.rescan, retry);
                Self { phase: Phase::Waiting, repair, acquire: self.retry, rescan: false, retry: false, ..self }.settling(empty)
            }
            (_, _) => self,
        }
    }

    /// A batch has no rank to sample after its last invitation.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Next <==> ranks == Some(true),
            out is Outranked <==> ranks == Some(false),
            ranks is None ==> out == (TenureNews::<T>::BatchDone { empty }),
    ))]
    pub(super) fn batch_news(ranks: Option<bool>, empty: bool) -> TenureNews<T> {
        match ranks {
            None => TenureNews::BatchDone { empty },
            Some(true) => TenureNews::Next,
            Some(false) => TenureNews::Outranked,
        }
    }

    /// Smaller ranks go first. A sweep keeps only stop, batch, child and sweep sources.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match source {
            TenureSource::Stop => if self.hears_a_stop() { Some(0u8) } else { None },
            TenureSource::Batch => if self.phase is Batch { Some(1u8) } else { None },
            TenureSource::Child => if self.waits() { Some(3u8) } else { None },
            TenureSource::Sweep => if self.waits() && self.sweeps() { Some(4u8) } else { None },
            TenureSource::Pressure => if self.hears_a_stop() && !(self.phase is Batch) && !self.sweeps() { Some(1u8) } else { None },
            TenureSource::Repair => if self.waits() && !self.sweeps() && self.owes_a_page() {
                Some(if self.puts_the_page_first() { 2u8 } else { 7u8 })
            } else { None },
            TenureSource::Dues => if self.waits() && !self.sweeps() { Some(4u8) } else { None },
            TenureSource::Ranges => if self.waits() && !self.sweeps() { Some(5u8) } else { None },
            TenureSource::Invitations => if self.waits() && !self.sweeps() { Some(6u8) } else { None },
        },
    ))]
    fn priority(&self, source: TenureSource) -> Option<u8> {
        match (self.phase, source) {
            (Phase::Waiting | Phase::Merging | Phase::Splitting | Phase::Batch | Phase::Paging, TenureSource::Stop) => Some(0),
            (Phase::Batch, TenureSource::Batch) => Some(1),
            (Phase::Waiting, TenureSource::Child) => Some(3),
            (Phase::Waiting, TenureSource::Sweep) if self.sweeping => Some(4),
            (_, _) if self.sweeping => None,
            (Phase::Waiting | Phase::Merging | Phase::Splitting | Phase::Paging, TenureSource::Pressure) => Some(1),
            (Phase::Waiting, TenureSource::Repair) => {
                if matches!(self.repair, Repair::Settled) { None } else if self.repair_first { Some(2) } else { Some(7) }
            }
            (Phase::Waiting, TenureSource::Dues) => Some(4),
            (Phase::Waiting, TenureSource::Ranges) => Some(5),
            (Phase::Waiting, TenureSource::Invitations) => Some(6),
            (_, _) => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self.phase {
        Phase::Waiting | Phase::Batch => out is Resting,
        Phase::Merging => out == Posture::Acting(TenureAct::Merge),
        Phase::Splitting => out == Posture::Acting(TenureAct::Split),
        Phase::Firing => out == Posture::Acting(TenureAct::Fire { split: self.split }),
        Phase::Paging => out == Posture::Acting(TenureAct::ReadPage { acquire: self.acquire }),
        Phase::Closing { prune } => out == Posture::Acting(TenureAct::CloseListing { prune }),
        Phase::Ended => out is Ended,
    }))]
    fn phase_action(&self) -> Posture<TenureAct> {
        match self.phase {
            Phase::Waiting | Phase::Batch => Posture::Resting,
            Phase::Merging => Posture::Acting(TenureAct::Merge),
            Phase::Splitting => Posture::Acting(TenureAct::Split),
            Phase::Firing => Posture::Acting(TenureAct::Fire { split: self.split }),
            Phase::Paging => Posture::Acting(TenureAct::ReadPage { acquire: self.acquire }),
            Phase::Closing { prune } => Posture::Acting(TenureAct::CloseListing { prune }),
            Phase::Ended => Posture::Ended,
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<T> ExclusiveLaw for Tenure<T> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> ExclusiveCore for Tenure<T> {
    type Source = TenureSource;
    type Message = TenureNews<T>;
    type Act = TenureAct;

    fn step(self, message: TenureNews<T>) -> Self {
        self.turn(message)
    }

    fn posture(&self) -> Posture<TenureAct> {
        self.phase_action()
    }

    fn rank(&self, source: TenureSource) -> Option<u8> {
        self.priority(source)
    }
}

#[cfg(test)]
mod tests;

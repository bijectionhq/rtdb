#![allow(unexpected_cfgs)]

//! What a replay visited: the evidence [`super::Committed`] carries from the image it opened to its applied head.
//!
//! [`Visited::next`] is the only step, and it admits the position right after the head under no older epoch
//! ([`replay_order::admits_entry`]). A gap, a repeated position and an epoch that falls are therefore refused, never
//! passed over. A record that does not open, or that the log no longer retains, forms no step at all: the replay fails, or
//! opens a newer image and starts a new visit. [`Replayed`] is formed only when the visit reached the image's cut.
//!
//! The verified fact is about positions. That the state changed with each step is the fold of the log's record there is
//! `Committed::fold_entry`, which this module does not prove. Under it, the state at the head is the fold of the whole log
//! (`verification/verus/fold/laws.rs` `visited_fold`, Lean `RTDB.System.Multi.SuccessionTokens.Replay.state`).
//!
//! The visit also records which root each coverage record covered. A finished replay's newest covered cut reaches all of
//! them, so a takeover's register edit is never refused for want of a logged root
//! (`verification/rtdb/dependencies/segment_collection/proof.rs` `replayed_takeover`).

use super::replay_order;
use rtdb_value::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The positions of `database`'s log one `Committed` applied since it opened its image. Every position after `start`
/// through `head` was visited once, in order. Those at or below `image` are already folded in the image.
#[derive(Clone, Copy)]
pub(super) struct Visited {
    database: DatabaseId,
    start: u64,
    image: u64,
    head: u64,
    epoch: u64,
    /// The newest covered cut of the image's own history and of the coverage records visited.
    covered: Option<u64>,
    #[cfg(verus_keep_ghost)]
    positions: Ghost<Seq<u64>>,
    /// The cut each visited coverage record covered, by position. The image's own history stands at the start.
    #[cfg(verus_keep_ghost)]
    controls: Ghost<Map<u64, u64>>,
}

/// A finished replay of `database`'s log: every position from its start through its head was visited, and the head is at or
/// past the image.
/// Only [`Visited::replayed`] forms it, and a writer serves only with one.
pub struct Replayed {
    database: DatabaseId,
    start: u64,
    image: u64,
    head: u64,
    epoch: u64,
    floor: u64,
    covered: Option<u64>,
    #[cfg(verus_keep_ghost)]
    positions: Ghost<Seq<u64>>,
    /// The cut each visited coverage record covered, by position. The image's own history stands at the start.
    #[cfg(verus_keep_ghost)]
    controls: Ghost<Map<u64, u64>>,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// Every position after `start` through `head`, once and in order.
    pub open spec fn span(start: u64, head: u64) -> Seq<u64> {
        Seq::new((head - start) as nat, |i: int| (start + 1 + i) as u64)
    }

    /// The later of two covered cuts.
    pub open spec fn later(held: Option<u64>, root: u64) -> Option<u64> {
        match held {
            Some(cut) => if cut < root { Some(root) } else { Some(cut) },
            None => Some(root),
        }
    }

    /// `covered` reaches at least `need`.
    pub open spec fn reaches(covered: Option<u64>, need: Option<u64>) -> bool {
        match need {
            None => true,
            Some(cut) => covered matches Some(have) && cut <= have,
        }
    }

    /// `covered` reaches every recorded coverage.
    pub open spec fn holds(covered: Option<u64>, controls: Map<u64, u64>) -> bool {
        forall|at: u64| controls.contains_key(at) ==> reaches(covered, Some(#[trigger] controls[at]))
    }

    impl Visited {
        pub closed spec fn owner(self) -> DatabaseId { self.database }
        pub closed spec fn origin(self) -> u64 { self.start }
        pub closed spec fn cut(self) -> u64 { self.image }
        pub closed spec fn end(self) -> u64 { self.head }
        pub closed spec fn authority(self) -> u64 { self.epoch }
        pub closed spec fn winner(self) -> Option<u64> { self.covered }
        pub closed spec fn applied(self) -> Seq<u64> { self.positions@ }
        pub closed spec fn recorded(self) -> Map<u64, u64> { self.controls@ }

        #[verifier::type_invariant]
        closed spec fn exact(self) -> bool {
            &&& self.start <= self.head
            &&& self.start <= self.image
            &&& self.positions@ == span(self.start, self.head)
            &&& holds(self.covered, self.controls@)
        }
    }

    impl Replayed {
        pub closed spec fn owner(self) -> DatabaseId { self.database }
        pub closed spec fn origin(self) -> u64 { self.start }
        pub closed spec fn cut(self) -> u64 { self.image }
        pub closed spec fn end(self) -> u64 { self.head }
        pub closed spec fn authority(self) -> u64 { self.epoch }
        pub closed spec fn retained(self) -> u64 { self.floor }
        pub closed spec fn winner(self) -> Option<u64> { self.covered }
        pub closed spec fn applied(self) -> Seq<u64> { self.positions@ }
        pub closed spec fn recorded(self) -> Map<u64, u64> { self.controls@ }

        #[verifier::type_invariant]
        closed spec fn whole(self) -> bool {
            &&& self.start <= self.image <= self.head
            &&& self.positions@ == span(self.start, self.head)
            &&& holds(self.covered, self.controls@)
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Visited {
    /// A state of `database` opened at `image` whose replay starts right after `start`, with nothing visited. An image below
    /// `start` leaves positions that neither it nor the replay holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (start <= image),
            out matches Some(v) ==> v.owner() == database && v.origin() == start && v.cut() == image && v.end() == start
                && v.authority() == 0 && v.winner() is None && v.applied() == Seq::<u64>::empty()
                && v.recorded() == Map::<u64, u64>::empty(),
    ))]
    pub(super) fn opened(database: DatabaseId, start: u64, image: u64) -> Option<Self> {
        if image < start {
            return None;
        }
        #[cfg(verus_keep_ghost)]
        let positions = verus_exec_expr!(Ghost(Seq::<u64>::empty()));
        #[cfg(verus_keep_ghost)]
        proof! { assert(positions@ =~= span(start, start)); }
        #[cfg(verus_keep_ghost)]
        let controls = verus_exec_expr!(Ghost(Map::<u64, u64>::empty()));
        Some(Self {
            database,
            start,
            image,
            head: start,
            epoch: 0,
            covered: None,
            #[cfg(verus_keep_ghost)]
            positions,
            #[cfg(verus_keep_ghost)]
            controls,
        })
    }

    /// The last position visited, or the start when none was.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.end()))]
    pub(super) fn head(&self) -> u64 { self.head }

    /// The epoch of the last record visited.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.authority()))]
    pub(super) fn epoch(&self) -> u64 { self.epoch }

    /// The visit once the record at `position`, written under `epoch`, is applied.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (position == self.end() + 1 && self.authority() <= epoch),
            out matches Some(v) ==> v.owner() == self.owner() && v.origin() == self.origin() && v.cut() == self.cut() && v.end() == position
                && v.authority() == epoch && v.winner() == self.winner()
                && v.applied() == self.applied().push(position) && v.recorded() == self.recorded(),
    ))]
    pub(super) fn next(self, position: u64, epoch: u64) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        let expected = replay_order::following(self.head)?;
        if !replay_order::admits_entry(expected, position, self.epoch, epoch) {
            return None;
        }
        #[cfg(verus_keep_ghost)]
        let positions = verus_exec_expr!(Ghost(self.positions@.push(position)));
        #[cfg(verus_keep_ghost)]
        proof! { assert(positions@ =~= span(self.start, position)); }
        Some(Self {
            database: self.database,
            start: self.start,
            image: self.image,
            head: position,
            epoch,
            covered: self.covered,
            #[cfg(verus_keep_ghost)]
            positions,
            #[cfg(verus_keep_ghost)]
            controls: self.controls,
        })
    }

    /// The visit once a coverage of the root cut at `root` is known: from the record at the head, or from the image's
    /// history before the first step.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.owner() == self.owner(), out.origin() == self.origin(), out.cut() == self.cut(), out.end() == self.end(),
            out.authority() == self.authority(), out.applied() == self.applied(),
            out.winner() == later(self.winner(), root),
            out.recorded() == self.recorded().insert(self.end(), root),
            reaches(out.winner(), self.winner()), reaches(out.winner(), Some(root)),
    ))]
    pub(super) fn covering(self, root: u64) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        let covered = match self.covered {
            Some(cut) => if cut < root { Some(root) } else { Some(cut) },
            None => Some(root),
        };
        #[cfg(verus_keep_ghost)]
        let controls = verus_exec_expr!(Ghost(self.controls@.insert(self.head, root)));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: u64| controls@.contains_key(at) implies
                reaches(covered, Some(#[trigger] controls@[at])) by {
                if at != self.head {
                    assert(self.controls@.contains_key(at));
                    assert(controls@[at] == self.controls@[at]);
                }
            }
        }
        Self {
            database: self.database,
            start: self.start,
            image: self.image,
            head: self.head,
            epoch: self.epoch,
            covered,
            #[cfg(verus_keep_ghost)]
            positions: self.positions,
            #[cfg(verus_keep_ghost)]
            controls,
        }
    }

    /// The finished replay of a state applied through `applied`, which retains the log from `floor` and whose history's
    /// newest covered cut is `covered`. Refused when the state is not where this visit ended, when it has not reached the
    /// image's cut, or when its history lost a covered root this visit holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (applied == self.end() && self.cut() <= self.end() && reaches(covered, self.winner())),
            out matches Some(r) ==> r.owner() == self.owner() && r.origin() == self.origin() && r.cut() == self.cut() && r.end() == applied
                && r.authority() == self.authority() && r.retained() == floor && r.winner() == covered
                && r.applied() == self.applied() && r.recorded() == self.recorded()
                && reaches(r.winner(), self.winner()),
    ))]
    pub(super) fn replayed(self, applied: u64, floor: u64, covered: Option<u64>) -> Option<Replayed> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        let kept = match self.covered {
            None => true,
            Some(cut) => match covered { Some(have) => cut <= have, None => false },
        };
        if applied != self.head || self.head < self.image || !kept {
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: u64| self.controls@.contains_key(at) implies
                reaches(covered, Some(#[trigger] self.controls@[at])) by {
                assert(reaches(self.covered, Some(self.controls@[at])));
            }
        }
        Some(Replayed {
            database: self.database,
            start: self.start,
            image: self.image,
            head: self.head,
            epoch: self.epoch,
            floor,
            covered,
            #[cfg(verus_keep_ghost)]
            positions: self.positions,
            #[cfg(verus_keep_ghost)]
            controls: self.controls,
        })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Replayed {
    /// The database whose log was replayed: the one the opened head names.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owner()))]
    pub fn database(&self) -> DatabaseId { self.database }

    /// The position the replay started right after.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.origin()))]
    pub fn start(&self) -> u64 { self.start }

    /// The cut of the image it opened.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.cut()))]
    pub fn image(&self) -> u64 { self.image }

    /// The last position it applied. Every position from the start to here was visited once, in order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == self.end(),
            self.origin() <= self.cut() <= out,
            self.applied() == span(self.origin(), out),
    ))]
    pub fn head(&self) -> u64 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        self.head
    }

    /// The epoch of the last record it applied.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.authority()))]
    pub fn epoch(&self) -> u64 { self.epoch }

    /// The first position the replayed state still retains.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.retained()))]
    pub fn floor(&self) -> u64 { self.floor }

    /// The newest covered root cut of the replayed history, at or past every coverage record the replay visited.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.winner(), holds(out, self.recorded()),
    ))]
    pub fn covered(&self) -> Option<u64> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        self.covered
    }
}

#[cfg(test)]
mod tests {
    use super::{DatabaseId, Visited};

    const DATABASE: DatabaseId = DatabaseId([1; 16]);

    #[test]
    fn a_visit_takes_only_the_next_position_under_no_older_epoch() {
        let opened = Visited::opened(DATABASE, 4, 4).unwrap();
        assert!(opened.next(4, 1).is_none(), "a repeated position");
        assert!(opened.next(6, 1).is_none(), "a gap");
        let held = opened.next(5, 2).unwrap();
        assert!(held.next(6, 1).is_none(), "an older epoch");
        assert_eq!(held.next(6, 2).unwrap().replayed(6, 5, None).unwrap().head(), 6);
        assert!(Visited::opened(DATABASE, u64::MAX, u64::MAX).unwrap().next(u64::MAX, 1).is_none());
    }

    #[test]
    fn an_image_ahead_of_the_replay_is_not_a_finished_replay() {
        assert!(Visited::opened(DATABASE, 4, 3).is_none(), "position 4 is in neither the image nor the replay");
        let short = Visited::opened(DATABASE, 4, 6).unwrap().next(5, 1).unwrap();
        assert!(short.replayed(5, 5, None).is_none());
        let whole = short.next(6, 1).unwrap().replayed(6, 5, None).unwrap();
        assert_eq!((whole.start(), whole.image(), whole.head(), whole.epoch(), whole.floor()), (4, 6, 6, 1, 5));
    }

    #[test]
    fn a_replay_is_refused_for_another_position_or_a_lost_covered_root() {
        let seen = Visited::opened(DATABASE, 0, 0).unwrap().next(1, 1).unwrap().covering(9).covering(7);
        assert!(seen.replayed(2, 1, Some(9)).is_none());
        assert!(seen.replayed(1, 1, Some(8)).is_none());
        assert!(seen.replayed(1, 1, None).is_none());
        assert_eq!(seen.replayed(1, 1, Some(9)).unwrap().covered(), Some(9));
    }
}

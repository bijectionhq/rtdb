//! Where the replay of one [`super::Committed`] stands: the positions it took, and what became of the rows of each.
//!
//! A replay loop reads its records from an async stream and holds its state behind `&mut`, so Verus does not read the
//! loop. This value is the loop's invariant instead. The loop can only pass it from step to step:
//!
//! 1. [`Standing::due`] admits the next position and no other, so no record is skipped and none is taken twice.
//! 2. [`Due::folded`] says what the record at that position does to the cut of the head. A decision above the cut must
//!    move it to its own version. One at or below it lies in the opened image.
//! 3. [`Standing::shown`] compares that cut with the head's own and gives the only value that moves the applied position
//!    (`Committed::reach`). A decision whose rows were not installed leaves the head's cut behind and is refused, and so
//!    is one that moved the cut although the image held it.
//!
//! The head's cut moves to a decision only in the step that installs its rows (`TransactState::install_head`,
//! `Held::appended`), and `fold-persisted/src/live/install.rs` says which rows those are. That the record folded at a
//! position is the log's own record there is the contract of the readers that deliver it.

#![allow(unexpected_cfgs)]

use super::quiet;
use super::visit::{Replayed, Visited};
use rtdb_storage_encoding::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::algebra::join::mark_covers;
#[cfg(verus_keep_ghost)]
use super::quiet::moves_to;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The records one `Committed` took since it opened its image, and the cut its head has once all of them are folded.
#[derive(Clone, Copy)]
pub(super) struct Standing {
    visited: Visited,
    cut: u64,
    #[cfg(verus_keep_ghost)]
    image_cut: Ghost<u64>,
    #[cfg(verus_keep_ghost)]
    taken: Ghost<Seq<Taken>>,
}

/// An admitted record that is not folded yet.
pub(super) struct Due {
    standing: Standing,
    next: Visited,
}

/// A standing whose cut is the cut of the state's own head.
pub(super) struct Shown {
    standing: Standing,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// One folded record: its position, whether it moves the head's cut, and its version.
    pub ghost struct Taken {
        pub position: u64,
        pub moves: bool,
        pub version: u64,
    }

    /// The cut of the head once `taken` is folded over an image at `image_cut`.
    #[verifier::opaque]
    pub open spec fn reached(image_cut: u64, taken: Seq<Taken>) -> u64
        decreases taken.len(),
    {
        if taken.len() == 0 {
            image_cut
        } else {
            moves_to(taken.last().moves, taken.last().version, reached(image_cut, taken.drop_last()))
        }
    }

    impl Standing {
        pub closed spec fn visit(self) -> Visited { self.visited }
        pub closed spec fn at(self) -> u64 { self.cut }
        pub closed spec fn opened_at(self) -> u64 { self.image_cut@ }
        pub closed spec fn records(self) -> Seq<Taken> { self.taken@ }

        pub(super) open spec fn exact(self) -> bool {
            &&& self.at() == reached(self.opened_at(), self.records())
            &&& self.records().len() == self.visit().applied().len()
            &&& forall|i: int| 0 <= i < self.records().len() ==>
                (#[trigger] self.records()[i]).position == self.visit().applied()[i]
        }

        #[verifier::type_invariant]
        closed spec fn holds(self) -> bool { self.exact() }
    }

    impl Due {
        pub closed spec fn before(self) -> Standing { self.standing }
        pub closed spec fn step(self) -> Visited { self.next }

        #[verifier::type_invariant]
        closed spec fn admitted(self) -> bool {
            self.next.applied() == self.standing.visited.applied().push(self.next.end())
        }
    }

    impl Shown {
        pub closed spec fn whole(self) -> Standing { self.standing }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Standing {
    /// A state of `database` opened at `image`, whose head is at `cut` and whose replay starts right after `start`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (start <= image),
            out matches Some(s) ==> s.visit().owner() == database && s.visit().origin() == start && s.visit().cut() == image && s.visit().end() == start
                && s.at() == cut && s.opened_at() == cut && s.records() == Seq::<Taken>::empty(),
    ))]
    pub(super) fn opened(database: DatabaseId, start: u64, image: u64, cut: u64) -> Option<Self> {
        let visited = Visited::opened(database, start, image)?;
        #[cfg(verus_keep_ghost)]
        let image_cut = verus_exec_expr!(Ghost(cut));
        #[cfg(verus_keep_ghost)]
        let taken = verus_exec_expr!(Ghost(Seq::<Taken>::empty()));
        #[cfg(verus_keep_ghost)]
        proof! { assert(reached(cut, taken@) == cut) by { reveal(reached); } }
        Some(Self {
            visited,
            cut,
            #[cfg(verus_keep_ghost)]
            image_cut,
            #[cfg(verus_keep_ghost)]
            taken,
        })
    }

    /// The record at `position`, written under `epoch`, when it is the next one under no older epoch.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (position == self.visit().end() + 1 && self.visit().authority() <= epoch),
            out matches Some(due) ==> due.before() == self && due.step().end() == position
                && due.step().authority() == epoch && due.step().origin() == self.visit().origin()
                && due.step().cut() == self.visit().cut() && due.step().owner() == self.visit().owner(),
    ))]
    pub(super) fn due(self, position: u64, epoch: u64) -> Option<Due> {
        let next = self.visited.next(position, epoch)?;
        Some(Due { standing: self, next })
    }

    /// The same standing once a coverage of the root cut at `root` is known ([`Visited::covering`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.at() == self.at(), out.opened_at() == self.opened_at(), out.records() == self.records(),
            out.visit().owner() == self.visit().owner(),
            out.visit().applied() == self.visit().applied(), out.visit().end() == self.visit().end(),
            out.visit().recorded() == self.visit().recorded().insert(self.visit().end(), root),
    ))]
    pub(super) fn covering(self, root: u64) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        let visited = self.visited.covering(root);
        Self {
            visited,
            cut: self.cut,
            #[cfg(verus_keep_ghost)]
            image_cut: self.image_cut,
            #[cfg(verus_keep_ghost)]
            taken: self.taken,
        }
    }

    /// This standing for a state whose head is at `cut`. Refused at any other cut than the one the taken records give.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (cut == self.at()),
            out matches Some(shown) ==> shown.whole() == self,
    ))]
    pub(super) fn shown(self, cut: u64) -> Option<Shown> {
        if cut != self.cut { return None; }
        Some(Shown { standing: self })
    }

    /// The finished replay ([`Visited::replayed`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (applied == self.visit().end() && self.visit().cut() <= self.visit().end()
                && mark_covers(covered, self.visit().winner())),
            out matches Some(r) ==> r.applied() == self.visit().applied() && r.end() == applied
                && r.cut() == self.visit().cut() && r.origin() == self.visit().origin()
                && r.owner() == self.visit().owner() && r.retained() == floor && r.winner() == covered,
    ))]
    pub(super) fn replayed(self, applied: u64, floor: u64, covered: Option<u64>) -> Option<Replayed> {
        self.visited.replayed(applied, floor, covered)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Due {
    /// Only a decision moves the cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.visit() == self.step(), out.opened_at() == self.before().opened_at(),
            out.at() == moves_to(moves_cut, at, self.before().at()),
            out.records() == self.before().records().push(
                Taken { position: self.step().end(), moves: moves_cut, version: at }),
    ))]
    pub(super) fn folded(self, moves_cut: bool, at: u64) -> Standing {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        let Due { standing, next } = self;
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&standing); }
        let cut = quiet::moved(moves_cut, at, standing.cut);
        #[cfg(verus_keep_ghost)]
        let taken = verus_exec_expr!(Ghost(standing.taken@.push(
            Taken { position: next.end(), moves: moves_cut, version: at })));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(taken@.drop_last() =~= standing.taken@);
            assert(taken@.last() == Taken { position: next.end(), moves: moves_cut, version: at });
            assert(reached(standing.image_cut@, taken@) == cut) by { reveal(reached); }
            assert forall|i: int| 0 <= i < taken@.len() implies
                (#[trigger] taken@[i]).position == next.applied()[i] by {
                if i < standing.taken@.len() { assert(taken@[i] == standing.taken@[i]); }
            }
        }
        Standing {
            visited: next,
            cut,
            #[cfg(verus_keep_ghost)]
            image_cut: verus_exec_expr!(Ghost(standing.image_cut@)),
            #[cfg(verus_keep_ghost)]
            taken,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Shown {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.whole(), out.exact()))]
    pub(super) fn standing(self) -> Standing {
        let Shown { standing } = self;
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&standing); }
        standing
    }

    /// The last position taken.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.whole().visit().end()))]
    pub(super) fn head(&self) -> u64 { self.standing.visited.head() }

    /// The epoch of the last record taken.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.whole().visit().authority()))]
    pub(super) fn epoch(&self) -> u64 { self.standing.visited.epoch() }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{DatabaseId, Standing};

    #[test]
    fn a_decision_whose_rows_were_not_installed_is_not_shown() {
        let opened = Standing::opened(DatabaseId([1; 16]), 4, 6, 6).unwrap();
        // The image holds the decision at 5, so the head stays at the image's cut.
        let covered = opened.due(5, 1).unwrap().folded(true, 5);
        assert!(covered.shown(6).is_some());
        assert!(covered.shown(5).is_none());
        // A control record moves nothing, and the decision at 7 moves the head to itself.
        let decided = covered.due(6, 1).unwrap().folded(false, 6).due(7, 1).unwrap().folded(true, 7);
        assert!(decided.shown(6).is_none(), "the rows of 7 were not installed");
        assert_eq!(decided.shown(7).unwrap().head(), 7);
        assert!(decided.due(7, 1).is_none(), "a record is taken once");
        assert!(decided.due(9, 1).is_none(), "a record is not skipped");
    }
}

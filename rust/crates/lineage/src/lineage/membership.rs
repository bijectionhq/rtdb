//! What one database's lineage register decides: whether an attempt may still bear the database, whether a child may join
//! it, whether the register may end, and who may still come to read through it once its disposal closed it.
//!
//! `verification/verus/lineage_membership` mounts this file. Its law is `RTDB.System.Compose.Lifecycle`: over every order
//! of births, links, disposals and crashes, an ended id is never born again, no id is spent while a child is linked to it,
//! a stopped link or unlink can always be finished, and a closed database gets no new reader.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One read of a database's register.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Membership {
    /// The register names the parent the database was born of.
    pub born: bool,
    /// The id is spent: its birth was refused, its disposal unlinked it, or it ended.
    pub spent: bool,
    /// The children linked and not yet unlinked, an edit in progress included.
    pub children: u64,
    /// A link or an unlink was started and not finished.
    pub editing: bool,
    /// A fork edge is open.
    pub edges: bool,
    /// The database lets no new reader in: its disposal asks who reads, and later deletes what one would read.
    pub closed: bool,
}

/// What an attempt to bear the database finds.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Bearing {
    /// No attempt recorded a parent: this one does.
    Record,
    /// An attempt at the same birth did.
    Recorded,
    /// The database was born of another parent or at another cut.
    Other,
    Spent,
}

/// What a link to the database as parent finds.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Joining {
    /// The parent counts this many children with the new one.
    Join(u64),
    /// The parent ended or is about to: its disposal found nothing linked to it.
    Spent,
    Full,
}

/// Whether the database's disposal may spend the id, and later leave nothing else in the register.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Ending {
    End,
    Ended,
    /// An unfinished link or unlink has to be finished first.
    Settle,
    /// A child or an open edge still needs the database.
    Held,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Only the spent id is left.
pub open spec fn ended(born: bool, spent: bool) -> bool { spent && !born }

/// Some attempt bore the database or still may, and nothing has ended it.
pub open spec fn bears(born: bool, spent: bool) -> bool { born && !spent }

/// Nothing links to the database any more.
pub open spec fn unheld(children: nat, editing: bool, edges: bool) -> bool { children == 0 && !editing && !edges }

/// A new fork edge may open. `closed` says that the disposal of the database lets no new reader in.
pub open spec fn opens(spent: bool, closed: bool) -> bool { !spent && !closed }

/// A child may link to the database. `edge` says that the child's own fork edge is open in the same read.
pub open spec fn admits(spent: bool, closed: bool, edge: bool) -> bool { !spent && (!closed || edge) }

}

impl Membership {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ended(self.born, self.spent)))]
    pub fn ended(self) -> bool { self.spent && !self.born }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bears(self.born, self.spent)))]
    pub fn bears(self) -> bool { self.born && !self.spent }

    /// `same` is whether the recorded birth is the one the attempt names.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Bearing::Record => !self.born && !self.spent,
        Bearing::Recorded => bears(self.born, self.spent) && same,
        Bearing::Other => bears(self.born, self.spent) && !same,
        Bearing::Spent => self.spent,
    }))]
    pub fn bear(self, same: bool) -> Bearing {
        if self.spent {
            Bearing::Spent
        } else if !self.born {
            Bearing::Record
        } else if same {
            Bearing::Recorded
        } else {
            Bearing::Other
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Joining::Join(children) => !self.spent && children == self.children + 1,
        Joining::Spent => self.spent,
        Joining::Full => !self.spent && self.children == u64::MAX,
    }))]
    pub fn join(self) -> Joining {
        if self.spent {
            Joining::Spent
        } else if self.children == u64::MAX {
            Joining::Full
        } else {
            Joining::Join(self.children + 1)
        }
    }

    /// Whether a fork edge that is not open yet may open.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == opens(self.spent, self.closed)))]
    pub fn opens(self) -> bool { !self.spent && !self.closed }

    /// Whether a child that is not linked yet may link; `edge` is whether its own fork edge is open. Once the database is
    /// closed only such a child may: whoever read the edges after the close has seen it. An unlink may still count a child
    /// that never was linked ([`Self::join`]), since it takes that child off again.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admits(self.spent, self.closed, edge)))]
    pub fn admits(self, edge: bool) -> bool { !self.spent && (!self.closed || edge) }

    /// Whether nothing links to the database, so that once it is closed nothing ever will. A closed database with a child, an
    /// edge or an edit still has readers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.spent || unheld(self.children as nat, self.editing, self.edges)),
    ))]
    pub fn closes(self) -> bool { self.spent || !self.held() }

    /// Whether something links to the database. Then it is alive, and neither a settled birth nor a disposal spends its id.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !unheld(self.children as nat, self.editing, self.edges)))]
    pub fn held(self) -> bool { self.children != 0 || self.editing || self.edges }

    /// The count once one linked child has left, or an unfinished link was withdrawn. `None` when none was counted.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(children) => children + 1 == self.children,
        None => self.children == 0,
    }))]
    pub fn leave(self) -> Option<u64> {
        if self.children == 0 { None } else { Some(self.children - 1) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Ending::End => !ended(self.born, self.spent) && unheld(self.children as nat, self.editing, self.edges),
        Ending::Ended => ended(self.born, self.spent),
        Ending::Settle => !ended(self.born, self.spent) && self.editing,
        Ending::Held => !ended(self.born, self.spent) && !self.editing && (self.children > 0 || self.edges),
    }))]
    pub fn end(self) -> Ending {
        if self.ended() {
            Ending::Ended
        } else if self.editing {
            Ending::Settle
        } else if self.held() {
            Ending::Held
        } else {
            Ending::End
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FRESH: Membership = Membership { born: false, spent: false, children: 0, editing: false, edges: false, closed: false };

    #[test]
    fn a_spent_id_is_never_borne_and_takes_no_child() {
        for (born, same) in [(false, false), (false, true), (true, false), (true, true)] {
            assert_eq!(Membership { born, spent: true, ..FRESH }.bear(same), Bearing::Spent);
        }
        assert_eq!(FRESH.bear(false), Bearing::Record);
        let born = Membership { born: true, ..FRESH };
        assert_eq!((born.bear(true), born.bear(false)), (Bearing::Recorded, Bearing::Other));
        assert_eq!(born.join(), Joining::Join(1));
        for born in [false, true] {
            assert_eq!(Membership { born, spent: true, ..FRESH }.join(), Joining::Spent);
        }
        assert_eq!(Membership { children: u64::MAX, ..FRESH }.join(), Joining::Full);
    }

    #[test]
    fn a_closed_database_opens_no_edge_and_links_only_the_child_whose_edge_is_open() {
        let [spent, closed] = [Membership { spent: true, ..FRESH }, Membership { closed: true, ..FRESH }];
        assert!(FRESH.opens() && !closed.opens() && !spent.opens());
        assert!(FRESH.admits(false) && closed.admits(true) && !closed.admits(false) && !spent.admits(true));
        for closed in [false, true] {
            let free = Membership { closed, ..FRESH };
            assert!(free.closes());
            for held in [Membership { children: 1, ..free }, Membership { editing: true, ..free }, Membership { edges: true, ..free }] {
                assert!(!held.closes(), "what something links to is not free, closed or not");
            }
        }
        assert!(spent.closes());
        assert_eq!(closed.end(), Ending::End, "a closed database still has to end");
    }

    #[test]
    fn a_register_ends_only_when_nothing_links_to_it() {
        assert_eq!(FRESH.end(), Ending::End);
        assert_eq!(Membership { children: 1, ..FRESH }.end(), Ending::Held);
        assert_eq!(Membership { edges: true, ..FRESH }.end(), Ending::Held);
        assert_eq!(Membership { children: 1, editing: true, ..FRESH }.end(), Ending::Settle);
        assert_eq!(Membership { spent: true, ..FRESH }.end(), Ending::Ended);
        assert_eq!(Membership { born: true, spent: true, ..FRESH }.end(), Ending::End, "an unlinked database still has to end");
        assert_eq!((FRESH.leave(), Membership { children: 2, ..FRESH }.leave()), (None, Some(1)));
    }
}

//! What one database's lineage register decides, and what each decision stores: whether an attempt may still bear the
//! database, whether a child may join it, how a link or unlink ends, and whether the id may be spent and the register end.
//!
//! `verification/verus/lineage_membership` mounts this file. Its law is `RTDB.System.Compose.Lifecycle`: over every order
//! of births, links, disposals and crashes, an ended id is never born again, no id is spent while a child is linked to it,
//! a stopped link or unlink can always be finished, and a closed database gets no new reader. Each value returned here to be stored is one `Lifecycle.Step`
//! (`bear_is_a_step` and its siblings), and `lineage.rs` stores it by one compare-and-swap of the register it was read from.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What became of the birth of a database, decided once. An attempt whose request has no known outcome may still store
/// the birth object, so a lookup of that object alone settles nothing. Both answers are written to this one register.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fate {
    /// An attempt may still bear the database.
    Open,
    /// A root object of the database was stored while its fate was open.
    Borne,
    /// No attempt bears the database any more. A root object that lands later makes nothing.
    Never,
}

/// One read of a database's register. `P` is a recorded birth and `E` a link or unlink in progress.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub struct Membership<P, E> {
    /// The parent the database was born of.
    pub born: Option<P>,
    /// The id is spent: its birth was refused, its disposal unlinked it, or it ended.
    pub spent: bool,
    /// The children linked and not yet unlinked, an edit in progress included.
    pub children: u64,
    /// The link or unlink that was started and not finished.
    pub edit: Option<E>,
    /// A fork edge is open.
    pub edges: bool,
    /// The last unlink of this database that found something linked to it.
    pub refused: Option<u128>,
    /// The database lets no new reader in: its disposal asks who reads, and later deletes what one would read.
    pub closed: bool,
    /// What became of the birth.
    pub birth: Fate,
}

/// What an attempt to bear the database finds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub enum Bearing<P, E> {
    /// No attempt recorded a parent: this one stores its own.
    Record(Membership<P, E>),
    /// An attempt at the same birth did.
    Recorded,
    /// The database was born of another parent or at another cut.
    Other,
    Spent,
}

/// What a link or an unlink finds on the parent.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub enum Beginning<P, E> {
    /// The parent stores the edit and counts the child from now on.
    Begin(Membership<P, E>),
    /// The parent ended or is about to: its disposal found nothing linked to it.
    Spent,
    /// Another edit has to be finished first.
    Busy,
    Full,
}

/// How a link or an unlink ends.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: lineage_membership
pub enum Finish {
    /// The child is alive and was born of this parent.
    Link,
    /// The child of the link is spent.
    Withdraw,
    /// The unlink spent the child.
    Leave,
    /// Something is linked to the child, which was linked before the unlink.
    Keep,
    /// Something is linked to the child, which was never linked: the unlink counted it first.
    Uncount,
}

/// What an unlink finds on the child, or the disposal of a child whose parent is spent.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub enum Spending<P, E> {
    Spend(Membership<P, E>),
    /// Something is linked to the child. It keeps this answer for every helper of the unlink.
    Refuse(Membership<P, E>),
    /// A helper of the same unlink was refused.
    Refused,
    Held,
    Spent,
}

/// What the disposal of a database without a parent finds, or the refusal of a birth.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub enum Founding<P, E> {
    Spend(Membership<P, E>),
    Spent,
    /// The database has a parent after all.
    Born,
    Held,
}

/// Whether the register may keep nothing but the spent id.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub enum Ending<P, E> {
    End(Membership<P, E>),
    Ended,
    /// The id is not spent, or something still needs the database.
    Held,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Only the spent id is left.
// lean-link: lineage_membership = RTDB.System.Compose.Lifecycle.ended
pub open spec fn ended_spec(born: bool, spent: bool) -> bool { spent && !born }

/// Some attempt bore the database or still may, and nothing has ended it.
// lean-link: lineage_membership = RTDB.System.Compose.Lifecycle.bears
pub open spec fn bears_spec(born: bool, spent: bool) -> bool { born && !spent }

/// No attempt bears the database from here on.
pub open spec fn refused(spent: bool, birth: Fate) -> bool { spent || birth is Never }

/// Whatever an attempt under a fork edge still does, that edge keeps nothing that a born child needs. `elsewhere` says
/// that the database was born of another parent than the one with the edge.
pub open spec fn settled(spent: bool, birth: Fate, elsewhere: bool) -> bool { spent || !(birth is Open) || elsewhere }

/// Nothing links to the database any more.
// lean-link: lineage_membership = RTDB.System.Compose.Lifecycle.unheld
pub open spec fn unheld(children: nat, editing: bool, edges: bool) -> bool { children == 0 && !editing && !edges }

/// A new fork edge may open. `closed` says that the disposal of the database lets no new reader in.
// lean-link: lineage_membership = RTDB.System.Compose.Lifecycle.opens
pub open spec fn opens_spec(spent: bool, closed: bool) -> bool { !spent && !closed }

/// A child may link to the database. `edge` says that the child's own fork edge is open in the same read.
// lean-link: lineage_membership = RTDB.System.Compose.Lifecycle.admits
pub open spec fn admits_spec(spent: bool, closed: bool, edge: bool) -> bool { !spent && (!closed || edge) }

/// A link or an unlink may start on the parent.
// lean-link: lineage_membership = RTDB.System.Compose.Lifecycle.starts
pub open spec fn starts(spent: bool, editing: bool) -> bool { !spent && !editing }

/// The parent stops counting the child.
// lean-link: lineage_membership = RTDB.System.Compose.Lifecycle.leaves
pub open spec fn leaves_spec(how: Finish) -> bool { how is Withdraw || how is Leave || how is Uncount }

impl<P, E> Membership<P, E> {
    pub open spec fn free(self) -> bool { unheld(self.children as nat, self.edit is Some, self.edges) }
}

}

impl Finish {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leaves_spec(*self)))]
    pub fn leaves(&self) -> bool {
        match self {
            Finish::Withdraw | Finish::Leave | Finish::Uncount => true,
            Finish::Link | Finish::Keep => false,
        }
    }
}

impl<P, E> Membership<P, E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ended_spec(self.born is Some, self.spent)))]
    pub fn ended(&self) -> bool { self.spent && self.born.is_none() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bears_spec(self.born is Some, self.spent)))]
    pub fn bears(&self) -> bool { self.born.is_some() && !self.spent }

    /// Whether something links to the database. Then it is alive, and neither a settled birth nor a disposal spends its id.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !self.free()))]
    pub fn held(&self) -> bool { self.children != 0 || self.edit.is_some() || self.edges }

    /// Whether no attempt bears the database any more: its id is spent, or its birth was refused for good.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == refused(self.spent, self.birth)))]
    pub fn refused_for_good(&self) -> bool { self.spent || matches!(self.birth, Fate::Never) }

    /// Decides the birth, once. `rooted` is whether a root object of the database was found stored, and `over` whether no
    /// attempt may bear it from here on. `None` when it is decided already, or when nothing decides it yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(next) => !self.spent && self.birth is Open && (rooted || over)
            && next == (Membership { birth: if rooted { Fate::Borne } else { Fate::Never }, ..self }),
        None => self.spent || !(self.birth is Open) || (!rooted && !over),
    }))]
    pub fn settle_birth(self, rooted: bool, over: bool) -> Option<Self> {
        if self.spent || !matches!(self.birth, Fate::Open) {
            None
        } else if rooted {
            Some(Membership { birth: Fate::Borne, ..self })
        } else if over {
            Some(Membership { birth: Fate::Never, ..self })
        } else {
            None
        }
    }

    /// An attempt bears the database of `parent`. `same` is whether the recorded birth is the one the attempt names.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Bearing::Record(next) =>
            self.born is None && !refused(self.spent, self.birth) && next == (Membership { born: Some(parent), ..self }),
        Bearing::Recorded => bears_spec(self.born is Some, self.spent) && !refused(self.spent, self.birth) && same,
        Bearing::Other => bears_spec(self.born is Some, self.spent) && !refused(self.spent, self.birth) && !same,
        Bearing::Spent => refused(self.spent, self.birth),
    }))]
    pub fn bear(self, parent: P, same: bool) -> Bearing<P, E> {
        if self.refused_for_good() {
            Bearing::Spent
        } else if self.born.is_none() {
            Bearing::Record(Membership { born: Some(parent), ..self })
        } else if same {
            Bearing::Recorded
        } else {
            Bearing::Other
        }
    }

    /// Whether a fork edge that is not open yet may open.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == opens_spec(self.spent, self.closed)))]
    pub fn opens(&self) -> bool { !self.spent && !self.closed }

    /// Whether a child that is not linked yet may link; `edge` is whether its own fork edge is open. Once the database is
    /// closed only such a child may: whoever read the edges after the close has seen it. An unlink may still count a child
    /// that never was linked ([`Self::begin`]), since it takes that child off again.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admits_spec(self.spent, self.closed, edge)))]
    pub fn admits(&self, edge: bool) -> bool { !self.spent && (!self.closed || edge) }

    /// Whether nothing links to the database, so that once it is closed nothing ever will. A closed database with a child, an
    /// edge or an edit still has readers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.spent || self.free())))]
    pub fn closes(&self) -> bool { self.spent || !self.held() }

    /// Whether no birth of this child needs its fork edge on a parent any more, whichever attempt opened it. `here` is whether
    /// the recorded birth is of that parent. Until the child is borne, only the edge keeps the files that it will read: a
    /// child without a root object is counted by nobody, and the attempt that stores one may still be running. Once it is
    /// borne, its root object keeps them. The object follows the link, so a borne child is linked.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == settled(self.spent, self.birth, self.born is Some && !here)))]
    pub fn settles_edge(&self, here: bool) -> bool {
        self.spent || !matches!(self.birth, Fate::Open) || (self.born.is_some() && !here)
    }

    /// Whether nobody reads through this child's birth reference to a catalog of some owner. `owned` is whether the recorded
    /// birth leads to that owner, or may. `founded` is whether the child's birth record says that it founded its family.
    /// A register without a birth says nothing by itself, whatever links to the database: an attempt may still bear it, or
    /// the register was lost and a later fork of the database wrote it again. A founder's record is create-only and refuses
    /// an attempt of another family before that attempt writes a reference.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (
        self.spent || (self.born is Some && !owned) || (self.born is None && founded)
    )))]
    pub fn settles_reference(&self, owned: bool, founded: bool) -> bool {
        if self.spent { true } else if self.born.is_some() { !owned } else { founded }
    }

    /// Lets no new reader in, for good. `None` when none is let in already.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(next) => opens_spec(self.spent, self.closed) && next == (Membership { closed: true, ..self }),
        None => !opens_spec(self.spent, self.closed),
    }))]
    pub fn close(self) -> Option<Self> {
        if self.opens() { Some(Membership { closed: true, ..self }) } else { None }
    }

    /// The database as parent starts `edit` of a child. `counted` is whether it counts that child already.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Beginning::Begin(next) => starts(self.spent, self.edit is Some)
            && next == (Membership { children: next.children, edit: Some(edit), ..self })
            && next.children == self.children + (if counted { 0int } else { 1int }),
        Beginning::Spent => self.spent,
        Beginning::Busy => !self.spent && self.edit is Some,
        Beginning::Full => starts(self.spent, self.edit is Some) && !counted && self.children == u64::MAX,
    }))]
    pub fn begin(self, edit: E, counted: bool) -> Beginning<P, E> {
        if self.spent {
            Beginning::Spent
        } else if self.edit.is_some() {
            Beginning::Busy
        } else if counted {
            Beginning::Begin(Membership { edit: Some(edit), ..self })
        } else if self.children == u64::MAX {
            Beginning::Full
        } else {
            let children = self.children + 1;
            Beginning::Begin(Membership { children, edit: Some(edit), ..self })
        }
    }

    /// The database as parent ends its edit. `None` when it has none, or counts no child that could leave.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(next) => self.edit is Some
            && next == (Membership { children: next.children, edit: None, ..self })
            && next.children + (if leaves_spec(how) { 1int } else { 0int }) == self.children,
        None => self.edit is None || (leaves_spec(how) && self.children == 0),
    }))]
    pub fn finish(self, how: Finish) -> Option<Self> {
        let leaves = how.leaves();
        if self.edit.is_none() || (leaves && self.children == 0) {
            None
        } else {
            let children = if leaves { self.children - 1 } else { self.children };
            Some(Membership { children, edit: None, ..self })
        }
    }

    /// Spends the id unless something is linked to the database. `unlink` is the unlink on the parent's register, or none
    /// when the parent is spent and counts no child.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Spending::Spend(next) => !self.spent && (unlink is Some ==> self.refused != unlink) && self.free()
            && next == (Membership { spent: true, ..self }),
        Spending::Refuse(next) => !self.spent && unlink is Some && self.refused != unlink && !self.free()
            && next == (Membership { refused: unlink, ..self }),
        Spending::Refused => !self.spent && unlink is Some && self.refused == unlink,
        Spending::Held => !self.spent && unlink is None && !self.free(),
        Spending::Spent => self.spent,
    }))]
    pub fn spend(self, unlink: Option<u128>) -> Spending<P, E> {
        let answered = match (unlink, self.refused) {
            (Some(asked), Some(refused)) => asked == refused,
            _ => false,
        };
        if self.spent {
            Spending::Spent
        } else if answered {
            Spending::Refused
        } else if !self.held() {
            Spending::Spend(Membership { spent: true, ..self })
        } else if unlink.is_some() {
            Spending::Refuse(Membership { refused: unlink, ..self })
        } else {
            Spending::Held
        }
    }

    /// Spends the id of a database that no attempt bore.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Founding::Spend(next) => self.born is None && !self.spent && self.free()
            && next == (Membership { spent: true, ..self }),
        Founding::Spent => self.spent,
        Founding::Born => bears_spec(self.born is Some, self.spent),
        Founding::Held => self.born is None && !self.spent && !self.free(),
    }))]
    pub fn spend_unborn(self) -> Founding<P, E> {
        if self.spent {
            Founding::Spent
        } else if self.born.is_some() {
            Founding::Born
        } else if self.held() {
            Founding::Held
        } else {
            Founding::Spend(Membership { spent: true, ..self })
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Ending::End(next) => self.born is Some && self.spent && self.free() && next == (Membership {
            born: None::<P>, spent: true, children: 0, edit: None::<E>, edges: false, refused: None::<u128>, closed: false,
            birth: Fate::Open,
        }),
        Ending::Ended => ended_spec(self.born is Some, self.spent),
        Ending::Held => !self.spent || (self.born is Some && !self.free()),
    }))]
    pub fn end(self) -> Ending<P, E> {
        if self.ended() {
            Ending::Ended
        } else if !self.spent || self.held() {
            Ending::Held
        } else {
            Ending::End(Membership {
                born: None, spent: true, children: 0, edit: None, edges: false, refused: None, closed: false,
                birth: Fate::Open,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Register = Membership<u8, u8>;
    const FRESH: Register = Membership {
        born: None, spent: false, children: 0, edit: None, edges: false, refused: None, closed: false,
        birth: Fate::Open,
    };

    #[test]
    fn a_spent_id_is_never_borne_and_takes_no_child() {
        for born in [None, Some(1)] {
            for same in [false, true] {
                assert_eq!(Register { born, spent: true, ..FRESH }.bear(1, same), Bearing::Spent);
                assert_eq!(Register { born, spent: true, ..FRESH }.begin(9, same), Beginning::Spent);
            }
        }
        let born = || Register { born: Some(1), ..FRESH };
        assert_eq!(FRESH.bear(1, false), Bearing::Record(born()));
        assert_eq!((born().bear(1, true), born().bear(2, false)), (Bearing::Recorded, Bearing::Other));
    }

    #[test]
    fn an_edit_counts_its_child_until_it_leaves() {
        let begun = |children| Register { children, edit: Some(9), ..FRESH };
        assert_eq!(FRESH.begin(9, false), Beginning::Begin(begun(1)));
        assert_eq!(Register { children: 1, ..FRESH }.begin(9, true), Beginning::Begin(begun(1)));
        assert_eq!(begun(1).begin(8, false), Beginning::Busy);
        assert_eq!(Register { children: u64::MAX, ..FRESH }.begin(9, false), Beginning::Full);
        for (how, children) in
            [(Finish::Link, 2), (Finish::Keep, 2), (Finish::Withdraw, 1), (Finish::Leave, 1), (Finish::Uncount, 1)]
        {
            assert_eq!(begun(2).finish(how), Some(Register { children, ..FRESH }));
        }
        assert_eq!((begun(0).finish(Finish::Leave), FRESH.finish(Finish::Link)), (None, None));
    }

    #[test]
    fn an_id_is_spent_only_when_nothing_links_to_it() {
        let spent = || Register { spent: true, ..FRESH };
        assert_eq!((FRESH.spend(Some(7)), FRESH.spend(None)), (Spending::Spend(spent()), Spending::Spend(spent())));
        assert_eq!((FRESH.spend_unborn(), spent().spend_unborn()), (Founding::Spend(spent()), Founding::Spent));
        assert_eq!(Register { born: Some(1), ..FRESH }.spend_unborn(), Founding::Born);
        for held in [
            || Register { children: 1, ..FRESH },
            || Register { edges: true, ..FRESH },
            || Register { children: 1, edit: Some(9), ..FRESH },
        ] {
            assert_eq!(held().spend(Some(7)), Spending::Refuse(Register { refused: Some(7), ..held() }));
            assert_eq!((held().spend(None), held().spend_unborn()), (Spending::Held, Founding::Held));
        }
        let refused = || Register { refused: Some(7), ..FRESH };
        assert_eq!(refused().spend(Some(7)), Spending::Refused, "every helper of the unlink reads one answer");
        assert_eq!(refused().spend(Some(8)), Spending::Spend(Register { spent: true, ..refused() }));
        assert_eq!(spent().spend(Some(7)), Spending::Spent);
    }

    #[test]
    fn a_closed_database_opens_no_edge_and_links_only_the_child_whose_edge_is_open() {
        let [spent, closed] = [|| Register { spent: true, ..FRESH }, || Register { closed: true, ..FRESH }];
        assert!(FRESH.opens() && !closed().opens() && !spent().opens());
        assert!(FRESH.admits(false) && closed().admits(true) && !closed().admits(false) && !spent().admits(true));
        assert_eq!((FRESH.close(), closed().close(), spent().close()), (Some(closed()), None, None));
        for closed in [false, true] {
            let free = || Register { closed, ..FRESH };
            assert!(free().closes());
            for held in [
                Register { children: 1, ..free() },
                Register { edit: Some(9), ..free() },
                Register { edges: true, ..free() },
            ] {
                assert!(!held.closes(), "what something links to is not free, closed or not");
            }
        }
        assert!(spent().closes());
    }

    #[test]
    fn a_birth_under_way_keeps_its_edge_and_its_reference() {
        let [born, spent] = [Register { born: Some(1), ..FRESH }, Register { spent: true, ..FRESH }];
        for here in [false, true] {
            assert!(!FRESH.settles_edge(here) && spent.settles_edge(here));
            assert_eq!(born.settles_edge(here), !here, "a child of another parent is never born of this one");
            for birth in [Fate::Borne, Fate::Never] {
                assert!(Register { birth, ..FRESH }.settles_edge(here) && Register { born: Some(1), birth, ..FRESH }.settles_edge(here));
            }
        }
        let linked = Register { children: 1, ..FRESH };
        for founded in [false, true] {
            assert!(!born.settles_reference(true, founded), "it reads through the reference");
            assert!(born.settles_reference(false, founded) && spent.settles_reference(true, founded));
            assert_eq!(FRESH.settles_reference(false, founded), founded, "an attempt may still bear the child");
            assert_eq!(linked.settles_reference(false, founded), founded, "its register may have lost the birth");
        }
    }

    #[test]
    fn a_birth_is_decided_once() {
        let of = |birth| Register { born: Some(1), birth, ..FRESH };
        assert_eq!(of(Fate::Open).settle_birth(false, false), None, "an attempt with no known outcome may still bear it");
        assert_eq!(of(Fate::Open).settle_birth(false, true), Some(of(Fate::Never)));
        for over in [false, true] {
            assert_eq!(of(Fate::Open).settle_birth(true, over), Some(of(Fate::Borne)));
            for rooted in [false, true] {
                assert_eq!((of(Fate::Borne).settle_birth(rooted, over), of(Fate::Never).settle_birth(rooted, over)), (None, None));
                assert_eq!(Register { spent: true, ..FRESH }.settle_birth(rooted, over), None);
            }
        }
        let [borne, never] = [of(Fate::Borne), of(Fate::Never)];
        assert!(never.refused_for_good() && !borne.refused_for_good() && !FRESH.refused_for_good());
        assert_eq!((never.bear(1, true), borne.bear(1, true)), (Bearing::Spent, Bearing::Recorded));
        assert_eq!(Register { birth: Fate::Never, ..FRESH }.bear(1, false), Bearing::Spent);
    }

    #[test]
    fn a_register_ends_only_after_its_id_is_spent() {
        assert_eq!(Register { spent: true, ..FRESH }.end(), Ending::Ended);
        assert_eq!((FRESH.end(), Register { born: Some(1), ..FRESH }.end()), (Ending::Held, Ending::Held));
        assert_eq!(
            Register { born: Some(1), spent: true, refused: Some(7), closed: true, ..FRESH }.end(),
            Ending::End(Register { spent: true, ..FRESH }),
        );
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (decision is Born || decision is Held) ==> out.0 && out.1 is None,
        decision is Spent ==> !out.0 && out.1 is None,
        decision matches Founding::Spend(next) ==> out == if rooted { (true, None) } else { (false, Some(next)) },
))]
pub(crate) fn refusal<P, E>(decision: Founding<P, E>, rooted: bool) -> (bool, Option<Membership<P, E>>) {
    match decision {
        Founding::Born | Founding::Held => (true, None),
        Founding::Spent => (false, None),
        Founding::Spend(next) => if rooted { (true, None) } else { (false, Some(next)) },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures decision is Born ==> out.0 is None && out.1 is None,
        decision is Held ==> out.0 == Some(false) && out.1 is None,
        decision is Spent ==> out.0 == Some(true) && out.1 is None,
        decision matches Founding::Spend(next) ==> out == (Some(true), Some(next)),
))]
pub(crate) fn disposal<P, E>(decision: Founding<P, E>) -> (Option<bool>, Option<Membership<P, E>>) {
    match decision {
        Founding::Born => (None, None),
        Founding::Held => (Some(false), None),
        Founding::Spent => (Some(true), None),
        Founding::Spend(next) => (Some(true), Some(next)),
    }
}

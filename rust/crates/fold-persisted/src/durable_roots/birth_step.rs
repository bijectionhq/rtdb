//! Whose lineage manifest admits a birth, and which version the child begins at.
//!
//! A database that takes over the history of another one is born only when that one's manifest records it: this is what keeps
//! the files that the child borrows and what lets an erase find the child. So a birth root that names a predecessor has no
//! step without an admission. The Verus area `birth_step` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a birth root says of the database before its own.
#[derive(Clone, Copy)]
pub(super) enum Named<P, F> {
    /// The root states the version it begins at. `lost` is the database whose declared loss it follows.
    Stated { lost: Option<P>, at: Version },
    /// The root reads a version of `parent`, which its fork selects.
    Selected { parent: P, lost: Option<P>, fork: F },
}

/// How a birth joins the lineage.
#[derive(Clone, Copy)]
pub(super) enum Birth<P, F> {
    /// Nobody admits it.
    Founder,
    /// The manifest of the lost database admits it as the successor.
    Successor { lost: P, begins: Begins<F> },
    /// The manifest of the parent admits it as a fork.
    Fork { parent: P, fork: F },
}

/// Where the history of a child begins.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Begins<F> {
    At(Version),
    /// At the version that the fork selects, which its registered source or the manifest of the child gives.
    Selected(F),
}

#[cfg(verus_keep_ghost)]
verus! {

impl<P, F> Named<P, F> {
    /// The database that this root follows: the lost one before the one whose files it reads.
    pub(super) open spec fn predecessor(self) -> Option<P> {
        match self {
            Named::Stated { lost, .. } => lost,
            Named::Selected { parent, lost, .. } => if lost is Some { lost } else { Some(parent) },
        }
    }
}

impl<P, F> Birth<P, F> {
    pub(super) open spec fn admits(self) -> Option<P> {
        match self {
            Birth::Founder => None,
            Birth::Successor { lost, .. } => Some(lost),
            Birth::Fork { parent, .. } => Some(parent),
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P: Copy, F: Copy> Birth<P, F> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.admits() == named.predecessor(),
        out is Fork <==> (named matches Named::Selected { lost, .. } && lost is None),
        out matches Birth::Fork { fork, .. } ==> (named matches Named::Selected { fork: selected, .. } && fork == selected),
        out matches Birth::Successor { begins, .. } ==> begins == match named {
            Named::Stated { at, .. } => Begins::At(at),
            Named::Selected { fork, .. } => Begins::Selected(fork),
        },
    ))]
    pub(super) fn of(named: Named<P, F>) -> Self {
        match named {
            Named::Stated { lost: None, .. } => Self::Founder,
            Named::Stated { lost: Some(lost), at } => Self::Successor { lost, begins: Begins::At(at) },
            Named::Selected { lost: Some(lost), fork, .. } => Self::Successor { lost, begins: Begins::Selected(fork) },
            Named::Selected { parent, lost: None, fork } => Self::Fork { parent, fork },
        }
    }

    /// The database whose manifest admits the birth.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.admits()))]
    pub(super) fn parent(self) -> Option<P> {
        match self {
            Self::Founder => None,
            Self::Successor { lost, .. } => Some(lost),
            Self::Fork { parent, .. } => Some(parent),
        }
    }

    /// Where the child begins. A founder has nothing before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match self {
        Birth::Founder => Begins::At(Version(0)),
        Birth::Successor { begins, .. } => begins,
        Birth::Fork { fork, .. } => Begins::Selected(fork),
    }))]
    pub(super) fn begins(self) -> Begins<F> {
        match self {
            Self::Founder => Begins::At(Version(0)),
            Self::Successor { begins, .. } => begins,
            Self::Fork { fork, .. } => Begins::Selected(fork),
        }
    }
}

/// What a birth root says of the fork family of its database. Databases and founders are told by their ids.
#[derive(Clone, Copy)]
pub(super) enum Descent {
    /// It names no database before its own.
    Alone,
    /// It follows this database of the same storage domain, or reads its files.
    After(u128),
    /// It was imported from the family of `founder`, which was founded in another Cell. `lost` says that it follows the declared
    /// loss of a database here.
    Imported { founder: u128, lost: bool },
    /// Its database cut it, so nothing is born on it.
    Cut,
}

/// The family that a database is recorded in.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Family {
    /// A new one, which it founds.
    Founds,
    /// The family of this member.
    Joins(u128),
    /// The family that this database founded in another Cell.
    Inherits(u128),
}

/// Why a root gives its database no family.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stray {
    Cut,
    /// The database that it follows is of another family than the root says, or its family is not known.
    OtherFamily,
    /// It follows itself.
    Itself,
}

/// The family of `database`, born on a root of this descent. `recorded` is the founder on record for the database whose loss an
/// import follows.
///
/// The keys of a family and every erase over it go by this record. A database in another family than the one whose rows it has
/// cannot read them, and an erase of that family passes it over. A founder is recorded only for a root that names nobody.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match descent {
    Descent::Alone => Ok::<Family, Stray>(Family::Founds),
    Descent::After(member) => if member == database { Err(Stray::Itself) } else { Ok(Family::Joins(member)) },
    Descent::Imported { founder, lost } =>
        if lost && recorded != Some(founder) { Err(Stray::OtherFamily) } else { Ok(Family::Inherits(founder)) },
    Descent::Cut => Err(Stray::Cut),
}))]
pub(super) fn family_of(database: u128, descent: Descent, recorded: Option<u128>) -> Result<Family, Stray> {
    match descent {
        Descent::Alone => Ok(Family::Founds),
        Descent::After(member) => if member == database { Err(Stray::Itself) } else { Ok(Family::Joins(member)) },
        Descent::Imported { founder, lost: false } => Ok(Family::Inherits(founder)),
        Descent::Imported { founder, lost: true } => match recorded {
            Some(known) => if known == founder { Ok(Family::Inherits(founder)) } else { Err(Stray::OtherFamily) },
            None => Err(Stray::OtherFamily),
        },
        Descent::Cut => Err(Stray::Cut),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_birth_that_names_a_predecessor_is_admitted_by_it() {
        let stated = |lost| Birth::<u8, char>::of(Named::Stated { lost, at: Version(7) });
        let selected = |lost| Birth::of(Named::Selected { parent: 1, lost, fork: 'f' });
        assert_eq!((stated(None).parent(), selected(None).parent()), (None, Some(1)));
        assert_eq!((stated(Some(2)).parent(), stated(Some(2)).begins()), (Some(2), Begins::At(Version(7))));
        assert_eq!((selected(Some(2)).parent(), selected(Some(2)).begins()), (Some(2), Begins::Selected('f')), "the lost one admits its successor, not the parent of its files");
        assert_eq!(selected(None).begins(), Begins::Selected('f'));
    }

    #[test]
    fn a_child_is_of_the_family_of_the_one_before_it() {
        let import = |lost| Descent::Imported { founder: 9, lost };
        assert_eq!(family_of(1, Descent::Alone, None), Ok(Family::Founds));
        assert_eq!(family_of(1, Descent::After(2), None), Ok(Family::Joins(2)));
        assert_eq!(family_of(1, Descent::After(1), None), Err(Stray::Itself));
        assert_eq!(family_of(1, import(false), None), Ok(Family::Inherits(9)));
        assert_eq!(family_of(1, import(true), Some(9)), Ok(Family::Inherits(9)));
        assert_eq!(family_of(1, import(true), Some(8)), Err(Stray::OtherFamily));
        assert_eq!(family_of(1, import(true), None), Err(Stray::OtherFamily));
        assert_eq!(family_of(1, Descent::Cut, None), Err(Stray::Cut));
    }
}

//! Which pending deadlines a scope admits.
//!
//! `verification/verus/w25_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Evidence for the disclosed data cut.
/// Restore progress can precede its next data frame.
/// An ancestor's versions never select a local seal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PendingCut<T> {
    Restricted,
    Empty(T),
    Inherited(T),
    Exact(T),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: family_member = RTDB.Read.FamilyIntake.pendingEvidence
pub open spec fn permitted_cut(
    position: Option<u64>, inherited: bool, terminal: bool, restores: bool, has_dues: bool,
) -> bool {
    (position == None && !inherited && !terminal && !restores)
        || (position == Some(0) && !inherited && !has_dues)
        || (position != None && position != Some(0))
}

pub open spec fn opened_cut<T>(
    observed: Option<(T, u64)>, inherited: bool, terminal: bool, restores: bool, has_dues: bool,
) -> Option<PendingCut<T>> {
    let position = match observed { None => None, Some((_, at)) => Some(at) };
    if !permitted_cut(position, inherited, terminal, restores, has_dues) {
        None
    } else {
        Some(match observed {
            None => PendingCut::Restricted,
            Some((cut, at)) => if at == 0 { PendingCut::Empty(cut) }
                else if inherited { PendingCut::Inherited(cut) } else { PendingCut::Exact(cut) },
        })
    }
}

pub open spec fn owned(owner: Option<u32>, home: u32) -> bool {
    match owner { Some(owner) => owner == home, None => true }
}

pub open spec fn slot(addressed: bool, for_reaction: bool, unrestricted: bool) -> Option<bool> {
    if addressed { Some(for_reaction && unrestricted) } else { None }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == opened_cut(observed, inherited, terminal, restores, has_dues),
))]
pub(crate) fn open_cut<T>(
    observed: Option<(T, u64)>, inherited: bool, terminal: bool, restores: bool, has_dues: bool,
) -> Option<PendingCut<T>> {
    match observed {
        None => if inherited || terminal || restores { None } else { Some(PendingCut::Restricted) },
        Some((cut, at)) => {
            if at == 0 {
                if inherited || has_dues { None } else { Some(PendingCut::Empty(cut)) }
            } else if inherited {
                Some(PendingCut::Inherited(cut))
            } else {
                Some(PendingCut::Exact(cut))
            }
        }
    }
}

impl<T> PendingCut<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (match self {
            PendingCut::Restricted => None,
            PendingCut::Empty(cut) => Some(cut),
            PendingCut::Inherited(cut) => Some(cut),
            PendingCut::Exact(cut) => Some(cut),
        }),
    ))]
    pub fn through(self) -> Option<T> {
        match self {
            Self::Restricted => None,
            Self::Empty(cut) | Self::Inherited(cut) | Self::Exact(cut) => Some(cut),
        }
    }
}

/// Whether a scope takes the rows of Home. One that names no owner takes those of every owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owned(owner, home)))]
pub(crate) fn admits_owner(owner: Option<u32>, home: u32) -> bool {
    match owner {
        Some(owner) => owner == home,
        None => true,
    }
}

/// Whether a scope takes a coordinate. `within` is `None` where the scope names no range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> within != Some(false)))]
pub(crate) fn admits_place(within: Option<bool>) -> bool {
    match within {
        Some(within) => within,
        None => true,
    }
}

/// Whether a reader sees the slot of a reaction. `None` says that the row is no address of a reaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == slot(addressed, for_reaction, unrestricted)))]
pub(crate) fn reaction_slot(addressed: bool, for_reaction: bool, unrestricted: bool) -> Option<bool> {
    if addressed { Some(for_reaction && unrestricted) } else { None }
}

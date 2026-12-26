#![allow(unexpected_cfgs)]

//! The pure part of `continuation_of`: the end a successor's predecessor record carries, and that the successor begins
//! right after it. `check_predecessor` (writer recovery) returns this end as the walked segment's; the fence that signs
//! it is compared with it by the caller. Checked by Verus (dependency area `packet_cover`).

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first failed continuity check.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ContinuityRefusal {
    OtherPredecessor,
    Gap,
    WrongMembers,
    MalformedGenesis,
    /// Another replication policy than this node's wrote the newer one. It is no damage.
    OtherReplication,
    WrongEnd,
    BadSignature,
    BadSpan,
    Unfenced,
    BadCheckpoint,
    ResealMismatch,
    HeldBehind,
}

/// A successor's predecessor record, reduced to what the carried end depends on. `C` is the chain digest.
pub(crate) enum Carried<C> {
    /// A fenced segment: whether its id and base name the prior genesis, whether its members are the prior's, and the
    /// end and chain the fence signed.
    Segment { names_prior: bool, same_members: bool, end: u64, chain: C },
    /// A checkpoint of the prior genesis (same header, same database): its cut and chain.
    Checkpoint { through: u64, chain: C },
    /// Anything else: a checkpoint of another genesis, a birth, a cold root.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {
/// What `carried_end` decides: the first refusal in the order `continuation_of` checks (predecessor identity, members,
/// gap), otherwise the carried end and chain.
pub(crate) open spec fn carried_end_spec<C>(carried: Carried<C>, base: u64) -> Result<(u64, C), ContinuityRefusal> {
    match carried {
        Carried::Segment { names_prior, same_members, end, chain } =>
            if !names_prior { Err(ContinuityRefusal::OtherPredecessor) }
            else if !same_members { Err(ContinuityRefusal::WrongMembers) }
            else if end as int + 1 != base as int { Err(ContinuityRefusal::Gap) }
            else { Ok((end, chain)) },
        Carried::Checkpoint { through, chain } =>
            if through as int + 1 != base as int { Err(ContinuityRefusal::Gap) } else { Ok((through, chain)) },
        Carried::Other => Err(ContinuityRefusal::OtherPredecessor),
    }
}

/// The record carries `end` and `chain` for the prior genesis: a fenced segment naming the prior with its members, or a
/// checkpoint of the prior.
pub(crate) open spec fn carries<C>(carried: Carried<C>, end: u64, chain: C) -> bool {
    match carried {
        Carried::Segment { names_prior, same_members, end: e, chain: c } =>
            names_prior && same_members && e == end && c == chain,
        Carried::Checkpoint { through, chain: c } => through == end && c == chain,
        Carried::Other => false,
    }
}

/// **The returned end is the carried one, and the successor begins right after it.** Conversely, a record that carries
/// an end the successor follows is never refused.
pub(crate) proof fn carried_end_is_carried<C>(carried: Carried<C>, base: u64)
    ensures
        match carried_end_spec(carried, base) {
            Ok((end, chain)) => carries(carried, end, chain) && end as int + 1 == base as int,
            Err(_) => forall|end: u64, chain: C| !(carries(carried, end, chain) && end as int + 1 == base as int),
        },
{
}
}

/// Whether a seal that the caller holds agrees with the carried end. An older seal has yet to reach the end, so it proves
/// nothing against it. `reseals` says that a carried final seal signs the same batch as the held one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(()) => held_last >= end && same_end && reseals,
        Err(ContinuityRefusal::HeldBehind) => held_last < end,
        Err(ContinuityRefusal::ResealMismatch) => held_last >= end && !(same_end && reseals),
        Err(_) => false,
    },
))]
pub(crate) fn held_agrees(held_last: u64, end: u64, same_end: bool, reseals: bool) -> Result<(), ContinuityRefusal> {
    if held_last < end {
        Err(ContinuityRefusal::HeldBehind)
    } else if same_end && reseals {
        Ok(())
    } else {
        Err(ContinuityRefusal::ResealMismatch)
    }
}

/// [`carried_end_spec`]: the carried end and chain, or the first refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == carried_end_spec(carried, base)))]
pub(crate) fn carried_end<C: Copy>(carried: Carried<C>, base: u64) -> Result<(u64, C), ContinuityRefusal> {
    let (end, chain) = match carried {
        Carried::Segment { names_prior, same_members, end, chain } => {
            if !names_prior {
                return Err(ContinuityRefusal::OtherPredecessor);
            }
            if !same_members {
                return Err(ContinuityRefusal::WrongMembers);
            }
            (end, chain)
        }
        Carried::Checkpoint { through, chain } => (through, chain),
        Carried::Other => return Err(ContinuityRefusal::OtherPredecessor),
    };
    if end == u64::MAX || end + 1 != base {
        return Err(ContinuityRefusal::Gap);
    }
    Ok((end, chain))
}

/// Placement may change on a live move, but neither stream coordinate may change.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_database && same_feed)))]
pub(crate) fn same_stream(same_database: bool, same_feed: bool) -> bool {
    same_database && same_feed
}

/// An empty predecessor ends at genesis. A carried seal must belong to the segment itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_end && match sealed_last { Some(last) => base <= last, None => true }),
))]
pub(crate) fn final_end(same_end: bool, sealed_last: Option<u64>, base: u64) -> bool {
    if !same_end { return false; }
    match sealed_last {
        Some(last) => last >= base,
        None => true,
    }
}

//! What a family directory decides about its scope, its roster and the turns that it publishes.
//!
//! `verification/verus/w24_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the owner of a directory stands with its image.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Moment {
    /// The image on disk is the one in memory.
    Opened,
    /// A replacement began, and nobody knows yet which image the disk holds.
    Staged,
    /// The replacement is durable.
    Landed,
    /// The host gave the owner up.
    Ended,
}

/// What an image is made of.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Roster {
    /// The membership alone, after the last database retired.
    Directory,
    /// The membership with each live database.
    Members,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Only an owner whose image is known may publish or answer.
pub(crate) open spec fn uncertain(moment: Moment) -> bool { moment is Staged || moment is Ended }

pub(crate) open spec fn form(keys: usize) -> Roster {
    if keys == 0 { Roster::Directory } else { Roster::Members }
}

pub open spec fn published(sequence: u64) -> bool { sequence > 0 }

pub open spec fn following(sequence: u64) -> Option<u64> {
    if sequence < u64::MAX { Some((sequence + 1) as u64) } else { None }
}

pub open spec fn whole(members: usize, keys: usize, known: usize) -> bool { members == keys && keys == known }

}

/// Whether a scope names a family. The zero scope would let two families share one key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> scope != 0))]
pub(crate) fn names_scope(scope: u128) -> bool { scope != 0 }

/// The sequence of a directory that has published nothing. No reader takes an image that carries it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !published(out)))]
pub(crate) fn first_sequence() -> u64 { 0 }

/// The sequence of the next turn, or `None` where the numbers are used up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == following(sequence)))]
pub(crate) fn next_sequence(sequence: u64) -> Option<u64> {
    if sequence < u64::MAX { Some(sequence + 1) } else { None }
}

/// Whether an image carries the sequence of a published turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> published(sequence)))]
pub(crate) fn is_published(sequence: u64) -> bool { sequence != 0 }

/// Whether the owner stops at `moment`. It stops before it touches the disk, so an error on the way leaves it stopped.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> uncertain(moment)))]
pub(crate) fn stops_at(moment: Moment) -> bool {
    match moment {
        Moment::Staged | Moment::Ended => true,
        Moment::Opened | Moment::Landed => false,
    }
}

/// Whether the owner still publishes and answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !stopped))]
pub(crate) fn may_go_on(stopped: bool) -> bool { !stopped }

/// Whether a turn holds each member of the family once: no two of the `members` share a key, and the membership knows as many.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> whole(members, keys, known)))]
pub(crate) fn roster_is_whole(members: usize, keys: usize, known: usize) -> bool { members == keys && keys == known }

/// Which form an image with `keys` member keys has. The writer and the reader both ask here.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == form(keys)))]
pub(crate) fn roster_form(keys: usize) -> Roster {
    if keys == 0 { Roster::Directory } else { Roster::Members }
}

/// Whether a membership that came without a key knows no live member.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> whole(0, 0, known)))]
pub(crate) fn needs_no_key(known: usize) -> bool { known == 0 }

/// Whether a database stands under its own identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named == held))]
pub(crate) fn is_identified(named: u128, held: u128) -> bool { named == held }

/// Whether a recovery changed a projection that the owner then has to publish.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lineages > 0))]
pub(crate) fn owes_turn(lineages: usize) -> bool { lineages != 0 }

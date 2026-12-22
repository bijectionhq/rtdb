//! Which change of a recovery witness record moves it forward.
//!
//! The witness admits one loss of a serving writer generation and lets that loss renew its reader grant, always to a later
//! expiry that has not passed (`grant_step`). A database's newest certificate publication gives way only to one of the
//! same bucket class that covers more and expires no earlier (`publication_advances`), so an expired newest publication
//! rules out every older one. A put whose reply was lost counts as applied only when the item reads back at the version that
//! put would have given it, holding its exact bytes (`next_version`, `put_landed`). `verification/verus/witness_record` mounts this file; there is no Lean rule.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the witness does with a loss decision against a serving writer generation.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum GrantStep {
    /// The first loss of this generation is recorded with its reader grant.
    Admit,
    /// The recorded loss extends its grant.
    Renew,
    Refuse,
}

/// The step for a loss that expects the writer generation `expected` and asks for a grant until `until`, at the witness
/// time `now`. `held` is the loss the record already holds: whether it is this one, and until when its grant runs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Admit <==> serving == expected && now < until && held is None,
        out is Renew <==> serving == expected && now < until && held matches Some(held) && held.0 && held.1 < until,
))]
pub fn grant_step(serving: u64, expected: u64, held: Option<(bool, i64)>, until: i64, now: i64) -> GrantStep {
    if serving != expected || now >= until {
        return GrantStep::Refuse;
    }
    match held {
        None => GrantStep::Admit,
        Some((same_loss, held_until)) => {
            if same_loss && held_until < until { GrantStep::Renew } else { GrantStep::Refuse }
        }
    }
}

/// Whether a publication that expires at `next.0` and covers the position `next.1` may replace the newest one, `held`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_class && held.0 <= next.0 && held.1 < next.1),
))]
pub fn publication_advances(same_class: bool, held: (i64, u64), next: (i64, u64)) -> bool {
    same_class && next.0 >= held.0 && next.1 > held.1
}

/// The version a put gives an item it observed at `observed`: one for an absent item, else the next. `None` at the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> observed == Some(u64::MAX),
        out matches Some(next) ==> next == (match observed { None => 0, Some(version) => version as int }) + 1,
))]
pub fn next_version(observed: Option<u64>) -> Option<u64> {
    match observed {
        None => Some(1),
        Some(version) => if version == u64::MAX { None } else { Some(version + 1) },
    }
}

/// Whether a put that would have written the version `next` landed, though its reply was lost. `read` is the item as a
/// later strongly consistent read found it: its version, and whether it holds the bytes of the put. `None` stands for an
/// absent item and for a read that failed too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (read == Some((next, true)))))]
pub fn put_landed(next: u64, read: Option<(u64, bool)>) -> bool {
    match read {
        Some((version, same_bytes)) => version == next && same_bytes,
        None => false,
    }
}

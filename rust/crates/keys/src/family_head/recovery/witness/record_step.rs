//! Which change of a recovery witness record moves it forward.
//!
//! The witness admits one loss of a serving writer generation and lets that loss renew its reader grant, always to a later
//! expiry that has not passed (`grant_step`). A database's newest certificate publication gives way only to one of the
//! same bucket class that covers more and expires no earlier (`publication_advances`), so an expired newest publication
//! rules out every older one. `verification/verus/witness_record` mounts this file; there is no Lean rule.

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

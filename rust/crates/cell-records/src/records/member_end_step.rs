//! When an operator's statement that a member ended is written into its record. Verus area `member_end`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The record of the node, compared with the instance that the statement names.
pub(super) struct HeldMember {
    pub(super) named_instance: bool,
    pub(super) ended: bool,
    pub(super) expires_at_millis: i64,
}

pub(super) enum EndRefused {
    /// No record of this instance stands, which proves no end.
    Unnamed,
    /// Its lease still runs.
    Current,
}

/// Judges the statement at `now_millis`, a time that was read for this judgement. The first statement stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => held matches Some(member) && member.named_instance && member.ended,
    Ruling::Write(_) => held matches Some(member) && member.named_instance && !member.ended && member.expires_at_millis <= now_millis,
    Ruling::Refuse(EndRefused::Unnamed) => held matches Some(member) ==> !member.named_instance,
    Ruling::Refuse(EndRefused::Current) => {
        held matches Some(member) && member.named_instance && !member.ended && member.expires_at_millis > now_millis
    },
}))]
pub(super) fn ending(held: Option<HeldMember>, now_millis: i64) -> Ruling<(), EndRefused> {
    match held {
        Some(member) if member.named_instance => {
            if member.ended {
                Ruling::Keep
            } else if member.expires_at_millis > now_millis {
                Ruling::Refuse(EndRefused::Current)
            } else {
                Ruling::Write(())
            }
        }
        None | Some(_) => Ruling::Refuse(EndRefused::Unnamed),
    }
}

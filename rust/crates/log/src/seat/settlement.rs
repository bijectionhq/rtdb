//! What a seat concludes for one retained claim once its settlement was read.
//!
//! [`judge`] is asked by `settlement_agrees` for each claim. `verification/verus/append_settlement` mounts this file,
//! and link area `append_settlement` ties [`judge_spec`] to Lean `RTDB.Log.Settle.judgeClaim`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the settlement was read.
#[derive(Clone, Copy)]
// lean-link: append_settlement
pub enum Seen {
    /// Beside a live end, which another observation supplied.
    Live { through: u64 },
    /// From the end that the first successor recorded. Logkeeper compared that end with both ends of the packet.
    Rolled,
}

/// What the settlement of one packet found.
#[derive(Clone, Copy)]
// lean-link: append_settlement
pub enum Found {
    Admitted,
    Excluded,
    /// The segment was declared lost. `covered` says that the loss keeps the packet.
    Lost { covered: bool },
    /// The evidence contradicts the packet.
    Contradicted,
    /// No evidence decides the packet yet.
    Unread,
}

/// What the seat does with the claim.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: append_settlement
pub enum Judged {
    /// The claim agrees with the end.
    Agrees,
    /// The claim and the end cannot both hold. The seat withdraws.
    Contradicts,
    /// A loss ended the segment. The seat stops.
    Fenced,
    /// The claim stays in custody.
    Unsettled,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `acknowledged` says that the seat verified a quorum's reply for the packet, which ends at `last`.
// lean-link: append_settlement = RTDB.Log.Settle.judgeClaim
pub open spec fn judge_spec(acknowledged: bool, last: u64, seen: Seen, found: Found) -> Judged {
    match found {
        Found::Admitted => match seen {
            Seen::Live { through } => if through < last { Judged::Contradicts } else { Judged::Agrees },
            Seen::Rolled => Judged::Agrees,
        },
        Found::Excluded => match seen {
            Seen::Live { .. } => Judged::Contradicts,
            Seen::Rolled => if acknowledged { Judged::Contradicts } else { Judged::Agrees },
        },
        Found::Lost { covered } => match seen {
            Seen::Live { through } => if covered && through < last { Judged::Contradicts } else { Judged::Fenced },
            Seen::Rolled => Judged::Contradicts,
        },
        Found::Contradicted => Judged::Contradicts,
        Found::Unread => Judged::Unsettled,
    }
}

}

/// Judges one claim. An exclusion agrees only with the recorded end of a successor, and only for a packet that no quorum
/// acknowledged. A loss never lets the seat continue.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == judge_spec(acknowledged, last, seen, found),
))]
pub(super) fn judge(acknowledged: bool, last: u64, seen: Seen, found: Found) -> Judged {
    match (found, seen) {
        (Found::Admitted, Seen::Live { through }) if through < last => Judged::Contradicts,
        (Found::Admitted, _) => Judged::Agrees,
        (Found::Excluded, Seen::Rolled) if !acknowledged => Judged::Agrees,
        (Found::Excluded, _) => Judged::Contradicts,
        (Found::Lost { covered }, Seen::Live { through }) => {
            if covered && through < last { Judged::Contradicts } else { Judged::Fenced }
        }
        // Only a head read can return a loss.
        (Found::Lost { .. }, Seen::Rolled) => Judged::Contradicts,
        (Found::Contradicted, _) => Judged::Contradicts,
        (Found::Unread, _) => Judged::Unsettled,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_acknowledged_packet_agrees_only_when_it_was_admitted() {
        let live = |through| Seen::Live { through };
        for seen in [live(4), live(5), live(9), Seen::Rolled] {
            for found in [Found::Excluded, Found::Lost { covered: true }, Found::Lost { covered: false },
                Found::Contradicted, Found::Unread]
            {
                assert_ne!(judge(true, 5, seen, found), Judged::Agrees);
            }
        }
        assert_eq!(judge(true, 5, live(5), Found::Admitted), Judged::Agrees);
        assert_eq!(judge(true, 5, live(4), Found::Admitted), Judged::Contradicts);
        assert_eq!(judge(true, 5, Seen::Rolled, Found::Admitted), Judged::Agrees);
    }

    #[test]
    fn an_exclusion_agrees_only_with_a_recorded_end_and_an_uncertain_packet() {
        assert_eq!(judge(false, 5, Seen::Rolled, Found::Excluded), Judged::Agrees);
        assert_eq!(judge(true, 5, Seen::Rolled, Found::Excluded), Judged::Contradicts);
        assert_eq!(judge(false, 5, Seen::Live { through: 4 }, Found::Excluded), Judged::Contradicts);
    }

    #[test]
    fn a_loss_fences_unless_the_end_is_short_of_a_packet_it_keeps() {
        let live = Seen::Live { through: 4 };
        assert_eq!(judge(false, 5, live, Found::Lost { covered: false }), Judged::Fenced);
        assert_eq!(judge(false, 4, live, Found::Lost { covered: true }), Judged::Fenced);
        assert_eq!(judge(false, 5, live, Found::Lost { covered: true }), Judged::Contradicts);
        assert_eq!(judge(false, 5, Seen::Rolled, Found::Lost { covered: true }), Judged::Contradicts);
        assert_eq!(judge(false, 5, live, Found::Unread), Judged::Unsettled);
    }
}

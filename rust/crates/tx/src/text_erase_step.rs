//! Which text statistics an erase corrects at the place that it addresses.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: text_erase = RTDB.Erase.TextErase.markVersion
pub open spec fn mark_version_spec(tx_id: i64) -> int {
    if tx_id < 0 { 0 } else { tx_id as int }
}

// lean-link: text_erase = RTDB.Erase.TextErase.held
pub open spec fn still_held_spec(epochs: bool, partials: Option<bool>) -> bool {
    epochs || partials == Some(true)
}

// lean-link: text_erase = RTDB.Erase.TextErase.asksPartials
pub open spec fn asks_partials_spec(epochs: bool) -> bool {
    !still_held_spec(epochs, None)
}

// lean-link: text_erase = RTDB.Erase.TextErase.corrects
pub open spec fn corrects_spec(retired: usize) -> bool {
    retired >= 1
}

// lean-link: text_erase = RTDB.Erase.TextErase.everyLive
pub open spec fn every_live(live: Seq<bool>) -> bool {
    forall|i: int| 0 <= i < live.len() ==> #[trigger] live[i]
}

// lean-link: text_erase = RTDB.Erase.TextErase.stillLive
pub open spec fn still_live_spec(before: bool, live: bool) -> bool {
    live && before
}
}

/// The version of a transaction. One that has no number stands before every version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == mark_version_spec(tx_id), tx_id >= 0 ==> out == tx_id, tx_id < 0 ==> out == 0,
))]
pub(crate) fn mark_version(tx_id: i64) -> u64 {
    if tx_id >= 0 { tx_id as u64 } else { 0 }
}

/// Whether the partials of a place have to be read: a checkpoint alone keeps its correction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> asks_partials_spec(epochs),
))]
pub(crate) fn asks_partials(epochs: bool) -> bool {
    !epochs
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> still_held_spec(epochs, partials),
))]
pub(crate) fn still_held(epochs: bool, partials: Option<bool>) -> bool {
    match partials {
        Some(partials) => epochs || partials,
        None => epochs,
    }
}

/// Whether a partial is corrected at all: it may hold no source that the erase takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> corrects_spec(retired),
))]
pub(crate) fn corrects(retired: usize) -> bool {
    retired != 0
}

/// Whether each checkpoint up to and with this one still has the history of its sources.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> still_live_spec(before, live),
        forall|seen: Seq<bool>| #[trigger] every_live(seen) == before ==> out == every_live(seen.push(live)),
))]
pub(crate) fn still_live(before: bool, live: bool) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|seen: Seq<bool>| #[trigger] every_live(seen.push(live)) == (every_live(seen) && live) by {
            let next = seen.push(live);
            assert(next[seen.len() as int] == live);
            assert(forall|i: int| 0 <= i < seen.len() ==> #[trigger] next[i] == seen[i]);
            if every_live(next) {
                assert forall|i: int| 0 <= i < seen.len() implies #[trigger] seen[i] by { assert(next[i]); }
            }
        }
    }
    before && live
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unnumbered_marks_precede_positive_versions() {
        assert_eq!(mark_version(i64::MIN), 0);
        assert_eq!(mark_version(-1), 0);
        assert_eq!(mark_version(0), 0);
        assert_eq!(mark_version(1), 1);
        assert_eq!(mark_version(i64::MAX), i64::MAX as u64);
    }

    #[test]
    fn partials_are_read_only_when_no_checkpoint_keeps_the_correction() {
        for epochs in [false, true] {
            for partials in [false, true] {
                let queried = asks_partials(epochs).then_some(partials);
                assert_eq!(queried.is_some(), !epochs);
                assert_eq!(still_held(epochs, queried), epochs || partials);
            }
        }
        assert!(!corrects(0));
        assert!(corrects(1));
        assert!(corrects(usize::MAX));
    }

    #[test]
    fn one_lost_checkpoint_history_refuses_the_place_even_after_live_checkpoints() {
        let all_live = |xs: &[bool]| xs.iter().copied().fold(true, still_live);
        assert!(all_live(&[]));
        assert!(all_live(&[true, true, true]));
        assert!(!all_live(&[false, true, true]));
        assert!(!all_live(&[true, false, true]));
        assert!(!all_live(&[true, true, false]));
    }
}

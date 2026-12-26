//! What a snapshot must hold to be opened: the order of its cuts, restores, receipts and turns, and the shape of its rows.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn retained(at: u64, floor: u64, head: u64) -> bool { floor <= at && at <= head }

/// A restore goes back from its marker to an earlier cut of the same log.
pub open spec fn restored(restore: (u64, u64), birth: u64, head: u64) -> bool {
    birth <= restore.0 && restore.0 < restore.1 && restore.1 <= head
}

pub open spec fn restores_hold(restores: Seq<(u64, u64)>, birth: u64, head: u64) -> bool {
    &&& forall|i: int| 0 <= i < restores.len() ==> restored(#[trigger] restores[i], birth, head)
    &&& forall|i: int, j: int| 0 <= i < j < restores.len() ==> (#[trigger] restores[i]).1 < (#[trigger] restores[j]).1
}

/// A cut without a time stands before every cut with one.
pub open spec fn earlier(time: Option<i64>, than: Option<i64>) -> bool {
    match (time, than) {
        (None, Some(_)) => true,
        (Some(time), Some(than)) => time < than,
        (_, None) => false,
    }
}

pub open spec fn placed(at: u64, cut: u64, last: Option<u64>) -> bool {
    0 < at && at <= cut && match last { Some(last) => last <= at, None => true }
}

}

/// Whether a snapshot is of the one format that this engine reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> found == reads,
))]
pub(super) fn format_read(found: u16, reads: u16) -> bool {
    found == reads
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> retained(floor, birth, head),
))]
pub(super) fn opening_sound(birth: u64, floor: u64, head: u64) -> bool {
    birth <= floor && floor <= head
}

/// A child holds the selected cut and a contiguous local line above the
/// parent's root. A restore marker may be above the cut but never above the root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (retained(floor, birth, head) && restores_hold(spans@, birth, head)
        && birth <= root && (birth == root || root < head) && (floor == birth || root < floor)
        && (forall|i: int| 0 <= i < spans@.len() ==> {
            &&& (#[trigger] spans@[i]).1 > root
            &&& spans@[i].0 == birth || spans@[i].0 > root
        })
        && (inherited matches Some(marker) ==> marker <= root) && clocks_valid && linked),
))]
pub(super) fn opening_admitted(
    birth: u64, root: u64, floor: u64, head: u64, spans: &[(u64, u64)], inherited: Option<u64>, clocks_valid: bool, linked: bool,
) -> bool {
    if !opening_sound(birth, floor, head) || !restores_sound(spans, birth, head) { return false; }
    if birth > root || (birth != root && root >= head) || (floor != birth && floor <= root) { return false; }
    if let Some(marker) = inherited {
        if marker > root { return false; }
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= spans@.len(),
            forall|j: int| 0 <= j < i ==> {
                &&& (#[trigger] spans@[j]).1 > root
                &&& spans@[j].0 == birth || spans@[j].0 > root
            },
        decreases spans@.len() - i,
    ))]
    while i < spans.len() {
        let (cap, marker) = spans[i];
        if marker <= root || (cap != birth && cap <= root) { return false; }
        i += 1;
    }
    clocks_valid && linked
}

/// A collected cut carries no evidence. A retained cut with no timestamp is evidence of an untimed cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (kept matches Some(time) ==> time == recorded),
))]
pub(super) fn time_agrees(kept: Option<Option<i64>>, recorded: Option<i64>) -> bool {
    match (kept, recorded) {
        (None, _) | (Some(None), None) => true,
        (Some(Some(actual)), Some(expected)) => actual == expected,
        (Some(None), Some(_)) | (Some(Some(_)), None) => false,
    }
}

/// Return the decoded head only after all retained restore times agree and the snapshot has been consumed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if clocks_agree && trailing == 0 { head } else { None }),
))]
pub(super) fn complete_cuts<T>(head: Option<T>, clocks_agree: bool, trailing: usize) -> Option<T> {
    if !clocks_agree || trailing != 0 { None } else { head }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Closing {
    pub same_database: bool,
    pub position: u64,
    pub recorded: i64,
    pub kept: Option<Option<i64>>,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn closing_fits(head: u64, closing: Option<Closing>) -> bool {
    closing matches Some(c) ==> c.same_database && c.position <= head && match c.kept {
        None => true,
        Some(None) => c.recorded == i64::MIN,
        Some(Some(t)) => t == c.recorded,
    }
}
}

/// Every snapshot carries its actual per-erase key target. Inferring one
/// from another erase's surviving tombstones can revive a settled obligation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (closing_fits(head, closing) && target_present != Some(false)),
))]
pub(super) fn admitted_keys(head: u64, closing: Option<Closing>, target_present: Option<bool>) -> bool {
    if let Some(c) = closing {
        if !c.same_database || c.position > head { return false; }
        if let Some(kept) = c.kept {
            let time = match kept { None => i64::MIN, Some(t) => t };
            if time != c.recorded { return false; }
        }
    }
    !matches!(target_present, Some(false))
}

/// Whether each restore, a cut and its marker, lies within the history, and the markers ascend.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> restores_hold(restores@, birth, head),
))]
pub(super) fn restores_sound(restores: &[(u64, u64)], birth: u64, head: u64) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= restores@.len(),
            forall|j: int| 0 <= j < i ==> restored(#[trigger] restores@[j], birth, head),
            forall|j: int, k: int| 0 <= j < k < i ==> (#[trigger] restores@[j]).1 < (#[trigger] restores@[k]).1,
        decreases restores@.len() - i,
    ))]
    while i < restores.len() {
        let (cap, marker) = restores[i];
        if cap < birth || cap >= marker || marker > head {
            return false;
        }
        if i > 0 && restores[i - 1].1 >= marker {
            return false;
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> retained(at, floor, head),
))]
pub(super) fn cut_retained(at: u64, floor: u64, head: u64) -> bool {
    floor <= at && at <= head
}

/// Whether a cut at `time` would follow one that is later.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> earlier(time, previous),
))]
pub(super) fn time_regresses(previous: Option<i64>, time: Option<i64>) -> bool {
    match (time, previous) {
        (None, Some(_)) => true,
        (Some(time), Some(previous)) => time < previous,
        (_, None) => false,
    }
}

/// Only the cut before the first commit has no time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (timed <==> at > 0),
))]
pub(super) fn timed_soundly(timed: bool, at: u64) -> bool {
    timed == (at != 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 0 < position <= head,
))]
pub(super) fn position_decided(position: u64, head: u64) -> bool {
    position != 0 && position <= head
}

/// Whether a comparable receipt is of its own position, of this history, and of no erase that the family has yet to see.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_position && inherited && since <= epoch,
))]
pub(super) fn receipt_rooted(same_position: bool, inherited: bool, since: usize, epoch: usize) -> bool {
    same_position && inherited && since <= epoch
}

/// Whether a receipt leaves without what its decision read: an erase closed one of its units or reached one of its folds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> units_open && !fold_reached,
))]
pub(super) fn receipt_redacted(units_open: bool, fold_reached: bool) -> bool {
    !units_open || fold_reached
}

/// Whether a live reservation has a turn that the book gave out, and no other reservation has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 0 < turn <= sequence && !taken,
))]
pub(super) fn turn_restorable(turn: u64, sequence: u64, taken: bool) -> bool {
    turn != 0 && turn <= sequence && !taken
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reflected <= epoch,
))]
pub(super) fn erases_reflected(reflected: usize, epoch: usize) -> bool {
    reflected <= epoch
}

/// Whether what a cut names was written at or before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> version <= at,
))]
pub(super) fn known_at(version: u64, at: u64) -> bool {
    version <= at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> version <= at && !erased,
))]
pub(super) fn sample_stands(version: u64, at: u64, erased: bool) -> bool {
    version <= at && !erased
}

/// A cut holds one table of a name, or what a dropped one left, and not both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> defined || dropped,
))]
pub(super) fn table_unnamed(defined: bool, dropped: bool) -> bool {
    !defined && !dropped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> events > 0 && !held,
))]
pub(super) fn row_new(events: usize, held: bool) -> bool {
    events != 0 && !held
}

/// Whether an event follows the one before it in its row, and lies within the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> placed(at, cut, last),
))]
pub(super) fn event_placed(at: u64, cut: u64, last: Option<u64>) -> bool {
    if at == 0 || at > cut {
        return false;
    }
    match last {
        Some(last) => last <= at,
        None => true,
    }
}

/// Whether a version holds at some instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match to { Some(to) => from < to, None => true },
))]
pub(super) fn holds_somewhere(from: i64, to: Option<i64>) -> bool {
    match to {
        Some(to) => from < to,
        None => true,
    }
}

/// A full snapshot keeps every posting, and a materialized one those of the versions that it keeps.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !full && !version_kept,
))]
pub(super) fn posting_kept(full: bool, version_kept: bool) -> bool {
    full || version_kept
}

/// What the tag of a stored event says of it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EventForm {
    Put,
    Delete,
    Erased,
    Refused,
}

/// Only a purged row can hold an event whose image is gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Put <==> tag == 0,
    out is Delete <==> tag == 1,
    out is Erased <==> tag == 2 && purged,
))]
pub(super) fn event_form(tag: u8, purged: bool) -> EventForm {
    match tag {
        0 => EventForm::Put,
        1 => EventForm::Delete,
        2 if purged => EventForm::Erased,
        _ => EventForm::Refused,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn inherited_and_local_markers_meet_only_at_the_birth_boundary() {
        let accepts = |inherited, valid, linked| opening_admitted(3, 3, 5, 9, &[(3, 6), (6, 9)], inherited, valid, linked);
        assert!(accepts(Some(3), true, true));
        assert!(opening_admitted(3, 13, 3, 14, &[], Some(13), true, true));
        assert!(!opening_admitted(3, 13, 7, 14, &[], Some(13), true, true));
        assert!(!opening_admitted(3, 13, 3, 14, &[], Some(14), true, true));
        assert!(!opening_admitted(3, 13, 3, 14, &[(7, 14)], Some(13), true, true));
        assert!(!opening_admitted(3, 13, 3, 14, &[(3, 7)], Some(13), true, true));
        assert!(!accepts(Some(4), true, true));
        assert!(!accepts(None, false, true));
        assert!(!accepts(None, true, false));
        assert!(!opening_admitted(3, 3, 5, 9, &[(2, 6)], Some(3), true, true));
    }

    #[test]
    fn collected_and_untimed_cuts_supply_different_evidence() {
        assert!(time_agrees(None, Some(7)));
        assert!(time_agrees(Some(None), None));
        assert!(!time_agrees(Some(None), Some(7)));
        assert!(!time_agrees(Some(Some(7)), None));
        assert!(!time_agrees(Some(Some(7)), Some(8)));
        assert_eq!(complete_cuts(Some(7), true, 0), Some(7));
        assert_eq!(complete_cuts(Some(7), false, 0), None);
        assert_eq!(complete_cuts(Some(7), true, 1), None);
        assert_eq!(complete_cuts(None::<i64>, true, 0), None);
    }

    #[test]
    fn terminal_cuts_bind_the_database_head_retained_time_and_key_target() {
        let cut = Closing { same_database: true, position: 7, recorded: 11, kept: Some(Some(11)) };
        let admits = |closing| admitted_keys(7, Some(closing), None);
        assert!(admits(cut));
        assert!(admits(Closing { kept: None, ..cut }));
        assert!(!admits(Closing { kept: Some(Some(12)), ..cut }));
        assert!(!admits(Closing { kept: Some(None), ..cut }));
        assert!(admits(Closing { kept: Some(None), recorded: i64::MIN, ..cut }));
        assert!(!admits(Closing { position: 8, ..cut }));
        assert!(!admits(Closing { same_database: false, ..cut }));
        assert!(admitted_keys(7, Some(cut), Some(true)));
        assert!(!admitted_keys(7, Some(cut), Some(false)));
    }
}

//! Which changes the caller can see, and which cut their next request starts from.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ChangeImages {
    None,
    Keys,
    Before,
    After,
    Both,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (limit > 0)))]
pub(super) fn admits_groups(limit: usize) -> bool {
    limit != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(!before && !after)))]
pub(super) fn has_image(before: bool, after: bool) -> bool {
    before || after
}

/// At the erase position, only an erase of the very same row tells the reader to forget it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (erase && same_table && requested == written),
))]
pub(super) fn reports_erase(same_table: bool, written: u128, requested: u128, erase: bool) -> bool {
    same_table && written == requested && erase
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (images is Before || images is Both)))]
pub(super) fn shows_before(images: ChangeImages) -> bool {
    matches!(images, ChangeImages::Before | ChangeImages::Both)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (images is After || images is Both)))]
pub(super) fn shows_after(images: ChangeImages) -> bool {
    matches!(images, ChangeImages::After | ChangeImages::Both)
}

/// An absent cursor starts the scan at the floor but leaves the reader with no prior images.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    cursor is None ==> out == floor,
    cursor matches Some(at) ==> out == at,
))]
pub(super) fn starts_after(cursor: Option<u64>, floor: u64) -> u64 {
    match cursor { Some(at) => at, None => floor }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cursor is None || cursor == Some(0))))]
pub(super) fn starts_empty(cursor: Option<u64>) -> bool {
    match cursor { Some(at) => at == 0, None => true }
}

/// The erase ledger is read for every table when no selection was given.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (selection != Some(false))))]
pub(super) fn asked(selection: Option<bool>) -> bool {
    match selection { Some(named) => named, None => true }
}

/// An implicit selection omits the system tables. An explicit one follows exactly its named tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    selection is None ==> out == !system,
    selection matches Some(named) ==> out == named,
))]
pub(crate) fn follows(selection: Option<bool>, system: bool) -> bool {
    match selection { Some(named) => named, None => !system }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (generation == at)))]
pub(super) fn is_drop(generation: u64, at: u64) -> bool {
    generation == at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (generation == at && after < at && at <= upper),
))]
pub(super) fn drops_within(generation: u64, at: u64, after: u64, upper: u64) -> bool {
    is_drop(generation, at) && at > after && at <= upper
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (written < drop_at)))]
pub(super) fn before_drop(written: u64, drop_at: u64) -> bool {
    written < drop_at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (generation == at && at > 0 && (written matches Some(pos) ==> pos < at)),
))]
pub(super) fn drops_image(generation: u64, at: u64, written: Option<u64>) -> bool {
    let position = match written { Some(pos) => pos, None => 0 };
    is_drop(generation, at) && before_drop(position, at)
}

/// Never backfill an image from the next generation of a table with the same name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= through,
    out == if generation == at && at > 0 && at <= through && (written matches Some(pos) ==> pos < at) {
        at - 1
    } else { through as int },
))]
pub(super) fn image_limit(through: u64, generation: u64, at: u64, written: Option<u64>) -> u64 {
    if drops_image(generation, at, written) && at <= through { at - 1 } else { through }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_table && put)))]
pub(super) fn put_for_table(same_table: bool, put: bool) -> bool {
    same_table && put
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DropNotice {
    Hidden,
    Tell,
    CheckEarlierPuts,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Hidden) == !reads_table,
    (out is Tell) == (reads_table && !empty),
    (out is CheckEarlierPuts) == (reads_table && empty),
))]
pub(super) fn told_of_drop(reads_table: bool, empty: bool) -> DropNotice {
    if !reads_table { DropNotice::Hidden }
    else if empty { DropNotice::CheckEarlierPuts }
    else { DropNotice::Tell }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!empty && after < upper)))]
pub(super) fn tells_no_erase(empty: bool, after: u64, upper: u64) -> bool {
    empty || upper <= after
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= at,
    first matches Some(old) ==> out <= old,
    out == at || first == Some(out),
))]
pub(super) fn earliest(first: Option<u64>, at: u64) -> u64 {
    match first { Some(old) if old < at => old, _ => at }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (first matches Some(old) && old <= at)))]
pub(super) fn is_past(first: Option<u64>, at: u64) -> bool {
    match first { Some(old) => old <= at, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (descending && erase is Some)))]
pub(super) fn has_ended(descending: bool, erase: Option<u64>) -> bool {
    descending && erase.is_some()
}

/// A descending page resumes at the first unreturned group. A forward page resumes after its last group.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    descending ==> out == next,
    !descending ==> out == (if more { last } else { None }),
))]
pub(super) fn resumes_at(descending: bool, next: Option<u64>, last: Option<u64>, more: bool) -> Option<u64> {
    if descending { next } else if more { last } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if descending { upper } else { through }))]
pub(super) fn images_through(descending: bool, upper: u64, through: u64) -> u64 {
    if descending { upper } else { through }
}

#[cfg(test)]
#[test]
fn an_empty_reader_must_have_seen_a_put_before_the_drop() {
    assert_eq!(starts_after(None, 10), 10);
    assert!(starts_empty(None));
    assert!(!starts_empty(Some(10)));
    assert_eq!(told_of_drop(false, true), DropNotice::Hidden);
    assert_eq!(told_of_drop(true, true), DropNotice::CheckEarlierPuts);
    assert_eq!(told_of_drop(true, false), DropNotice::Tell);
    assert!(!before_drop(15, 15));
    assert!(before_drop(14, 15));
    assert!(drops_within(15, 15, 10, 15));
    assert!(!drops_within(15, 15, 15, 20));
    assert!(!drops_within(14, 15, 10, 15));
    assert_eq!(image_limit(20, 15, 15, Some(14)), 14);
    assert_eq!(image_limit(20, 15, 15, Some(15)), 20);
    assert_eq!(image_limit(12, 15, 15, None), 12);
    assert_eq!(image_limit(20, 0, 0, None), 20);
    assert!(!put_for_table(true, false));
    assert!(!put_for_table(false, true));
    assert!(asked(None));
    assert!(!follows(None, true));
    assert!(follows(Some(true), true));
}

#[cfg(test)]
#[test]
fn a_reader_stops_on_the_first_erase_and_resumes_in_its_own_order() {
    assert!(!admits_groups(0));
    assert!(admits_groups(1));
    assert!(!has_image(false, false));
    assert!(has_image(true, false));
    assert!(has_image(false, true));
    assert!(reports_erase(true, 7, 7, true));
    assert!(!reports_erase(false, 7, 7, true));
    assert!(!reports_erase(true, 7, 8, true));
    assert!(!reports_erase(true, 7, 7, false));
    assert_eq!(earliest(Some(8), 6), 6);
    assert!(is_past(Some(6), 6));
    assert!(!is_past(None, 6));
    assert!(has_ended(true, Some(6)));
    assert!(!has_ended(false, Some(6)));
    assert!(tells_no_erase(false, 8, 8));
    assert_eq!(resumes_at(false, Some(9), Some(7), true), Some(7));
    assert_eq!(resumes_at(false, None, Some(7), false), None);
    assert_eq!(resumes_at(true, Some(7), Some(9), true), Some(7));
    assert_eq!(images_through(true, 12, 9), 12);
    assert_eq!(images_through(false, 12, 9), 9);
    assert!(!shows_before(ChangeImages::Keys));
    assert!(!shows_after(ChangeImages::None));
    assert!(shows_before(ChangeImages::Both) && shows_after(ChangeImages::Both));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (erase || redacted),
))]
pub fn reports_erased_write(erase: bool, redacted: bool) -> bool {
    erase || redacted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if implicit { None } else { Some(present) }),
))]
pub fn selected_table(implicit: bool, present: bool) -> Option<bool> {
    if implicit { None } else { Some(present) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!descending && after < upper),
))]
pub fn checks_drops(descending: bool, after: u64, upper: u64) -> bool {
    !descending && after < upper
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn explicit_tables_and_drop_boundaries_are_distinct() {
    assert_eq!(selected_table(true, false), None);
    assert_eq!(selected_table(false, false), Some(false));
    assert_eq!(selected_table(false, true), Some(true));
    assert!(!checks_drops(false, 7, 7));
    assert!(checks_drops(false, 7, 8));
    assert!(!checks_drops(true, 7, 8));
    assert!(reports_erased_write(false, true));
    assert!(!reports_erased_write(false, false));
}

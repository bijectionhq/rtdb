#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn reviews_named_departure_spec(retiring: bool, named: bool) -> bool {
    if retiring { named } else { false }
}

pub(super) open spec fn check_unit_survival_spec(closed: bool, retiring: bool) -> bool {
    if retiring { closed } else { false }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reviews_named_departure_spec(retiring, named)))]
pub(super) fn reviews_named_departure(retiring: bool, named: bool) -> bool {
    retiring && named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> check_unit_survival_spec(closed, retiring)))]
pub(super) fn check_unit_survival(closed: bool, retiring: bool) -> bool {
    closed && retiring
}

pub(super) enum Progress<T> {
    Pending,
    OutOfOrder,
    Recorded,
    Retired(T),
}

pub(super) struct Prefix<T> {
    pub(super) previous: Option<T>,
    pub(super) advance: bool,
    pub(super) pending: bool,
    pub(super) deleted: bool,
}

/// An out-of-order review stops the prefix without charging a pending entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.advance <==> progress is Recorded || progress is Retired,
        out.pending <==> progress is Pending,
        out.deleted <==> progress is Retired,
        out.previous == (match progress {
            Progress::Retired(record) => Some(record),
            Progress::Pending | Progress::OutOfOrder | Progress::Recorded => previous,
        }),
))]
pub(super) fn prefix<T>(previous: Option<T>, progress: Progress<T>) -> Prefix<T> {
    match progress {
        Progress::Pending => Prefix { previous, advance: false, pending: true, deleted: false },
        Progress::OutOfOrder => Prefix { previous, advance: false, pending: false, deleted: false },
        Progress::Recorded => Prefix { previous, advance: true, pending: false, deleted: false },
        Progress::Retired(record) => Prefix { previous: Some(record), advance: true, pending: false, deleted: true },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> raised >= position))]
pub(super) fn covers_position(raised: u64, position: u64) -> bool {
    position <= raised
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_retirement_advances_the_frontier() {
    let stop = prefix(Some(4), Progress::OutOfOrder);
    assert!(!stop.advance && !stop.pending && !stop.deleted);
    let wait = prefix(Some(4), Progress::Pending);
    assert!(wait.pending && !wait.advance && !wait.deleted);
    let recorded = prefix(Some(4), Progress::Recorded);
    assert!(recorded.advance && !recorded.deleted);
    assert_eq!(recorded.previous, Some(4));
    let retired = prefix(Some(4), Progress::Retired(7));
    assert!(retired.advance && retired.deleted);
    assert_eq!(retired.previous, Some(7));
    assert!(covers_position(7, 7));
    assert!(!covers_position(6, 7));
}

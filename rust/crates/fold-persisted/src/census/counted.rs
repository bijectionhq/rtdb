//! Which events of a table the census of a cut counts.
//!
//! A filtered fork counts the rows it copies at its cut, and a capped fork, a restore and a register edit rebuild the count from
//! the retained history. Both ask here, so a child counts what its parent's cut held whichever way it was born.
//!
//! `verification/verus/cut_census` mounts this file. Its Lean links relate the generation, cut and fork return decisions to
//! `RTDB.Read.CutCensus`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the census asks about one stored event.
#[derive(Clone, Copy)]
pub struct CensusEvent {
    pub erase: bool,
    pub put: bool,
    /// The event was committed after the cut.
    pub after_cut: bool,
    /// The position its image was written at, where the image records one.
    pub written: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The image was written before the table's present generation began.
// lean-link: cut_census = RTDB.Read.CutCensus.stale
pub open spec fn stale(generation: u64, written: Option<u64>) -> bool {
    generation > 0 && match written { Some(at) => at < generation, None => true }
}

/// An erase counts from any position: the row it removed is gone at every cut.
// lean-link: cut_census = RTDB.Read.CutCensus.counted
pub open spec fn counted(erase: bool, put: bool, after_cut: bool, stale: bool) -> bool {
    (erase || !after_cut) && !(put && stale)
}

}

/// Whether an image written at `written` is of an earlier table of the same name. A drop deletes no stored row, so the images of
/// the dropped table stay in the history, and the table that began at `generation` never held them. An image that names no
/// position is of an earlier table wherever there was one. Each reader of a history asks here.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stale(generation, written)))]
pub fn predates_generation(generation: u64, written: Option<u64>) -> bool {
    generation > 0 && match written { Some(at) => at < generation, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(event.erase, event.put, event.after_cut, stale(generation, event.written)),
))]
pub fn census_counts(event: CensusEvent, generation: u64) -> bool {
    let stale = predates_generation(generation, event.written);
    (event.erase || !event.after_cut) && !(event.put && stale)
}

/// What the birth census of a fork takes of one event of a row that the parent erased above the fork's cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: cut_census
pub enum Returned {
    Out,
    Whole,
    /// The slice of the event without its assertion.
    Removal,
}

/// What the newest image of such a row says of its count.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: cut_census
pub enum NewestImage {
    /// It has its content, and the census counts it.
    Held,
    /// The erase job of the parent emptied it. The count is lost.
    Lost,
    /// Another erase had ended the row, so there is no count to take back.
    Ended,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: cut_census = RTDB.Read.CutCensus.latest
pub open spec fn newest_image_spec(emptied: bool, ended: bool) -> NewestImage {
    if emptied {
        if ended { NewestImage::Ended } else { NewestImage::Lost }
    } else { NewestImage::Held }
}

// lean-link: cut_census = RTDB.Read.CutCensus.takeBack
pub open spec fn returned_spec(put: bool, after_cut: bool, prior: bool, row_ended: bool, event_ended: bool) -> Returned {
    if after_cut || (put && (prior || row_ended)) {
        Returned::Out
    } else if put && event_ended {
        Returned::Removal
    } else {
        Returned::Whole
    }
}

}

/// `emptied` says that the image has no content, and `ended` that another erase than those of the parent above the cut names it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == newest_image_spec(emptied, ended),
    out is Held <==> !emptied,
    out is Lost <==> emptied && !ended,
))]
pub fn newest_image(emptied: bool, ended: bool) -> NewestImage {
    if !emptied { NewestImage::Held } else if ended { NewestImage::Ended } else { NewestImage::Lost }
}

/// `row_ended` says that another erase than those of the parent above the cut ends the row through this event, and
/// `event_ended` that one names this event. An assertion that another erase ends never comes back: the parent can have settled
/// its count already, and the fork would settle it a second time. An erase after the cut is one that the census does not show.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == returned_spec(event.put, event.after_cut, stale(generation, event.written), row_ended, event_ended),
    out is Out <==> event.after_cut || (event.put && (row_ended || stale(generation, event.written))),
    event.put && (row_ended || event_ended) ==> !(out is Whole),
    out is Removal ==> event.put && event_ended,
))]
pub fn returned(event: CensusEvent, generation: u64, row_ended: bool, event_ended: bool) -> Returned {
    if event.after_cut || !census_counts(event, generation) || (event.put && row_ended) { return Returned::Out; }
    if event.put && event_ended { Returned::Removal } else { Returned::Whole }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_current_put_ended_in_isolation_returns_as_a_removal() {
        let put = CensusEvent { erase: false, put: true, after_cut: false, written: Some(5) };
        assert_eq!(returned(put, 5, false, false), Returned::Whole);
        assert_eq!(returned(put, 5, false, true), Returned::Removal);
        assert_eq!(returned(put, 5, true, true), Returned::Out);
        assert_eq!(returned(put, 6, false, true), Returned::Out);
        let erase = CensusEvent { erase: true, put: false, after_cut: true, written: None };
        assert!(census_counts(erase, 5));
        assert_eq!(returned(erase, 5, false, false), Returned::Out);
        assert_eq!(newest_image(true, true), NewestImage::Ended);
        assert_eq!(newest_image(true, false), NewestImage::Lost);
        assert_eq!(newest_image(false, true), NewestImage::Held);
    }
}

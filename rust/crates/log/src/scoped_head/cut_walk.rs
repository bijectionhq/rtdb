//! Where the recorded cut of a head comes from, and how the fenced segment is read for it.
//!
//! The segment is read from its cut downward. The first batch or ended batch that is found gives the time, so no newer one
//! is passed over. A walk reads each position of the segment once, in pages.
//!
//! `verification/verus/head_cut` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The head that is written.
#[derive(Clone, Copy)]
pub(super) enum Next {
    Hot,
    Cold,
    /// The End of a split, whose children begin at its cut.
    Split,
    Ended,
}

/// The head that is replaced.
#[derive(Clone, Copy)]
pub(super) struct Prior {
    pub at: u64,
    /// Its log held records before its segment, and its cut names no frame of them.
    pub opaque: bool,
}

pub(super) enum From {
    /// The head records no cut.
    Nothing,
    /// The cut of the replaced head, at the same position.
    Held,
    /// The records of the fenced segment.
    Segment,
    /// The image of the parked head.
    Image,
    /// The replaced head leaves out the frame that it should name.
    Opaque,
    /// There is no segment to read a cut from.
    Unfounded,
}

/// `own` says that the head is of one of the node's own logs, `framed` that the records of this log are frames.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Held ==> prior is Some && prior->0.at == at && at > 0,
        out is Segment ==> prior is Some && prior->0.at != at && !prior->0.opaque && framed && !own,
        out is Image ==> next is Cold && framed && !own && (prior matches Some(held) ==> held.at != at && !held.opaque),
        out is Opaque <==> !own && at > 0 && !(next is Ended) && framed && (prior matches Some(held) && held.opaque),
        out is Nothing <==> own || at == 0 || next is Ended
            || (!framed && !(prior matches Some(held) && held.at == at)),
        out is Unfounded <==> !own && at > 0 && framed && prior is None && (next is Hot || next is Split),
))]
pub(super) fn cut_from(own: bool, framed: bool, next: Next, at: u64, prior: Option<Prior>) -> From {
    if own || at == 0 || matches!(next, Next::Ended) {
        return From::Nothing;
    }
    if let Some(held) = prior {
        if framed && held.opaque {
            return From::Opaque;
        }
        if held.at == at {
            return From::Held;
        }
    }
    if !framed {
        return From::Nothing;
    }
    match next {
        Next::Cold => From::Image,
        Next::Hot | Next::Split => if prior.is_some() { From::Segment } else { From::Unfounded },
        Next::Ended => From::Nothing,
    }
}

/// Where the page begins that ends at `through`, in a segment that begins at `base`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires base <= through, 0 < page,
    ensures base <= out <= through, through - out < page, out == base || through - out == page - 1,
))]
pub(super) fn page_from(base: u64, through: u64, page: u64) -> u64 {
    if through - base < page { base } else { through - (page - 1) }
}

/// A walk of the segment from its cut down to its first position. It is over when no position is left.
pub(super) struct Down {
    base: u64,
    /// The highest position that is not read. None once all are.
    through: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Down {
    pub closed spec fn base(self) -> int { self.base as int }

    /// How many positions are not read. They are the lowest ones of the segment.
    pub closed spec fn left(self) -> int {
        match self.through { Some(through) => through - self.base + 1, None => 0 }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Down {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires base <= cut,
        ensures out.base() == base, out.left() == cut - base + 1,
    ))]
    pub(super) fn begin(base: u64, cut: u64) -> Self { Self { base, through: Some(cut) } }

    /// The first and the last position of the next page, which holds at most `page` rows.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires 0 < page, 0 <= self.left(),
        ensures match out {
            Some((from, through)) => self.base() <= from <= through && through - from < page
                && through == self.base() + self.left() - 1 && (from == self.base() || through - from == page - 1),
            None => self.left() <= 0,
        },
    ))]
    pub(super) fn asks(&self, page: u64) -> Option<(u64, u64)> {
        let through = match self.through { Some(through) => through, None => return None };
        if through < self.base { return None; }
        Some((page_from(self.base, through, page), through))
    }

    /// Every position from `from` upward was read and gave no time.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).base() <= from < old(self).base() + old(self).left(),
        ensures final(self).base() == old(self).base(), final(self).left() == from - old(self).base(),
    ))]
    pub(super) fn went(&mut self, from: u64) {
        self.through = if from > self.base { Some(from - 1) } else { None };
    }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FencedPage {
    Complete,
    Short,
}

/// How much of `from..=through` a page of `rows` rows from `opened` covers. An accepted page is dense from its first row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> opened == from && 0 < rows && opened + rows - 1 <= through,
        out matches Some(page) ==> (page is Complete <==> opened + rows - 1 == through),
))]
pub(super) fn fenced_page(opened: u64, rows: u64, from: u64, through: u64) -> Option<FencedPage> {
    if opened != from || rows == 0 || opened > through || rows - 1 > through - opened {
        return None;
    }
    if rows - 1 == through - opened { Some(FencedPage::Complete) } else { Some(FencedPage::Short) }
}

/// What a record says of the time of the cut.
#[derive(Clone, Copy)]
pub(super) enum Record {
    Skip,
    /// A batch with its time.
    Batch(i64),
    /// A batch that a later record ends. This is its time.
    Pending(i64),
    /// The end of the pending batch at this position.
    Terminal(u64),
}

pub(super) enum Reads {
    /// It gives no time. The walk goes on below it.
    On,
    /// It is a pending batch. The cut names it, and the walk goes on.
    Waits(i64),
    Timed(i64),
    /// The time is that of the pending batch at this position of the same segment.
    Original(u64),
    /// It ends a batch before this segment that the replaced head does not name.
    Unproven,
}

/// What `record` does to the walk of a segment that begins at `base`. `carried` is the pending batch that the replaced head
/// names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match record {
        Record::Skip => Reads::On,
        Record::Batch(time) => Reads::Timed(time),
        Record::Pending(time) => Reads::Waits(time),
        Record::Terminal(original) => if original >= base {
            Reads::Original(original)
        } else if carried is Some && (carried->Some_0).0 == original {
            Reads::Timed((carried->Some_0).1)
        } else {
            Reads::Unproven
        },
    },
))]
pub(super) fn read(record: Record, base: u64, carried: Option<(u64, i64)>) -> Reads {
    match record {
        Record::Skip => Reads::On,
        Record::Batch(time) => Reads::Timed(time),
        Record::Pending(time) => Reads::Waits(time),
        Record::Terminal(original) => {
            if original >= base {
                return Reads::Original(original);
            }
            match carried {
                Some((position, time)) => if position == original { Reads::Timed(time) } else { Reads::Unproven },
                None => Reads::Unproven,
            }
        }
    }
}

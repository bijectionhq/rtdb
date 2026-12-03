#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The activation verdict before node ids are attached (SPEC §5.1 A5–A6).
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum Decision {
    Gone,
    Serving,
    RedirectReleased,
    RedirectWriter,
    Wake,
    Failover,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// 0 Gone, 1 Serving, 2 RedirectReleased, 3 RedirectWriter, 4 Wake, 5 Failover.
    pub open spec fn classify_spec(ended: bool, mine: bool, released: bool,
        released_elsewhere: bool, writer: bool, writer_elsewhere_reachable: bool) -> u8 {
        if ended { 0 }
        else if mine { 1 }
        else if released { if released_elsewhere { 2 } else { 4 } }
        else if !writer { 5 }
        else if writer_elsewhere_reachable { 3 }
        else { 5 }
    }

    pub(crate) open spec fn encode(out: Decision) -> u8 {
        match out {
            Decision::Gone => 0,
            Decision::Serving => 1,
            Decision::RedirectReleased => 2,
            Decision::RedirectWriter => 3,
            Decision::Wake => 4,
            Decision::Failover => 5,
        }
    }
}

/// `writer` is true when the current tenure is a Writer tenure; a log never
/// claimed is reported as released (its first claim is granted at once).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encode(out) == classify_spec(ended, mine, released, released_elsewhere, writer,
        writer_elsewhere_reachable),
))]
pub(crate) fn classify(
    ended: bool,
    mine: bool,
    released: bool,
    released_elsewhere: bool,
    writer: bool,
    writer_elsewhere_reachable: bool,
) -> Decision {
    if ended {
        Decision::Gone
    } else if mine {
        Decision::Serving
    } else if released {
        if released_elsewhere {
            Decision::RedirectReleased
        } else {
            Decision::Wake
        }
    } else if !writer {
        Decision::Failover
    } else if writer_elsewhere_reachable {
        Decision::RedirectWriter
    } else {
        Decision::Failover
    }
}

//! What makes a set of trust anchors, and which use of a certificate is asked for.
//! Verus area `w21_c07_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Usage {
    Client,
    Server,
}

/// Whether a chain can end under any anchor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> anchors > 0))]
pub(crate) fn has_anchor(anchors: usize) -> bool {
    anchors > 0
}

/// Whether a chain is verified as that of a client.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> usage is Client))]
pub(crate) fn checks_client(usage: Usage) -> bool {
    matches!(usage, Usage::Client)
}

/// Whether a chain is valid only from the start of its next certificate, given how the start held so far compares with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held is Less))]
pub(crate) fn starts_later(held: Ordering) -> bool {
    matches!(held, Ordering::Less)
}

/// The place of the last certificate of a chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if count == 0 { None } else { Some((count - 1) as usize) })))]
pub(crate) fn last_place(count: usize) -> Option<usize> {
    if count == 0 { None } else { Some(count - 1) }
}

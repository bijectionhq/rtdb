//! What a terminal receipt has to show before a caller takes its version.
//!
//! `verification/verus/w45_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only an empty database ends without a signed frame.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Terminal {
    Foreign,
    Empty,
    Signed,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The receipt and its cut both name the database asked before anything else counts. A receipt at position zero without
/// a seal and a frame is of an empty database, and every other one has to open its frame.
pub(super) open spec fn form(cut: bool, receipt: bool, position: Option<u64>, sealed: bool, frame: bool) -> Terminal {
    if !cut || !receipt {
        Terminal::Foreign
    } else if position == Some(0u64) && !sealed && !frame {
        Terminal::Empty
    } else {
        Terminal::Signed
    }
}

}

/// `cut` and `receipt` say that each names the database asked, `sealed` and `frame` that the receipt carries them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == form(cut, receipt, position, sealed, frame)))]
pub(super) fn terminal_form(cut: bool, receipt: bool, position: Option<u64>, sealed: bool, frame: bool) -> Terminal {
    if !(cut && receipt) {
        return Terminal::Foreign;
    }
    let bare = !sealed && !frame;
    match position {
        Some(at) if at == 0 && bare => Terminal::Empty,
        _ => Terminal::Signed,
    }
}

/// Whether the signed frame opened at the version that the receipt names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named == Some(opened)))]
pub(super) fn opens_named(opened: u64, named: Option<u64>) -> bool {
    match named {
        Some(position) => position == opened,
        None => false,
    }
}

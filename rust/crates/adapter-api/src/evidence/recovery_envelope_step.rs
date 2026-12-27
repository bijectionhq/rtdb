//! What a recovery certificate must show before a database counts as restorable.
//!
//! `verification/verus/w37_c04_steps` mounts this file and Cargo Verus checks it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the frame of a single log proves.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LogStanding {
    Recoverable,
    /// The frame shows no version, so it names no point to restore.
    Versionless,
    Uncommitted,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A frame is a point of recovery only if it shows a version and a commit reaches it.
pub(super) open spec fn standing(committed: Option<bool>) -> LogStanding {
    match committed {
        None => LogStanding::Versionless,
        Some(true) => LogStanding::Recoverable,
        Some(false) => LogStanding::Uncommitted,
    }
}

}

/// What a frame proves, where `committed` is there only for one that shows a version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == standing(committed)))]
pub(super) fn log_standing(committed: Option<bool>) -> LogStanding {
    match committed {
        None => LogStanding::Versionless,
        Some(committed) => {
            if committed {
                LogStanding::Recoverable
            } else {
                LogStanding::Uncommitted
            }
        }
    }
}

/// Whether a database can be restored from its image. An open erase of whole rows keeps the image from being imported.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> open_erase is None))]
pub(super) fn is_restorable(open_erase: Option<u64>) -> bool {
    match open_erase {
        None => true,
        Some(_) => false,
    }
}

//! Whether the files of a simulated disk are a database.
//!
//! `verification/verus/w33_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A site that has files and whose creation is complete.
pub(super) open spec fn published(files: usize, creating: bool) -> bool { files > 0 && !creating }

}

/// Whether the disk holds a database. `creating` says that the mark of an unfinished creation is among its `files`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> published(files, creating)))]
pub(super) fn is_published(files: usize, creating: bool) -> bool {
    files > 0 && !creating
}

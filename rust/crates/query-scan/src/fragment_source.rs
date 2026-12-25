//! Whose rows a scan gives for a fragment that it asked another node for. The Verus area `fragment_source` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the error of the asked node says.
pub struct Refusal {
    /// The rows are erased, or the snapshot is not served any more. This node must not show them either.
    pub definite: bool,
    /// The node cannot answer now.
    pub unavailable: bool,
    /// The node could not read the request.
    pub unread: bool,
}

/// The one source of a fragment's rows.
pub enum Source<R, E> {
    /// The rows that the asked node sent.
    Peer(R),
    /// The scan's own snapshot.
    Own,
    /// The scan ends with this error.
    Nobody(E),
}

/// Whose rows count. A node that answered is the source, also where it sent none. The scan reads its own snapshot only where
/// the node sent nothing at all, and never against a definite refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    told matches Ok(Some(rows)) ==> out == Source::<R, E>::Peer(rows),
    told matches Ok(None) ==> out is Own,
    told matches Err((error, says)) ==> if says.definite || !(says.unavailable || says.unread) {
        out == Source::<R, E>::Nobody(error)
    } else {
        out is Own
    },
))]
pub fn source<R, E>(told: Result<Option<R>, (E, Refusal)>) -> Source<R, E> {
    match told {
        Ok(Some(rows)) => Source::Peer(rows),
        Ok(None) => Source::Own,
        Err((error, says)) => {
            if says.definite { return Source::Nobody(error); }
            if says.unavailable || says.unread { Source::Own } else { Source::Nobody(error) }
        }
    }
}

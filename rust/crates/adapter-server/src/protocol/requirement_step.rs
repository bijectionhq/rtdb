//! Whether a process meets what a call requires of the process that answers it.
//!
//! A caller names a feature or a set of accepted builds because a process without them would answer another question. A
//! requirement that the process does not meet is therefore refused, never ignored.
//!
//! `verification/verus/requirement_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A listener cannot offer a feature on the strength of a prefix or a different release's manifest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (exists|i: int| 0 <= i < manifest@.len() && (#[trigger] manifest@[i])@ == name@),
))]
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the manifest index.")]
pub(super) fn known_feature(manifest: &[String], name: &str) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= manifest@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] manifest@[i])@ != name@,
        decreases manifest@.len() - at,
    ))]
    while at < manifest.len() {
        if manifest[at].as_str() == name {
            #[cfg(verus_keep_ghost)]
            proof! { assert(manifest@[at as int]@ == name@); }
            return true;
        }
        at += 1;
    }
    false
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Callee {
    /// The Data service, whose calls the process that admits them applies.
    Data,
    /// Another service. Control or another node can apply its call, so the build that admits it says nothing.
    Other,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Asked {
    /// `known`: this release has the feature. `offered`: whether this listener is set up to serve it, where a listener of the
    /// service can differ from the release.
    Feature { known: bool, offered: Option<bool> },
    /// `accepted`: the build of this process is in the set.
    Revision { accepted: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Verdict {
    Met,
    Unmet,
    /// A set of builds on a call that no build can be held to.
    NotHeld,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Met == match asked {
            Asked::Feature { known, offered } => known && match offered { Some(offered) => offered, None => callee is Other },
            Asked::Revision { accepted } => callee is Data && accepted,
        },
        out is NotHeld == (asked is Revision && callee is Other),
))]
pub(super) fn judge(callee: Callee, asked: Asked) -> Verdict {
    let met = match asked {
        Asked::Feature { known, offered } => known && match offered {
            Some(offered) => offered,
            // Only a Data listener serves less than its release has, so it always says what it offers.
            None => matches!(callee, Callee::Other),
        },
        Asked::Revision { accepted } => match callee {
            Callee::Data => accepted,
            Callee::Other => return Verdict::NotHeld,
        },
    };
    if met { Verdict::Met } else { Verdict::Unmet }
}

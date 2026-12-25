//! What a replay that stopped leaves of the prefix. `verification/verus/replay_kept` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the replay stopped.
#[derive(Clone, Copy)]
pub(super) enum Stopped {
    /// At a record of an extension that this build does not read. Every record below it is applied.
    Extension,
    /// `prefix` says that the records applied so far are still held, `contradicts` that the log holds two histories.
    Failed { prefix: bool, contradicts: bool },
    /// The log ends below an applied record, or holds another one in its place.
    Regressed,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Keeps {
    /// The applied prefix. The next replay goes on above it, and the writer is put back.
    Prefix,
    /// Nothing. The next replay starts from a root, and the writer is withdrawn.
    Nothing,
    /// The fault. It stays until the next open, and the writer is withdrawn.
    Fault,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Fault == (stopped is Regressed || (stopped matches Stopped::Failed { contradicts: true, .. })),
    out is Prefix == (stopped is Extension || stopped == Stopped::Failed { prefix: true, contradicts: false }),
))]
pub(super) fn kept(stopped: Stopped) -> Keeps {
    match stopped {
        Stopped::Extension => Keeps::Prefix,
        Stopped::Regressed => Keeps::Fault,
        Stopped::Failed { prefix, contradicts } => {
            if contradicts {
                Keeps::Fault
            } else if prefix {
                Keeps::Prefix
            } else {
                Keeps::Nothing
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_contradiction_is_a_fault_whatever_was_applied() {
        for prefix in [false, true] {
            assert_eq!(kept(Stopped::Failed { prefix, contradicts: true }), Keeps::Fault);
        }
        assert_eq!(kept(Stopped::Regressed), Keeps::Fault);
        assert_eq!(kept(Stopped::Extension), Keeps::Prefix);
        assert_eq!(kept(Stopped::Failed { prefix: true, contradicts: false }), Keeps::Prefix);
        assert_eq!(kept(Stopped::Failed { prefix: false, contradicts: false }), Keeps::Nothing);
    }
}

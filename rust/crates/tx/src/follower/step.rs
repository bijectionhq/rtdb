//! A follower keeps its last safe prefix across a retry.
//! A regressed log or an equivocating writer blocks every subsequent read.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Check the fault before taking the prefix out of the follower.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match fault { Some(error) => Err::<(), E>(error), None => Ok::<(), E>(()) },
))]
pub(super) fn permit<E>(fault: Option<E>) -> Result<(), E> {
    match fault {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Both observations come from the same loaded prefix.
/// A follower without a prefix reports the origin in both coordinates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    prefix is None ==> out == (0u64, 0u64),
    prefix matches Some(pair) ==> out == pair,
))]
pub(super) fn progress(prefix: Option<(u64, u64)>) -> (u64, u64) {
    match prefix {
        Some(pair) => pair,
        None => (0, 0),
    }
}

pub(super) enum Head<T> {
    Stay(T),
    Read(Option<T>),
}

/// Without a log seat, a loaded prefix is already the head.
/// A follower without a prefix still has to load one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Stay <==> (prefix is Some && !seated),
    out matches Head::Stay(held) ==> prefix == Some(held),
    out matches Head::Read(previous) ==> previous == prefix,
))]
pub(super) fn head<T>(prefix: Option<T>, seated: bool) -> Head<T> {
    match prefix {
        Some(held) if !seated => Head::Stay(held),
        previous => Head::Read(previous),
    }
}

pub(super) enum Stop<T> {
    Regressed,
    Failed { equivocated: bool, resume: Option<T> },
    Extension(T),
}

pub(super) enum Recovery<T> {
    Retry(Option<T>),
    Latch(Option<T>),
}

/// An extension refusal carries a prefix.
/// A failed read carries one only if replay established it before the failure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match stop {
        Stop::Regressed => Recovery::Latch(None),
        Stop::Extension(prefix) => Recovery::Retry(Some(prefix)),
        Stop::Failed { equivocated, resume } =>
            if equivocated { Recovery::Latch(resume) } else { Recovery::Retry(resume) },
    },
))]
pub(super) fn recovery<T>(stop: Stop<T>) -> Recovery<T> {
    match stop {
        Stop::Regressed => Recovery::Latch(None),
        Stop::Failed { equivocated: true, resume } => Recovery::Latch(resume),
        Stop::Failed { equivocated: false, resume } => Recovery::Retry(resume),
        Stop::Extension(prefix) => Recovery::Retry(Some(prefix)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_resumed_prefix_reports_its_own_position_and_epoch() {
        let Recovery::Retry(prefix) = recovery(Stop::Extension((19, 3))) else {
            panic!("an extension refusal must retain the prefix");
        };
        assert_eq!(progress(prefix), (19, 3));
        assert_eq!(progress(None), (0, 0));
    }

    #[test]
    fn only_a_loaded_unseated_follower_skips_the_read() {
        assert!(matches!(head(Some(7), false), Head::Stay(7)));
        assert!(matches!(head(Some(7), true), Head::Read(Some(7))));
        for seated in [false, true] {
            assert!(matches!(head::<u64>(None, seated), Head::Read(None)));
        }
    }

    #[test]
    fn only_equivocation_and_regression_latch_a_fault() {
        for resume in [None, Some(7)] {
            assert!(matches!(recovery(Stop::Failed { equivocated: true, resume }), Recovery::Latch(prefix) if prefix == resume));
            assert!(matches!(recovery(Stop::Failed { equivocated: false, resume }), Recovery::Retry(prefix) if prefix == resume));
        }
        assert!(matches!(recovery::<u64>(Stop::Regressed), Recovery::Latch(None)));
        assert!(matches!(recovery(Stop::Extension(7)), Recovery::Retry(Some(7))));
    }
}

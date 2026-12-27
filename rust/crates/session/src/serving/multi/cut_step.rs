//! Which cut a write resolves against and how long a statement reports its cut took.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A session resolves a write at a quorum-confirmed cut or at a local writer's committed head.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WriteRead<T> {
    Linearizable(T),
    Local(T),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> WriteRead<T> {
    /// Keep the read and its confirmation together until the batch opens.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.1 <==> self is Linearizable,
        self == if out.1 { WriteRead::Linearizable(out.0) } else { WriteRead::Local(out.0) },
    ))]
    pub fn into_read(self) -> (T, bool) {
        match self {
            Self::Linearizable(read) => (read, true),
            Self::Local(read) => (read, false),
        }
    }
}

/// Only an absent local cut asks for a linearizable read.
/// A failed admission or open returns its own error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match local {
    Ok(Some(read)) => Ok(Some(WriteRead::Local(read))),
    Ok(None) => Ok(None),
    Err(error) => Err(error),
}))]
pub(super) fn from_local<T, E>(local: Result<Option<T>, E>) -> Result<Option<WriteRead<T>>, E> {
    match local {
        Ok(Some(cut)) => Ok(Some(WriteRead::Local(cut))),
        Ok(None) => Ok(None),
        Err(refusal) => Err(refusal),
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// The longest time where `elapsed` has more digits than the report.
pub(crate) open spec fn reported(elapsed: u128) -> u64 {
    if elapsed <= u64::MAX { elapsed as u64 } else { u64::MAX }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reported(elapsed)))]
pub(crate) fn micros(elapsed: u128) -> u64 {
    if elapsed > u64::MAX as u128 { u64::MAX } else { elapsed as u64 }
}

/// Only tracked reads seal a claim, at the raw cut and the requested valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match track { Some(time) => Some((cut, time)), None => None },
))]
pub(super) fn tracked_cut<C, T>(cut: C, track: Option<T>) -> Option<(C, T)> {
    match track {
        Some(valid_at) => Some((cut, valid_at)),
        None => None,
    }
}

#[cfg(test)]
#[test]
fn a_local_read_never_claims_confirmation_and_its_failure_never_falls_back() {
    assert_eq!(from_local::<_, u8>(Ok(Some(17))).unwrap().unwrap().into_read(), (17, false));
    assert_eq!(WriteRead::Linearizable(23).into_read(), (23, true));
    assert!(matches!(from_local::<u64, u8>(Ok(None)), Ok(None)));
    assert!(matches!(from_local::<u64, _>(Err(9)), Err(9)));
    assert_eq!(micros(u64::MAX as u128 + 1), u64::MAX);
}

#[cfg(test)]
#[test]
fn tracking_pairs_the_original_cut_with_valid_time() {
    assert_eq!(tracked_cut(7, Some(11)), Some((7, 11)));
    assert_eq!(tracked_cut(7, None::<u8>), None);
}

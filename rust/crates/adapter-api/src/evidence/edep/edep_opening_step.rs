//! Evidence put on the wire and the unique certificate allowed to open it.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Observed {
    Base(u64),
    NoneThrough(u64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match dependency {
        Some(version) => Observed::Base(version),
        None => Observed::NoneThrough(looked),
    },
))]
pub(super) fn stated(dependency: Option<u64>, looked: u64) -> Observed {
    match dependency {
        Some(version) => Observed::Base(version),
        None => Observed::NoneThrough(looked),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct MisplacedCertificate;

/// Owner progress carries the only permitted certificate, even when it carries none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        owner is None ==> out == Ok(page),
        owner is Some && page is Some ==> out is Err,
        owner matches Some(certificate) ==> (page is None ==> out == Ok(certificate)),
))]
pub(super) fn certificate_of<T>(
    page: Option<T>, owner: Option<Option<T>>,
) -> Result<Option<T>, MisplacedCertificate> {
    match (page, owner) {
        (page, None) => Ok(page),
        (None, Some(certificate)) => Ok(certificate),
        (Some(_), Some(_)) => Err(MisplacedCertificate),
    }
}

//! Provider diagnostics expose an observation or redact an available port.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Capability { Versions, Holds, Files }

pub(crate) enum Report<'a> {
    Observed(Capability, &'a str),
    Opaque(Capability),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn disclosed<'a>(report: Report<'a>) -> Option<&'a str> {
    match report {
        Report::Observed(_, text) => Some(text),
        Report::Opaque(_) => None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Report::Observed(Capability::Versions, observed),
))]
pub(crate) fn unversioned(observed: &str) -> Report<'_> {
    Report::Observed(Capability::Versions, observed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Report::Opaque(Capability::Versions),
))]
pub(crate) fn versioned() -> Report<'static> {
    Report::Opaque(Capability::Versions)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Report::Observed(Capability::Holds, observed),
))]
pub(crate) fn no_holds(observed: &str) -> Report<'_> {
    Report::Observed(Capability::Holds, observed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Report::Opaque(Capability::Holds),
))]
pub(crate) fn retention() -> Report<'static> {
    Report::Opaque(Capability::Holds)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Report::Observed(Capability::Files, observed),
))]
pub(crate) fn remote(observed: &str) -> Report<'_> {
    Report::Observed(Capability::Files, observed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Report::Opaque(Capability::Files),
))]
pub(crate) fn local_files() -> Report<'static> {
    Report::Opaque(Capability::Files)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == match capability {
        Capability::Versions => "Unversioned"@,
        Capability::Holds => "None"@,
        Capability::Files => "Remote"@,
    },
))]
pub(crate) fn observed_name(capability: Capability) -> &'static str {
    match capability {
        Capability::Versions => "Unversioned",
        Capability::Holds => "None",
        Capability::Files => "Remote",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == match capability {
        Capability::Versions => "Versioned(..)"@,
        Capability::Holds => "Retention(..)"@,
        Capability::Files => "LocalFiles(..)"@,
    },
))]
pub(crate) fn port_name(capability: Capability) -> &'static str {
    match capability {
        Capability::Versions => "Versioned(..)",
        Capability::Holds => "Retention(..)",
        Capability::Files => "LocalFiles(..)",
    }
}

//! Process document defaults and the order of local path refusals.

#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == true))]
pub(super) fn local_compaction() -> bool {
    true
}

/// Platform path semantics belong to Path::is_absolute.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct AbsolutePaths {
    pub directory: bool,
    pub keys: bool,
    pub trust: bool,
    pub certificate: bool,
    pub private_key: bool,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is None) <==> (paths.directory && paths.keys && paths.trust && paths.certificate && paths.private_key),
        out is Some ==> (out->0)@ == (
            if !paths.directory { "deployment.local.directory"@ }
            else if !paths.keys { "deployment.local.keys.directory"@ }
            else if !paths.trust { "deployment.local.trust"@ }
            else if !paths.certificate { "deployment.local.identity.certificate"@ }
            else { "deployment.local.identity.privateKey"@ }
        ),
))]
pub(super) fn first_relative(paths: AbsolutePaths) -> Option<&'static str> {
    if !paths.directory {
        Some("deployment.local.directory")
    } else if !paths.keys {
        Some("deployment.local.keys.directory")
    } else if !paths.trust {
        Some("deployment.local.trust")
    } else if !paths.certificate {
        Some("deployment.local.identity.certificate")
    } else if !paths.private_key {
        Some("deployment.local.identity.privateKey")
    } else {
        None
    }
}

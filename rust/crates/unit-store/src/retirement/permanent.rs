//! Permanent physical registers have dedicated writers. Ordinary writes and
//! retirement cannot replace them, even after the corresponding unit is gone.
#![allow(unexpected_cfgs)]

use rtdb_blob::key::ObjectKey;
use crate::unit_name::KeyFamily;

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, string::StringSliceAdditionalSpecFns};
#[cfg(verus_keep_ghost)]
use crate::path::{child, private_root};

pub(super) const ADMISSION: &str = "collection/object-admission";
pub(crate) const FLOOR: &str = "collection/held-answer-floor";

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) proof fn labels()
        ensures ADMISSION == "collection/object-admission", FLOOR == "collection/held-answer-floor",
    {}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (child(ADMISSION.spec_bytes(), key.raw()) || child(FLOOR.spec_bytes(), key.raw())),
))]
pub(super) fn protected(key: &ObjectKey) -> bool {
    ObjectKey::below(key.as_str(), ADMISSION) || ObjectKey::below(key.as_str(), FLOOR)
}

/// One decision for ordinary creation, mutation and retirement.
/// Unknown names are unclassified. Protected names refuse the operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match KeyFamily::family(key.raw()) {
            None => Ok(None),
            Some(family) => {
                if child(ADMISSION.spec_bytes(), key.raw()) || child(FLOOR.spec_bytes(), key.raw()) {
                    Err(())
                } else {
                    Ok(Some(family))
                }
            },
        },
))]
pub(super) fn mutation(key: &ObjectKey) -> Result<Option<KeyFamily>, ()> {
    let Some(family) = KeyFamily::classify(key.as_str().as_bytes()) else { return Ok(None); };
    if protected(key) { return Err(()); }
    Ok(Some(family))
}

/// Recover the logical name of one listed admission only inside the requested subtree.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == {
            let suffix = row.raw().skip(root.raw().len() as int + 1);
            child(root.raw(), row.raw()) && !private_root(suffix) &&
                (suffix == directory.raw() || child(directory.raw(), suffix))
        },
        out matches Some(key) ==> row.raw() == root.raw().push(47u8) + key.raw() &&
            (key.raw() == directory.raw() || child(directory.raw(), key.raw())),
))]
pub(super) fn object(row: &ObjectKey, root: &ObjectKey, directory: &ObjectKey) -> Option<ObjectKey> {
    let key = row.strip_prefix(root)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(row.raw().skip(root.raw().len() as int + 1) =~= key.raw()); }
    if key.is_under(directory) { Some(key) } else { None }
}

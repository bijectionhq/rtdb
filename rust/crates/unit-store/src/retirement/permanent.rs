//! Permanent physical registers have dedicated writers. Ordinary writes and
//! retirement cannot replace them, even after the corresponding unit is gone.
#![allow(unexpected_cfgs)]

use rtdb_blob::key::ObjectKey;
use crate::unit_name::KeyFamily;

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, string::StringSliceAdditionalSpecFns};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::path::{child, private_root};
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use rtdb_blob::key::{child, private_root};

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

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn selected(row: Seq<u8>, root: Seq<u8>, directory: Seq<u8>) -> bool {
        let suffix = row.skip(root.len() as int + 1);
        child(root, row) && !private_root(suffix) &&
            (suffix == directory || child(directory, suffix))
    }

    pub(super) open spec fn admitted(row: Seq<u8>, root: Seq<u8>, directory: Seq<u8>) -> bool {
        let suffix = row.skip(root.len() as int + 1);
        selected(row, root, directory) && (KeyFamily::family(suffix) matches Some(family) &&
            (family.storage() is Unit || family is RootOfPositions))
    }
}

/// The same family must support the gate on creation and on rediscovery.
/// Keep unknown families distinct from known families without a gate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match KeyFamily::family(key.raw()) {
        Some(family) => Some(family.storage() is Unit || family is RootOfPositions),
        None => None,
    },
))]
pub(super) fn gated(key: &ObjectKey) -> Option<bool> {
    Some(KeyFamily::classify(key.as_str().as_bytes())?.requires_close())
}

/// Recover the logical name of one listed admission only inside the requested subtree.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == selected(row.raw(), root.raw(), directory.raw()),
        out matches Some(key) ==> key.raw() == row.raw().skip(root.raw().len() as int + 1),
))]
fn object(row: &ObjectKey, root: &ObjectKey, directory: &ObjectKey) -> Option<ObjectKey> {
    let key = row.strip_prefix(root)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(row.raw().skip(root.raw().len() as int + 1) =~= key.raw()); }
    if key.is_under(directory) { Some(key) } else { None }
}

/// Reject a misplaced or ungated register. Preserve an unknown family's
/// logical name so the caller can report it separately from the physical row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out matches Ok(Some(_))) == admitted(row.raw(), root.raw(), directory.raw()),
        out.is_err() == (selected(row.raw(), root.raw(), directory.raw()) &&
            KeyFamily::family(row.raw().skip(root.raw().len() as int + 1)).is_none()),
        out matches Ok(Some(key)) ==> key.raw() == row.raw().skip(root.raw().len() as int + 1),
        out matches Err(key) ==> key.raw() == row.raw().skip(root.raw().len() as int + 1),
))]
pub(super) fn project(
    row: &ObjectKey, root: &ObjectKey, directory: &ObjectKey,
) -> Result<Option<ObjectKey>, ObjectKey> {
    let Some(key) = object(row, root, directory) else { return Ok(None); };
    let Some(required) = gated(&key) else { return Err(key); };
    if required { Ok(Some(key)) } else { Ok(None) }
}

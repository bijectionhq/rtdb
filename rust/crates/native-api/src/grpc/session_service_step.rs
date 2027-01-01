//! Request charges, transaction rights, replica identity and plan reuse for `rtdb.v1`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The right that a transaction asks for.
#[derive(Clone, Copy)]
pub(super) enum Asked {
    Read,
    Write,
    Erase,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a request of so many bytes takes once it is decoded.
pub open spec fn decoded_bytes(bytes: int) -> int { bytes * 32 + 512 }

}

/// The memory that a request is charged. One that no memory could hold asks for all there can be, which is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        decoded_bytes(bytes as int) <= usize::MAX ==> out == decoded_bytes(bytes as int),
        decoded_bytes(bytes as int) > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn request_charge(bytes: usize) -> usize {
    if bytes <= (usize::MAX - 512) / 32 { bytes * 32 + 512 } else { usize::MAX }
}

/// The right that a transaction needs: to erase where it does nothing else, and to read where it does nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Erase <==> any_erases && every_erases,
        out is Read <==> !(any_erases && every_erases) && empty,
))]
pub(super) fn right_asked(empty: bool, any_erases: bool, every_erases: bool) -> Asked {
    if any_erases && every_erases {
        Asked::Erase
    } else if empty {
        Asked::Read
    } else {
        Asked::Write
    }
}

/// A replica must name the enrolled database and the enrollment must identify a birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (enrolled == served && birth_bytes > 0),
))]
pub(super) fn replica_identity(enrolled: [u8; 16], served: [u8; 16], birth_bytes: usize) -> bool {
    let same = enrolled == served;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(enrolled =~= served); } }
    same && birth_bytes != 0
}

/// A missing scope never witnesses the pool and birth of the admitted target.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match served {
        Some((pool, birth)) => pool@ == enrolled_pool@ && birth@ == enrolled_birth@,
        None => false,
    },
))]
pub(super) fn replica_scope(enrolled_pool: &str, enrolled_birth: &[u8], served: Option<(&str, &[u8])>) -> bool {
    match served {
        Some((pool, birth)) => {
            let same = pool == enrolled_pool && birth == enrolled_birth;
            #[cfg(verus_keep_ghost)]
            proof! { if same { assert(birth@ =~= enrolled_birth@); } }
            same
        }
        None => false,
    }
}

/// Whether a kept plan answers a statement: it was made under the same scope, from the same text, for the same types.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> scope && text && types,
))]
pub(super) fn plan_answers(scope: bool, text: bool, types: bool) -> bool {
    scope && text && types
}

/// Whether the oldest plan goes before another one is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> kept == room,
))]
pub(super) fn plans_full(kept: usize, room: usize) -> bool {
    kept == room
}

/// Whether a statement may run as a query: it writes nothing, and it leaves the read settings to the request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !writes && !selects_settings,
))]
pub(super) fn is_query(writes: bool, selects_settings: bool) -> bool {
    !writes && !selects_settings
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == any,
        out.1 is Erase <==> any && all,
        out.1 is Read <==> empty && !(any && all),
        out.1 is Write <==> !empty && !(any && all),
))]
pub(super) fn transaction_access(empty: bool, any: bool, all: bool) -> (bool, Asked) {
    (any, right_asked(empty, any, all))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> identity && scope,
))]
pub(super) fn enrollment_matches(identity: bool, scope: bool) -> bool {
    identity && scope
}

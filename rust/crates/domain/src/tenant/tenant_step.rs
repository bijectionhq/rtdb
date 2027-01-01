//! Who a restricted audience admits, how a capability key is spelled, and which extended rights a birth may declare.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One of the two rights that a birth extends by name.
#[derive(Clone, Copy)]
pub enum Right {
    Erase,
    Export,
}

#[cfg_attr(verus_keep_ghost, verus_spec)]
pub(crate) const PROVENANCE_VERSION: u32 = 1;

#[cfg(verus_keep_ghost)]
verus! {

/// The value of an ASCII `0..9` or `a..f`. No other spelling has one.
pub open spec fn digit(byte: u8) -> Option<u8> {
    if 48 <= byte <= 57 { Some((byte - 48) as u8) } else if 97 <= byte <= 102 { Some((byte - 87) as u8) } else { None }
}

/// Rights are the pair of erase and export.
pub open spec fn holds(rights: (bool, bool), right: Right) -> bool {
    match right { Right::Erase => rights.0, Right::Export => rights.1 }
}

pub open spec fn count(rights: (bool, bool)) -> int {
    (if rights.0 { 1int } else { 0 }) + (if rights.1 { 1int } else { 0 })
}

pub open spec fn within(asked: (bool, bool), kept: (bool, bool)) -> bool {
    (asked.0 ==> kept.0) && (asked.1 ==> kept.1)
}

// lean-link: recorded_permit = RTDB.Trust.RecordedPermit.coordinates
pub open spec fn position_stands_spec(source_nil: bool, incarnation_nil: bool) -> bool {
    !source_nil && !incarnation_nil
}

// lean-link: recorded_permit = RTDB.Trust.RecordedPermit.supported
pub open spec fn recordable_spec(version: u32, unidentified: bool) -> bool {
    version == 1 && !unidentified
}

}

/// Whether an incarnation is the nil identifier, which is reserved for the root account.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> forall|i: int| 0 <= i < id@.len() ==> #[trigger] id@[i] == 0,
))]
pub(super) fn is_nil(id: &[u8]) -> bool {
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= id@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] id@[i] == 0,
        decreases id@.len() - next,
    ))]
    while next < id.len() {
        if id[next] != 0 {
            return false;
        }
        next += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == digit(byte),
        out matches Some(value) ==> value < 16,
))]
pub(super) fn nibble(byte: u8) -> Option<u8> {
    if 48 <= byte && byte <= 57 {
        Some(byte - 48)
    } else if 97 <= byte && byte <= 102 {
        Some(byte - 87)
    } else {
        None
    }
}

/// The byte that two digits spell, the high one first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> digit(first) is None || digit(second) is None,
        out matches Some(byte) ==> byte == digit(first)->Some_0 * 16 + digit(second)->Some_0,
))]
pub(super) fn hex_byte(first: u8, second: u8) -> Option<u8> {
    match (nibble(first), nibble(second)) {
        (Some(high), Some(low)) => Some(high * 16 + low),
        _ => None,
    }
}

/// Whether `text` spells a key digest: 64 lowercase hexadecimal characters.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> text@.len() == 64 && (forall|i: int| 0 <= i < text@.len() ==> digit(#[trigger] text@[i]) is Some),
))]
pub(super) fn spells_key(text: &[u8]) -> bool {
    if text.len() != 64 {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= text@.len(),
            text@.len() == 64,
            forall|i: int| 0 <= i < next ==> digit(#[trigger] text@[i]) is Some,
        decreases text@.len() - next,
    ))]
    while next < text.len() {
        if nibble(text[next]).is_none() {
            return false;
        }
        next += 1;
    }
    true
}

/// Whether a subject names someone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !(blank || has_nul),
))]
// lean-link: recorded_permit = RTDB.Trust.RecordedPermit.subject
pub(super) fn subject_stands(blank: bool, has_nul: bool) -> bool {
    !blank && !has_nul
}

/// Source and incarnation are independent. Neither can supply the other's missing identifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (exists|i: int| 0 <= i < source@.len() && #[trigger] source@[i] != 0)
            && (exists|i: int| 0 <= i < incarnation@.len() && #[trigger] incarnation@[i] != 0),
        out == position_stands_spec(
            (forall|i: int| 0 <= i < source@.len() ==> #[trigger] source@[i] == 0),
            (forall|i: int| 0 <= i < incarnation@.len() ==> #[trigger] incarnation@[i] == 0)),
))]
pub(crate) fn position_stands(source: &[u8; 32], incarnation: &[u8; 16]) -> bool {
    !is_nil(source) && !is_nil(incarnation)
}

/// Structural evidence only. Opening it for use still requires the actor's realm.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == recordable_spec(version,
        (forall|i: int| 0 <= i < identifier@.len() ==> #[trigger] identifier@[i] == 0)),
))]
pub(crate) fn recordable(version: u32, identifier: &[u8; 32]) -> bool {
    version == PROVENANCE_VERSION && !is_nil(identifier)
}

/// Whether an issuer is a plain web origin or path. User information, a query and a fragment could name one issuer twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (web && host && !(user_info || query || fragment)),
))]
// lean-link: recorded_permit = RTDB.Trust.RecordedPermit.issuer
pub(super) fn issuer_stands(web: bool, host: bool, user_info: bool, query: bool, fragment: bool) -> bool {
    web && host && !user_info && !query && !fragment
}

/// Whether a selector names a member of this realm. `home` says whether the Cell that it names is this one, and is `None`
/// for a selector that names no Cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (valid && home != Some(false)),
))]
// lean-link: recorded_permit = RTDB.Trust.RecordedPermit.inRealm
pub(super) fn admits_here(valid: bool, home: Option<bool>) -> bool {
    match home {
        Some(here) => valid && here,
        None => valid,
    }
}

/// Whether `members` selectors, `valid` of them valid, are a restricted audience.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (valid > 0 && valid == members),
))]
// lean-link: recorded_permit = RTDB.Trust.RecordedPermit.wholeAudience
pub(super) fn audience_stands(members: usize, valid: usize) -> bool {
    members > 0 && valid == members
}

/// Only the exact lowercase spelling of a birth right grants it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if spelling@ == "erase"@ { Some(Right::Erase) }
        else if spelling@ == "export"@ { Some(Right::Export) } else { None },
))]
pub(super) fn right_named(spelling: &str) -> Option<Right> {
    if spelling == "erase" {
        Some(Right::Erase)
    } else if spelling == "export" {
        Some(Right::Export)
    } else {
        None
    }
}

/// Canonical wire order is erase followed by export, omitting each absent right.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == if holds(rights, Right::Erase) { Some("erase") } else { None },
    out.1 == if holds(rights, Right::Export) { Some("export") } else { None },
))]
pub(super) fn right_names(rights: (bool, bool)) -> (Option<&'static str>, Option<&'static str>) {
    let erase = if rights.0 { Some("erase") } else { None };
    let export = if rights.1 { Some("export") } else { None };
    (erase, export)
}

/// The rights once `right` was named too. One that is named twice is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> holds(held, right),
        out matches Some(now) ==> holds(now, right) && within(held, now) && count(now) == count(held) + 1,
))]
pub(super) fn take_right(held: (bool, bool), right: Right) -> Option<(bool, bool)> {
    match right {
        Right::Erase => if held.0 { None } else { Some((true, held.1)) },
        Right::Export => if held.1 { None } else { Some((held.0, true)) },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count(rights) == 0,
))]
pub(super) const fn no_right(rights: (bool, bool)) -> bool {
    !rights.0 && !rights.1
}

/// Whether an entry extends something to an assigned key. Accounts take these rights from their grants.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> key && count(rights) > 0,
))]
pub(super) fn ceiling_stands(key: bool, rights: (bool, bool)) -> bool {
    key && !no_right(rights)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> within(asked, kept),
))]
pub(super) fn covers_rights(kept: (bool, bool), asked: (bool, bool)) -> bool {
    (kept.0 || !asked.0) && (kept.1 || !asked.1)
}

/// The rights of the entry that was found for a key. A key without one has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        entry matches Some(rights) ==> out == rights,
        entry is None ==> count(out) == 0,
))]
pub(super) fn extended(entry: Option<(bool, bool)>) -> (bool, bool) {
    match entry {
        Some(rights) => rights,
        None => (false, false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (distinct && stand),
))]
pub(crate) fn grants_valid(distinct: bool, stand: bool) -> bool {
    distinct && stand
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if direct { None } else { key }),
))]
pub(crate) fn audience_lookup(direct: bool, key: Option<[u8; 32]>) -> Option<[u8; 32]> {
    if direct { None } else { key }
}

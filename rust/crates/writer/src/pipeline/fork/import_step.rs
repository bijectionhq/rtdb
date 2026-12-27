//! Evidence required for the source erases of a replacement image.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum Obligation { Inherited, Own }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: import_erase = RTDB.Writer.ImportErase.inherited
pub open spec fn inherited(resolves: usize, continuation: bool) -> bool {
    resolves > 0 || continuation
}

// lean-link: import_erase = RTDB.Writer.ImportErase.search
pub open spec fn search_spec(own: bool, units: usize) -> bool { own && units > 0 }

// lean-link: import_erase = RTDB.Writer.ImportErase.accept
pub open spec fn admitted(own: bool, found: bool) -> bool { !own || found }

// lean-link: import_erase = RTDB.Writer.ImportErase.sameIssuer
pub open spec fn issuer_spec(source: u128, issued_by: u128) -> bool { issued_by == source }

// lean-link: import_erase = RTDB.Writer.ImportErase.samePosition
pub open spec fn position_spec(erase: u64, position: u64) -> bool { position == erase }

// lean-link: import_erase = RTDB.Writer.ImportErase.identifies
pub open spec fn identifies(source: bool, position: bool) -> bool { source && position }

// lean-link: import_erase = RTDB.Writer.ImportErase.complete
pub open spec fn complete_spec(missing: Option<usize>) -> bool { missing == None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match root { Some(value) => Ok(value), None => Err(()) },
))]
pub(crate) fn publication<T>(root: Option<T>) -> Result<T, ()> {
    match root {
        Some(value) => Ok(value),
        None => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Inherited <==> inherited(resolves, continuation),
))]
pub(crate) fn obligation(resolves: usize, continuation: bool) -> Obligation {
    if resolves != 0 || continuation { Obligation::Inherited } else { Obligation::Own }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == search_spec(need is Own, units),
))]
pub(crate) fn search(need: Obligation, units: usize) -> bool {
    matches!(need, Obligation::Own) && units != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == issuer_spec(source, issued_by),
))]
pub(crate) fn issuer(source: u128, issued_by: u128) -> bool {
    issued_by == source
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position_spec(erase, position),
))]
pub(crate) fn at_erase(erase: u64, position: u64) -> bool {
    position == erase
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (identifies(source, position)),
))]
pub(crate) fn candidate(source: bool, position: bool) -> bool {
    source && position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == complete_spec(missing),
))]
pub(crate) fn complete(missing: Option<usize>) -> bool {
    missing.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (admitted(need is Own, found)),
))]
pub(crate) fn accept(need: Obligation, found: bool) -> bool {
    matches!(need, Obligation::Inherited) || found
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: import_erase = RTDB.Writer.ImportErase.imageSource
pub open spec fn image_source_spec(bound: bool, actual: u128, source: u128, replacement: u128) -> bool {
    bound && actual == source && replacement != source
}

// lean-link: import_erase = RTDB.Writer.ImportErase.imageBase
pub open spec fn image_base_spec(root: bool, lsn: u64, position: u64, database: bool, version: bool, time: bool) -> bool {
    root && lsn == position && database && version && time
}

// lean-link: import_erase = RTDB.Writer.ImportErase.retryBirth
pub open spec fn retry_birth_spec(matching: bool, empty: bool) -> bool {
    matching && empty
}

// lean-link: import_erase = RTDB.Writer.ImportErase.suffixRecord
pub open spec fn suffix_record_spec(actual: u64, recorded: u64, prior: i64, current: i64) -> bool {
    actual == recorded && prior <= current
}

// lean-link: import_erase = RTDB.Writer.ImportErase.reachesImage
pub open spec fn reaches_image_spec(version: bool, time: bool, head: u64, position: u64) -> bool {
    version && time && head == position
}

// lean-link: import_erase = RTDB.Writer.ImportErase.foldWithin
pub open spec fn fold_within_spec(version: u64, time: i64, cap: u64, limit: i64) -> bool {
    version <= cap && time <= limit
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> image_source_spec(bound, actual, source, replacement)))]
pub(super) fn image_source(bound: bool, actual: u128, source: u128, replacement: u128) -> bool {
    source == actual && source != replacement && bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> image_base_spec(root, lsn, position, database, version, time)))]
pub(super) fn image_base(root: bool, lsn: u64, position: u64, database: bool, version: bool, time: bool) -> bool {
    database && root && position == lsn && time && version
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> retry_birth_spec(matching, empty)))]
pub(super) fn retry_birth(matching: bool, empty: bool) -> bool {
    empty && matching
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> suffix_record_spec(actual, recorded, prior, current)))]
pub(super) fn suffix_record(actual: u64, recorded: u64, prior: i64, current: i64) -> bool {
    current >= prior && recorded == actual
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reaches_image_spec(version, time, head, position)))]
pub(super) fn reaches_image(version: bool, time: bool, head: u64, position: u64) -> bool {
    position == head && time && version
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fold_within_spec(version, time, cap, limit)))]
pub(super) fn fold_within(version: u64, time: i64, cap: u64, limit: i64) -> bool {
    limit >= time && cap >= version
}

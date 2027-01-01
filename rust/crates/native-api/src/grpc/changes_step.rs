//! Change-feed table admission, image columns and checked Arrow reservations.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_adapter_feeds::feeds::ChangeImages;
use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn table_count(n: usize) -> bool { 1 <= n <= 16 }

pub open spec fn bounded(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> table_count(count),
))]
pub(crate) fn allows_tables(count: usize) -> bool {
    count > 0 && count <= 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes <= 512),
))]
pub(crate) fn allows_name(bytes: usize) -> bool {
    bytes <= 512
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires parsed <= requested,
    ensures out <==> (requested == parsed),
))]
pub(crate) fn distinct(requested: usize, parsed: usize) -> bool {
    requested == parsed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(id || lower || upper),
))]
pub(crate) fn user_cell(id: bool, lower: bool, upper: bool) -> bool {
    !id && !lower && !upper
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes <= i32::MAX as usize { Some(bytes as i32) } else { None },
))]
pub(crate) fn binary_end(bytes: usize) -> Option<i32> {
    if bytes <= i32::MAX as usize { Some(bytes as i32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(held as int + name as int + value as int),
))]
pub(crate) fn field_charge(held: usize, name: usize, value: usize) -> Option<usize> {
    if name > usize::MAX - value || held > usize::MAX - (name + value) {
        None
    } else {
        Some(held + (name + value))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(4 * bytes as int),
))]
pub(crate) fn image_charge(bytes: usize) -> Option<usize> {
    if bytes <= usize::MAX / 4 { Some(bytes * 4) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(arrays as int + schema as int),
))]
pub(crate) fn stream_charge(arrays: usize, schema: usize) -> Option<usize> {
    if schema <= usize::MAX - arrays { Some(arrays + schema) } else { None }
}

/// A restore to the initial position has no recorded cap time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> position == 0,
    position > 0 ==> out == Some(micros),
))]
pub(super) fn restore_time(position: u64, micros: i64) -> Option<i64> {
    if position == 0 { None } else { Some(micros) }
}

/// An open end needs no comparison. Two stated cuts must be comparable and in order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (wait <= max_wait && 1 <= limit <= most &&
        (order is None || order == Some(Some(Ordering::Equal)) || order == Some(Some(Ordering::Greater)))),
))]
pub(crate) fn admits_interval(wait: u128, max_wait: u128, limit: u32, most: u32, order: Option<Option<Ordering>>) -> bool {
    wait <= max_wait && limit > 0 && limit <= most && match order {
        None => true,
        Some(None) | Some(Some(Ordering::Less)) => false,
        Some(Some(Ordering::Equal)) | Some(Some(Ordering::Greater)) => true,
    }
}

/// None refuses a progress-only request that asks for row images.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !progress_only { Some(true) } else if images is None { Some(false) } else { None },
))]
pub(crate) fn deliver_rows(progress_only: bool, images: ChangeImages) -> Option<bool> {
    if !progress_only { Some(true) }
    else if matches!(images, ChangeImages::None) { Some(false) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RowImages {
    pub(crate) key: bool,
    pub(crate) before: bool,
    pub(crate) after: bool,
}

/// An erased row can still name its key but can never carry a value image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.key <==> !(images is None),
    out.before <==> (!erased && (images is Before || images is Both)),
    out.after <==> (!erased && (images is After || images is Both)),
))]
pub(crate) fn row_images(images: ChangeImages, erased: bool) -> RowImages {
    RowImages {
        key: !matches!(images, ChangeImages::None),
        before: !erased && matches!(images, ChangeImages::Before | ChangeImages::Both),
        after: !erased && matches!(images, ChangeImages::After | ChangeImages::Both),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum KeyImage<B, T> {
    Omitted,
    Id,
    Written(B, T),
}

/// A written key needs both its basis and its valid interval.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !include ==> out is Omitted,
    include && (basis is None || valid is None) ==> out is Id,
    include && basis is Some && valid is Some ==> out == KeyImage::Written(basis->0, valid->0),
))]
pub(crate) fn key_image<B, T>(include: bool, basis: Option<B>, valid: Option<T>) -> KeyImage<B, T> {
    if !include { return KeyImage::Omitted; }
    match (basis, valid) {
        (Some(at), Some(interval)) => KeyImage::Written(at, interval),
        _ => KeyImage::Id,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_database { Some(basis) } else { None },
))]
pub(super) fn basis_for_database<T>(basis: T, same_database: bool) -> Option<T> {
    if same_database { Some(basis) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if requested { image } else { None },
))]
pub(super) fn delivered_image<T>(requested: bool, image: Option<T>) -> Option<T> {
    if requested { image } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if deliver { rows } else { 0usize },
))]
pub(super) fn row_limit(deliver: bool, rows: usize) -> usize {
    if deliver { rows } else { 0 }
}

//! Which fields a section must name, which of them it names together, and the first one that it lacks.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Fields that a section names together or not at all.
pub(crate) enum Together<T> {
    Unsaid,
    Said(T),
    /// The section names some of them.
    Torn,
}

/// The first field that a history pin lacks.
pub(crate) enum PinGap { Name, Time, Expiry, Class }

/// Why a persisted census entry is refused.
pub(crate) enum EntryGap { Shard, Repeated, Digest }

/// The request, the receipt and the fence of a pin's settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Together::Unsaid => request is None && on is None && fence is None,
        Together::Said(held) => request == Some(held.0) && on == Some(held.1) && fence == Some(held.2),
        Together::Torn => !(request is None && on is None && fence is None)
            && !(request is Some && on is Some && fence is Some),
    },
))]
pub(super) fn three_together<A, B, C>(request: Option<A>, on: Option<B>, fence: Option<C>) -> Together<(A, B, C)> {
    match (request, on, fence) {
        (None, None, None) => Together::Unsaid,
        (Some(request), Some(on), Some(fence)) => Together::Said((request, on, fence)),
        _ => Together::Torn,
    }
}

/// The account of a pin and its quota.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Together::Unsaid => id is None && quota is None,
        Together::Said(held) => id == Some(held.0) && quota == Some(held.1),
        Together::Torn => (id is Some) != (quota is Some),
    },
))]
pub(super) fn two_together<A, B>(id: Option<A>, quota: Option<B>) -> Together<(A, B)> {
    match (id, quota) {
        (None, None) => Together::Unsaid,
        (Some(id), Some(quota)) => Together::Said((id, quota)),
        _ => Together::Torn,
    }
}

/// The fields that every history pin names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(held) => name == Some(held.0) && time == Some(held.1) && expires == Some(held.2) && class == Some(held.3),
        Err(PinGap::Name) => name is None,
        Err(PinGap::Time) => name is Some && time is None,
        Err(PinGap::Expiry) => name is Some && time is Some && expires is None,
        Err(PinGap::Class) => name is Some && time is Some && expires is Some && class is None,
    },
))]
pub(super) fn pin_fields<N>(
    name: Option<N>, time: Option<i64>, expires: Option<i64>, class: Option<i32>,
) -> Result<(N, i64, i64, i32), PinGap> {
    match (name, time, expires, class) {
        (None, _, _, _) => Err(PinGap::Name),
        (Some(_), None, _, _) => Err(PinGap::Time),
        (Some(_), Some(_), None, _) => Err(PinGap::Expiry),
        (Some(_), Some(_), Some(_), None) => Err(PinGap::Class),
        (Some(name), Some(time), Some(expires), Some(class)) => Ok((name, time, expires, class)),
    }
}

/// The shard and the digest of one entry. `repeated` says that an earlier entry named the shard.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(held) => shard == Some(held.0) && !repeated && digest == Some(held.1),
        Err(EntryGap::Shard) => shard is None,
        Err(EntryGap::Repeated) => shard is Some && repeated,
        Err(EntryGap::Digest) => shard is Some && !repeated && digest is None,
    },
))]
pub(super) fn entry_fields<D>(shard: Option<u32>, repeated: bool, digest: Option<D>) -> Result<(u32, D), EntryGap> {
    match (shard, digest) {
        (None, _) => Err(EntryGap::Shard),
        (Some(shard), Some(digest)) => if repeated { Err(EntryGap::Repeated) } else { Ok((shard, digest)) },
        (Some(_), None) => if repeated { Err(EntryGap::Repeated) } else { Err(EntryGap::Digest) },
    }
}

/// Whether a list of `count` entries that begins with `first` is the one entry of the shard `home`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count == 1 && first == home),
))]
pub(super) fn is_base(count: usize, first: u32, home: u32) -> bool {
    count == 1 && first == home
}

/// Whether a census snapshot of `count` entries says anything.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > 0,
))]
pub(super) fn names_shards(count: usize) -> bool {
    count > 0
}

//! Decisions of the credential clock, policy observation and signer follower.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Round elapsed time up so a fractional microsecond cannot extend a credential.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == nanos / 1_000 + (if nanos % 1_000 == 0 { 0int } else { 1int }),
))]
pub(crate) fn elapsed_micros(nanos: u128) -> u128 {
    let whole = nanos / 1_000;
    if nanos % 1_000 == 0 { whole } else { whole + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        then as int + elapsed as int <= i64::MAX ==> out == then as int + elapsed as int,
        then as int + elapsed as int > i64::MAX ==> out == i64::MAX,
))]
pub(crate) fn project(then: i64, elapsed: u128) -> i64 {
    let room = (i64::MAX as i128 - then as i128) as u128;
    if elapsed > room { i64::MAX } else { (then as i128 + elapsed as i128) as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= wall,
        witnessed matches Some(floor) ==> out >= floor,
        out == wall || witnessed == Some(out),
))]
pub(crate) fn wall_floor(wall: i64, witnessed: Option<i64>) -> i64 {
    match witnessed { Some(floor) if floor > wall => floor, _ => wall }
}

/// Keep projecting from the same sample on a tie, without accumulating rounding at each read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        prior is None ==> out == (wall, true),
        prior matches Some(last) ==> (out.0 >= last && out.0 >= wall && (out.0 == wall || out.0 == last)
            && out.1 == (wall > last)),
))]
pub(crate) fn sample(wall: i64, prior: Option<i64>) -> (i64, bool) {
    match prior { Some(last) if last >= wall => (last, false), _ => (wall, true) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> expires < upper,
        out matches Some(left) ==> left as int == expires as int - upper as int,
))]
pub(crate) fn remaining(expires: i64, upper: i64) -> Option<u64> {
    if expires < upper { None } else { Some((expires as i128 - upper as i128) as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (upper < expires && before_cutoff && separate_issuer),
))]
pub(crate) fn lease_live(upper: i64, expires: i64, before_cutoff: bool, separate_issuer: bool) -> bool {
    upper < expires && before_cutoff && separate_issuer
}

/// A stale observation keeps its required high-water marks across another failed read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        stale is None ==> out == seen,
        stale matches Some(required) ==> out == required,
))]
pub(crate) fn required<T>(seen: T, stale: Option<T>) -> T {
    match stale { Some(required) => required, None => seen }
}

/// Only a signer of the previous fresh observation can survive a refresh, and only for the same slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (prior matches Some((same, _)) && same),
        out matches Some(signer) ==> prior == Some((true, signer)),
))]
pub(crate) fn carried<T>(prior: Option<(bool, T)>) -> Option<T> {
    match prior { Some((true, signer)) => Some(signer), Some((false, _)) | None => None }
}

/// An established stream and issuer stay pinned even when both versions advance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cell && pool && stream != Some(false) && issuer != Some(false)),
))]
pub(crate) fn same_authority(cell: bool, pool: bool, stream: Option<bool>, issuer: Option<bool>) -> bool {
    let stream_matches = match stream { None => true, Some(same) => same };
    let issuer_matches = match issuer { None => true, Some(same) => same };
    cell && pool && stream_matches && issuer_matches
}

/// Each register may change its contents only with a change of version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((cell_changed || same_roots) && (signer_changed || same_slot)),
))]
pub(crate) fn consistent(cell_changed: bool, same_roots: bool, signer_changed: bool, same_slot: bool) -> bool {
    (cell_changed || same_roots) && (signer_changed || same_slot)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Installation {
    Ignore,
    Stale,
    Fresh,
}

/// An older read cannot even move the required versions of a stale observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ignore <==> !reached,
        out is Stale <==> reached && (prior matches Some((authority, versions)) && (!authority || !versions)),
        out is Fresh <==> reached && (prior is None || prior == Some((true, true))),
))]
pub(crate) fn installation(reached: bool, prior: Option<(bool, bool)>) -> Installation {
    if !reached {
        return Installation::Ignore;
    }
    match prior {
        Some((authority, versions)) if !authority || !versions => Installation::Stale,
        Some(_) | None => Installation::Fresh,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (fresh && same_slot),
))]
pub(crate) fn signer_allowed(fresh: bool, same_slot: bool) -> bool {
    fresh && same_slot
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RefreshEvent {
    Cancelled,
    ReadFailed,
    ReadTimeout,
    Requested,
    SignerOpened,
    SignerFailed,
    SignerTimeout,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Backstop<D> {
    FromStart(D),
    FromNow(D),
    Immediate,
}

/// A failed register read needs a retry. Once roots are installed, custody cannot delay a new request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Immediate <==> event is Requested,
        out is FromNow <==> event is ReadFailed || event is ReadTimeout,
        out is FromStart <==> event is Cancelled || event is SignerOpened || event is SignerFailed || event is SignerTimeout,
        out matches Backstop::FromNow(delay) ==> delay == retry,
        out matches Backstop::FromStart(delay) ==> delay == period,
))]
pub(crate) fn backstop<D>(event: RefreshEvent, period: D, retry: D) -> Backstop<D> {
    match event {
        RefreshEvent::Requested => Backstop::Immediate,
        RefreshEvent::ReadFailed | RefreshEvent::ReadTimeout => Backstop::FromNow(retry),
        RefreshEvent::Cancelled | RefreshEvent::SignerOpened | RefreshEvent::SignerFailed | RefreshEvent::SignerTimeout =>
            Backstop::FromStart(period),
    }
}

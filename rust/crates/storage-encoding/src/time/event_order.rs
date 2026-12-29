//! Within one key, a recorded time can hold multiple events. Reserve
//! bucket zero for unpositioned commits and keep every ordinal in it.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub type Key = (Timestamp, (u128, u64));

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn bucket(position: Option<(i64, u64)>) -> int {
    match position {
        None => 0,
        Some((tx, _)) => 1 + (tx as int - i64::MIN),
    }
}

pub(super) open spec fn ordinal(position: Option<(i64, u64)>, commit: u32) -> int {
    match position {
        None => commit as int,
        Some((_, n)) => n as int,
    }
}

/// The event of `left` comes before that of `right`.
pub open spec fn before(left: Key, right: Key) -> bool {
    left.0.0 < right.0.0 || left.0.0 == right.0.0
        && (left.1.0 < right.1.0 || left.1.0 == right.1.0 && left.1.1 < right.1.1)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == before(left, right)))]
fn is_before(left: Key, right: Key) -> bool {
    if left.0.0 != right.0.0 { return left.0.0 < right.0.0; }
    if left.1.0 != right.1.0 { return left.1.0 < right.1.0; }
    left.1.1 < right.1.1
}

/// The newest of the events that it was shown.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct NewestEvent(Option<Key>);

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default event tracker.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for NewestEvent {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.newest() == None))]
    fn default() -> Self { Self(None) }
}

#[cfg(verus_keep_ghost)]
verus! {

impl NewestEvent {
    pub closed spec fn newest(self) -> Option<Key> { self.0 }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl NewestEvent {
    /// The newest once `event` was shown too.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.newest() == Some(match self.newest() {
            Some(held) => if before(held, event) { event } else { held },
            None => event,
        }),
    ))]
    pub fn shown(self, event: Key) -> Self {
        match self.0 {
            Some(held) => if is_before(held, event) { Self(Some(event)) } else { self },
            None => Self(Some(event)),
        }
    }

    /// Whether `event` is the newest one or comes before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.newest() matches Some(newest) && !before(newest, event)),
    ))]
    pub fn covers(self, event: Key) -> bool {
        match self.0 {
            Some(newest) => !is_before(newest, event),
            None => false,
        }
    }
}

/// The complete ordering key of one event. Transaction IDs are signed
/// and include the minimum and maximum representable values.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == system,
        out.1.0 == bucket(position),
        out.1.1 == ordinal(position, commit),
        out.1.0 <= 18446744073709551616int,
))]
pub(super) fn precedence(system: Timestamp, position: Option<(i64, u64)>, commit: u32) -> Key {
    let order = match position {
        None => (0, commit as u64),
        Some((transaction, ordinal)) => {
            let bucket = (transaction as i128 - i64::MIN as i128 + 1) as u128;
            (bucket, ordinal)
        }
    };
    (system, order)
}

/// Receipt positions and other version-only projections have no
/// transaction number for an unpositioned or negative source event.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out > 0) <==> (transaction matches Some(t) && t > 0),
        transaction matches Some(t) ==> (t >= 0 ==> out == t),
))]
pub(super) fn transaction_version(transaction: Option<i64>) -> u64 {
    match transaction {
        Some(t) if t >= 0 => t as u64,
        _ => 0,
    }
}

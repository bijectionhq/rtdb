//! The bounds that a record of the cell has to keep before it is written. Verus area `record_bounds`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Bound the encoded name before inspecting any character.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (1 <= bytes <= 255),
))]
pub(crate) fn database_name_fits(bytes: usize) -> bool {
    bytes != 0 && bytes <= 255
}

/// Unicode class comes from char::is_control. Register separators are reserved independently.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(control || letter == '#' || letter == '/'),
))]
pub(crate) fn database_letter(letter: char, control: bool) -> bool {
    !control && letter != '#' && letter != '/'
}

/// Additional byte bound after the store has checked the register component.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes <= 64,
))]
pub(crate) fn pool_class_fits(bytes: usize) -> bool {
    bytes <= 64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(control || ingress || keepers),
))]
pub(crate) fn data_pool_allowed(control: bool, ingress: bool, keepers: bool) -> bool {
    !control && !ingress && !keepers
}

/// The limits of a dedicated reservation: how long an attempt takes, and the number and the length of what is in stock.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Charges {
    pub(crate) attempt_micros: u64,
    pub(crate) stock_count: u32,
    pub(crate) stock_micros: u64,
}

/// Whether limits stay within what the database was born with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> asked.attempt_micros <= born.attempt_micros && asked.stock_count <= born.stock_count
        && asked.stock_micros <= born.stock_micros,
))]
pub(crate) fn within_birth(asked: Charges, born: Charges) -> bool {
    asked.attempt_micros <= born.attempt_micros && asked.stock_count <= born.stock_count && asked.stock_micros <= born.stock_micros
}

/// Disabling issuance needs no stock. Every enabled edit must fit the dedicated provision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match edit {
        None => true,
        Some(asked) => asked.attempt_micros <= born.attempt_micros && asked.stock_count <= born.stock_count
            && asked.stock_micros <= born.stock_micros,
    },
))]
pub(crate) fn permitted_edit(edit: Option<Charges>, born: Charges) -> bool {
    match edit {
        None => true,
        Some(asked) => within_birth(asked, born),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EditAdmission { Unrouted, ExceedsBirth, Allowed }

/// Even a disablement needs a live route. Check the route before reporting a bad ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unrouted <==> !routed,
    out is Allowed <==> routed && match edit {
        None => true,
        Some(asked) => asked.attempt_micros <= born.attempt_micros && asked.stock_count <= born.stock_count
            && asked.stock_micros <= born.stock_micros,
    },
))]
pub(crate) fn admit_edit(routed: bool, edit: Option<Charges>, born: Charges) -> EditAdmission {
    if !routed {
        EditAdmission::Unrouted
    } else if permitted_edit(edit, born) {
        EditAdmission::Allowed
    } else {
        EditAdmission::ExceedsBirth
    }
}

/// Only an exact replay at the numbered register can recover an earlier answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == edit))]
pub(crate) fn repeats_edit(held: Option<Charges>, edit: Option<Charges>) -> bool {
    match (held, edit) {
        (None, None) => true,
        (Some(a), Some(b)) => a.attempt_micros == b.attempt_micros && a.stock_count == b.stock_count
            && a.stock_micros == b.stock_micros,
        (None, Some(_)) | (Some(_), None) => false,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LimitRead<T> { MissingBirth, Shared, ReadOverride(T) }

/// A shared database has no stock, but a missing birth cannot answer the question.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        LimitRead::MissingBirth => ordering is None,
        LimitRead::Shared => ordering == Some(None),
        LimitRead::ReadOverride(born) => ordering == Some(Some(born)),
    },
))]
pub(crate) fn limit_read<T>(ordering: Option<Option<T>>) -> LimitRead<T> {
    match ordering {
        None => LimitRead::MissingBirth,
        Some(None) => LimitRead::Shared,
        Some(Some(born)) => LimitRead::ReadOverride(born),
    }
}

/// Only an absent row inherits the provision. A recorded disablement must survive a fresh read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    recorded is None ==> out == Some(born),
    recorded matches Some(limits) ==> out == limits,
))]
pub(crate) fn effective_limits<T>(born: T, recorded: Option<Option<T>>) -> Option<T> {
    match recorded {
        None => Some(born),
        Some(limits) => limits,
    }
}

/// Whether the parts of a split belong together: it ends at a commit whose time is known, and its children are bounded in
/// number and distinct. Only a split of a named source may have one child.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> cut > 0 && timed && distinct && children <= limit && (children >= 2 || (from_source && children == 1)),
))]
pub(crate) fn is_a_split(cut: u64, timed: bool, distinct: bool, from_source: bool, children: usize, limit: usize) -> bool {
    let least: usize = if from_source { 1 } else { 2 };
    cut > 0 && timed && distinct && least <= children && children <= limit
}

/// Whether an entry of a journal page has the position that follows the entry before it. `first` is that of the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> position == first + index))]
pub(crate) fn follows_in_page(first: u64, index: u64, position: u64) -> bool {
    position >= first && position - first == index
}

/// The first position that a journal keeps when `tip` is its last. `beyond` is how many it keeps before the tip.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if tip > beyond { tip - beyond } else { 1 }),
    tip > 0 ==> 1 <= out <= tip,
))]
pub(crate) fn kept_from(tip: u64, beyond: u64) -> u64 {
    if tip > beyond { tip - beyond } else { 1 }
}

/// A list of revocations lacks one that this process has seen.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct LostRevocation;

/// Whether a list of the revoked principals takes the place of the accepted one. `covers` says that it has every accepted
/// row, and `same_size` that it has no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refuse <==> !covers,
    out is Write <==> covers && !same_size,
    out is Keep <==> covers && same_size,
))]
pub(crate) fn seeing(covers: bool, same_size: bool) -> Ruling<(), LostRevocation> {
    if !covers {
        Ruling::Refuse(LostRevocation)
    } else if same_size {
        Ruling::Keep
    } else {
        Ruling::Write(())
    }
}

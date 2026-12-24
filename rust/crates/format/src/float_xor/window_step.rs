//! The window of a changed value: which bits of an XOR a stream stores, and which XOR stored bits give back.
//!
//! [`coded`] is the one form of a value. The writer stores it ([`step`]), and the reader gives a value back exactly when
//! the stream holds that value's one form ([`kept`], [`opened`]). So the reader takes what a writer wrote and nothing else.
//! `verification/verus/xor_window` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{
    prelude::*,
    std_specs::bits::{axiom_u64_leading_zeros, axiom_u64_trailing_zeros, u64_leading_zeros, u64_trailing_zeros},
};

/// The largest leading-zero count the 5-bit field records.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_LEADING: u64 = 31;

/// The bits of an XOR between so many leading and so many trailing zeros.
#[derive(Clone, Copy)]
pub(super) struct Window {
    pub leading: u64,
    pub trailing: u64,
}

/// The form of one value after another.
pub(super) enum Coded {
    /// The value repeats.
    Same,
    /// The changed bits lie in the open window.
    Kept(Window, u64),
    /// The changed bits open this window.
    Opened(Window, u64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// A window that holds at least one bit and whose bounds their fields can record.
pub(super) open spec fn sized(window: Window) -> bool {
    window.leading <= MAX_LEADING && window.leading + window.trailing <= 63
}

pub(super) open spec fn open_sized(open: Option<Window>) -> bool {
    open matches Some(window) ==> sized(window)
}

pub(super) open spec fn width(window: Window) -> u64 {
    sub(sub(64, window.leading), window.trailing)
}

/// `bits` need no more places than `window` has.
pub(super) open spec fn narrow(bits: u64, window: Window) -> bool {
    bits >> width(window) == 0
}

pub(super) open spec fn own(xor: u64) -> Window {
    Window {
        leading: if u64_leading_zeros(xor) > MAX_LEADING { MAX_LEADING } else { u64_leading_zeros(xor) as u64 },
        trailing: u64_trailing_zeros(xor) as u64,
    }
}

pub(super) open spec fn within(window: Window, xor: u64) -> bool {
    window.leading <= own(xor).leading && window.trailing <= own(xor).trailing
}

pub(super) open spec fn holds(open: Option<Window>, xor: u64) -> bool {
    open matches Some(window) && within(window, xor)
}

/// The one form of `xor` while `open` is the window.
pub(super) open spec fn coded(open: Option<Window>, xor: u64) -> Coded {
    if xor == 0 {
        Coded::Same
    } else if holds(open, xor) {
        Coded::Kept(open->0, xor >> open->0.trailing)
    } else {
        Coded::Opened(own(xor), xor >> own(xor).trailing)
    }
}

/// The window of a changed value is a window.
proof fn own_is_sized(xor: u64)
    requires xor != 0,
    ensures sized(own(xor)), within(own(xor), xor),
{
    axiom_u64_leading_zeros(xor);
    axiom_u64_trailing_zeros(xor);
    let high = u64_leading_zeros(xor) as u64;
    let low = u64_trailing_zeros(xor) as u64;
    assert(add(high, low) <= 63) by (bit_vector)
        requires xor >> sub(64, high) == 0, (xor >> low) & 1 == 1, high <= 63, low <= 63;
}

/// A window that a value lies within loses none of its bits.
proof fn a_window_loses_no_bit(window: Window, xor: u64)
    requires xor != 0, sized(window), within(window, xor),
    ensures
        narrow(xor >> window.trailing, window),
        (xor >> window.trailing) << window.trailing == xor,
{
    axiom_u64_leading_zeros(xor);
    axiom_u64_trailing_zeros(xor);
    let high = u64_leading_zeros(xor) as u64;
    let low = u64_trailing_zeros(xor) as u64;
    let (leading, trailing) = (window.leading, window.trailing);
    assert((xor >> trailing) << trailing == xor) by (bit_vector)
        requires xor << sub(64, low) == 0, trailing <= low, low <= 63;
    assert((xor >> trailing) >> sub(sub(64, leading), trailing) == 0) by (bit_vector)
        requires xor >> sub(64, high) == 0, leading <= high, high <= 63, trailing <= 63, leading <= 31,
            trailing <= sub(63, leading);
}

/// The one form of a value gives the value back, and its bits fit its window.
pub(super) proof fn coded_is_whole(open: Option<Window>, xor: u64)
    requires open_sized(open),
    ensures match coded(open, xor) {
        Coded::Same => xor == 0,
        Coded::Kept(window, bits) => sized(window) && narrow(bits, window) && bits << window.trailing == xor,
        Coded::Opened(window, bits) => sized(window) && narrow(bits, window) && bits << window.trailing == xor,
    },
{
    if xor != 0 {
        own_is_sized(xor);
        if holds(open, xor) { a_window_loses_no_bit(open->0, xor); } else { a_window_loses_no_bit(own(xor), xor); }
    }
}

/// Bits put back at a window lie within it, and reading them there gives the bits.
proof fn bits_stay_in_their_window(window: Window, bits: u64)
    requires sized(window), narrow(bits, window), bits << window.trailing != 0,
    ensures
        within(window, bits << window.trailing),
        (bits << window.trailing) >> window.trailing == bits,
{
    let (leading, trailing) = (window.leading, window.trailing);
    let xor = bits << trailing;
    axiom_u64_leading_zeros(xor);
    axiom_u64_trailing_zeros(xor);
    let high = u64_leading_zeros(xor) as u64;
    let low = u64_trailing_zeros(xor) as u64;
    if low < trailing {
        assert((xor >> low) & 1 == 0) by (bit_vector)
            requires xor == bits << trailing, low < trailing, trailing <= 63;
    }
    if high < leading {
        assert((xor >> sub(63, high)) & 1 == 0) by (bit_vector)
            requires
                xor == bits << trailing, bits >> sub(sub(64, leading), trailing) == 0, high < leading, leading <= 31,
                trailing <= sub(63, leading);
    }
    assert(xor >> trailing == bits) by (bit_vector)
        requires xor == bits << trailing, bits >> sub(sub(64, leading), trailing) == 0, leading <= 31,
            trailing <= sub(63, leading);
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Window {
    /// The window that `leading` and `len` name, unless it is wider than a value or their fields cannot hold them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(window) => sized(window) && window.leading == leading && width(window) == len,
            None => len == 0 || leading > MAX_LEADING || leading + len > 64,
        },
    ))]
    pub(super) fn named(leading: u64, len: u64) -> Option<Self> {
        if len == 0 || leading > MAX_LEADING || len > 64 - leading { return None; }
        Some(Self { leading, trailing: 64 - leading - len })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires sized(self), ensures out == width(self), 1 <= out <= 64))]
    pub(super) fn len(self) -> u64 { 64 - self.leading - self.trailing }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires xor != 0,
        ensures out == own(xor), sized(out), within(out, xor),
    ))]
    fn of(xor: u64) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            axiom_u64_leading_zeros(xor);
            axiom_u64_trailing_zeros(xor);
            own_is_sized(xor);
        }
        let leading = xor.leading_zeros() as u64;
        Self {
            leading: if leading > MAX_LEADING { MAX_LEADING } else { leading },
            trailing: xor.trailing_zeros() as u64,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires xor != 0, ensures out == within(self, xor)))]
    fn fits(self, xor: u64) -> bool {
        let own = Self::of(xor);
        self.leading <= own.leading && self.trailing <= own.trailing
    }
}

/// The form in which the writer stores `xor`. Its bits fit the window's length and give `xor` back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires open_sized(open),
    ensures
        out == coded(open, xor),
        match out {
            Coded::Same => xor == 0,
            Coded::Kept(window, bits) => sized(window) && narrow(bits, window) && bits << window.trailing == xor,
            Coded::Opened(window, bits) => sized(window) && narrow(bits, window) && bits << window.trailing == xor,
        },
))]
pub(super) fn step(open: Option<Window>, xor: u64) -> Coded {
    if xor == 0 { return Coded::Same; }
    if let Some(window) = open {
        if window.fits(xor) {
            #[cfg(verus_keep_ghost)]
            proof! { a_window_loses_no_bit(window, xor); }
            return Coded::Kept(window, xor >> window.trailing);
        }
    }
    let window = Window::of(xor);
    #[cfg(verus_keep_ghost)]
    proof! { a_window_loses_no_bit(window, xor); }
    Coded::Opened(window, xor >> window.trailing)
}

/// The XOR that `bits` in the open `window` stand for, unless a writer stores it in another form.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires sized(window), narrow(bits, window),
    ensures out == if coded(Some(window), bits << window.trailing) == Coded::Kept(window, bits) {
        Some(bits << window.trailing)
    } else {
        None
    },
))]
pub(super) fn kept(window: Window, bits: u64) -> Option<u64> {
    let xor = bits << window.trailing;
    if xor == 0 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { bits_stay_in_their_window(window, bits); }
    Some(xor)
}

/// The XOR that `bits` in a new `window` stand for, unless a writer stores it in another form while `open` is the window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires open_sized(open), sized(window), narrow(bits, window),
    ensures out == if coded(open, bits << window.trailing) == Coded::Opened(window, bits) {
        Some(bits << window.trailing)
    } else {
        None
    },
))]
pub(super) fn opened(open: Option<Window>, window: Window, bits: u64) -> Option<u64> {
    let xor = bits << window.trailing;
    if xor == 0 { return None; }
    let own = Window::of(xor);
    if own.leading != window.leading || own.trailing != window.trailing { return None; }
    if let Some(open) = open {
        if open.fits(xor) { return None; }
    }
    #[cfg(verus_keep_ghost)]
    proof! { bits_stay_in_their_window(window, bits); }
    Some(xor)
}

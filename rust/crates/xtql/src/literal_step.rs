//! Rational operators, decimal layout, short UTC dates and ISO interval scanning.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Operator { Add, Multiply, Subtract, Divide }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bytes_for(bits: u16) -> usize { (bits / 8) as usize }

pub open spec fn padding(width: usize, used: usize) -> Option<usize> {
    if used > width { None } else { Some((width - used) as usize) }
}

pub open spec fn digit(byte: u8) -> bool { 48 <= byte && byte <= 57 }

pub open spec fn separator(time: bool, start: usize, offset: usize) -> bool {
    start == offset && !time
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match byte {
        43 => Some(Operator::Add),
        42 => Some(Operator::Multiply),
        45 => Some(Operator::Subtract),
        47 => Some(Operator::Divide),
        _ => None,
    },
))]
pub(crate) fn operator(byte: u8) -> Option<Operator> {
    match byte {
        b'+' => Some(Operator::Add),
        b'*' => Some(Operator::Multiply),
        b'-' => Some(Operator::Subtract),
        b'/' => Some(Operator::Divide),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bytes_for(bits),
))]
pub(crate) fn decimal_width(bits: u16) -> usize {
    (bits / 8) as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == padding(width, used),
))]
pub(crate) fn sign_padding(width: usize, used: usize) -> Option<usize> {
    if used <= width { Some(width - used) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if negative { 255u8 } else { 0u8 },
))]
pub(crate) fn sign_byte(negative: bool) -> u8 {
    if negative { 255 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == digit(byte),
))]
pub(crate) fn is_digit(byte: u8) -> bool {
    byte >= b'0' && byte <= b'9'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bytes@.len() == 4 && digit(bytes@[0]) && digit(bytes@[1])
        && digit(bytes@[2]) && digit(bytes@[3])),
))]
pub(crate) fn short_year(bytes: &[u8]) -> bool {
    bytes.len() == 4 && is_digit(bytes[0]) && is_digit(bytes[1])
        && is_digit(bytes[2]) && is_digit(bytes[3])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (year@.len() == 4 && digit(year@[0]) && digit(year@[1])
        && digit(year@[2]) && digit(year@[3]) && digit(tens) && digit(ones)),
))]
pub(crate) fn short_month(year: &[u8], tens: u8, ones: u8) -> bool {
    short_year(year) && is_digit(tens) && is_digit(ones)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == separator(time, start, offset),
))]
pub(crate) fn time_separator(time: bool, start: usize, offset: usize) -> bool {
    !time && start == offset
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if hours { 3600000000000i128 } else { 60000000000i128 },
))]
pub(crate) fn time_scale(hours: bool) -> i128 {
    if hours { 3_600_000_000_000 } else { 60_000_000_000 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (start == length),
))]
pub(crate) fn complete(start: usize, length: usize) -> bool {
    start == length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (months == 0),
))]
pub(crate) fn duration_months_allowed(months: i128) -> bool {
    months == 0
}

pub(crate) enum Fold { Sum, Product, Difference(bool), Quotient(bool), Empty }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match op {
        Operator::Add => Fold::Sum,
        Operator::Multiply => Fold::Product,
        Operator::Subtract => if count == 0 { Fold::Empty } else { Fold::Difference(count == 1) },
        Operator::Divide => if count == 0 { Fold::Empty } else { Fold::Quotient(count == 1) },
    },
))]
pub(crate) fn fold_seed(op: Operator, count: usize) -> Fold {
    match op {
        Operator::Add => Fold::Sum,
        Operator::Multiply => Fold::Product,
        Operator::Subtract if count == 0 => Fold::Empty,
        Operator::Divide if count == 0 => Fold::Empty,
        Operator::Subtract => Fold::Difference(count == 1),
        Operator::Divide => Fold::Quotient(count == 1),
    }
}

pub(crate) enum Scan { Separator, Unit, Digit }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if ch == 'T' && start == offset && !time { Some(Scan::Separator) }
        else if ch == 'T' { None }
        else if letter { Some(Scan::Unit) }
        else { Some(Scan::Digit) }),
))]
pub(crate) fn scan(time: bool, start: usize, offset: usize, ch: char, letter: bool) -> Option<Scan> {
    if ch == 'T' && time_separator(time, start, offset) { Some(Scan::Separator) }
    else if ch == 'T' { None }
    else if letter { Some(Scan::Unit) }
    else { Some(Scan::Digit) }
}

pub(crate) enum Component { Months(i128), Days(i128), Time(bool), Seconds }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if !time && ch == 'Y' { Some(Component::Months(12)) }
        else if !time && ch == 'M' { Some(Component::Months(1)) }
        else if !time && ch == 'W' { Some(Component::Days(7)) }
        else if !time && ch == 'D' { Some(Component::Days(1)) }
        else if time && (ch == 'H' || ch == 'M') { Some(Component::Time(ch == 'H')) }
        else if time && ch == 'S' { Some(Component::Seconds) }
        else { None }),
))]
pub(crate) fn component(time: bool, ch: char) -> Option<Component> {
    if !time && ch == 'Y' { Some(Component::Months(12)) }
    else if !time && ch == 'M' { Some(Component::Months(1)) }
    else if !time && ch == 'W' { Some(Component::Days(7)) }
    else if !time && ch == 'D' { Some(Component::Days(1)) }
    else if time && (ch == 'H' || ch == 'M') { Some(Component::Time(ch == 'H')) }
    else if time && ch == 'S' { Some(Component::Seconds) }
    else { None }
}

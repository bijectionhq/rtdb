//! A stream of values, each stored by its XOR with the one before it.
//!
//! The values of a stream have one stored form, and bytes that are refused are the form of none. The reader takes each field
//! off the bits and holds it against [`form`], so a window that a writer would not open is refused at its value.
//! `verification/verus/xor_window` mounts this file.

#![allow(unexpected_cfgs)]

use super::{bit_stream::{BitReader, BitWriter}, window_step::{Coded, Window, kept, opened, step}};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::word_bits::narrow;
#[cfg(verus_keep_ghost)]
use super::{bit_stream::{bit, bits_of, same_value, stream}, window_step::{coded, coded_is_whole, open_sized, sized, width}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why bytes are no stream of so many values.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Misread {
    /// Each value takes at least one bit, and the bytes have fewer.
    Count,
    Truncated,
    /// A value lies in the open window, and none is open.
    Unopened,
    /// A changed value has no changed bit.
    Unchanged,
    /// A window is wider than a value.
    Wide,
    /// A window is not the one that its value opens.
    Loose,
    /// A byte follows the last value.
    Spare,
    /// A bit is set behind the last value.
    Padding,
}

struct Reader<'a> {
    input: BitReader<'a>,
    previous: Option<u64>,
    open: Option<Window>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn opened_form(window: Window, bits: u64) -> Seq<bool> {
    bits_of(window.leading, 5) + (bits_of(sub(width(window), 1), 6) + bits_of(bits, width(window) as int))
}

/// What stands behind the first bit of a changed value.
pub(super) open spec fn changed_form(open: Option<Window>, xor: u64) -> Seq<bool> {
    match coded(open, xor) {
        Coded::Same => Seq::empty(),
        Coded::Kept(window, bits) => bits_of(0, 1) + bits_of(bits, width(window) as int),
        Coded::Opened(window, bits) => bits_of(1, 1) + opened_form(window, bits),
    }
}

/// The bits of `xor` while `open` is the window.
pub(super) open spec fn form(open: Option<Window>, xor: u64) -> Seq<bool> {
    if xor == 0 { bits_of(0, 1) } else { bits_of(1, 1) + changed_form(open, xor) }
}

pub(super) open spec fn value_form(previous: Option<u64>, open: Option<Window>, value: u64) -> Seq<bool> {
    match previous { Some(previous) => form(open, value ^ previous), None => bits_of(value, 64) }
}

/// The window behind `xor`.
pub(super) open spec fn next_open(open: Option<Window>, xor: u64) -> Option<Window> {
    match coded(open, xor) { Coded::Opened(window, _) => Some(window), _ => open }
}

pub(super) open spec fn open_behind(previous: Option<u64>, open: Option<Window>, value: u64) -> Option<Window> {
    match previous { Some(previous) => next_open(open, value ^ previous), None => open }
}

pub(super) open spec fn last(values: Seq<u64>) -> Option<u64> {
    if values.len() == 0 { None } else { Some(values.last()) }
}

/// The window behind all of `values`.
#[verifier::opaque]
pub(super) open spec fn open_after(values: Seq<u64>) -> Option<Window>
    decreases values.len(),
{
    if values.len() == 0 {
        None
    } else {
        let before = values.drop_last();
        open_behind(last(before), open_after(before), values.last())
    }
}

/// The bits of `values`, one behind the other.
#[verifier::opaque]
pub(super) open spec fn stream_of(values: Seq<u64>) -> Seq<bool>
    decreases values.len(),
{
    if values.len() == 0 {
        Seq::empty()
    } else {
        let before = values.drop_last();
        stream_of(before) + value_form(last(before), open_after(before), values.last())
    }
}

/// `bytes` are the stored form of `values`: their bits, and fewer than eight clear ones that fill the last byte.
pub(super) open spec fn stores(bytes: Seq<u8>, values: Seq<u64>) -> bool {
    let bits = stream_of(values);
    &&& bits.len() <= stream(bytes).len() < bits.len() + 8
    &&& stream(bytes).take(bits.len() as int) == bits
    &&& forall|at: int| bits.len() <= at < stream(bytes).len() ==> !#[trigger] bit(bytes, at)
}

/// `part` stands in `bits` from `at`.
pub(super) open spec fn begins(bits: Seq<bool>, at: int, part: Seq<bool>) -> bool {
    0 <= at && at + part.len() <= bits.len() && bits.subrange(at, at + part.len()) == part
}

/// `read` is what a reader takes for the `count` bits from `at`.
spec fn is_read(bits: Seq<bool>, at: int, count: int, read: Option<u64>) -> bool {
    match read {
        Some(value) => narrow(value, count) && at + count <= bits.len() && bits_of(value, count) == bits.subrange(at, at + count),
        None => at + count > bits.len(),
    }
}

/// A field that stands at `at` is what is read there, and what follows it comes next.
proof fn a_field_is_read(bits: Seq<bool>, at: int, value: u64, count: int, tail: Seq<bool>, read: Option<u64>)
    requires 1 <= count <= 64, narrow(value, count), begins(bits, at, bits_of(value, count) + tail), is_read(bits, at, count, read),
    ensures read == Some(value), begins(bits, at + count, tail),
{
    let whole = bits_of(value, count) + tail;
    let there = bits.subrange(at, at + whole.len());
    assert(whole.len() == count + tail.len());
    if let Some(found) = read {
        assert forall|k: int| 0 <= k < count implies #[trigger] bits_of(found, count)[k] == bits_of(value, count)[k] by {
            assert(bits.subrange(at, at + count)[k] == bits[at + k]);
            assert(there[k] == bits[at + k] && whole[k] == bits_of(value, count)[k]);
        }
        assert(bits_of(found, count) =~= bits_of(value, count));
        same_value(found, value, count);
    }
    let next = bits.subrange(at + count, at + count + tail.len());
    assert forall|k: int| 0 <= k < tail.len() implies #[trigger] next[k] == tail[k] by {
        assert(there[count + k] == bits[at + count + k] && whole[count + k] == tail[k]);
    }
    assert(next =~= tail);
}

proof fn the_last_field_is_read(bits: Seq<bool>, at: int, value: u64, count: int, read: Option<u64>)
    requires 1 <= count <= 64, narrow(value, count), begins(bits, at, bits_of(value, count)), is_read(bits, at, count, read),
    ensures read == Some(value),
{
    assert(bits_of(value, count) + Seq::<bool>::empty() =~= bits_of(value, count));
    a_field_is_read(bits, at, value, count, Seq::empty(), read);
}

/// A field that was read and what stands behind it stand there together.
proof fn a_field_is_joined(bits: Seq<bool>, at: int, value: u64, count: int, tail: Seq<bool>)
    requires 0 <= at, 1 <= count, is_read(bits, at, count, Some(value)), begins(bits, at + count, tail),
    ensures begins(bits, at, bits_of(value, count) + tail),
{
    let whole = bits_of(value, count) + tail;
    assert(whole.len() == count + tail.len());
    let there = bits.subrange(at, at + whole.len());
    assert forall|k: int| 0 <= k < whole.len() implies #[trigger] there[k] == whole[k] by {
        if k < count {
            assert(bits.subrange(at, at + count)[k] == bits[at + k]);
        } else {
            assert(bits.subrange(at + count, at + count + tail.len())[k - count] == bits[at + k]);
        }
    }
    assert(there =~= whole);
}

/// The marks in front of a value, and the two of a changed value as the writer puts them.
proof fn marks()
    ensures
        narrow(0, 1), narrow(1, 1),
        bits_of(2, 2) == bits_of(1, 1) + bits_of(0, 1),
        bits_of(3, 2) == bits_of(1, 1) + bits_of(1, 1),
{
    assert(0u64 >> 1u64 == 0 && 1u64 >> 1u64 == 0) by (bit_vector);
    assert((2u64 >> 1u64) & 1u64 == 1u64 && (2u64 >> 0u64) & 1u64 != 1u64) by (bit_vector);
    assert((3u64 >> 1u64) & 1u64 == 1u64 && (3u64 >> 0u64) & 1u64 == 1u64) by (bit_vector);
    assert((1u64 >> 0u64) & 1u64 == 1u64 && (0u64 >> 0u64) & 1u64 != 1u64) by (bit_vector);
    assert(bits_of(2, 2) =~= bits_of(1, 1) + bits_of(0, 1));
    assert(bits_of(3, 2) =~= bits_of(1, 1) + bits_of(1, 1));
}

/// Each field of a changed value fits its place.
proof fn fields_are_narrow(open: Option<Window>, xor: u64)
    requires open_sized(open), xor != 0,
    ensures match coded(open, xor) {
        Coded::Same => false,
        Coded::Kept(window, bits) => {
            &&& open == Some(window) && sized(window) && 1 <= width(window) <= 64
            &&& narrow(bits, width(window) as int) && bits << window.trailing == xor
        },
        Coded::Opened(window, bits) => {
            &&& sized(window) && 1 <= width(window) <= 64
            &&& narrow(window.leading, 5) && narrow(sub(width(window), 1), 6)
            &&& narrow(bits, width(window) as int) && bits << window.trailing == xor
        },
    },
{
    coded_is_whole(open, xor);
    if let Coded::Opened(window, _) = coded(open, xor) {
        let (leading, length) = (window.leading, sub(width(window), 1));
        assert(leading >> 5u64 == 0) by (bit_vector) requires leading <= 31;
        assert(length >> 6u64 == 0) by (bit_vector) requires length <= 63;
    }
}

/// Bits as many as a window has fit it.
proof fn fits_its_window(bits: u64, window: Window)
    requires sized(window), narrow(bits, width(window) as int),
    ensures super::window_step::narrow(bits, window),
{
    if width(window) == 64 { assert(bits >> 64u64 == 0) by (bit_vector); }
}

/// The next value stands behind those before it.
proof fn one_more_value(before: Seq<u64>, next: u64)
    ensures
        stream_of(before.push(next)) == stream_of(before) + value_form(last(before), open_after(before), next),
        open_after(before.push(next)) == open_behind(last(before), open_after(before), next),
        last(before.push(next)) == Some(next),
{
    reveal(stream_of);
    reveal(open_after);
    assert(before.push(next).drop_last() =~= before);
}

/// Each value takes at least one bit.
proof fn a_value_takes_a_bit(values: Seq<u64>)
    ensures stream_of(values).len() >= values.len(),
    decreases values.len(),
{
    reveal(stream_of);
    if values.len() > 0 {
        let before = values.drop_last();
        a_value_takes_a_bit(before);
        assert(value_form(last(before), open_after(before), values.last()).len() >= 1);
    }
}

/// The bits of the first values are the first bits of all.
proof fn the_first_values_stand_first(values: Seq<u64>, count: int)
    requires 0 <= count <= values.len(),
    ensures
        stream_of(values.take(count)).len() <= stream_of(values).len(),
        stream_of(values).take(stream_of(values.take(count)).len() as int) == stream_of(values.take(count)),
    decreases values.len(),
{
    if count == values.len() {
        assert(values.take(count) =~= values);
        assert(stream_of(values).take(stream_of(values).len() as int) =~= stream_of(values));
    } else {
        reveal(stream_of);
        let before = values.drop_last();
        the_first_values_stand_first(before, count);
        assert(before.take(count) =~= values.take(count));
        let (first, all) = (stream_of(values.take(count)), stream_of(values));
        assert forall|at: int| 0 <= at < first.len() implies #[trigger] all[at] == first[at] by {
            assert(stream_of(before).take(first.len() as int)[at] == stream_of(before)[at]);
        }
        assert(all.take(first.len() as int) =~= first);
    }
}

/// Value `k` stands in the bits of all behind those before it.
proof fn a_value_stands_behind_the_others(bits: Seq<bool>, values: Seq<u64>, k: int)
    requires
        0 <= k < values.len(),
        stream_of(values).len() <= bits.len(),
        bits.take(stream_of(values).len() as int) == stream_of(values),
    ensures
        begins(bits, stream_of(values.take(k)).len() as int,
            value_form(last(values.take(k)), open_after(values.take(k)), values[k])),
{
    let (before, after) = (values.take(k), values.take(k + 1));
    assert(after =~= before.push(values[k]));
    one_more_value(before, values[k]);
    the_first_values_stand_first(values, k + 1);
    let (first, both, all) = (stream_of(before), stream_of(after), stream_of(values));
    let next = value_form(last(before), open_after(before), values[k]);
    let there = bits.subrange(first.len() as int, (first.len() + next.len()) as int);
    assert forall|i: int| 0 <= i < next.len() implies #[trigger] there[i] == next[i] by {
        let at = first.len() + i;
        assert(both[at] == next[i]);
        assert(all.take(both.len() as int)[at] == all[at]);
        assert(bits.take(all.len() as int)[at] == bits[at]);
    }
    assert(there =~= next);
}

/// Values have one stored form.
pub(super) proof fn one_stored_form(a: Seq<u8>, b: Seq<u8>, values: Seq<u64>)
    requires stores(a, values), stores(b, values),
    ensures a == b,
{
    let bits = stream_of(values);
    assert(stream(a).len() == 8 * a.len() && stream(b).len() == 8 * b.len());
    assert(a.len() == b.len());
    assert forall|i: int| 0 <= i < a.len() implies a[i] == b[i] by {
        let (x, y) = (a[i] as u64, b[i] as u64);
        assert forall|k: int| 0 <= k < 8 implies #[trigger] bits_of(x, 8)[k] == bits_of(y, 8)[k] by {
            let at = 8 * i + k;
            assert(at / 8 == i && at % 8 == k);
            assert(bits_of(x, 8)[k] == bit(a, at) && bits_of(y, 8)[k] == bit(b, at));
            if at < bits.len() {
                assert(stream(a).take(bits.len() as int)[at] == bit(a, at));
                assert(stream(b).take(bits.len() as int)[at] == bit(b, at));
            }
        }
        assert(bits_of(x, 8) =~= bits_of(y, 8));
        assert(x >> 8u64 == 0) by (bit_vector) requires x <= 0xff;
        assert(y >> 8u64 == 0) by (bit_vector) requires y <= 0xff;
        same_value(x, y, 8);
    }
    assert(a =~= b);
}

impl Reader<'_> {
    spec fn bits(self) -> Seq<bool> { stream(self.input.source()) }

    spec fn well(self) -> bool { self.input.well() && 0 <= self.input.position() && open_sized(self.open) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Reader<'_> {
    /// The next XOR.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            out matches Ok(xor) ==> {
                &&& final(self).well()
                &&& final(self).input.source() == old(self).input.source()
                &&& final(self).open == next_open(old(self).open, xor)
                &&& begins(old(self).bits(), old(self).input.position(), form(old(self).open, xor))
                &&& final(self).input.position() == old(self).input.position() + form(old(self).open, xor).len()
            },
            forall|xor: u64| begins(old(self).bits(), old(self).input.position(), #[trigger] form(old(self).open, xor)) ==>
                out == Ok::<u64, Misread>(xor),
    ))]
    fn next_xor(&mut self) -> Result<u64, Misread> {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost bits = self.bits();
            let ghost at = self.input.position();
            let ghost open = self.open;
        }
        let read = self.input.read(1);
        #[cfg(verus_keep_ghost)]
        proof! {
            marks();
            assert(is_read(bits, at, 1, read));
            assert forall|xor: u64| begins(bits, at, #[trigger] form(open, xor)) implies
                read == Some(if xor == 0 { 0u64 } else { 1u64 })
                    && (xor != 0 ==> begins(bits, at + 1, changed_form(open, xor))) by {
                if xor == 0 {
                    the_last_field_is_read(bits, at, 0, 1, read);
                } else {
                    a_field_is_read(bits, at, 1, 1, changed_form(open, xor), read);
                }
            }
        }
        let changed = match read { Some(changed) => changed, None => return Err(Misread::Truncated) };
        if changed == 0 { return Ok(0); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(changed == 1) by (bit_vector) requires changed >> 1u64 == 0, changed != 0; }
        let read = self.input.read(1);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(is_read(bits, at + 1, 1, read));
            assert forall|xor: u64| begins(bits, at, #[trigger] form(open, xor)) implies xor != 0 && match coded(open, xor) {
                Coded::Same => false,
                Coded::Kept(window, kept) => read == Some(0u64) && begins(bits, at + 2, bits_of(kept, width(window) as int)),
                Coded::Opened(window, kept) => read == Some(1u64) && begins(bits, at + 2, opened_form(window, kept)),
            } by {
                match coded(open, xor) {
                    Coded::Same => {},
                    Coded::Kept(window, kept) => {
                        a_field_is_read(bits, at + 1, 0, 1, bits_of(kept, width(window) as int), read);
                    },
                    Coded::Opened(window, kept) => {
                        a_field_is_read(bits, at + 1, 1, 1, opened_form(window, kept), read);
                    },
                }
            }
        }
        let new = match read { Some(new) => new, None => return Err(Misread::Truncated) };
        if new == 0 {
            let window = match self.open { Some(window) => window, None => return Err(Misread::Unopened) };
            let read = self.input.read(window.len());
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(is_read(bits, at + 2, width(window) as int, read));
                assert forall|xor: u64| begins(bits, at, #[trigger] form(open, xor)) implies
                    read is Some && coded(open, xor) == Coded::Kept(window, read->0) && read->0 << window.trailing == xor by {
                    fields_are_narrow(open, xor);
                    if let Coded::Kept(_, kept) = coded(open, xor) {
                        the_last_field_is_read(bits, at + 2, kept, width(window) as int, read);
                    }
                }
            }
            let stored = match read { Some(stored) => stored, None => return Err(Misread::Truncated) };
            #[cfg(verus_keep_ghost)]
            proof! { fits_its_window(stored, window); }
            return match kept(window, stored) {
                Some(xor) => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(coded(open, xor) == Coded::Kept(window, stored));
                        assert(begins(bits, at + 2, bits_of(stored, width(window) as int)));
                        a_field_is_joined(bits, at + 1, 0, 1, bits_of(stored, width(window) as int));
                        a_field_is_joined(bits, at, 1, 1, changed_form(open, xor));
                    }
                    Ok(xor)
                }
                None => Err(Misread::Unchanged),
            };
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(new == 1) by (bit_vector) requires new >> 1u64 == 0, new != 0; }
        let read = self.input.read(5);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(is_read(bits, at + 2, 5, read));
            assert forall|xor: u64| begins(bits, at, #[trigger] form(open, xor)) implies
                coded(open, xor) matches Coded::Opened(window, kept) && read == Some(window.leading)
                    && begins(bits, at + 7, bits_of(sub(width(window), 1), 6) + bits_of(kept, width(window) as int)) by {
                fields_are_narrow(open, xor);
                if let Coded::Opened(window, kept) = coded(open, xor) {
                    a_field_is_read(bits, at + 2, window.leading, 5,
                        bits_of(sub(width(window), 1), 6) + bits_of(kept, width(window) as int), read);
                }
            }
        }
        let leading = match read { Some(leading) => leading, None => return Err(Misread::Truncated) };
        let read = self.input.read(6);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(is_read(bits, at + 7, 6, read));
            assert forall|xor: u64| begins(bits, at, #[trigger] form(open, xor)) implies
                coded(open, xor) matches Coded::Opened(window, kept) && leading == window.leading
                    && read == Some(sub(width(window), 1)) && begins(bits, at + 13, bits_of(kept, width(window) as int)) by {
                fields_are_narrow(open, xor);
                if let Coded::Opened(window, kept) = coded(open, xor) {
                    a_field_is_read(bits, at + 7, sub(width(window), 1), 6, bits_of(kept, width(window) as int), read);
                }
            }
        }
        let length = match read { Some(length) => length, None => return Err(Misread::Truncated) };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(length < 64) by (bit_vector) requires length >> 6u64 == 0;
            assert forall|xor: u64| begins(bits, at, #[trigger] form(open, xor)) implies
                leading <= 31 && leading + length + 1 <= 64 by {
                fields_are_narrow(open, xor);
            }
        }
        let window = match Window::named(leading, length + 1) { Some(window) => window, None => return Err(Misread::Wide) };
        let read = self.input.read(length + 1);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(is_read(bits, at + 13, width(window) as int, read));
            assert forall|xor: u64| begins(bits, at, #[trigger] form(open, xor)) implies
                read is Some && coded(open, xor) == Coded::Opened(window, read->0) && read->0 << window.trailing == xor by {
                fields_are_narrow(open, xor);
                if let Coded::Opened(own, kept) = coded(open, xor) {
                    assert(own.leading == window.leading && width(own) == width(window));
                    assert(own.trailing == window.trailing);
                    the_last_field_is_read(bits, at + 13, kept, width(window) as int, read);
                }
            }
        }
        let stored = match read { Some(stored) => stored, None => return Err(Misread::Truncated) };
        #[cfg(verus_keep_ghost)]
        proof! { fits_its_window(stored, window); }
        match opened(self.open, window, stored) {
            Some(xor) => {
                self.open = Some(window);
                #[cfg(verus_keep_ghost)]
                proof! {
                    let tail = bits_of(stored, width(window) as int);
                    assert(coded(open, xor) == Coded::Opened(window, stored));
                    assert(sub(width(window), 1) == length);
                    assert(begins(bits, at + 13, tail));
                    a_field_is_joined(bits, at + 7, length, 6, tail);
                    a_field_is_joined(bits, at + 2, leading, 5, bits_of(length, 6) + tail);
                    a_field_is_joined(bits, at + 1, 1, 1, opened_form(window, stored));
                    a_field_is_joined(bits, at, 1, 1, changed_form(open, xor));
                }
                Ok(xor)
            }
            None => Err(Misread::Loose),
        }
    }

    /// The next value.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            out matches Ok(value) ==> {
                let next = value_form(old(self).previous, old(self).open, value);
                &&& final(self).well()
                &&& final(self).input.source() == old(self).input.source()
                &&& final(self).previous == Some(value)
                &&& final(self).open == open_behind(old(self).previous, old(self).open, value)
                &&& begins(old(self).bits(), old(self).input.position(), next)
                &&& final(self).input.position() == old(self).input.position() + next.len()
            },
            forall|value: u64| begins(old(self).bits(), old(self).input.position(),
                #[trigger] value_form(old(self).previous, old(self).open, value)) ==> out == Ok::<u64, Misread>(value),
    ))]
    fn next_value(&mut self) -> Result<u64, Misread> {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost bits = self.bits();
            let ghost at = self.input.position();
            let ghost open = self.open;
        }
        let value = match self.previous {
            Some(previous) => match self.next_xor() {
                Ok(xor) => {
                    let value = xor ^ previous;
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(value ^ previous == xor) by (bit_vector) requires value == xor ^ previous;
                        assert forall|other: u64| begins(bits, at, #[trigger] value_form(Some(previous), open, other)) implies
                            other == value by {
                            assert(begins(bits, at, form(open, other ^ previous)));
                            assert(other ^ previous == xor);
                            assert(other == value) by (bit_vector) requires other ^ previous == xor, value == xor ^ previous;
                        }
                    }
                    value
                }
                Err(why) => return Err(why),
            },
            None => {
                let read = self.input.read(64);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(is_read(bits, at, 64, read));
                    assert forall|other: u64| begins(bits, at, #[trigger] value_form(None, open, other)) implies
                        read == Some(other) by {
                        the_last_field_is_read(bits, at, other, 64, read);
                    }
                }
                match read { Some(value) => value, None => return Err(Misread::Truncated) }
            }
        };
        self.previous = Some(value);
        Ok(value)
    }
}

/// The `count` values that `bytes` store.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(values) ==> values@.len() == count && stores(bytes@, values@),
    forall|other: Seq<u64>| other.len() == count && #[trigger] stores(bytes@, other) ==>
        (out matches Ok(values) && values@ == other),
))]
pub(super) fn read_values(bytes: &[u8], count: usize) -> Result<Vec<u64>, Misread> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: Seq<u64>| other.len() == count && #[trigger] stores(bytes@, other) implies
            count <= 8 * bytes@.len() by {
            a_value_takes_a_bit(other);
        }
    }
    // Judged before the room for the values is taken.
    if count / 8 > bytes.len() { return Err(Misread::Count); }
    let mut reader = Reader { input: BitReader::new(bytes), previous: None, open: None };
    let mut values: Vec<u64> = Vec::with_capacity(count);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(open_after(values@) == None) by { reveal(open_after); }
        assert(stream(bytes@).take(0) =~= stream_of(values@)) by { reveal(stream_of); }
        assert forall|other: Seq<u64>| other.len() == count && #[trigger] stores(bytes@, other) implies
            other.take(0) == values@ by {
            assert(other.take(0) =~= values@);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            values@.len() <= count,
            reader.well(),
            reader.input.source() == bytes@,
            reader.previous == last(values@),
            reader.open == open_after(values@),
            reader.input.position() == stream_of(values@).len(),
            stream_of(values@).len() <= stream(bytes@).len(),
            stream(bytes@).take(stream_of(values@).len() as int) == stream_of(values@),
            forall|other: Seq<u64>| other.len() == count && #[trigger] stores(bytes@, other) ==>
                other.take(values@.len() as int) == values@,
        decreases count - values@.len(),
    ))]
    while values.len() < count {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = values@;
            let ghost bits = stream(bytes@);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: Seq<u64>| other.len() == count && #[trigger] stores(bytes@, other) implies
                begins(bits, stream_of(before).len() as int,
                    value_form(last(before), open_after(before), other[before.len() as int])) by {
                a_value_stands_behind_the_others(bits, other, before.len() as int);
            }
        }
        let value = match reader.next_value() {
            Ok(value) => value,
            Err(why) => return Err(why),
        };
        values.push(value);
        #[cfg(verus_keep_ghost)]
        proof! {
            one_more_value(before, value);
            let (first, both) = (stream_of(before), stream_of(values@));
            let next = value_form(last(before), open_after(before), value);
            assert forall|i: int| 0 <= i < both.len() implies #[trigger] both[i] == bits[i] by {
                if i < first.len() {
                    assert(bits.take(first.len() as int)[i] == bits[i]);
                } else {
                    assert(bits.subrange(first.len() as int, (first.len() + next.len()) as int)[i - first.len()] == bits[i]);
                }
            }
            assert(bits.take(both.len() as int) =~= both);
            assert forall|other: Seq<u64>| other.len() == count && #[trigger] stores(bytes@, other) implies
                other.take(values@.len() as int) == values@ by {
                let k = before.len() as int;
                assert(other[k] == value);
                assert(other.take(k + 1) =~= other.take(k).push(other[k]));
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: Seq<u64>| other.len() == count && #[trigger] stores(bytes@, other) implies other == values@ by {
            assert(other.take(count as int) =~= other);
        }
    }
    if reader.input.has_spare_byte() { return Err(Misread::Spare); }
    if reader.input.has_set_padding() { return Err(Misread::Padding); }
    Ok(values)
}

/// Appends `value` behind `previous` while `open` is the window, and gives the window behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    requires old(out).well(), open_sized(open),
    ensures
        final(out).well(),
        final(out).written() == old(out).written() + value_form(previous, open, value),
        next == open_behind(previous, open, value),
        open_sized(next),
))]
fn write_value(out: &mut BitWriter, previous: Option<u64>, open: Option<Window>, value: u64) -> Option<Window> {
    let xor = match previous {
        Some(previous) => value ^ previous,
        None => {
            out.write(value, 64);
            return open;
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! { marks(); }
    match step(open, xor) {
        Coded::Same => {
            out.write(0, 1);
            open
        }
        Coded::Kept(window, bits) => {
            out.write(0b10, 2);
            out.write(bits, window.len());
            #[cfg(verus_keep_ghost)]
            proof! { assert(out.written() =~= old(out).written() + value_form(previous, open, value)); }
            open
        }
        Coded::Opened(window, bits) => {
            out.write(0b11, 2);
            out.write(window.leading, 5);
            out.write(window.len() - 1, 6);
            out.write(bits, window.len());
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(sub(width(window), 1) == width(window) - 1);
                assert(out.written() =~= old(out).written() + value_form(previous, open, value));
            }
            Some(window)
        }
    }
}

/// The stored form of `values`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures stores(out@, values@)))]
pub(super) fn write_values(values: &[u64]) -> Vec<u8> {
    let mut stored = BitWriter::new();
    let mut previous: Option<u64> = None;
    let mut open: Option<Window> = None;
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(open_after(values@.take(0)) == None) by { reveal(open_after); }
        assert(stored.written() =~= stream_of(values@.take(0))) by { reveal(stream_of); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= values@.len(),
            stored.well(),
            open_sized(open),
            previous == last(values@.take(at as int)),
            open == open_after(values@.take(at as int)),
            stored.written() == stream_of(values@.take(at as int)),
        decreases values@.len() - at,
    ))]
    while at < values.len() {
        let value = values[at];
        open = write_value(&mut stored, previous, open, value);
        previous = Some(value);
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = values@.take(at as int);
            assert(values@.take(at + 1) =~= before.push(value));
            one_more_value(before, value);
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(values@.take(at as int) =~= values@); }
    stored.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stream_is_refused_for_its_own_reason() {
        let values = [1.5f64, 1.5, 2.25, -7.0, 1e300].map(f64::to_bits);
        let good = write_values(&values);
        assert_eq!(read_values(&good, 5), Ok(values.to_vec()));
        assert_eq!(read_values(&good[..good.len() - 1], 5), Err(Misread::Truncated));
        assert_eq!(read_values(&[&good[..], &[0]].concat(), 5), Err(Misread::Spare));
        assert_eq!(read_values(&good, 8 * good.len() + 8), Err(Misread::Count));
        assert_eq!(read_values(&[], 0), Ok(vec![]));

        let after_zero = |fields: &[(u64, u64)]| {
            let mut out = BitWriter::new();
            out.write(0, 64);
            for &(bits, count) in fields { out.write(bits, count); }
            read_values(&out.finish(), 2)
        };
        assert_eq!(after_zero(&[(0, 1)]), Ok(vec![0, 0]));
        assert_eq!(after_zero(&[(0b01, 2)]), Err(Misread::Padding));
        assert_eq!(after_zero(&[(0b10, 2), (1, 1)]), Err(Misread::Unopened));
        assert_eq!(after_zero(&[(0b11, 2), (31, 5), (32, 6), (1, 33)]), Ok(vec![0, 1]));
        assert_eq!(after_zero(&[(0b11, 2), (31, 5), (33, 6), (1, 34)]), Err(Misread::Wide));
        assert_eq!(after_zero(&[(0b11, 2), (0, 5), (63, 6), (1, 64)]), Err(Misread::Loose));
        assert_eq!(after_zero(&[(0b11, 2), (31, 5), (32, 6), (0, 33)]), Err(Misread::Loose));
    }

    #[test]
    fn a_value_in_the_open_window_must_change_and_must_not_open_another() {
        let mut out = BitWriter::new();
        out.write(0, 64);
        for (bits, count) in [(0b11, 2), (31, 5), (32, 6), (1, 33), (0b10, 2), (0, 33)] { out.write(bits, count); }
        assert_eq!(read_values(&out.finish(), 3), Err(Misread::Unchanged));
        let mut out = BitWriter::new();
        out.write(0, 64);
        for _ in 0..2 { for (bits, count) in [(0b11, 2), (31, 5), (32, 6), (1, 33)] { out.write(bits, count); } }
        assert_eq!(read_values(&out.finish(), 3), Err(Misread::Loose));
    }
}

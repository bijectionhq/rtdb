//! The stored form of the rounds of an idle Beacon.
//!
//! The bytes determine every field, and no other bytes are read. `idle.rs` decides which fields belong together: the order of
//! the headers and certificates, and that each one is named. `verification/verus/idle_codec` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::{codec::{CanonicalCodec, Committed, Image, ImageError, split_tag}, framing::Framing};
#[cfg(verus_keep_ghost)]
use {
    rtdb_value::{big_endian, codec::{appended, list_ahead, list_exact, list_next, list_push, tagged, tagged_first, tagged_same}},
    vstd::prelude::*,
};

#[cfg(not(verus_keep_ghost))]
impl<T: Image, const W: usize> Image for Listed<T, W> {}
#[cfg(not(verus_keep_ghost))]
impl<const W: usize> Image for Text<W> {}
#[cfg(not(verus_keep_ghost))]
impl Image for Rounds {}

#[cfg(verus_keep_ghost)]
verus! {

/// The most that a count of `width` bytes says: 1, 2, or 4 for any other.
pub open spec fn most(width: usize) -> nat {
    if width == 1 { 255 } else if width == 2 { 65_535 } else { u32::MAX as nat }
}

/// A count in front of whatever follows it.
pub open spec fn counted(width: usize, n: nat, rest: Seq<u8>) -> Seq<u8> {
    if width == 1 { tagged(n as u8, rest) } else if width == 2 { (n as u16).ahead(rest) } else { (n as u32).ahead(rest) }
}

pub proof fn counted_exact(width: usize, a: nat, b: nat, rest: Seq<u8>, tail: Seq<u8>)
    requires a <= most(width), b <= most(width), counted(width, a, rest) == counted(width, b, tail),
    ensures a == b, rest == tail,
{
    if width == 1 {
        tagged_same(a as u8, b as u8, rest, tail);
    } else if width == 2 {
        (a as u16).exact(&(b as u16), rest, tail);
    } else {
        (a as u32).exact(&(b as u32), rest, tail);
    }
}

pub open spec fn each_fits<T: Image>(items: Seq<T>) -> bool {
    forall|i: int| 0 <= i < items.len() ==> (#[trigger] items[i]).fits()
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == most(W)))]
const fn limit<const W: usize>() -> usize {
    if W == 1 { 255 } else if W == 2 { 65_535 } else { u32::MAX as usize }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires n <= most(W),
    ensures forall|rest: Seq<u8>| #[trigger] (final(out)@ + rest) == old(out)@ + counted(W, n as nat, rest),
))]
fn put_count<const W: usize>(out: &mut Framing, n: usize) {
    if W == 1 {
        out.tag(n as u8);
        #[cfg(verus_keep_ghost)]
        proof! { appended(old(out)@, seq![n as u8], out@); }
    } else if W == 2 {
        (n as u16).commit(out);
    } else {
        (n as u32).commit(out);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(read) ==> read.0 <= most(W) && bytes@ == counted(W, read.0 as nat, read.1@),
    out is Err ==> forall|n: nat, rest: Seq<u8>| n <= most(W) ==> #[trigger] counted(W, n, rest) != bytes@,
))]
fn take_count<const W: usize>(bytes: &[u8]) -> Result<(usize, &[u8]), ImageError> {
    if W == 1 {
        return match split_tag(bytes) {
            Some((n, rest)) => Ok((n as usize, rest)),
            None => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|n: nat, rest: Seq<u8>| n <= most(W) implies #[trigger] counted(W, n, rest) != bytes@ by {
                        tagged_first(n as u8, rest);
                    }
                }
                Err(ImageError::Truncated)
            }
        };
    }
    if W == 2 {
        return match u16::restore(bytes) {
            Ok((n, rest)) => Ok((n as usize, rest)),
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|n: nat, rest: Seq<u8>| n <= most(W) implies #[trigger] counted(W, n, rest) != bytes@ by {
                        assert((n as u16).fits() && (n as u16).ahead(rest) != bytes@);
                    }
                }
                Err(error)
            }
        };
    }
    match u32::restore(bytes) {
        Ok((n, rest)) => Ok((n as usize, rest)),
        Err(error) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|n: nat, rest: Seq<u8>| n <= most(W) implies #[trigger] counted(W, n, rest) != bytes@ by {
                    assert((n as u32).fits() && (n as u32).ahead(rest) != bytes@);
                }
            }
            Err(error)
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    each_fits(items@),
    forall|rest: Seq<u8>| #[trigger] (final(out)@ + rest) == old(out)@ + list_ahead(items@, rest),
))]
fn put_items<T: Committed>(items: &[T], out: &mut Framing) {
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(items@.take(0) =~= Seq::<T>::empty());
        assert forall|rest: Seq<u8>| #[trigger] (out@ + rest) == old(out)@ + list_ahead(items@.take(0), rest) by {
            assert(list_ahead(items@.take(0), rest) == rest) by { reveal(list_ahead); }
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        at <= items@.len(),
        forall|i: int| 0 <= i < at ==> (#[trigger] items@[i]).fits(),
        forall|rest: Seq<u8>| #[trigger] (out@ + rest) == old(out)@ + list_ahead(items@.take(at as int), rest),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        items[at].commit(out);
        #[cfg(verus_keep_ghost)]
        proof! {
            let item = items@[at as int];
            assert(items@.take(at + 1) =~= items@.take(at as int).push(item));
            assert forall|rest: Seq<u8>| #[trigger] (out@ + rest) == old(out)@ + list_ahead(items@.take(at + 1), rest) by {
                assert(out@ + rest == before + item.ahead(rest));
                list_push(items@.take(at as int), item, rest);
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(items@.take(at as int) =~= items@); }
}

/// The next `count` items. Nothing is reserved for a count that the bytes may not hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(read) ==> {
        &&& read.0@.len() == count && each_fits(read.0@)
        &&& list_ahead(read.0@, read.1@) == bytes@
    },
    out is Err ==> forall|all: Seq<T>, tail: Seq<u8>| all.len() == count && each_fits(all)
        ==> #[trigger] list_ahead(all, tail) != bytes@,
))]
fn take_items<T: CanonicalCodec>(bytes: &[u8], count: usize) -> Result<(Vec<T>, &[u8]), ImageError> {
    let mut items: Vec<T> = Vec::new();
    let mut rest = bytes;
    #[cfg(verus_keep_ghost)]
    proof! { assert(list_ahead(items@, rest@) == bytes@) by { reveal(list_ahead); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        items@.len() <= count, each_fits(items@), list_ahead(items@, rest@) == bytes@,
        decreases count - items@.len(),
    ))]
    while items.len() < count {
        match T::restore(rest) {
            Ok((item, after)) => {
                #[cfg(verus_keep_ghost)]
                proof! { list_push(items@, item, after@); }
                items.push(item);
                rest = after;
            }
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|all: Seq<T>, tail: Seq<u8>| all.len() == count && each_fits(all)
                        implies #[trigger] list_ahead(all, tail) != bytes@ by {
                        if list_ahead(all, tail) == bytes@ {
                            let after = list_next(items@, all, rest@, tail);
                            assert(all[items@.len() as int].ahead(after) != rest@);
                        }
                    }
                }
                return Err(error);
            }
        }
    }
    Ok((items, rest))
}

/// Items behind their number, in `W` bytes.
pub struct Listed<T, const W: usize>(Vec<T>);

/// A string of bytes behind its length, in `W` bytes.
pub struct Text<const W: usize>(Vec<u8>);

#[cfg(verus_keep_ghost)]
verus! {

impl<T, const W: usize> Listed<T, W> {
    #[verifier::type_invariant]
    spec fn bounded(self) -> bool { self.0@.len() <= most(W) }

    pub closed spec fn view(self) -> Seq<T> { self.0@ }
}

impl<const W: usize> Text<W> {
    #[verifier::type_invariant]
    spec fn bounded(self) -> bool { self.0@.len() <= most(W) }

    pub closed spec fn view(self) -> Seq<u8> { self.0@ }
}

impl<T: Image, const W: usize> Image for Listed<T, W> {
    open spec fn same(&self, other: &Self) -> bool {
        self@.len() == other@.len() && forall|i: int| 0 <= i < self@.len() ==> (#[trigger] self@[i]).same(&other@[i])
    }
    open spec fn fits(&self) -> bool { self@.len() <= most(W) && each_fits(self@) }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> { counted(W, self@.len(), list_ahead(self@, rest)) }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        counted_exact(W, self@.len(), other@.len(), list_ahead(self@, rest), list_ahead(other@, tail));
        list_exact(self@, other@, rest, tail);
    }
}

impl<const W: usize> Image for Text<W> {
    open spec fn same(&self, other: &Self) -> bool { self@ == other@ }
    open spec fn fits(&self) -> bool { self@.len() <= most(W) }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> { counted(W, self@.len(), self@ + rest) }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        counted_exact(W, self@.len(), other@.len(), self@ + rest, other@ + tail);
        big_endian::heads(self@, other@, rest, tail);
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T, const W: usize> Listed<T, W> {
    /// `None` for more items than the count can say.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (items@.len() <= most(W)),
        out matches Some(listed) ==> listed@ == items@,
    ))]
    pub fn new(items: Vec<T>) -> Option<Self> {
        if items.len() > limit::<W>() { return None; }
        Some(Self(items))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self@))]
    pub fn into_items(self) -> Vec<T> { self.0 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<const W: usize> Text<W> {
    /// `None` for more bytes than the length can say.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (bytes@.len() <= most(W)),
        out matches Some(text) ==> text@ == bytes@,
    ))]
    pub fn new(bytes: Vec<u8>) -> Option<Self> {
        if bytes.len() > limit::<W>() { return None; }
        Some(Self(bytes))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self@))]
    pub fn into_bytes(self) -> Vec<u8> { self.0 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Committed, const W: usize> Committed for Listed<T, W> {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        self.fits(),
        forall|rest: Seq<u8>| #[trigger] (final(out)@ + rest) == old(out)@ + self.ahead(rest),
    ))]
    fn commit(&self, out: &mut Framing) {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        put_count::<W>(out, self.0.len());
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost named = out@; }
        put_items(self.0.as_slice(), out);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|rest: Seq<u8>| #[trigger] (out@ + rest) == old(out)@ + self.ahead(rest) by {
                assert(out@ + rest == named + list_ahead(self@, rest));
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: CanonicalCodec, const W: usize> CanonicalCodec for Listed<T, W> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(read) ==> read.0.fits() && bytes@ == read.0.ahead(read.1@),
        out is Err ==> forall|value: Self, rest: Seq<u8>| value.fits() ==> #[trigger] value.ahead(rest) != bytes@,
    ))]
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> {
        let (count, body) = match take_count::<W>(bytes) {
            Ok(read) => read,
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|value: Self, tail: Seq<u8>| value.fits() implies #[trigger] value.ahead(tail) != bytes@ by {
                        assert(counted(W, value@.len(), list_ahead(value@, tail)) != bytes@);
                    }
                }
                return Err(error);
            }
        };
        match take_items::<T>(body, count) {
            Ok((items, rest)) => Ok((Self(items), rest)),
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|value: Self, tail: Seq<u8>| value.fits() implies #[trigger] value.ahead(tail) != bytes@ by {
                        if value.ahead(tail) == bytes@ {
                            counted_exact(W, value@.len(), count as nat, list_ahead(value@, tail), body@);
                            assert(list_ahead(value@, tail) != body@);
                        }
                    }
                }
                Err(error)
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<const W: usize> Committed for Text<W> {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        self.fits(),
        forall|rest: Seq<u8>| #[trigger] (final(out)@ + rest) == old(out)@ + self.ahead(rest),
    ))]
    fn commit(&self, out: &mut Framing) {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        put_count::<W>(out, self.0.len());
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost named = out@; }
        out.fixed(self.0.as_slice());
        #[cfg(verus_keep_ghost)]
        proof! {
            appended(named, self@, out@);
            assert forall|rest: Seq<u8>| #[trigger] (out@ + rest) == old(out)@ + self.ahead(rest) by {
                assert(out@ + rest == named + (self@ + rest));
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<const W: usize> CanonicalCodec for Text<W> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(read) ==> read.0.fits() && bytes@ == read.0.ahead(read.1@),
        out is Err ==> forall|value: Self, rest: Seq<u8>| value.fits() ==> #[trigger] value.ahead(rest) != bytes@,
    ))]
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> {
        let (count, body) = match take_count::<W>(bytes) {
            Ok(read) => read,
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|value: Self, tail: Seq<u8>| value.fits() implies #[trigger] value.ahead(tail) != bytes@ by {
                        assert(counted(W, value@.len(), value@ + tail) != bytes@);
                    }
                }
                return Err(error);
            }
        };
        if body.len() < count {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|value: Self, tail: Seq<u8>| value.fits() implies #[trigger] value.ahead(tail) != bytes@ by {
                    if value.ahead(tail) == bytes@ {
                        counted_exact(W, value@.len(), count as nat, value@ + tail, body@);
                        assert((value@ + tail).len() >= count);
                    }
                }
            }
            return Err(ImageError::Truncated);
        }
        let (head, rest) = body.split_at(count);
        let mut held = Vec::new();
        held.extend_from_slice(head);
        #[cfg(verus_keep_ghost)]
        proof! { assert(held@ =~= head@); assert(body@ =~= head@ + rest@); }
        Ok((Self(held), rest))
    }
}

/// One position that a keeper signed. The certificates stand here as their digests.
#[derive(CanonicalCodec)]
pub struct Vote {
    pub keeper: u128,
    pub store: u128,
    pub state: [u8; 1],
    pub accepted: u64,
    pub chain: [u8; 32],
    pub at_us: i64,
    pub clock_bounds: [u8; 20],
    pub credential: [u8; 1],
    pub certificates: Listed<[u8; 32], 1>,
    pub scheme: u16,
    pub signature: Text<2>,
}

/// The acknowledgement of an append. Its votes answer no nonce.
#[derive(CanonicalCodec)]
pub struct Append {
    pub through: u64,
    pub segment: u128,
    pub votes: Listed<Vote, 1>,
}

/// The round that was asked for the Beacon.
#[derive(CanonicalCodec)]
pub struct Asked {
    pub through: u64,
    pub segment: u128,
    pub nonce: [u8; 32],
    pub votes: Listed<Vote, 1>,
}

/// The rounds behind their number. The last one is the one that was asked, so there is always one.
pub struct Rounds {
    appends: Vec<Append>,
    asked: Asked,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Rounds {
    #[verifier::type_invariant]
    spec fn bounded(self) -> bool { self.appends@.len() < most(4) }

    pub closed spec fn before(self) -> Seq<Append> { self.appends@ }

    pub closed spec fn last(self) -> Asked { self.asked }
}

impl Image for Rounds {
    open spec fn same(&self, other: &Self) -> bool {
        &&& self.before().len() == other.before().len() && self.last().same(&other.last())
        &&& forall|i: int| 0 <= i < self.before().len() ==> (#[trigger] self.before()[i]).same(&other.before()[i])
    }
    open spec fn fits(&self) -> bool {
        self.before().len() < most(4) && each_fits(self.before()) && self.last().fits()
    }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> {
        counted(4, self.before().len() + 1, list_ahead(self.before(), self.last().ahead(rest)))
    }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        let (x, y) = (self.last().ahead(rest), other.last().ahead(tail));
        counted_exact(4, self.before().len() + 1, other.before().len() + 1, list_ahead(self.before(), x), list_ahead(other.before(), y));
        list_exact(self.before(), other.before(), x, y);
        self.last().exact(&other.last(), rest, tail);
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Rounds {
    /// `None` for more rounds than the count can say.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (appends@.len() < most(4)),
        out matches Some(rounds) ==> rounds.before() == appends@ && rounds.last() == asked,
    ))]
    pub fn new(appends: Vec<Append>, asked: Asked) -> Option<Self> {
        if appends.len() >= limit::<4>() { return None; }
        Some(Self { appends, asked })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0@ == self.before(), out.1 == self.last()))]
    pub fn into_parts(self) -> (Vec<Append>, Asked) { (self.appends, self.asked) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Committed for Rounds {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        self.fits(),
        forall|rest: Seq<u8>| #[trigger] (final(out)@ + rest) == old(out)@ + self.ahead(rest),
    ))]
    fn commit(&self, out: &mut Framing) {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        put_count::<4>(out, self.appends.len() + 1);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost named = out@; }
        put_items(self.appends.as_slice(), out);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost listed = out@; }
        self.asked.commit(out);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|rest: Seq<u8>| #[trigger] (out@ + rest) == old(out)@ + self.ahead(rest) by {
                let last = self.last().ahead(rest);
                assert(out@ + rest == listed + last);
                assert(listed + last == named + list_ahead(self.before(), last));
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CanonicalCodec for Rounds {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(read) ==> read.0.fits() && bytes@ == read.0.ahead(read.1@),
        out is Err ==> forall|value: Self, rest: Seq<u8>| value.fits() ==> #[trigger] value.ahead(rest) != bytes@,
    ))]
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> {
        let (count, body) = match take_count::<4>(bytes) {
            Ok(read) => read,
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|value: Self, tail: Seq<u8>| value.fits() implies #[trigger] value.ahead(tail) != bytes@ by {
                        let n = value.before().len() + 1;
                        assert(counted(4, n, list_ahead(value.before(), value.last().ahead(tail))) != bytes@);
                    }
                }
                return Err(error);
            }
        };
        if count == 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|value: Self, tail: Seq<u8>| value.fits() implies #[trigger] value.ahead(tail) != bytes@ by {
                    if value.ahead(tail) == bytes@ {
                        counted_exact(4, value.before().len() + 1, 0, list_ahead(value.before(), value.last().ahead(tail)), body@);
                    }
                }
            }
            return Err(ImageError::Truncated);
        }
        let (appends, last) = match take_items::<Append>(body, count - 1) {
            Ok(read) => read,
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|value: Self, tail: Seq<u8>| value.fits() implies #[trigger] value.ahead(tail) != bytes@ by {
                        if value.ahead(tail) == bytes@ {
                            let listed = list_ahead(value.before(), value.last().ahead(tail));
                            counted_exact(4, value.before().len() + 1, count as nat, listed, body@);
                            assert(list_ahead(value.before(), value.last().ahead(tail)) != body@);
                        }
                    }
                }
                return Err(error);
            }
        };
        match Asked::restore(last) {
            Ok((asked, rest)) => Ok((Self { appends, asked }, rest)),
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|value: Self, tail: Seq<u8>| value.fits() implies #[trigger] value.ahead(tail) != bytes@ by {
                        if value.ahead(tail) == bytes@ {
                            let after = value.last().ahead(tail);
                            counted_exact(4, value.before().len() + 1, count as nat, list_ahead(value.before(), after), body@);
                            list_exact(value.before(), appends@, after, last@);
                            assert(value.last().ahead(tail) != last@);
                        }
                    }
                }
                Err(error)
            }
        }
    }
}

/// What an idle opening carries behind its header: the floor of the clock bounds, the header of each earlier segment, each
/// certificate once, and the rounds.
#[derive(CanonicalCodec)]
pub struct Body {
    pub floor: [u8; 20],
    pub headers: Listed<Text<4>, 4>,
    pub certificates: Listed<Text<4>, 4>,
    pub rounds: Rounds,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::codec::{image, read_image};

    fn vote(certificates: usize) -> Vote {
        Vote {
            keeper: 1, store: 2, state: [3], accepted: 4, chain: [5; 32], at_us: -1, clock_bounds: [6; 20],
            credential: [0], certificates: Listed::new(vec![[7; 32]; certificates]).unwrap(), scheme: 8, signature: Text::new(vec![9; 3]).unwrap(),
        }
    }

    fn body(appends: Vec<Append>) -> Body {
        let asked = Asked { through: 10, segment: 11, nonce: [12; 32], votes: Listed::new(vec![vote(1)]).unwrap() };
        Body {
            floor: [13; 20], headers: Listed::new(vec![Text::new(vec![14; 2]).unwrap()]).unwrap(),
            certificates: Listed::new(Vec::new()).unwrap(), rounds: Rounds::new(appends, asked).unwrap(),
        }
    }

    fn vote_bytes(certificates: u8) -> Vec<u8> {
        [
            &1_u128.to_be_bytes()[..], &2_u128.to_be_bytes(), &[3], &4_u64.to_be_bytes(), &[5; 32], &[255; 8], &[6; 20],
            &[0, certificates], &vec![7; 32 * usize::from(certificates)], &[0, 8], &[0, 3, 9, 9, 9],
        ].concat()
    }

    #[test]
    fn the_rounds_of_a_beacon_have_these_bytes_and_no_others_are_read() {
        let append = Append { through: 15, segment: 16, votes: Listed::new(vec![vote(0), vote(2)]).unwrap() };
        let bytes = image(&body(vec![append]));
        assert_eq!(bytes, [
            &[13; 20][..], &[0, 0, 0, 1], &[0, 0, 0, 2, 14, 14], &[0; 4], &[0, 0, 0, 2],
            &15_u64.to_be_bytes(), &16_u128.to_be_bytes(), &[2], &vote_bytes(0), &vote_bytes(2),
            &10_u64.to_be_bytes(), &11_u128.to_be_bytes(), &[12; 32], &[1], &vote_bytes(1),
        ].concat());
        assert_eq!(read_image::<Body>(&bytes).map(|read| image(&read)), Ok(bytes.clone()));
        for end in 0..bytes.len() {
            assert!(read_image::<Body>(&bytes[..end]).is_err(), "{end}");
        }
        assert_eq!(read_image::<Body>(&[&bytes[..], &[0]].concat()).map(|_| ()), Err(ImageError::Trailing));
    }

    #[test]
    fn a_beacon_without_a_round_and_a_count_beyond_the_bytes_are_refused() {
        let none = [&[13; 20][..], &[0; 4], &[0; 4], &[0; 4]].concat();
        assert!(read_image::<Body>(&none).is_err());
        assert!(read_image::<Body>(&[&[13; 20][..], &[255; 4]].concat()).is_err());
    }

    #[test]
    fn a_list_is_as_long_as_its_count_can_say() {
        assert!(Listed::<bool, 1>::new(vec![true; 255]).is_some() && Listed::<bool, 1>::new(vec![true; 256]).is_none());
        assert!(Text::<2>::new(vec![0; 65_535]).is_some() && Text::<2>::new(vec![0; 65_536]).is_none());
    }
}

//! Permanent physical admission records. An open record and a closed
//! record carry the exact recovery destination, or zero bytes for local.
//! Only an open record has counters. Settlement has neither.
#![allow(unexpected_cfgs)]

use super::admission::{Admission, RecoveryTarget};
use rtdb_value::{submessage, varint};

#[cfg(verus_keep_ghost)]
use {super::admission::{counter_budget, fits_bucket}, vstd::{prelude::*, utf8}};

const OPEN: u8 = 10;
const CLOSED: u8 = 18;
const SETTLED: u8 = 0;

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) enum Record {
        Open(u64, u64, Seq<u8>),
        Closed(Seq<u8>),
        Settled,
    }

    pub(super) open spec fn parse(input: Seq<u8>) -> Option<(Record, Seq<u8>)> {
        if input.len() == 0 { None }
        else if input[0] == 0 { Some((Record::Settled, input.skip(1))) }
        else if let Some((bucket, rest)) = submessage::parse(input, 10) {
            if let Ok((r, second)) = varint::parse(rest, u64::MAX) {
                if let Ok((n, tail)) = varint::parse(second, u64::MAX) {
                    Some((Record::Open(r, n, bucket), tail))
                } else { None }
            } else { None }
        } else if let Some((bucket, rest)) = submessage::parse(input, 18) {
            Some((Record::Closed(bucket), rest))
        } else { None }
    }

    impl Record {
        pub(super) open spec fn valid(&self) -> bool {
            match *self {
                Self::Open(r, n, b) =>
                    utf8::valid_utf8(b) && fits_bucket(b) && counter_budget(r, n, b.len() > 0),
                Self::Closed(b) => utf8::valid_utf8(b) && fits_bucket(b),
                Self::Settled => true,
            }
        }

        pub(super) open spec fn wire(&self) -> Seq<u8> {
            match *self {
                Self::Open(r, n, b) => submessage::bytes(10, b) + (varint::bytes(r) + varint::bytes(n)),
                Self::Closed(b) => submessage::bytes(18, b),
                Self::Settled => seq![0u8],
            }
        }

        pub(super) proof fn appended(&self, tail: Seq<u8>)
            requires self.valid(),
            ensures parse(self.wire() + tail) == Some((*self, tail)),
        {
            let input = self.wire() + tail;
            match *self {
                Self::Open(r, n, b) => {
                    let second = varint::bytes(n) + tail;
                    let first = varint::bytes(r) + second;
                    assert(input[0] == 10);
                    assert(input =~= submessage::bytes(10, b) + first);
                    submessage::appended(10, b, first);
                    varint::prepend(r, second, u64::MAX);
                    varint::prepend(n, tail, u64::MAX);
                },
                Self::Closed(b) => {
                    assert(input[0] == 18);
                    submessage::appended(18, b, tail);
                },
                Self::Settled => {
                    assert(input[0] == 0);
                    assert(input.skip(1) =~= tail);
                },
            }
        }

        pub(super) proof fn extent(&self)
            requires self.valid(),
            ensures
                1 <= self.wire().len() <= isize::MAX,
                match *self {
                    Self::Open(r, n, b) =>
                        2 <= varint::bytes(r).len() + varint::bytes(n).len() <= 19 &&
                        4 + b.len() <= self.wire().len() <= 20 + varint::bytes(b.len() as u64).len() + b.len(),
                    Self::Closed(b) => self.wire().len() == 1 + varint::bytes(b.len() as u64).len() + b.len(),
                    Self::Settled => self.wire().len() == 1,
                },
        {
            if let Self::Open(r, n, b) = *self {
                varint::width(b.len() as u64);
                varint::width(r);
                varint::fits(n, 9);
                assert(varint::capacity(9) == 9223372036854775808int) by (compute_only);
            }
        }
    }

    pub(super) open spec fn complete(input: Seq<u8>) -> bool {
        parse(input) matches Some((record, tail)) && record.valid() && tail.len() == 0
    }

    impl RecoveryTarget {
        pub(super) open spec fn raw(&self) -> Seq<u8> {
            match *self {
                Self::Local => Seq::empty(),
                Self::Bucket(name) => utf8::encode_utf8(name@),
            }
        }

        pub(super) proof fn exact(&self)
            requires self.installed(),
            ensures
                utf8::valid_utf8(self.raw()), fits_bucket(self.raw()),
                (self is Bucket) == (self.raw().len() > 0),
        {
            match *self {
                Self::Local => {
                    assert(utf8::valid_utf8(Seq::empty()));
                    varint::width(0);
                },
                Self::Bucket(name) => {
                    utf8::encode_utf8_valid_utf8(name@);
                    utf8::encode_utf8_decode_utf8(name@);
                    if self.raw().len() == 0 {
                        assert(utf8::decode_utf8(self.raw()).len() == 0);
                    }
                },
            }
        }
    }

    impl Admission {
        pub(super) open spec fn record(&self) -> Record {
            match *self {
                Self::Open { revision, sends, target } => Record::Open(revision, sends, target.raw()),
                Self::Closed { target } => Record::Closed(target.raw()),
                Self::Settled => Record::Settled,
            }
        }

        pub(super) proof fn valid_record(&self)
            requires self.valid(),
            ensures self.record().valid(),
        {
            match *self {
                Self::Open { target, .. } | Self::Closed { target } => target.exact(),
                Self::Settled => (),
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RecoveryTarget {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.raw(),))]
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Local => &[],
            Self::Bucket(name) => name.as_str().as_bytes(),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires submessage::utf8(text),
        ensures
            out.is_some() == utf8::valid_utf8(bytes@),
            out matches Some(t) ==> t.raw() == bytes@ &&
                (t is Bucket) == (bytes@.len() > 0) && t.installed() == fits_bucket(bytes@),
    ))]
    fn read<F: Fn(&[u8]) -> Option<String>>(bytes: &[u8], text: F) -> Option<Self> {
        if bytes.is_empty() {
            #[cfg(verus_keep_ghost)]
            proof! { varint::width(0); }
            return Some(Self::Local);
        }
        let decoded = text(bytes);
        #[cfg(verus_keep_ghost)]
        proof! { assert(text.ensures((bytes,), decoded)); }
        let name = decoded?;
        #[cfg(verus_keep_ghost)]
        proof! {
            utf8::decode_utf8_encode_utf8(bytes@);
            if name@.len() == 0 { assert(utf8::encode_utf8(name@).len() == 0); }
        }
        Some(Self::Bucket(name))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Admission {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == self.valid(),
        out matches Some(raw) ==> raw@ == self.record().wire() && raw@.len() <= isize::MAX,
    ))]
    pub(super) fn payload(&self) -> Option<Vec<u8>> {
        if !self.well_formed() { return None; }
        #[cfg(verus_keep_ghost)]
        proof! { self.valid_record(); self.record().extent(); }
        let (tag, bucket, counters) = match self {
            Self::Open { target, revision, sends } => (OPEN, target.bytes(), Some((*revision, *sends))),
            Self::Closed { target } => (CLOSED, target.bytes(), None),
            Self::Settled => return Some(vec![SETTLED]),
        };
        let suffix = match counters {
            Some((r, n)) => varint::encoded_len(r) + varint::encoded_len(n),
            None => 0,
        };
        let size = 1 + varint::encoded_len(bucket.len() as u64) + bucket.len() + suffix;
        let mut bytes = Vec::with_capacity(size);
        submessage::append(&mut bytes, tag, bucket);
        if let Some((r, n)) = counters {
            varint::append(&mut bytes, r);
            varint::append(&mut bytes, n);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bytes@ =~= self.record().wire());
            assert(bytes@.len() == size);
        }
        Some(bytes)
    }

    /// Whether a record of `length` bytes is a settled one, for a caller that lists the records and reads only the others.
    /// It relies on a closed name never passing for a settled one, because nobody else would pay for its deletion.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|state: Self| #[trigger] state.valid() && state.record().wire().len() == length ==>
            out == (state is Settled),
    ))]
    pub(super) fn settled_length(length: u64) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|state: Self| #[trigger] state.valid() implies
                (state is Settled) == (state.record().wire().len() == 1) by {
                state.valid_record();
                state.record().extent();
                if let Self::Closed { target } = state { varint::width(target.raw().len() as u64); }
            }
        }
        length == 1
    }

    /// A valid prefix does not authorize an edit. All bytes must belong
    /// to the same state and its counters must reserve every reply.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires submessage::utf8(text),
        ensures
            out.is_some() == complete(input@),
            out matches Some(state) ==> state.valid() && state.record().valid() &&
                input@ == state.record().wire() && parse(input@) == Some((state.record(), Seq::empty())),
    ))]
    pub(super) fn restore<F: Fn(&[u8]) -> Option<String>>(input: &[u8], text: F) -> Option<Self> {
        if input.is_empty() { return None; }
        let tag = input[0];
        if tag == SETTLED {
            if input.len() != 1 { return None; }
            #[cfg(verus_keep_ghost)]
            proof! { assert(input@ =~= seq![0u8]); }
            return Some(Self::Settled);
        }
        if tag != OPEN && tag != CLOSED { return None; }
        let (bucket, rest) = submessage::split(input, tag)?;
        let counters = if tag == OPEN {
            let Ok((revision, second)) = varint::split(rest) else { return None; };
            let Ok((sends, end)) = varint::split(second) else { return None; };
            if !end.is_empty() { return None; }
            #[cfg(verus_keep_ghost)]
            proof! { assert(rest@ =~= varint::bytes(revision) + varint::bytes(sends)); }
            Some((revision, sends))
        } else {
            if !rest.is_empty() { return None; }
            None
        };
        let target = RecoveryTarget::read(bucket, text)?;
        let state = match counters {
            Some((revision, sends)) => Self::Open { revision, sends, target },
            None => Self::Closed { target },
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(input@ =~= state.record().wire());
            assert(parse(input@) == Some((state.record(), Seq::empty())));
            assert(state.valid() == state.record().valid());
        }
        if !state.well_formed() { return None; }
        Some(state)
    }
}

//! The canonical protobuf payload of catalog.proto's FlushCut.
//! An optional transaction precedes exactly one tip. Own tips need
//! the transaction. An absent transaction and version zero differ.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_scalar::varint;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::sections::{BATCH_SEAL_BYTES, FlushCut};
use rtdb_storage_encoding::submessage;

const THROUGH: u8 = 8;
const SEAL: u8 = 18;
const END: u8 = 24;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn version(input: Seq<u8>) -> Option<(Option<Version>, Seq<u8>)> {
        if input.len() > 0 && input[0] == 8 {
            match varint::parse(input.skip(1), u64::MAX) {
                Ok((n, rest)) => Some((Some(Version(n)), rest)),
                _ => None,
            }
        } else { Some((None, input)) }
    }

    pub open spec fn prefix(v: Option<Version>) -> Seq<u8> {
        match v {
            Some(n) => seq![8u8] + varint::bytes(n.0),
            None => Seq::empty(),
        }
    }

    /// The parser keeps the suffix so the enclosing section can insist on exact consumption.
    pub open spec fn parse(input: Seq<u8>) ->
        Option<(Option<Version>, Option<Lsn>, Seq<u8>, Seq<u8>)>
    {
        match version(input) {
            Some((v, tip)) if tip.len() > 0 && tip[0] == 24 => {
                match varint::parse(tip.skip(1), u64::MAX) {
                    Ok((end, tail)) => Some((v, Some(Lsn(end)), Seq::empty(), tail)),
                    _ => None,
                }
            },
            Some((Some(v), tip)) => {
                match submessage::parse(tip, 18) {
                    Some((seal, tail)) if seal.len() == 184 => Some((Some(v), None, seal, tail)),
                    _ => None,
                }
            },
            _ => None,
        }
    }

    pub open spec fn complete(input: Seq<u8>) -> bool {
        parse(input) matches Some((_, _, _, tail)) && tail.len() == 0
    }

    pub proof fn with_version(v: Option<Version>, tip: Seq<u8>)
        requires tip.len() > 0, v.is_some() || tip[0] != 8,
        ensures version(prefix(v) + tip) == Some((v, tip)),
    {
        let input = prefix(v) + tip;
        if let Some(n) = v {
            varint::prepend(n.0, tip, u64::MAX);
            assert(input[0] == 8);
            assert(input.skip(1) =~= varint::bytes(n.0) + tip);
        } else {
            assert(input =~= tip);
        }
    }

    impl FlushCut {
        pub open spec fn wire(&self) -> Seq<u8> {
            match *self {
                Self::Own { through_tx, seal } =>
                    prefix(Some(through_tx)) + submessage::bytes(18, seal@),
                Self::Boundary { through_tx, end } =>
                    prefix(through_tx) + (seq![24u8] + varint::bytes(end.0)),
            }
        }

        pub open spec fn parts(&self, tail: Seq<u8>) ->
            (Option<Version>, Option<Lsn>, Seq<u8>, Seq<u8>)
        {
            match *self {
                Self::Own { through_tx, seal } => (Some(through_tx), None, seal@, tail),
                Self::Boundary { through_tx, end } => (through_tx, Some(end), Seq::empty(), tail),
            }
        }

        pub proof fn appended(&self, tail: Seq<u8>)
            ensures parse(self.wire() + tail) == Some(self.parts(tail)),
        {
            let input = self.wire() + tail;
            match *self {
                Self::Boundary { through_tx, end } => {
                    let tip = (seq![24u8] + varint::bytes(end.0)) + tail;
                    assert(tip[0] == 24);
                    assert(input =~= prefix(through_tx) + tip);
                    with_version(through_tx, tip);
                    assert(tip.skip(1) =~= varint::bytes(end.0) + tail);
                    varint::prepend(end.0, tail, u64::MAX);
                },
                Self::Own { through_tx, seal } => {
                    assert(seal@.len() == 184);
                    let tip = submessage::bytes(18, seal@) + tail;
                    assert(tip[0] == 18);
                    assert(input =~= prefix(Some(through_tx)) + tip);
                    with_version(Some(through_tx), tip);
                    submessage::appended(18, seal@, tail);
                },
            }
        }

        pub proof fn exact(&self)
            ensures
                complete(self.wire()),
                parse(self.wire()) == Some(self.parts(Seq::empty())),
                2 <= self.wire().len() <= 198,
                match *self {
                    Self::Own { through_tx, .. } =>
                        self.wire().len() == 188 + varint::bytes(through_tx.0).len() &&
                        189 <= self.wire().len() <= 198,
                    Self::Boundary { through_tx, end } =>
                        self.wire().len() == prefix(through_tx).len() + 1 + varint::bytes(end.0).len() &&
                        if through_tx.is_some() { 4 <= self.wire().len() <= 22 }
                        else { 2 <= self.wire().len() <= 11 },
                },
        {
            self.appended(Seq::empty());
            assert(self.wire() + Seq::<u8>::empty() =~= self.wire());
            match *self {
                Self::Own { through_tx, seal } => {
                    varint::width(through_tx.0);
                    assert(seal@.len() == 184);
                    assert(varint::bytes(184).len() == 2) by { reveal_with_fuel(varint::bytes, 2); }
                },
                Self::Boundary { through_tx, end } => {
                    varint::width(end.0);
                    if let Some(v) = through_tx { varint::width(v.0); }
                },
            }
        }

        pub proof fn same_wire(&self, other: &Self)
            requires self.wire() == other.wire(),
            ensures *self == *other,
        {
            self.exact();
            other.exact();
            if let (Self::Own { seal: a, .. }, Self::Own { seal: b, .. }) = (*self, *other) {
                assert(a =~= b);
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((v, tip)) ==> version(input@) == Some((v, tip@)) && input@ == prefix(v) + tip@,
    out.is_none() == version(input@).is_none(),
))]
fn read_version(input: &[u8]) -> Option<(Option<Version>, &[u8])> {
    if input.is_empty() || input[0] != THROUGH { return Some((None, input)); }
    let Ok((n, tip)) = varint::split(&input[1..]) else { return None; };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(input@ =~= seq![8u8] + input@.skip(1));
        assert(input@ =~= prefix(Some(Version(n))) + tip@);
    }
    Some((Some(Version(n)), tip))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FlushCut {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.wire(),))]
    pub(crate) fn payload(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(version) = self.through_tx() {
            out.push(THROUGH);
            varint::append(&mut out, version.0);
        }
        match self {
            Self::Boundary { end, .. } => {
                out.push(END);
                varint::append(&mut out, end.0);
            }
            Self::Own { seal, .. } => submessage::append(&mut out, SEAL, seal),
        }
        out
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == complete(input@),
        out matches Some(c) ==> c.wire() == input@,
    ))]
    pub(crate) fn read_payload(input: &[u8]) -> Option<Self> {
        let (through_tx, tip) = read_version(input)?;
        if tip.is_empty() { return None; }
        if tip[0] == END {
            let Ok((n, tail)) = varint::split(&tip[1..]) else { return None; };
            if !tail.is_empty() { return None; }
            #[cfg(verus_keep_ghost)]
            proof! { assert(tip@ =~= seq![24u8] + varint::bytes(n)); }
            return Some(Self::Boundary { through_tx, end: Lsn(n) });
        }
        let through_tx = through_tx?;
        let (bytes, tail) = submessage::split(tip, SEAL)?;
        #[cfg(verus_keep_ghost)]
        proof! { Self::seal_width(); }
        if bytes.len() != BATCH_SEAL_BYTES || !tail.is_empty() { return None; }
        let mut seal = [0; BATCH_SEAL_BYTES];
        seal.copy_from_slice(bytes);
        #[cfg(verus_keep_ghost)]
        proof! { assert(tip@ =~= submessage::bytes(18, bytes@)); }
        Some(Self::Own { through_tx, seal })
    }
}

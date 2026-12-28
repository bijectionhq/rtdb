//! The canonical protobuf payload of catalog.proto's FlushCut.
//! An optional transaction precedes an optional boundary. A cut without a boundary is of the
//! writer's own tip and needs the transaction. An absent transaction and version zero differ.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_scalar::varint;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::sections::FlushCut;

const THROUGH: u8 = 8;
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

    /// The cut that the whole of `input` states.
    pub open spec fn parse(input: Seq<u8>) -> Option<(Option<Version>, Option<Lsn>)> {
        match version(input) {
            Some((Some(v), tip)) if tip.len() == 0 => Some((Some(v), None)),
            Some((v, tip)) if tip.len() > 0 && tip[0] == 24 => {
                match varint::parse(tip.skip(1), u64::MAX) {
                    Ok((end, tail)) if tail.len() == 0 => Some((v, Some(Lsn(end)))),
                    _ => None,
                }
            },
            _ => None,
        }
    }

    pub open spec fn complete(input: Seq<u8>) -> bool { parse(input).is_some() }

    pub proof fn with_version(v: Option<Version>, tip: Seq<u8>)
        requires v.is_some() || (tip.len() > 0 && tip[0] != 8),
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
                Self::Own { through_tx } => prefix(Some(through_tx)),
                Self::Boundary { through_tx, end } =>
                    prefix(through_tx) + (seq![24u8] + varint::bytes(end.0)),
            }
        }

        pub open spec fn parts(&self) -> (Option<Version>, Option<Lsn>) {
            match *self {
                Self::Own { through_tx } => (Some(through_tx), None),
                Self::Boundary { through_tx, end } => (through_tx, Some(end)),
            }
        }

        pub proof fn exact(&self)
            ensures
                complete(self.wire()),
                parse(self.wire()) == Some(self.parts()),
                2 <= self.wire().len() <= 22,
        {
            match *self {
                Self::Own { through_tx } => {
                    let tip = Seq::<u8>::empty();
                    with_version(Some(through_tx), tip);
                    assert(prefix(Some(through_tx)) + tip =~= self.wire());
                    varint::width(through_tx.0);
                },
                Self::Boundary { through_tx, end } => {
                    let tip = seq![24u8] + varint::bytes(end.0);
                    with_version(through_tx, tip);
                    let tail = Seq::<u8>::empty();
                    assert(tip.skip(1) =~= varint::bytes(end.0) + tail);
                    varint::prepend(end.0, tail, u64::MAX);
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
        if let Self::Boundary { end, .. } = self {
            out.push(END);
            varint::append(&mut out, end.0);
        }
        out
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == complete(input@),
        out matches Some(c) ==> c.wire() == input@,
    ))]
    pub(crate) fn read_payload(input: &[u8]) -> Option<Self> {
        let (through_tx, tip) = read_version(input)?;
        if tip.is_empty() {
            let through_tx = through_tx?;
            #[cfg(verus_keep_ghost)]
            proof! { assert(input@ =~= prefix(Some(through_tx))); }
            return Some(Self::Own { through_tx });
        }
        if tip[0] != END { return None; }
        let Ok((n, tail)) = varint::split(&tip[1..]) else { return None; };
        if !tail.is_empty() { return None; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(tip@ =~= seq![24u8] + varint::bytes(n)); }
        Some(Self::Boundary { through_tx, end: Lsn(n) })
    }
}

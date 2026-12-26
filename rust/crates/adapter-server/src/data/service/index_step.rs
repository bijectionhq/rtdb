//! Which cut a relayed read takes from the certificate of the writer.
//!
//! The peer sends the tip that the writer certified. The Verus area `peer_read_index` proves that no read goes above that tip,
//! and that only a request bound to a writer epoch and to the database of the tip goes below it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The cut that a request asks for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Asked {
    Head,
    Exact(u64),
    /// A bounded or a speculative read. The writer certifies none.
    Uncertified,
}

/// The database that a request names, against the database of the certificate.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Named {
    Nothing,
    Certified,
    Another,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Served {
    At(u64),
    AnotherHead,
    AnotherPosition,
    Outside,
}

/// Compare every bit of a supplied database identity before choosing a prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nothing <==> requested is None,
    out is Certified <==> requested == Some(certified),
    out is Another <==> requested is Some && requested != Some(certified),
))]
pub(super) fn named_database(requested: Option<u128>, certified: u128) -> Named {
    match requested {
        None => Named::Nothing,
        Some(id) if id == certified => Named::Certified,
        Some(_) => Named::Another,
    }
}

/// Forward exactly the obtained index and fanout, and never an index short of an exact request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (exact matches Some(at) ==> at <= tip),
    out matches Some(selected) ==> selected == obtained,
))]
pub(super) fn follower_index<T>(exact: Option<u64>, tip: u64, obtained: T) -> Option<T> {
    match exact {
        Some(at) if at > tip => None,
        None | Some(_) => Some(obtained),
    }
}

/// `at_epoch` says that the request names a writer epoch, and `tip` is the certified position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match asked {
            Asked::Head => if named is Another { Served::AnotherHead } else { Served::At(tip) },
            Asked::Exact(position) =>
                if !at_epoch || position > tip { Served::Outside }
                else if named is Certified { Served::At(position) }
                else { Served::AnotherPosition },
            Asked::Uncertified => Served::Outside,
        },
))]
pub(super) fn serve(asked: Asked, named: Named, at_epoch: bool, tip: u64) -> Served {
    match asked {
        Asked::Head => match named {
            Named::Nothing | Named::Certified => Served::At(tip),
            Named::Another => Served::AnotherHead,
        },
        Asked::Exact(position) => {
            if !at_epoch || position > tip {
                return Served::Outside;
            }
            match named {
                Named::Certified => Served::At(position),
                Named::Nothing | Named::Another => Served::AnotherPosition,
            }
        }
        Asked::Uncertified => Served::Outside,
    }
}

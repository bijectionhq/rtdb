//! The end of a packet whose records a fold took, and what may follow it or name it.
//!
//! [`consumed`](super::consumed) makes these ends from Logkeeper's evidence. `verification/rtdb/dependencies/packet_end`
//! mounts this file with Logkeeper's own positions, claims and seals.

#![allow(unexpected_cfgs)]

use {logkeeper_proto::AppendExpectation, logkeeper_contract::{BatchSeal, Digest32, Lsn, SegmentId}, logkeeper_primitives::digest_eq};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use super::image_end::{continues_spec, names_spec};
use super::image_end::{self, PacketEnd, PacketStart, StartChain};

/// The end of a signed packet whose records a fold took. A verified page, a verified
/// acknowledgement or the checked seal of a restore record makes one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ConsumedTo {
    segment: SegmentId,
    last: Lsn,
    chain: Digest32,
    /// Where a reader stood before the packet.
    opening: Opening,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
struct Opening {
    last: Lsn,
    /// The segment that holds `last` and the chain there. `None` when the packet opens a segment that continues none.
    chain: Option<(SegmentId, Digest32)>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The chain a packet of `segment` opens on. The first packet of a segment opens on what the reader held `before`, every
/// other one on the chain its own seal signs.
pub open spec fn opens_on(
    first: bool, before: Option<(SegmentId, Digest32)>, segment: SegmentId, previous: Digest32,
) -> StartChain {
    if !first {
        StartChain::Of { segment: segment.0, chain: previous }
    } else {
        match before {
            Some(held) => StartChain::Of { segment: held.0.0, chain: held.1 },
            None => StartChain::Fresh,
        }
    }
}

impl ConsumedTo {
    pub closed spec fn tip(self) -> PacketEnd {
        PacketEnd { segment: self.segment.0, last: self.last.0, chain: self.chain }
    }

    pub closed spec fn start(self) -> PacketStart {
        PacketStart {
            last: self.opening.last.0,
            opens: match self.opening.chain {
                Some(held) => StartChain::Of { segment: held.0.0, chain: held.1 },
                None => StartChain::Fresh,
            },
        }
    }

    /// This is the end of the packet of `segment` that `seal` commits.
    pub open spec fn commits(
        self, segment: SegmentId, base: Lsn, before: Option<(SegmentId, Digest32)>, seal: BatchSeal,
    ) -> bool {
        &&& self.tip() == PacketEnd { segment: segment.0, last: seal.last.0, chain: seal.chain }
        &&& self.start() == PacketStart {
            last: seal.previous_last.0,
            opens: opens_on(seal.previous_last.0 + 1 == base.0, before, segment, seal.previous),
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ConsumedTo {
    /// The packet that `seal` commits on `segment`, which starts at `base`. `before` is where the reader stood below it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.commits(segment, base, before, *seal),
    ))]
    pub(super) fn packet(
        segment: SegmentId, base: Lsn, before: Option<(SegmentId, Digest32)>, seal: &BatchSeal,
    ) -> Self {
        let opens = seal.previous_last.0 < base.0 && base.0 - seal.previous_last.0 == 1;
        Self {
            segment, last: seal.last, chain: seal.chain,
            opening: Opening {
                last: seal.previous_last,
                chain: if opens { before } else { Some((segment, seal.previous)) },
            },
        }
    }

    /// [`Self::packet`] when it ends at `at`. Inside a packet the signed chain names later records too.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> seal.last.0 == at.0,
            out matches Some(end) ==> end.commits(segment, base, before, *seal),
    ))]
    pub(super) fn read(
        segment: SegmentId, base: Lsn, before: Option<(SegmentId, Digest32)>, seal: &BatchSeal, at: Lsn,
    ) -> Option<Self> {
        if seal.last.0 != at.0 { return None; }
        Some(Self::packet(segment, base, before, seal))
    }

    /// The packet that `claim` names on `segment`, once a quorum acknowledged it. A claim that fixed no chain before it
    /// was sent gives none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> claim.request().commitment is Sealed && claim.request().at.0 > 0,
            out matches Some(end) ==> {
                let sent = claim.request();
                let (previous, chain) = sent.commitment.links().unwrap();
                &&& end.tip() == PacketEnd { segment: segment.0, last: sent.last.0, chain }
                &&& end.start() == PacketStart {
                    last: (sent.at.0 - 1) as u64,
                    opens: opens_on(sent.at.0 == base.0, below, segment, previous),
                }
            },
    ))]
    pub(super) fn sent(
        segment: SegmentId, base: Lsn, below: Option<(SegmentId, Digest32)>, claim: AppendExpectation,
    ) -> Option<Self> {
        let Some((previous, chain)) = claim.commitment().sealed_chain() else { return None };
        let at = claim.at().0;
        if at == 0 { return None; }
        let opening = if at == base.0 { below } else { Some((segment, previous)) };
        Some(Self { segment, last: claim.last(), chain, opening: Opening { last: Lsn(at - 1), chain: opening } })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.tip().last))]
    pub fn last(&self) -> Lsn { self.last }

    /// Whether `other` is the end of the same packet, read again.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.tip() == other.tip())))]
    pub fn is(&self, other: &Self) -> bool {
        self.segment.0 == other.segment.0 && self.last.0 == other.last.0 && digest_eq(&self.chain, &other.chain)
    }

    /// Whether this packet stands on `prior`, the last end the same fold recorded. Packets the fold took without an end
    /// leave a gap, and an empty segment between the two holds a chain of its own. Neither compares anything.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == continues_spec(self.tip(), self.start(), prior.tip()),
    ))]
    pub fn extends(&self, prior: &Self) -> bool {
        let opens = match self.opening.chain {
            Some((segment, chain)) => StartChain::Of { segment: segment.0, chain },
            None => StartChain::Fresh,
        };
        image_end::continues(self.end(), PacketStart { last: self.opening.last.0, opens }, prior.end())
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.tip()))]
    fn end(&self) -> PacketEnd { PacketEnd { segment: self.segment.0, last: self.last.0, chain: self.chain } }

    /// Whether `seal` commits the packet that ends here.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (seal.last.0 == self.tip().last && seal.chain == self.tip().chain),
    ))]
    pub fn sealed_by(&self, seal: &BatchSeal) -> bool {
        seal.last.0 == self.last.0 && digest_eq(&seal.chain, &self.chain)
    }

    /// Whether the end `through` of `segment` that a fence recovered can name the records this fold consumed. A segment
    /// that ends below its base holds no record.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == names_spec(self.tip(), segment.0, base.0, through.0, *chain),
    ))]
    pub fn admits_end(&self, segment: SegmentId, base: Lsn, through: Lsn, chain: &Digest32) -> bool {
        image_end::names(self.end(), segment.0, base.0, through.0, *chain)
    }
}

/// Where a fold's records end on the keeper chain.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ImageEnd {
    /// The fold took no record. It is the state it opened, which another certificate covers.
    Opened,
    Packet(ConsumedTo),
    /// The fold took a record that no packet end names.
    Unnamed,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ImageEnd {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match *self {
            Self::Packet(end) => out == Some(end),
            Self::Opened | Self::Unnamed => out is None,
        },
    ))]
    pub fn packet(&self) -> Option<ConsumedTo> {
        match self {
            Self::Packet(end) => Some(*end),
            Self::Opened | Self::Unnamed => None,
        }
    }

    /// Whether a checkpoint at `through` of `segment` can name this image ([`ConsumedTo::admits_end`]). An image that no
    /// packet names is refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match *self {
            Self::Opened => out,
            Self::Packet(end) => out == names_spec(end.tip(), segment.0, base.0, through.0, *chain),
            Self::Unnamed => !out,
        },
    ))]
    pub(super) fn admits_named(&self, segment: SegmentId, base: Lsn, through: Lsn, chain: &Digest32) -> bool {
        match self {
            Self::Opened => true,
            Self::Packet(end) => end.admits_end(segment, base, through, chain),
            Self::Unnamed => false,
        }
    }

    /// Whether the end a fence recovered can name this image. A segment that ends below its base took no record of this
    /// image, and what it continues names the image.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match *self {
            Self::Opened => out,
            Self::Packet(end) => out == names_spec(end.tip(), segment.0, base.0, through.0, *chain),
            Self::Unnamed => out == (through.0 < base.0),
        },
    ))]
    pub fn admits_end(&self, segment: SegmentId, base: Lsn, through: Lsn, chain: &Digest32) -> bool {
        match self {
            Self::Opened => true,
            Self::Packet(end) => end.admits_end(segment, base, through, chain),
            Self::Unnamed => through.0 < base.0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_image_that_no_packet_names_certifies_nothing_but_an_empty_segment() {
        let chain = [7; 32];
        assert!(!ImageEnd::Unnamed.admits_end(A, Lsn(1), Lsn(3), &chain));
        assert!(ImageEnd::Unnamed.admits_end(A, Lsn(4), Lsn(3), &chain));
        assert!(ImageEnd::Opened.admits_end(A, Lsn(1), Lsn(3), &chain));
        let packet = ImageEnd::Packet(end(A, (0, None), 3, 7));
        assert!(packet.admits_end(A, Lsn(1), Lsn(3), &chain) && !packet.admits_end(A, Lsn(1), Lsn(3), &[8; 32]));
    }

    const A: SegmentId = SegmentId(1);
    const B: SegmentId = SegmentId(2);

    fn end(segment: SegmentId, before: (u64, Option<(SegmentId, u8)>), last: u64, chain: u8) -> ConsumedTo {
        let opening = Opening { last: Lsn(before.0), chain: before.1.map(|(segment, chain)| (segment, [chain; 32])) };
        ConsumedTo { segment, last: Lsn(last), chain: [chain; 32], opening }
    }

    #[test]
    fn a_packet_extends_only_the_chain_the_fold_stands_on() {
        let prior = end(A, (0, None), 3, 7);
        assert!(end(A, (3, Some((A, 7))), 5, 8).extends(&prior));
        assert!(!end(A, (3, Some((A, 9))), 5, 8).extends(&prior));
        assert!(end(B, (3, Some((A, 7))), 5, 8).extends(&prior), "a roll carries the sealed chain");
        assert!(!end(B, (3, Some((A, 9))), 5, 8).extends(&prior));
        assert!(end(B, (3, Some((SegmentId(3), 9))), 5, 8).extends(&prior), "an empty segment lies between");
        assert!(end(A, (4, Some((A, 9))), 5, 8).extends(&prior), "the fold took record 4 without an end");
        assert!(!end(A, (0, None), 3, 7).extends(&prior));
    }

    #[test]
    fn an_image_admits_only_the_end_its_records_reach() {
        let image = end(A, (0, None), 3, 7);
        assert!(image.admits_end(A, Lsn(1), Lsn(3), &[7; 32]));
        assert!(!image.admits_end(A, Lsn(1), Lsn(3), &[8; 32]));
        assert!(!image.admits_end(A, Lsn(1), Lsn(4), &[7; 32]));
        assert!(!image.admits_end(B, Lsn(2), Lsn(3), &[7; 32]), "another segment holds position 3");
        assert!(image.admits_end(B, Lsn(4), Lsn(3), &[9; 32]), "an empty segment ends below its base");
    }
}

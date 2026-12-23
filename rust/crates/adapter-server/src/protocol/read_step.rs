//! What a read asks of its cut, who answers it, and which of its pages may leave.
//!
//! Only a read that asks for the speculative head sees what is not yet durable. The Verus area `read_basis` proves that no
//! page of another read shows it, and that such a read asks for nothing that only a durable cut can prove.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The cut that a read asks for.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum ReadCut {
    Head,
    Exact(u64),
    AtLeast(u64),
    /// The head of what the writer has decided, durable or not.
    Speculative,
}

/// What the fields of a read ask, beside its cut.
#[derive(Clone, Copy)]
pub(crate) struct ReadAsks {
    pub(crate) one_query: bool,
    pub(crate) strict_scan: bool,
    pub(crate) audited: bool,
    pub(crate) cut_evidence: bool,
    pub(crate) signed_cut: bool,
    /// A query reads over the edits that the caller has staged.
    pub(crate) staged: bool,
    /// A query resumes a section at the cut of an earlier page.
    pub(crate) resumed: bool,
    /// A query answers for every row, or for the absence of one.
    pub(crate) complete: bool,
    pub(crate) epochs: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum ReadFault {
    ScanNeedsOneCommittedQuery,
    AuditOfSpeculation,
    AuditOfStagedRows,
    SpeculationProvesNothing,
    EpochsOfSpeculation,
}

/// An audit proves rows that the log holds, and the staged edits of a caller are not there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(audited && staged)))]
pub(crate) fn audit_admits(audited: bool, staged: bool) -> bool {
    !audited || !staged
}

/// Whether the read answers with the evidence of its cut, or why it is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok == ((asks.strict_scan ==> asks.one_query && !(cut is Speculative)) && !(asks.audited && asks.staged)
            && (cut is Speculative ==> !asks.audited && !asks.cut_evidence && !asks.signed_cut && !asks.staged
                && !asks.resumed && !asks.complete && !asks.epochs)),
        out matches Ok(evidence) ==> evidence == (asks.strict_scan || cut is Exact || asks.audited || asks.cut_evidence),
))]
pub(crate) fn judge(cut: ReadCut, asks: ReadAsks) -> Result<bool, ReadFault> {
    let speculative = matches!(cut, ReadCut::Speculative);
    if asks.strict_scan && (!asks.one_query || speculative) {
        return Err(ReadFault::ScanNeedsOneCommittedQuery);
    }
    if asks.audited && speculative {
        return Err(ReadFault::AuditOfSpeculation);
    }
    if !audit_admits(asks.audited, asks.staged) {
        return Err(ReadFault::AuditOfStagedRows);
    }
    if speculative && (asks.cut_evidence || asks.signed_cut || asks.staged || asks.resumed || asks.complete) {
        return Err(ReadFault::SpeculationProvesNothing);
    }
    if speculative && asks.epochs {
        return Err(ReadFault::EpochsOfSpeculation);
    }
    Ok(asks.strict_scan || matches!(cut, ReadCut::Exact(_)) || asks.audited || asks.cut_evidence)
}

/// Who may answer a read.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum ReadSeat {
    /// The writer of the database alone.
    Writer,
    /// The writer, or a follower under a cut that the writer certifies for this read.
    Certified,
    /// Any replica that holds the cut.
    Bounded,
}

/// `at_epoch`: the read names a writer epoch. `writer_view`: it asks for a definition or for a series over every place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Writer == (cut is Speculative || writer_view),
        out is Certified == (!writer_view && (cut is Head || (cut is Exact && at_epoch))),
))]
pub(crate) fn read_seat(cut: ReadCut, at_epoch: bool, writer_view: bool) -> ReadSeat {
    if writer_view {
        return ReadSeat::Writer;
    }
    match cut {
        ReadCut::Speculative => ReadSeat::Writer,
        ReadCut::Head => ReadSeat::Certified,
        ReadCut::Exact(_) => if at_epoch { ReadSeat::Certified } else { ReadSeat::Bounded },
        ReadCut::AtLeast(_) => ReadSeat::Bounded,
    }
}

/// What a page says of its cut.
#[derive(Clone, Copy)]
pub(crate) struct PageCut {
    pub(crate) position: u64,
    /// The position of the speculative head that answered, if one did.
    pub(crate) speculative: Option<u64>,
    /// The page carries evidence that its cut is committed.
    pub(crate) proven: bool,
}

/// Whether a page may leave for a reader that asked for `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match cut {
        ReadCut::Speculative => page.speculative == Some(page.position) && !page.proven,
        ReadCut::Head => page.speculative is None,
        ReadCut::Exact(position) => page.speculative is None && page.position == position,
        ReadCut::AtLeast(position) => page.speculative is None && page.position >= position,
    },
))]
pub(crate) fn may_leave(cut: ReadCut, page: PageCut) -> bool {
    match (cut, page.speculative) {
        (ReadCut::Speculative, Some(head)) => head == page.position && !page.proven,
        (ReadCut::Speculative, None) => false,
        (_, Some(_)) => false,
        (ReadCut::Head, None) => true,
        (ReadCut::Exact(position), None) => page.position == position,
        (ReadCut::AtLeast(position), None) => page.position >= position,
    }
}

/// The cut that a page from a peer has to show. `certified` is the position that the writer certified for the read before it
/// was sent, so a read of the head shows no less.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (cut, certified) {
        (ReadCut::Head, Some(position)) => ReadCut::AtLeast(position),
        _ => cut,
    },
))]
pub(crate) fn relayed_cut(cut: ReadCut, certified: Option<u64>) -> ReadCut {
    match (cut, certified) {
        (ReadCut::Head, Some(position)) => ReadCut::AtLeast(position),
        _ => cut,
    }
}

/// Where a read is sent.
pub(crate) enum ReadPath<I> {
    /// To the writer of the database.
    Writer,
    /// To the replica here, under the certificate of the writer that came with the read.
    Certified(I),
    /// To a follower under a certificate that is still to be asked for, or as `Open` if the pool has none.
    Follower,
    /// To whatever holds the cut: the writer or a replica, here or at a peer.
    Open,
}

/// `index` is the certificate that came with the read. `relayed`: a peer of the pool sent the read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Writer == (seat is Writer),
        out matches ReadPath::Certified(taken) ==> index == Some(taken),
        out is Certified == (!(seat is Writer) && index is Some),
        out is Follower == (seat is Certified && index is None && !relayed),
))]
pub(crate) fn read_path<I>(seat: ReadSeat, index: Option<I>, relayed: bool) -> ReadPath<I> {
    if matches!(seat, ReadSeat::Writer) {
        return ReadPath::Writer;
    }
    match index {
        Some(index) => ReadPath::Certified(index),
        None => if matches!(seat, ReadSeat::Certified) && !relayed { ReadPath::Follower } else { ReadPath::Open },
    }
}

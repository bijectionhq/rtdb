//! What a read hears that goes on from an earlier page and cannot.
//!
//! An erase, a restore, the end of the retention and a rebuilt index each end a continuation. The caller hears one word for all
//! of them, without work or a cut, so the refusal tells nothing of rows that they may not read. The log has the cause. It keeps the
//! custody evidence that every refusal of a read owes (R103).

use rtdb_database::read_progress::ERASED_SINCE_BASIS;
use rtdb_typed::read::{PageLoss, PageTold, ReadReport, page_told};
use tonic::Status;

use super::{
    Verb,
    proto::{Empty, Refusal, refusal::Reason},
    status::{RefusalVerbExt as _, decode_status_refusal, status_from_refusal},
};

/// What `reason` says of the state behind a page, if it says something of it.
fn page_loss(reason: &Reason) -> Option<PageLoss> {
    match reason {
        Reason::Busy(busy) if busy.code == ERASED_SINCE_BASIS.name => Some(PageLoss::Erased),
        Reason::ReadOvertaken(_) => Some(PageLoss::Erased),
        Reason::CutRetired(_) | Reason::BasisRetired(_) | Reason::HistoryLost(_) | Reason::InvalidReadWitness(_) => Some(PageLoss::Retired),
        Reason::Undone(_) | Reason::IncarnationChanged(_) => Some(PageLoss::Restored),
        Reason::RankedContinuationStale(_) => Some(PageLoss::Differs),
        _ => None,
    }
}

/// The reason that leaves for `reason`. A page that ended reports no work.
pub(crate) fn told_reason(continues: bool, reason: Reason, work: &ReadReport) -> Reason {
    let loss = page_loss(&reason);
    match page_told(continues, loss) {
        PageTold::AsItIs => reason,
        PageTold::BeginAgain => {
            tracing::info!(cause = ?loss, "A page could not be continued");
            work.discard();
            Reason::RankedContinuationStale(Empty {})
        }
    }
}

/// The refusal that leaves for `refusal`. A first read, and a refusal that says nothing of the page's state, keep theirs.
pub(crate) fn told(verb: Verb, continues: bool, refusal: Refusal) -> Refusal {
    let loss = refusal.reason.as_ref().and_then(page_loss);
    match page_told(continues, loss) {
        PageTold::AsItIs => refusal,
        PageTold::BeginAgain => {
            tracing::info!(cause = ?loss, "A page could not be continued");
            let Refusal { edep_evidence, registry_owners, .. } = refusal;
            Refusal { edep_evidence, registry_owners, ..Refusal::for_verb(verb, Reason::RankedContinuationStale(Empty {}), true) }
        }
    }
}

/// As [`told`], for a read that is refused with a status.
pub(crate) fn told_status(verb: Verb, continues: bool, status: Status) -> Status {
    let Some(refusal) = decode_status_refusal(&status) else { return status };
    let loss = refusal.reason.as_ref().and_then(page_loss);
    match page_told(continues, loss) {
        PageTold::AsItIs => status,
        PageTold::BeginAgain => status_from_refusal(told(verb, continues, refusal), "This page cannot be continued. Begin the read again."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::proto::{Busy, refusal};

    #[test]
    fn a_continued_read_hears_one_refusal_for_each_cause() {
        let causes = || [
            Reason::Busy(Busy { code: ERASED_SINCE_BASIS.name.to_owned() }), Reason::CutRetired(refusal::CutRetired { cut: None }),
            Reason::BasisRetired(Default::default()), Reason::IncarnationChanged(Empty {}), Reason::RankedContinuationStale(Empty {}),
        ];
        let one = Refusal::for_verb(Verb::Read, Reason::RankedContinuationStale(Empty {}), true);
        for reason in causes() {
            assert_eq!(told(Verb::Read, true, Refusal::for_verb(Verb::Read, reason, true)), one);
        }
        for reason in causes() {
            let refusal = Refusal::for_verb(Verb::Read, reason, true);
            assert_eq!(told(Verb::Read, false, refusal.clone()), refusal);
        }
        let busy = Refusal::for_verb(Verb::Read, Reason::SpanBusy(Empty {}), true);
        assert_eq!(told(Verb::Read, true, busy.clone()), busy);
    }
}

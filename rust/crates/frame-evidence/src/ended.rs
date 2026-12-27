//! Evidence that a database can no longer publish another erase.

use logkeeper_contract::{EndCause, Head};
use uuid::Uuid;

use crate::unborn::UnbornFenceReceipt;

/// A terminal log or a reservation whose birth was fenced.
///
/// ```compile_fail
/// let ended = rtdb_frame_evidence::ended::EndedIssuer(uuid::Uuid::nil());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EndedIssuer(Uuid);

impl EndedIssuer {
    /// The caller reads the authenticated head of `database`. An empty end has no embedded address.
    /// Drop, succession and loss policy remain with the log owner.
    pub fn from_head(database: Uuid, head: &Head) -> Option<Self> {
        let Head::Ended { cause, .. } = head else { return None };
        if let EndCause::Closed { last: Some(last), .. } = cause
            && last.log_ref.log.0 != database.as_u128()
        {
            return None;
        }
        if head.checkpoint().is_some_and(|point| point.log_ref.log.0 != database.as_u128()) {
            return None;
        }
        Some(Self(database))
    }

    pub fn from_unborn(receipt: &UnbornFenceReceipt) -> Self { Self(receipt.child.db) }

    pub fn database(self) -> Uuid { self.0 }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{DurablePoint, SealedCut};
    use super::*;

    #[test]
    fn sealing_a_segment_does_not_end_its_issuer() {
        let sealed = Head::Sealed { cut: SealedCut::empty([0; 32]), proof: DurablePoint::Empty };
        assert_eq!(EndedIssuer::from_head(Uuid::nil(), &sealed), None);
    }
}

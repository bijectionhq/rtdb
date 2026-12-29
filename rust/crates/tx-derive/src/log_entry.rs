//! Select the transaction of a frame without interpreting the decision it carries.

use rtdb_format_keys::log_record::{RecordProjection, TransactionPayloadRef};
use rtdb_submit::submit::{Evidence, batch_digest};
use rtdb_value::error::Result;

use crate::adapter::SubmitFrame;

/// An application batch owns the frame. Only a frame without one consults the local payload.
/// The caller opens either form with the same admission and owner-section checks used by replay.
pub fn frame_transaction<'a, T>(
    projection: &'a RecordProjection, application: Option<T>,
    open_carried: impl FnOnce(TransactionPayloadRef<'a>) -> Result<T>,
) -> Result<Option<T>> {
    if application.is_some() { return Ok(application); }
    projection.local_transaction()?.map(open_carried).transpose()
}

/// Restore the evidence omitted from a recorded receipt from the exact bytes that were committed.
pub fn adapter_evidence(bytes: &[u8]) -> Result<Evidence> {
    Ok(SubmitFrame::decode(bytes)?.evidence(batch_digest(bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format_keys::log_record::TransactionPayload;

    #[test]
    fn only_a_frame_without_an_application_opens_the_local_payload() {
        let carried = TransactionPayload { payload: vec![7], sections: Vec::new() };
        let projection = RecordProjection::Copy(Some(carried));
        let open = |tx: TransactionPayloadRef<'_>| Ok(tx.payload.to_vec());
        assert_eq!(frame_transaction(&projection, Some(vec![9]), open).unwrap(), Some(vec![9]));
        assert_eq!(frame_transaction(&projection, None, open).unwrap(), Some(vec![7]));
        assert_eq!(frame_transaction(&RecordProjection::None, None, open).unwrap(), None);
        let invalid = RecordProjection::Commit { local: Some(0), transactions: Vec::new() };
        assert_eq!(frame_transaction(&invalid, Some(vec![9]), open).unwrap(), Some(vec![9]));
        assert!(frame_transaction(&invalid, None, open).is_err());
    }
}

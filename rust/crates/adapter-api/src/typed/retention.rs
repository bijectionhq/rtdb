//! The typed data-plane codec for a retained-cut hold.

use rtdb_history::history_pin::FeedHoldRequest;
use rtdb_value::{coord::{DatabaseId, Version}, timestamp::Timestamp};
use tonic::Status;

use crate::{data::v1::HoldRequest, status::invalid_request_status};

impl TryFrom<HoldRequest> for FeedHoldRequest {
    type Error = Status;

    fn try_from(request: HoldRequest) -> Result<Self, Self::Error> {
        let database = DatabaseId::from_slice(&request.database_id)
            .ok_or_else(|| invalid_request_status("adapter database id must be 16 bytes"))?;
        let until = request
            .until_micros
            .ok_or_else(|| invalid_request_status("missing adapter hold expiry"))?;
        Ok(Self {
            database,
            client_id: request.hold_id,
            after: Version(request.after),
            until: Timestamp(until),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adapter_feed_hold_requires_a_database_id_and_deadline() {
        let mut request = HoldRequest::default();
        assert_eq!(
            FeedHoldRequest::try_from(request.clone())
                .unwrap_err()
                .message(),
            "adapter database id must be 16 bytes"
        );
        request.database_id = bytes::Bytes::from_static(&[5; 16]);
        assert_eq!(
            FeedHoldRequest::try_from(request.clone())
                .unwrap_err()
                .message(),
            "missing adapter hold expiry"
        );
        request.until_micros = Some(-1);
        assert_eq!(
            FeedHoldRequest::try_from(request).unwrap().until,
            Timestamp(-1)
        );
    }
}

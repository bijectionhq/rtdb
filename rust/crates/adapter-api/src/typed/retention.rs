//! The typed data-plane codec for a feed history pin.

use rtdb_history::history_pin::{FeedPinRequest, PinClass};
use rtdb_value::{coord::{DatabaseId, Version}, timestamp::Timestamp};
use tonic::Status;

use crate::{data::v1::PinFeedRequest, status::invalid_request_status};

impl TryFrom<&PinFeedRequest> for FeedPinRequest {
    type Error = Status;

    fn try_from(request: &PinFeedRequest) -> Result<Self, Self::Error> {
        let database = DatabaseId::from_slice(&request.database_id)
            .ok_or_else(|| invalid_request_status("adapter database id must be 16 bytes"))?;
        let until = request
            .until_micros
            .ok_or_else(|| invalid_request_status("missing adapter feed pin expiry"))?;
        let class = PinClass::from_number(request.pin_class)
            .map_err(|_| invalid_request_status("adapter feed pin must name its register class"))?;
        Ok(Self {
            database,
            client_id: request.pin_id,
            after: Version(request.after),
            until: Timestamp(until),
            class,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adapter_feed_pin_requires_a_database_id_and_deadline() {
        let mut request = PinFeedRequest::default();
        assert_eq!(
            FeedPinRequest::try_from(&request)
                .unwrap_err()
                .message(),
            "adapter database id must be 16 bytes"
        );
        request.database_id = bytes::Bytes::from_static(&[5; 16]);
        assert_eq!(
            FeedPinRequest::try_from(&request)
                .unwrap_err()
                .message(),
            "missing adapter feed pin expiry"
        );
        request.until_micros = Some(-1);
        assert_eq!(
            FeedPinRequest::try_from(&request)
                .unwrap_err()
                .message(),
            "adapter feed pin must name its register class"
        );
        request.pin_class = PinClass::Durable.number();
        let decoded = FeedPinRequest::try_from(&request).unwrap();
        assert_eq!((decoded.until, decoded.class), (Timestamp(-1), PinClass::Durable));
    }
}

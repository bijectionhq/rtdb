use std::sync::Arc;

use bytes::Bytes;
use http::{HeaderMap, StatusCode};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::{Anomaly, Result};

/// An admitted response. The reservation follows the bytes through their last clone.
pub struct HttpStream {
    status: StatusCode,
    headers: HeaderMap,
    body: Option<Bytes>,
}

impl HttpStream {
    pub(crate) fn new(response: http::Response<Bytes>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let (head, bytes) = response.into_parts();
        let body = if bytes.is_empty() { None } else {
            let reservation = memory.reserve(bytes.len())?;
            Some(Bytes::from_owner(Charged { bytes, _reservation: reservation }))
        };
        Ok(Self { status: head.status, headers: head.headers, body })
    }

    pub fn status(&self) -> StatusCode { self.status }
    pub fn headers(&self) -> &HeaderMap { &self.headers }
    pub async fn chunk(&mut self) -> Result<Option<Bytes>> { Ok(self.body.take()) }
    pub async fn bytes(self) -> Result<Bytes> { Ok(self.body.unwrap_or_default()) }

    pub async fn json<T: serde::de::DeserializeOwned>(self) -> Result<T> {
        let body = self.bytes().await?;
        serde_json::from_slice(&body).map_err(|error| Anomaly::from_code(
            crate::errors::OUTBOUND_HTTP, format!("Invalid HTTP response JSON: {error}")))
    }

    pub async fn text(self) -> Result<String> {
        let body = self.bytes().await?;
        Ok(String::from_utf8_lossy(&body).into_owned())
    }
}

struct Charged<B> {
    bytes: B,
    _reservation: Arc<MemoryReservation>,
}

impl<B: AsRef<[u8]>> AsRef<[u8]> for Charged<B> {
    fn as_ref(&self) -> &[u8] { self.bytes.as_ref() }
}

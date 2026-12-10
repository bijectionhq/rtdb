use std::{num::NonZeroUsize, sync::Arc};

use bytes::Bytes;
use http::{HeaderMap, StatusCode};
use http_body_util::BodyExt;
use hyper::body::{Body, Incoming};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_effects::{Monotonic, Tick};
use rtdb_net::timeout;
use rtdb_value::error::{Anomaly, Result};

use crate::{connection_pool::{Lease, Pool}, connector::transport_error};

/// A response with a bounded body, driven on the caller's task.
/// Dropping an incomplete body closes its connection instead of returning it to the pool.
pub struct HttpStream {
    status: StatusCode,
    headers: HeaderMap,
    state: BodyState,
    remaining: usize,
    deadline: Tick,
    clock: Arc<dyn Monotonic>,
    memory: Arc<MemoryBudget>,
    pool: Arc<Pool>,
}

enum BodyState {
    Reading { incoming: Incoming, lease: Box<Lease> },
    Exhausted,
    Failed(Anomaly),
}

impl HttpStream {
    pub(crate) fn new(
        response: http::Response<Incoming>,
        lease: Lease,
        limit: NonZeroUsize,
        deadline: Tick,
        clock: Arc<dyn Monotonic>,
        memory: Arc<MemoryBudget>,
        pool: Arc<Pool>,
    ) -> Result<Self> {
        let (head, incoming) = response.into_parts();
        let remaining = limit.get();
        if incoming.size_hint().lower() > remaining as u64 { return Err(response_too_large()); }
        let mut stream = Self {
            status: head.status, headers: head.headers,
            state: BodyState::Reading { incoming, lease: Box::new(lease) },
            remaining, deadline, clock, memory, pool,
        };
        stream.release_if_complete();
        Ok(stream)
    }

    pub fn status(&self) -> StatusCode { self.status }
    pub fn headers(&self) -> &HeaderMap { &self.headers }

    fn release_if_complete(&mut self) {
        if let BodyState::Reading { incoming, .. } = &self.state
            && incoming.is_end_stream()
            && let BodyState::Reading { lease, .. } = std::mem::replace(&mut self.state, BodyState::Exhausted)
        {
            self.pool.release(*lease, self.clock.now());
        }
    }

    async fn read_data(&mut self) -> Result<Option<Bytes>> {
        loop {
            let frame = match &mut self.state {
                BodyState::Reading { incoming, lease } => {
                    let remaining = self.deadline - self.clock.now();
                    match timeout(self.clock.as_ref(), remaining, lease.drive(incoming.frame())).await {
                        Some(Some(Ok(frame))) => frame,
                        Some(Some(Err(error))) => return self.fail(transport_error(format!("HTTP response body failed: {error}"))),
                        Some(None) => {
                            self.release_if_complete();
                            return Ok(None);
                        }
                        None => return self.fail(transport_error("HTTP response body timed out")),
                    }
                }
                BodyState::Exhausted => return Ok(None),
                BodyState::Failed(error) => return Err(error.clone()),
            };
            if let Ok(chunk) = frame.into_data() {
                if chunk.len() > self.remaining { return self.fail(response_too_large()); }
                self.remaining -= chunk.len();
                self.release_if_complete();
                return Ok(Some(chunk));
            }
        }
    }

    fn fail(&mut self, error: Anomaly) -> Result<Option<Bytes>> {
        self.state = BodyState::Failed(error.clone());
        Err(error)
    }

    /// Reads the next charged chunk without collecting the rest of the response.
    pub async fn chunk(&mut self) -> Result<Option<Bytes>> {
        let Some(chunk) = self.read_data().await? else { return Ok(None) };
        let reservation = match self.memory.reserve(chunk.len()) {
            Ok(reservation) => reservation,
            Err(error) => return self.fail(error),
        };
        Ok(Some(Bytes::from_owner(Charged { bytes: chunk, _reservation: reservation })))
    }

    /// Collects the remaining bounded body and charges the allocation until its last clone drops.
    pub async fn bytes(mut self) -> Result<Bytes> {
        let mut reservation = self.memory.reserve(0)?;
        let limit = self.remaining;
        let mut body = Vec::new();
        while let Some(chunk) = self.read_data().await? {
            let needed = body.len() + chunk.len();
            if needed > body.capacity() {
                let size = needed.max(body.capacity().saturating_mul(2).min(limit));
                Arc::get_mut(&mut reservation).expect("body reservation is held only by its collector").grow_to(size)?;
                body.try_reserve_exact(size - body.len()).map_err(|_| response_too_large())?;
            }
            body.extend_from_slice(&chunk);
        }
        Ok(Bytes::from_owner(Charged { bytes: body, _reservation: reservation }))
    }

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

fn response_too_large() -> Anomaly {
    Anomaly::from_code(crate::errors::OUTBOUND_HTTP, "Outbound HTTP body exceeds its response byte limit")
}

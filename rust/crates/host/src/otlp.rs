//! Passive OTLP/HTTP delivery. The caller retains the payload lease across retries.
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use logkeeper_contract::effects::Monotonic;
use rtdb_outbound::binding::{MAX_EXPORT_RESPONSE, Otlp};
use rtdb_value::error::{Anomaly, Result};
use std::sync::Arc;
use std::time::Duration;

pub(crate) async fn send(
    export: &Otlp,
    memory: &Arc<MemoryBudget>,
    monotonic: &dyn Monotonic,
    payload: bytes::Bytes,
    invalid: fn(String) -> Anomaly,
    decode: fn(&[u8]) -> Result<u64>,
) -> Result<u64> {
    let deadline = monotonic.now().saturating_add(Duration::from_secs(10));
    let work = async {
        for attempt in 0..5 {
            let response = export.post(payload.clone()).await;
            let mut delay = Duration::from_millis(1000u64 << attempt);
            match response {
                Ok(response) => {
                    let status = response.status();
                    if status.is_success() {
                        let _reservation = memory.reserve(MAX_EXPORT_RESPONSE.get() * 32)?;
                        let body = response.bytes().await.map_err(|_| unavailable())?;
                        if body.is_empty() {
                            return Ok(0);
                        }
                        return decode(&body);
                    }
                    if ![429, 502, 503, 504].contains(&status.as_u16()) {
                        return Err(invalid(format!(
                            "OTLP endpoint returned HTTP {}",
                            status.as_u16()
                        )));
                    }
                    if let Some(seconds) = response
                        .headers()
                        .get("retry-after")
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.parse::<u64>().ok())
                    {
                        delay = Duration::from_secs(seconds);
                    }
                }
                Err(_) => (),
            }
            if attempt == 4 {
                return Err(unavailable());
            }
            monotonic.sleep(delay).await;
        }
        Err(unavailable())
    };
    tokio::select! {
        biased;
        res = work => res,
        _ = monotonic.sleep_until(deadline) => Err(unavailable()),
    }
}
fn unavailable() -> Anomaly {
    Anomaly::from_code(
        crate::errors::UNAVAILABLE,
        "OTLP endpoint was unavailable before the export deadline",
    )
}

/// Keeps the budget lease alive through the last copy of the HTTP body.
pub(crate) struct Payload {
    pub(crate) bytes: Vec<u8>,
    _reservation: Arc<MemoryReservation>,
}
impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
impl Payload {
    pub(crate) fn encode(
        request: impl prost::Message,
        mut reservation: Arc<MemoryReservation>,
    ) -> Result<Self> {
        let bytes = request.encode_to_vec();
        drop(request);
        if let Some(lease) = Arc::get_mut(&mut reservation) {
            lease.settle_to(bytes.capacity())?;
        }
        Ok(Self {
            bytes,
            _reservation: reservation,
        })
    }

    pub(crate) fn into_bytes(self) -> bytes::Bytes {
        bytes::Bytes::from_owner(self)
    }
}

//! Passive OTLP/HTTP delivery. The caller retains the payload lease across retries.
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use logkeeper_effects::Monotonic;
use rtdb_outbound::{HttpStream, binding::{MAX_EXPORT_RESPONSE, Otlp}};
use rtdb_value::error::{Anomaly, Result};
use std::sync::Arc;
use std::time::Duration;

#[path = "otlp_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod otlp_step;
use otlp_step::Answered;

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
        for attempt in 0..otlp_step::ATTEMPTS {
            let mut stated = None;
            match export.post(payload.clone()).await {
                Ok(response) => {
                    let status = response.status();
                    match otlp_step::answer_of(status.is_success(), status.as_u16()) {
                        Answered::Taken => return read(response, memory, decode).await,
                        Answered::Refused => return Err(refused(status.as_u16(), invalid)),
                        Answered::Later => stated = stated_wait(&response),
                    }
                }
                // Nobody answered, so the payload is sent again.
                Err(_) => (),
            }
            if otlp_step::is_last(attempt) {
                return Err(unavailable());
            }
            monotonic.sleep(Duration::from_secs(otlp_step::wait_seconds(attempt, stated))).await;
        }
        Err(unavailable())
    };
    tokio::select! {
        biased;
        res = work => res,
        _ = monotonic.sleep_until(deadline) => Err(unavailable()),
    }
}

/// What the endpoint says of a payload that it took, decoded inside the memory that this may need.
async fn read(response: HttpStream, memory: &Arc<MemoryBudget>, decode: fn(&[u8]) -> Result<u64>) -> Result<u64> {
    let _reservation = memory.reserve(otlp_step::decode_room(MAX_EXPORT_RESPONSE.get()))?;
    let body = response.bytes().await.map_err(|_| unavailable())?;
    if otlp_step::is_silent(body.len()) {
        return Ok(0);
    }
    decode(&body)
}

/// The seconds that the endpoint asks to wait. A header in another form, such as a date, states none.
fn stated_wait(response: &HttpStream) -> Option<u64> {
    response.headers().get("retry-after")?.to_str().ok()?.parse().ok()
}

fn refused(code: u16, invalid: fn(String) -> Anomaly) -> Anomaly {
    invalid(format!("OTLP endpoint returned HTTP {code}"))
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

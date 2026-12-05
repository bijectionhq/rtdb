use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_fold_persisted::custody_release::{CustodyCarrierAuthority, CustodyReleaseRegistration, CustodyResponsePart};
use crate::custody_retirement::{
    CarrierObservation, ClosureSurvivorAttestation, ClosureSurvivorRequest,
    EpochDerivativePage, EpochDerivativePageRequest,
    FactDerivativePage, FactDerivativePageRequest,
    InheritedFamily, InheritedFamilyPoint,
    OriginalCarrierObservations, OriginalCarrierReceipt, OriginalReceipt,
    PredecessorEpochDerivativePageRequest, PredecessorEpochInventory, PredecessorEpochInventoryRequest,
    RegisteredCustodyResponse, RetiredEpochDerivativePageRequest, same_original_installation,
};
use {rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp, position::WireBasis as Basis}, rtdb_budget::memory::MemoryBudget};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio_util::sync::CancellationToken;
use url::Url;
use uuid::Uuid;
use zeroize::Zeroizing;

const MAX_RESPONSE: usize = 512 * 1024;

fn invalid() -> Anomaly {
    Anomaly::incorrect(
        "rtdb/custody-provider-configuration",
        "Invalid original custody provider configuration",
    )
}
fn unavailable() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/custody-provider",
        "The original custody provider is unavailable",
    )
}

fn decode_hex(text: &str) -> Option<Vec<u8>> {
    fn digit(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            _ => None,
        }
    }
    if text.len() % 2 != 0 {
        return None;
    }
    text.as_bytes()
        .chunks_exact(2)
        .map(|chunk| Some((digit(chunk[0])? << 4) | digit(chunk[1])?))
        .collect()
}
fn fixed_hex<const N: usize>(text: &str) -> Result<[u8; N]> {
    if text.len() != 2 * N {
        return Err(invalid());
    }
    decode_hex(text)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(invalid)
}

#[derive(Serialize)]
struct Request {
    challenge: String,
    #[serde(flatten)]
    observation: Observation,
}
#[derive(Serialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
enum Observation {
    Writer {
        authority: CustodyCarrierAuthority,
    },
    Carrier {
        registration: CustodyReleaseRegistration,
    },
    Response {
        authority: CustodyCarrierAuthority,
        part: CustodyResponsePart,
    },
    InheritedFamily {
        point: InheritedFamilyPoint,
        family: InheritedFamily,
    },
    InheritedDisposedCarrier {
        authority: CustodyCarrierAuthority,
        registration: CustodyReleaseRegistration,
    },
    ClosureSurvivors { request: ClosureSurvivorRequest },
    FactCloseDerivativeRetirementPage {
        request: FactDerivativePageRequest,
    },
    EpochCloseDerivativeRetirementPage {
        request: EpochDerivativePageRequest,
    },
    RetiredEpochCloseDerivativeRetirementPage {
        request: RetiredEpochDerivativePageRequest,
    },
    PredecessorEpochInventory {
        request: PredecessorEpochInventoryRequest,
    },
    PredecessorEpochDerivativePage {
        request: PredecessorEpochDerivativePageRequest,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SignedResponse {
    payload_hex: String,
    signature_hex: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    key: Vec<u8>,
    basis: Vec<u8>,
    system_time_micros: i64,
}
impl Receipt {
    fn open(self) -> Result<OriginalReceipt> {
        if !(16..=64).contains(&self.key.len()) {
            return Err(unavailable());
        }
        Ok(OriginalReceipt {
            key: self.key,
            basis: Basis::from_bytes(&self.basis).map_err(|_| unavailable())?,
            system_time: Timestamp(self.system_time_micros),
        })
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Writer {
    authority: CustodyCarrierAuthority,
    receipt: Receipt,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CarrierState {
    Live,
    Disposed,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Carrier {
    registration: CustodyReleaseRegistration,
    receipt: Receipt,
    state: CarrierState,
    evidence_sha256: Option<[u8; 32]>,
}

impl Carrier {
    fn open(self, registration: CustodyReleaseRegistration) -> Result<OriginalCarrierReceipt> {
        if self.registration != registration {
            return Err(unavailable());
        }
        let observation = match (self.state, self.evidence_sha256) {
            (CarrierState::Live, None) => CarrierObservation::Live,
            (CarrierState::Disposed, Some(evidence_sha256)) if evidence_sha256 != [0; 32] => {
                CarrierObservation::Disposed { evidence_sha256 }
            }
            _ => return Err(unavailable()),
        };
        Ok(OriginalCarrierReceipt {
            registration,
            receipt: self.receipt.open()?,
            observation,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InheritedFamilyReply {
    point: InheritedFamilyPoint,
    family: InheritedFamily,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Response {
    authority: CustodyCarrierAuthority,
    part: CustodyResponsePart,
    expires_at: Timestamp,
    frame_sha256: [u8; 32],
    read_proofs_sha256: Option<[u8; 32]>,
    contributors: Vec<([u8; 16], [u8; 32])>,
}

struct Provider {
    client: reqwest::Client,
    memory: Arc<MemoryBudget>,
    endpoint: Url,
    bearer: Zeroizing<String>,
    public_key: [u8; 32],
    authority: CustodyCarrierAuthority,
}

pub fn open(
    endpoint: Url, ca_certificate: Option<&str>, bearer: &str, public_key: [u8; 32],
    authority: CustodyCarrierAuthority, memory: Arc<MemoryBudget>,
) -> Result<Arc<dyn OriginalCarrierObservations>> {
    let mut client = reqwest::Client::builder()
        .https_only(true)
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none());
    if let Some(pem) = ca_certificate {
        if pem.len() > 64 * 1024 {
            return Err(invalid());
        }
        let certs = reqwest::Certificate::from_pem_bundle(pem.as_bytes()).map_err(|_| invalid())?;
        if certs.is_empty() {
            return Err(invalid());
        }
        client = client.tls_certs_only(certs);
    }
    let client = client.build().map_err(|_| invalid())?;
    Ok(Arc::new(Provider { client, memory, endpoint, bearer: Zeroizing::new(bearer.to_owned()), public_key, authority }))
}

impl Provider {
    async fn observe<T: DeserializeOwned>(
        &self,
        observation: Observation,
        cancellation: &CancellationToken,
    ) -> Result<T> {
        let request = serde_json::to_vec(&Request {
            challenge: Uuid::new_v4().simple().to_string(),
            observation,
        })
        .map_err(|_| unavailable())?;
        let _reservation = self.memory.reserve(MAX_RESPONSE * 5)?;
        cancellation
            .run_until_cancelled(async {
                let mut response = self
                    .client
                    .post(self.endpoint.clone())
                    .bearer_auth(self.bearer.as_str())
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(request.clone())
                    .send()
                    .await
                    .map_err(|_| unavailable())?;
                if response.status().as_u16() != 200
                    || response
                        .content_length()
                        .is_some_and(|size| size > MAX_RESPONSE as u64)
                {
                    return Err(unavailable());
                }
                let mut body = Vec::new();
                while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
                    if chunk.len() > MAX_RESPONSE - body.len() {
                        return Err(unavailable());
                    }
                    body.extend_from_slice(&chunk);
                }
                open_response(&self.public_key, &request, &body)
            })
            .await
            .ok_or_else(unavailable)?
    }
}

fn open_response<T: DeserializeOwned>(key: &[u8; 32], request: &[u8], body: &[u8]) -> Result<T> {
    let response: SignedResponse = serde_json::from_slice(body).map_err(|_| unavailable())?;
    let payload = decode_hex(&response.payload_hex).ok_or_else(unavailable)?;
    let signature = fixed_hex(&response.signature_hex).map_err(|_| unavailable())?;
    rtdb_unit_store::crypt::custody_provider::verify_response(key, request, &payload, &signature)?;
    serde_json::from_slice(&payload).map_err(|_| unavailable())
}

#[async_trait::async_trait]
impl OriginalCarrierObservations for Provider {
    async fn closure_survivors(
        &self,
        request: &ClosureSurvivorRequest,
        cancellation: &CancellationToken,
    ) -> Result<Option<ClosureSurvivorAttestation>> {
        if !request.matches_presenter(self.authority) { return Err(unavailable()); }
        self.observe(Observation::ClosureSurvivors { request: request.clone() }, cancellation).await
    }

    async fn fact_close_derivative_retirement_page(
        &self,
        request: &FactDerivativePageRequest,
        cancellation: &CancellationToken,
    ) -> Result<Option<FactDerivativePage>> {
        if !request.matches_presenter(self.authority) {
            return Err(unavailable());
        }
        self.observe(Observation::FactCloseDerivativeRetirementPage { request: request.clone() }, cancellation).await
    }

    async fn epoch_close_derivative_retirement_page(
        &self,
        request: &EpochDerivativePageRequest,
        cancellation: &CancellationToken,
    ) -> Result<Option<EpochDerivativePage>> {
        if !request.matches_presenter(self.authority) || request.close.original != self.authority.database_id {
            return Err(unavailable());
        }
        self.observe(
            Observation::EpochCloseDerivativeRetirementPage { request: request.clone() },
            cancellation,
        ).await
    }

    async fn retired_epoch_close_derivative_retirement_page(
        &self,
        request: &RetiredEpochDerivativePageRequest,
        cancellation: &CancellationToken,
    ) -> Result<Option<EpochDerivativePage>> {
        if !request.matches_presenter(self.authority) {
            return Err(unavailable());
        }
        self.observe(
            Observation::RetiredEpochCloseDerivativeRetirementPage { request: request.clone() },
            cancellation,
        ).await
    }

    async fn predecessor_epoch_inventory(
        &self,
        request: &PredecessorEpochInventoryRequest,
        cancellation: &CancellationToken,
    ) -> Result<Option<PredecessorEpochInventory>> {
        if !request.matches_presenter(self.authority) {
            return Err(unavailable());
        }
        self.observe(Observation::PredecessorEpochInventory { request: request.clone() }, cancellation).await
    }

    async fn predecessor_epoch_derivative_page(
        &self,
        request: &PredecessorEpochDerivativePageRequest,
        cancellation: &CancellationToken,
    ) -> Result<Option<EpochDerivativePage>> {
        if !request.matches_presenter(self.authority) {
            return Err(unavailable());
        }
        self.observe(Observation::PredecessorEpochDerivativePage { request: request.clone() }, cancellation).await
    }

    async fn confirmed_writer(
        &self,
        authority: CustodyCarrierAuthority,
        cancellation: &CancellationToken,
    ) -> Result<OriginalReceipt> {
        if authority != self.authority {
            return Err(unavailable());
        }
        let observed: Writer = self
            .observe(Observation::Writer { authority }, cancellation)
            .await?;
        if observed.authority != authority {
            return Err(unavailable());
        }
        observed.receipt.open()
    }
    async fn registered_carrier(
        &self,
        registration: CustodyReleaseRegistration,
        cancellation: &CancellationToken,
    ) -> Result<OriginalCarrierReceipt> {
        if registration.authority != self.authority {
            return Err(unavailable());
        }
        let observed: Carrier = self
            .observe(Observation::Carrier { registration }, cancellation)
            .await?;
        observed.open(registration)
    }

    async fn inherited_family(
        &self,
        point: &InheritedFamilyPoint,
        family: &InheritedFamily,
        cancellation: &CancellationToken,
    ) -> Result<(InheritedFamilyPoint, InheritedFamily)> {
        if point.authority != self.authority {
            return Err(unavailable());
        }
        let observed: InheritedFamilyReply = self
            .observe(
                Observation::InheritedFamily {
                    point: point.clone(),
                    family: family.clone(),
                },
                cancellation,
            )
            .await?;
        Ok((observed.point, observed.family))
    }

    async fn inherited_disposed_carrier(
        &self,
        authority: CustodyCarrierAuthority,
        registration: CustodyReleaseRegistration,
        cancellation: &CancellationToken,
    ) -> Result<OriginalCarrierReceipt> {
        if authority != self.authority
            || !same_original_installation(authority, registration.authority)
        {
            return Err(unavailable());
        }
        if registration.authority == authority {
            return self.registered_carrier(registration, cancellation).await;
        }
        let observed: Carrier = self
            .observe(
                Observation::InheritedDisposedCarrier {
                    authority,
                    registration,
                },
                cancellation,
            )
            .await?;
        observed.open(registration)
    }
    async fn registered_response(
        &self,
        authority: CustodyCarrierAuthority,
        part: CustodyResponsePart,
        cancellation: &CancellationToken,
    ) -> Result<RegisteredCustodyResponse> {
        if authority != self.authority {
            return Err(unavailable());
        }
        let observed: Response = self
            .observe(Observation::Response { authority, part }, cancellation)
            .await?;
        let count = observed.contributors.len();
        if observed.authority != authority
            || observed.part != part
            || !(1..=512).contains(&count)
            || observed
                .contributors
                .iter()
                .any(|(group, occurrence)| *group == [0; 16] || *occurrence == [0; 32])
        {
            return Err(unavailable());
        }
        let contributors = observed.contributors.into_iter().collect::<BTreeSet<_>>();
        if contributors.len() != count || observed.frame_sha256 == [0; 32] {
            return Err(unavailable());
        }
        Ok(RegisteredCustodyResponse {
            authority,
            part,
            expires_at: observed.expires_at,
            frame_sha256: observed.frame_sha256,
            read_proofs_sha256: observed.read_proofs_sha256,
            contributors,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_custody_response_requires_authentication_before_decode() {
        let response = serde_json::json!({ "payload_hex": "6e756c6c", "signature_hex": "00".repeat(64) });
        let bytes = serde_json::to_vec(&response).unwrap();
        let error = open_response::<serde_json::Value>(&[9; 32], b"challenge", &bytes).unwrap_err();

        assert_eq!(error.code, "rtdb/custody-provider-signature");
    }
}

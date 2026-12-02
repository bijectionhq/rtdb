use std::{collections::BTreeMap, time::Duration};

use futures::{StreamExt, stream::FuturesUnordered};
use parking_lot::Mutex;
use rtdb_directory::{DeploymentRecord, Directory, MemberId};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::control::{self, ControlKey, Request, Response};

const MAX_LOCATORS: usize = 4096;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LocateFundedWriter {
    pub name: String,
    pub installation: Uuid,
    pub funding: [u8; 32],
    pub challenge: Uuid,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FundedWriterEndpoint {
    pub member: MemberId,
    pub directory_epoch: u64,
    pub writer_epoch: u64,
    pub pgwire: String,
    pub flight: Option<String>,
}

impl FundedWriterEndpoint {
    pub(crate) fn confirmation(&self, request: &LocateFundedWriter) -> Vec<u8> {
        let mut bytes = b"rtdb.multi/funded-writer-endpoint/v1\0".to_vec();
        bytes.extend(serde_json::to_vec(&(request, self)).expect("serializable funded endpoint"));
        bytes
    }
}

#[derive(Clone)]
struct Locator {
    installation: Uuid,
    commitment: [u8; 32],
    workers: [(MemberId, String); 2],
}

pub(crate) struct FundedRoute {
    pub(crate) deployment: Uuid,
    pub(crate) commitment: [u8; 32],
    pub(crate) control: String,
    pub(crate) endpoint: FundedWriterEndpoint,
}

#[derive(Default)]
pub(crate) struct FundedRoutes(Mutex<BTreeMap<String, Locator>>);

impl FundedRoutes {
    pub(crate) async fn resolve(
        &self, directory: &dyn Directory, record: &DeploymentRecord, timeout: Duration, control: &ControlKey,
    ) -> Result<Option<FundedRoute>> {
        let installation = record.id.parse().map_err(|_| unavailable())?;
        let placement = match directory.committed_placement(&record.id, record.slot_generation).await {
            Ok(placement) => placement,
            Err(error) if error.code == "rtdb.directory/malformed-request" => return Ok(None),
            Err(error) if matches!(error.category, AnomalyCategory::Unavailable | AnomalyCategory::Busy) => {
                return self.cached(&record.name, Some(installation), timeout, control).await;
            }
            Err(error) => return Err(error),
        };
        let Some((placement, commitment)) = placement.and_then(|placement| placement.funding.map(|commitment| (placement, commitment)))
        else {
            self.0.lock().remove(&record.name);
            return Ok(None);
        };
        let cached = self.0.lock().get(&record.name).filter(|known| known.installation == installation && known.commitment == commitment).cloned();
        let locator = match cached {
            Some(cached) => cached,
            None => {
                let (primary, standby) = tokio::try_join!(directory.member(&placement.pair.primary), directory.member(&placement.pair.backup))?;
                let worker = |observed: Option<rtdb_directory::MemberRecord>| {
                    let worker = observed.ok_or_else(unavailable)?;
                    let endpoint = worker.control_address.ok_or_else(unavailable)?;
                    Ok::<_, Anomaly>((worker.id, endpoint))
                };
                let locator = Locator { installation, commitment, workers: [worker(primary)?, worker(standby)?] };
                let mut locators = self.0.lock();
                if locators.len() >= MAX_LOCATORS && !locators.contains_key(&record.name) {
                    locators.pop_first();
                }
                locators.insert(record.name.clone(), locator.clone());
                locator
            }
        };
        Self::locate(&record.name, &locator, timeout, control).await.map(Some)
    }

    pub(crate) async fn cached(
        &self, name: &str, installation: Option<Uuid>, timeout: Duration, control: &ControlKey,
    ) -> Result<Option<FundedRoute>> {
        let known = self.0.lock().get(name)
            .filter(|known| installation.is_none_or(|installation| installation == known.installation)).cloned();
        match known {
            Some(known) => Self::locate(name, &known, timeout, control).await.map(Some),
            None => Ok(None),
        }
    }

    pub(crate) async fn retry_cached(
        &self, name: &str, installation: Option<Uuid>, timeout: Duration, control: &ControlKey,
    ) -> Option<FundedRoute> {
        tokio::time::timeout(timeout.min(Duration::from_secs(2)), async {
            loop {
                match self.cached(name, installation, timeout, control).await {
                    Ok(result) => return result,
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        }).await.ok().flatten()
    }

    async fn locate(name: &str, locator: &Locator, timeout: Duration, key: &ControlKey) -> Result<FundedRoute> {
        let mut attempts = FuturesUnordered::new();
        for (member, control) in &locator.workers {
            attempts.push(Self::verify_endpoint(name, locator.installation, locator.commitment, member, control, timeout, key));
        }
        while let Some(answer) = attempts.next().await {
            if let Ok(route) = answer { return Ok(route); }
        }
        Err(unavailable())
    }

    pub(crate) async fn verify_endpoint(
        name: &str, installation: Uuid, commitment: [u8; 32], member: &MemberId, control: &str, timeout: Duration, key: &ControlKey,
    ) -> Result<FundedRoute> {
        let request = LocateFundedWriter { name: name.into(), installation, funding: commitment, challenge: Uuid::new_v4() };
        match control::call(control, &Request::LocateFundedWriter(request.clone()), timeout, key).await? {
            Response::FundedWriterEndpoint { endpoint, proof } if endpoint.member == *member
                && endpoint.directory_epoch > 0 && endpoint.writer_epoch > 0
                && key.0.verify_route(&endpoint.confirmation(&request), &proof) =>
                Ok(FundedRoute { deployment: installation, commitment, control: control.into(), endpoint }),
            _ => Err(unavailable()),
        }
    }
}

fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/funded-writer-unavailable", "The funded application group has no reachable writer")
}

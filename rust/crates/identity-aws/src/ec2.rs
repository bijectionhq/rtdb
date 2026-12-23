//! EC2's placement is the authority for a keeper's IMDS zone claim.

use std::{num::NonZeroUsize, sync::Arc};

use aws_credential_types::provider::SharedCredentialsProvider;
use logkeeper_contract::effects::WallClock;
use rtdb_outbound::{HttpClient, Infrastructure, NonZeroTimeout};
use rtdb_value::{error::Result};
use rtdb_domain::{cell_account::AccountId, names::AvailabilityZoneId};

use crate::{errors::KEEPER_PLACEMENT, issuance::{KeeperPlacement, instance_id}, signed_post, signing_time, unavailable};

/// A passive DescribeInstances client for the issuer's home account and region.
pub struct Ec2KeeperPlacement {
    http: HttpClient<Infrastructure>,
    credentials: SharedCredentialsProvider,
    region: String,
    account: AccountId,
    endpoint: String,
    wall: Arc<dyn WallClock>,
}

impl Ec2KeeperPlacement {
    pub fn new(
        http: HttpClient<Infrastructure>, credentials: SharedCredentialsProvider,
        region: String, account: AccountId, endpoint: String, wall: Arc<dyn WallClock>,
    ) -> Self {
        Self { http, credentials, region, account, endpoint, wall }
    }
}

#[async_trait::async_trait]
impl KeeperPlacement for Ec2KeeperPlacement {
    async fn zone(&self, instance: &str) -> Result<Option<AvailabilityZoneId>> {
        let instance = instance_id(instance)?;
        let now = signing_time(self.wall.as_ref(), KEEPER_PLACEMENT)?;
        let body = format!("Action=DescribeInstances&Version=2016-11-15&InstanceId.1={instance}");
        let request = signed_post(&self.credentials, &self.region, "ec2", &self.endpoint,
            "application/x-www-form-urlencoded", now, body.as_bytes()).await?
            .body(body.into_bytes().into()).map_err(|error| unavailable(KEEPER_PLACEMENT, error))?;
        let response = self.http.stream(request, NonZeroTimeout::from_secs(4)?, const { NonZeroUsize::new(1 << 16).unwrap() })
            .await.map_err(|error| unavailable(KEEPER_PLACEMENT, error))?;
        if !response.status().is_success() {
            return Err(unavailable(KEEPER_PLACEMENT, response.status()));
        }
        let bytes = response.bytes().await.map_err(|error| unavailable(KEEPER_PLACEMENT, error))?;
        placed_zone(bytes.as_ref(), self.account.as_str(), instance)
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct DescribeInstances {
    reservation_set: Items<Reservation>,
}

#[derive(serde::Deserialize)]
#[serde(bound(deserialize = "T: serde::Deserialize<'de>"))]
struct Items<T> {
    #[serde(rename = "item", default)]
    values: Vec<T>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Reservation {
    owner_id: String,
    instances_set: Items<Instance>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Instance {
    instance_id: String,
    placement: Placement,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Placement {
    availability_zone_id: Option<String>,
}

fn placed_zone(response: &[u8], account: &str, instance: &str) -> Result<Option<AvailabilityZoneId>> {
    let response: DescribeInstances = quick_xml::de::from_reader(response)
        .map_err(|error| unavailable(KEEPER_PLACEMENT, error))?;
    let [reservation] = response.reservation_set.values.as_slice() else { return Ok(None); };
    let [observed] = reservation.instances_set.values.as_slice() else { return Ok(None); };
    if reservation.owner_id != account || observed.instance_id != instance {
        return Ok(None);
    }
    Ok(observed.placement.availability_zone_id.as_deref().and_then(AvailabilityZoneId::parse))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ec2_placement_refuses_an_invalid_instance_id_before_sending() {
        let network = Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let http = HttpClient::new(
            Infrastructure::new(network, vec![], None).unwrap(),
            rtdb_budget::memory::MemoryBudget::new(1 << 20),
        );
        let credentials = SharedCredentialsProvider::new(
            aws_credential_types::Credentials::new("access", "secret", None, None, "test"),
        );
        let placement = Ec2KeeperPlacement::new(
            http, credentials, "eu-west-1".into(), AccountId::parse("123456789012").unwrap(),
            "https://ec2.eu-west-1.amazonaws.com".into(), rtdb_effects::system::wall(),
        );
        let error = placement.zone("i-0123456789ABCDEF0").await.unwrap_err();
        assert_eq!(error.code, rtdb_identity::errors::ISSUANCE_REFUSED);
    }

    #[test]
    fn describe_instances_binds_the_zone_id_to_the_exact_account_and_instance() {
        let response = br#"<DescribeInstancesResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">
          <reservationSet><item><ownerId>123456789012</ownerId><instancesSet><item>
            <instanceId>i-0123456789abcdef0</instanceId>
            <placement><availabilityZone>eu-west-1b</availabilityZone><availabilityZoneId>euw1-az1</availabilityZoneId></placement>
          </item></instancesSet></item></reservationSet>
        </DescribeInstancesResponse>"#;
        let zone = placed_zone(response, "123456789012", "i-0123456789abcdef0").unwrap().unwrap();
        assert_eq!(zone.as_str(), "euw1-az1");
        assert_eq!(placed_zone(response, "123456789013", "i-0123456789abcdef0").unwrap(), None);
        assert_eq!(placed_zone(response, "123456789012", "i-0123456789abcdef1").unwrap(), None);

        let name_only = String::from_utf8_lossy(response).replace("<availabilityZoneId>euw1-az1</availabilityZoneId>", "");
        assert_eq!(placed_zone(name_only.as_bytes(), "123456789012", "i-0123456789abcdef0").unwrap(), None);
    }
}

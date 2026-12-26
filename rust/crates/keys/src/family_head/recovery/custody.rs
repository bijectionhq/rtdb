//! The production [`RecoveryCustody`]: one create-only medium in each region of the Cell's pair.
//!
//! A shipment is registered in both regions before any object is copied, as one create-only record per certificate
//! locator holding the exact certificate body, so an exact retry reopens the same registration and any other body for
//! that locator refuses. Objects are created once under their locator; the shipping protocol settles every create by
//! reading the stored seal back in that region and opening it under that region's generation.

use async_trait::async_trait;
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

use super::{
    Bucket, CertificateBody, RecoveryCustody, RegisteredDestination, canonical, fault,
    family_state::RegionalMedium,
    witness::authority_step::{Custody, custody_medium, same_name},
};

pub(super) const REGISTRATION_PREFIX: &str = "custody/v1/";
const REGISTRATION: &[u8] = b"rtdb.recovery-shipment-registration/v2\0";

pub struct RegionalCustody {
    /// Strictly ordered by region.
    media: [RegionalMedium; 2],
}

impl RegionalCustody {
    pub fn new(first: RegionalMedium, second: RegionalMedium) -> Result<Self> {
        let mut media = [first, second];
        media.sort_by(|left, right| left.region().cmp(right.region()));
        if same_name(media[0].region().as_bytes(), media[1].region().as_bytes()) {
            return Err(fault("Recovery custody needs one medium in each of two regions"));
        }
        Ok(Self { media })
    }

    fn medium(&self, bucket: &Bucket, region: &str) -> Result<&RegionalMedium> {
        let [first, second] = &bucket.regional_keys;
        let [left, right] = &self.media;
        match custody_medium(
            region.as_bytes(), first.region.as_bytes(), second.region.as_bytes(),
            (left.region().as_bytes(), left), (right.region().as_bytes(), right),
        ) {
            Custody::OutsidePair => Err(fault("Recovery custody names a region outside the bucket's pair")),
            Custody::Missing => Err(fault("Recovery custody holds no medium in the bucket's region")),
            Custody::Found(medium) => Ok(medium),
        }
    }

    pub(super) fn registration_key(locator: &str) -> String {
        let digest: [u8; 32] = Sha256::digest(locator.as_bytes()).into();
        format!("{REGISTRATION_PREFIX}{}", rtdb_value::ordered_hex::hex_bytes(&digest))
    }
}

pub(super) fn registration(body: &CertificateBody, locator: &str) -> Result<Vec<u8>> {
    canonical(REGISTRATION, &(body, locator))
}

pub(super) fn open_registration(key: &str, bytes: &[u8]) -> Result<(String, CertificateBody)> {
    let invalid = || fault("A recovery registration does not open at its exact custody key");
    let (body, locator): (CertificateBody, String) =
        serde_json::from_slice(bytes.strip_prefix(REGISTRATION).ok_or_else(invalid)?).map_err(|_| invalid())?;
    if !same_name(RegionalCustody::registration_key(&locator).as_bytes(), key.as_bytes())
        || !same_name(&registration(&body, &locator)?, bytes)
    {
        return Err(invalid());
    }
    Ok((locator, body))
}

#[async_trait]
impl RecoveryCustody for RegionalCustody {
    async fn register_shipment(&self, body: &CertificateBody, certificate_locator: &str) -> Result<()> {
        let record = registration(body, certificate_locator)?;
        let key = Self::registration_key(certificate_locator);
        for regional in &body.bucket.regional_keys {
            self.medium(&body.bucket, &regional.region)?.create_exact(&key, &record).await?;
        }
        Ok(())
    }

    async fn create(&self, destination: RegisteredDestination<'_>, sealed: &[u8]) -> Result<()> {
        self.medium(destination.bucket(), destination.region())?.create(destination.locator(), sealed).await
    }

    async fn read_sealed(&self, bucket: &Bucket, region: &str, locator: &str) -> Result<Vec<u8>> {
        self.medium(bucket, region)?.require(locator).await
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU64, sync::Arc};

    use keyhome::MemoryKeyBucket;
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    use super::*;
    use crate::family_head::{HeadIdentity, recovery::{Generation, Object, RegionalKey}};

    fn custody() -> RegionalCustody {
        let medium = |region: &str| RegionalMedium::new(region.into(), Arc::new(MemoryKeyBucket::new(region))).unwrap();
        RegionalCustody::new(medium("west"), medium("east")).unwrap()
    }

    fn body(through: u64) -> CertificateBody {
        let database = Uuid::from_u128(1);
        CertificateBody {
            open_erase: None,
            held_rows: crate::family_head::recovery::HeldRows::NotKnown,
            bucket: Bucket {
                domain: "domain".into(), database, founder: Uuid::from_u128(2), class: "standard".into(),
                epoch: NonZeroU64::MIN, start: Timestamp(0), expires_at: Timestamp(40),
                regional_keys: [("east", 1), ("west", 2)].map(|(region, number)| RegionalKey {
                    region: region.into(), generation: Generation { database, number },
                }),
                escrow: Generation { database, number: 3 },
            },
            writer_epoch: NonZeroU64::MIN,
            through,
            through_version: through,
            through_time: Timestamp(5),
            bucket_time: Timestamp(5),
            base: Object::describe("p/c/1/base".into(), through, through, b"base").unwrap(),
            suffix: vec![],
            certified: HeadIdentity { revision: 1, digest: [1; 32] },
        }
    }

    #[test]
    fn only_a_partner_can_confirm_a_locator_and_only_with_the_same_certificate() {
        use crate::family_head::recovery::ReplicaSettlement;

        let entry = |through| (String::from("p/c/1/certificate"), body(through));
        let first = ReplicaSettlement::merge_region(Default::default(), vec![entry(7)]).unwrap();
        let confirmed = ReplicaSettlement::merge_region(first.clone(), vec![entry(7)]).unwrap();
        assert_eq!(confirmed, first);
        assert!(ReplicaSettlement::merge_region(first.clone(), vec![entry(8)]).is_err());
        assert!(ReplicaSettlement::merge_region(first, vec![entry(7), entry(7)]).is_err());
        assert!(ReplicaSettlement::merge_region(Default::default(), vec![entry(7), entry(7)]).is_err());
    }

    #[test]
    fn custody_joins_the_signed_and_local_pairs_by_region() {
        let custody = custody();
        let mut bucket = body(7).bucket;
        bucket.regional_keys.swap(0, 1);
        assert_eq!(custody.medium(&bucket, "west").unwrap().region(), "west");
        assert_eq!(custody.medium(&bucket, "east").unwrap().region(), "east");
        bucket.regional_keys[0].region = "north".into();
        assert!(custody.medium(&bucket, "west").is_err());
        assert!(custody.medium(&bucket, "north").is_err());
        assert!(custody.medium(&bucket, "east").is_ok());
    }

    #[tokio::test]
    async fn one_registration_survives_without_a_certificate_and_cannot_move_to_another_key() {
        use crate::family_head::{FamilyMaterial, recovery::family_state::RegionalFamilyMaterial};

        let custody = custody();
        let locator = "p/c/1/certificate";
        let record = registration(&body(7), locator).unwrap();
        let east = &custody.media[0];
        let first = RegionalFamilyMaterial::new(east.clone());
        let partner = RegionalFamilyMaterial::new(custody.media[1].clone());
        east.create_exact(&RegionalCustody::registration_key(locator), &record).await.unwrap();
        assert_eq!(first.registered_shipments().await.unwrap(), [(locator.to_owned(), body(7))]);
        assert!(partner.registered_shipments().await.unwrap().is_empty());
        custody.register_shipment(&body(7), locator).await.unwrap();
        custody.register_shipment(&body(7), locator).await.unwrap();
        assert!(custody.register_shipment(&body(8), locator).await.is_err());
        assert_eq!(first.registered_shipments().await.unwrap(), [(locator.to_owned(), body(7))]);
        assert_eq!(partner.registered_shipments().await.unwrap(), [(locator.to_owned(), body(7))]);
        east.create_exact(&RegionalCustody::registration_key("p/c/2/certificate"), &record).await.unwrap();
        assert!(first.registered_shipments().await.is_err());
    }

    #[tokio::test]
    async fn a_registration_is_exact_in_both_regions_and_objects_are_create_only_per_region() {
        let custody = custody();
        custody.register_shipment(&body(7), "p/c/1/certificate").await.unwrap();
        custody.register_shipment(&body(7), "p/c/1/certificate").await.unwrap();
        assert!(custody.register_shipment(&body(8), "p/c/1/certificate").await.is_err(),
            "another body for a registered locator is refused");

        let bucket = body(7).bucket;
        let destination = |index: usize| RegisteredDestination {
            bucket: &bucket, regional: &bucket.regional_keys[index], locator: "p/c/1/base",
        };
        custody.create(destination(0), b"east seal").await.unwrap();
        assert!(custody.create(destination(0), b"other seal").await.is_err());
        custody.create(destination(1), b"west seal").await.unwrap();
        assert_eq!(custody.read_sealed(&bucket, "east", "p/c/1/base").await.unwrap(), b"east seal");
        assert_eq!(custody.read_sealed(&bucket, "west", "p/c/1/base").await.unwrap(), b"west seal");
        assert!(custody.read_sealed(&bucket, "east", "p/c/1/absent").await.is_err());
        assert!(custody.read_sealed(&bucket, "north", "p/c/1/base").await.is_err());
    }
}

use super::{NodeSubject, SubjectCodec, UrnSubjectCodec};
use rtdb_value::{error::Result, names::{AvailabilityZoneId, DomainName}};

pub const KEEPERS_POOL: &str = "keepers";
pub const DOMAIN_SAN_PREFIX: &str = "urn:logkeeper:domain:";
pub const ZONE_SAN_PREFIX: &str = "urn:logkeeper:zone:";
const CODEC: UrnSubjectCodec = UrnSubjectCodec::new("urn:logkeeper:");

pub struct LogkeeperSubjectCodec;

/// A read follower's role name, which RTDB issues and keepers ignore (Logkeeper names no role): to a keeper a follower
/// is an ordinary caller of its pool.
const FOLLOWER_ROLE: &str = "urn:rtdb:role:follower";
const CODEC_FOLLOWER_ROLE: &str = "urn:logkeeper:role:follower";

impl SubjectCodec for LogkeeperSubjectCodec {
    fn encode(&self, subject: &NodeSubject) -> Vec<String> {
        let mut names = CODEC.encode(subject);
        if let Some(role) = names.iter_mut().find(|name| name.as_str() == CODEC_FOLLOWER_ROLE) {
            *role = FOLLOWER_ROLE.into();
        }
        names
    }

    /// RTDB reads the node subject and validates the separate Logkeeper domain and zone SANs.
    fn decode<'a>(&self, names: &mut dyn Iterator<Item = &'a str>) -> Result<NodeSubject> {
        let mut domains = Vec::new();
        let mut zones = Vec::new();
        let mut retired_follower = false;
        let subject = CODEC.decode(&mut names.filter(|name| {
            if let Some(domain) = name.strip_prefix(DOMAIN_SAN_PREFIX) {
                domains.push(domain);
                return false;
            }
            if let Some(zone) = name.strip_prefix(ZONE_SAN_PREFIX) {
                zones.push(zone);
                return false;
            }
            retired_follower |= *name == CODEC_FOLLOWER_ROLE;
            !name.starts_with("urn:logkeeper:role:")
        }).map(|name| if name == FOLLOWER_ROLE { CODEC_FOLLOWER_ROLE } else { name }))?;
        if retired_follower {
            return Err(super::invalid("The follower certificate uses the retired role URI"));
        }
        match (subject.scope.pool() == KEEPERS_POOL, zones.as_slice()) {
            (true, [zone]) if AvailabilityZoneId::parse(zone).is_some() => {}
            (false, []) => {}
            _ => return Err(super::invalid("Only keeper certificates carry exactly one AWS Availability Zone ID")),
        }
        match domains.as_slice() {
            [] => Ok(subject),
            [domain] if subject.scope.is_data() => {
                DomainName::try_from((*domain).to_owned()).map_err(|_| super::invalid("The certificate names an invalid storage domain"))?;
                Ok(subject)
            }
            _ => Err(super::invalid("The certificate repeats a storage domain or names one for a reserved pool")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::subject::PoolAddress;
    use rtdb_value::names::NodeId;
    use uuid::Uuid;

    #[test]
    fn logkeeper_subjects_keep_the_transport_names_and_ignore_retired_role_names() {
        let subject = NodeSubject::member(NodeId::new(Uuid::from_u128(1)).unwrap(), PoolAddress::new("cell-a", "pool-a").unwrap());
        let mut names = LogkeeperSubjectCodec.encode(&subject);
        assert!(names.iter().all(|name| name.starts_with("urn:logkeeper:")));
        names.extend(["urn:logkeeper:role:worker".into(), "urn:logkeeper:role:keeper".into()]);
        assert_eq!(LogkeeperSubjectCodec.decode(&mut names.iter().map(String::as_str)).unwrap(), subject);
        assert!(UrnSubjectCodec::rtdb().decode(&mut names.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn a_follower_is_named_in_the_logkeeper_namespace_and_read_back_as_one() {
        let node = NodeId::new(Uuid::from_u128(1)).unwrap();
        let follower = NodeSubject::follower(node, PoolAddress::new("cell-a", "pool-a").unwrap()).unwrap();
        let mut names = LogkeeperSubjectCodec.encode(&follower);
        assert!(names.contains(&FOLLOWER_ROLE.to_owned()));
        names.push("urn:logkeeper:role:worker".into());
        assert_eq!(LogkeeperSubjectCodec.decode(&mut names.iter().map(String::as_str)).unwrap(), follower);
        names.retain(|name| name != FOLLOWER_ROLE);
        names.push(CODEC_FOLLOWER_ROLE.into());
        assert!(LogkeeperSubjectCodec.decode(&mut names.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn a_logkeeper_domain_san_is_read_only_on_a_data_pool_subject() {
        let node = NodeId::new(Uuid::from_u128(1)).unwrap();
        for (pool, valid) in [("orders", true), ("control", false), ("ingress", false), (KEEPERS_POOL, false)] {
            let subject = NodeSubject::member(node, PoolAddress::new("cell-a", pool).unwrap());
            let mut names = LogkeeperSubjectCodec.encode(&subject);
            if pool == KEEPERS_POOL {
                names.push(format!("{ZONE_SAN_PREFIX}euw1-az1"));
            }
            names.push(format!("{DOMAIN_SAN_PREFIX}blue"));
            let decoded = LogkeeperSubjectCodec.decode(&mut names.iter().map(String::as_str));
            if valid {
                assert_eq!(decoded.unwrap(), subject);
            } else {
                assert!(decoded.is_err(), "{pool}");
            }
        }
        let subject = NodeSubject::member(node, PoolAddress::new("cell-a", "orders").unwrap());
        let mut names = LogkeeperSubjectCodec.encode(&subject);
        names.push(format!("{DOMAIN_SAN_PREFIX}invalid/domain"));
        assert!(LogkeeperSubjectCodec.decode(&mut names.iter().map(String::as_str)).is_err());
        names.pop();
        names.extend([format!("{DOMAIN_SAN_PREFIX}blue"), format!("{DOMAIN_SAN_PREFIX}green")]);
        assert!(LogkeeperSubjectCodec.decode(&mut names.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn exactly_one_zone_id_is_valid_for_a_keeper_and_none_for_other_pools() {
        let node = NodeId::new(Uuid::from_u128(1)).unwrap();
        let one = "urn:logkeeper:zone:euw1-az1";
        for (pool, zones, valid) in [
            (KEEPERS_POOL, &[][..], false),
            (KEEPERS_POOL, &[one][..], true),
            (KEEPERS_POOL, &[one, one][..], false),
            (KEEPERS_POOL, &["urn:logkeeper:zone:eu-west-1a"][..], false),
            ("orders", &[one][..], false),
            ("control", &[one][..], false),
            ("ingress", &[one][..], false),
        ] {
            let subject = NodeSubject::member(node, PoolAddress::new("cell-a", pool).unwrap());
            let mut names = LogkeeperSubjectCodec.encode(&subject);
            names.extend(zones.iter().map(|name| (*name).to_owned()));
            assert_eq!(LogkeeperSubjectCodec.decode(&mut names.iter().map(String::as_str)).is_ok(), valid);
        }
    }
}

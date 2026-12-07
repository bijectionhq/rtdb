use rtdb_identity::{NodeSubject, SubjectCodec, UrnSubjectCodec};
use rtdb_value::error::Result;

pub const KEEPERS_POOL: &str = "keepers";
const CODEC: UrnSubjectCodec = UrnSubjectCodec::new("urn:logkeeper:");

pub struct LogkeeperSubjectCodec;

impl SubjectCodec for LogkeeperSubjectCodec {
    fn encode(&self, subject: &NodeSubject) -> [String; 3] {
        CODEC.encode(subject)
    }

    fn decode<'a>(&self, names: &mut dyn Iterator<Item = &'a str>) -> Result<NodeSubject> {
        CODEC.decode(&mut names.filter(|name| !name.starts_with("urn:logkeeper:role:")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_identity::PoolAddress;
    use rtdb_value::names::NodeId;
    use uuid::Uuid;

    #[test]
    fn logkeeper_subjects_keep_the_transport_names_and_ignore_retired_role_names() {
        let subject = NodeSubject { node: NodeId::new(Uuid::from_u128(1)).unwrap(), scope: PoolAddress::new("cell-a", "pool-a").unwrap() };
        let mut names = LogkeeperSubjectCodec.encode(&subject).to_vec();
        assert!(names.iter().all(|name| name.starts_with("urn:logkeeper:")));
        names.extend(["urn:logkeeper:role:worker".into(), "urn:logkeeper:role:keeper".into()]);
        assert_eq!(LogkeeperSubjectCodec.decode(&mut names.iter().map(String::as_str)).unwrap(), subject);
        assert!(UrnSubjectCodec::rtdb().decode(&mut names.iter().map(String::as_str)).is_err());
    }
}

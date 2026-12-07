use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const MAX_CENSUS_ENTRIES: usize = 64;
pub const COUNTER_FIELD: &str = "n";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CensusGroup {
    pub name: String,
    pub prefix: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CensusCounter {
    pub name: String,
    pub table: TableRef,
    pub key: Vec<u8>,
    pub field: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Declaration")]
pub struct CensusRegister {
    version: u32,
    groups: Vec<CensusGroup>,
    counters: Vec<CensusCounter>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Declaration {
    version: u32,
    groups: Vec<CensusGroup>,
    counters: Vec<CensusCounter>,
}

impl TryFrom<Declaration> for CensusRegister {
    type Error = Anomaly;

    fn try_from(declaration: Declaration) -> Result<Self> {
        Self::with_counters(declaration.version, declaration.groups, declaration.counters)
    }
}

impl CensusRegister {
    pub fn new(version: u32, groups: Vec<CensusGroup>) -> Result<Self> {
        Self::with_counters(version, groups, Vec::new())
    }

    pub fn with_counters(version: u32, mut groups: Vec<CensusGroup>, mut counters: Vec<CensusCounter>) -> Result<Self> {
        if version == 0 || groups.len().saturating_add(counters.len()) > MAX_CENSUS_ENTRIES {
            return Err(invalid("A census register requires a positive version and at most 64 entries"));
        }
        groups.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        counters.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        let mut names = std::collections::BTreeSet::new();
        if groups.iter().map(|group| &group.name).chain(counters.iter().map(|counter| &counter.name))
            .any(|name| name.is_empty() || !names.insert(name))
        {
            return Err(invalid("Census entry names must be nonempty and unique"));
        }
        if counters.iter().any(|counter| {
            counter.field != COUNTER_FIELD || counter.table.schema.is_empty() || counter.table.table.is_empty()
        }) {
            return Err(invalid("A census counter must name a table and its BoundedAdd field"));
        }
        let mut prefixes: Vec<&[u8]> = groups.iter().map(|group| group.prefix.as_slice()).collect();
        prefixes.sort_unstable();
        if prefixes.windows(2).any(|pair| pair[1].starts_with(pair[0])) {
            return Err(invalid("Census group prefixes must be disjoint"));
        }
        Ok(Self { version, groups, counters })
    }

    pub fn ungrouped() -> Self { Self { version: 1, groups: Vec::new(), counters: Vec::new() } }

    pub fn version(&self) -> u32 { self.version }

    pub fn groups(&self) -> &[CensusGroup] { &self.groups }

    pub fn counters(&self) -> &[CensusCounter] { &self.counters }

    pub fn digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"rtdb/census-register/v1\0");
        hash.update(self.version.to_be_bytes());
        hash.update((self.groups.len() as u64).to_be_bytes());
        for group in &self.groups {
            for bytes in [group.name.as_bytes(), group.prefix.as_slice()] {
                hash.update((bytes.len() as u64).to_be_bytes());
                hash.update(bytes);
            }
        }
        if !self.counters.is_empty() {
            hash.update(b"rtdb/census-counters/v1\0");
            hash.update((self.counters.len() as u64).to_be_bytes());
            for counter in &self.counters {
                for bytes in [counter.name.as_bytes(), counter.table.schema.as_bytes(), counter.table.table.as_bytes(),
                    counter.key.as_slice(), counter.field.as_bytes()]
                {
                    hash.update((bytes.len() as u64).to_be_bytes());
                    hash.update(bytes);
                }
            }
        }
        hash.finalize().into()
    }
}

fn invalid(message: &str) -> Anomaly { Anomaly::incorrect("rtdb.census/register", message) }

#[cfg(test)]
mod tests {
    use super::*;

    fn group(name: &str, prefix: &[u8]) -> CensusGroup {
        CensusGroup { name: name.into(), prefix: prefix.to_vec() }
    }

    #[test]
    fn census_register_canonicalizes_order_and_binds_the_version_and_prefixes() {
        let groups = vec![group("rows", b"x"), group("search", b"y")];
        let register = CensusRegister::new(1, groups.clone()).unwrap();
        assert_eq!(register, CensusRegister::new(1, groups.iter().rev().cloned().collect()).unwrap());
        assert_eq!(register.digest(), [
            0xda, 0x62, 0xf3, 0xd1, 0xf9, 0xc9, 0x32, 0x97, 0x85, 0xeb, 0x22, 0xe2, 0x85, 0xea, 0x6b, 0x70,
            0x41, 0x9e, 0xa3, 0xe5, 0xe3, 0xd5, 0x90, 0xbf, 0x52, 0xac, 0x84, 0x6a, 0x93, 0x01, 0x36, 0x09,
        ]);
        assert!(register.digest() != CensusRegister::new(2, groups).unwrap().digest());
        assert!(register.digest() != CensusRegister::new(1, vec![group("rows", b"z"), group("search", b"y")]).unwrap().digest());
    }

    #[test]
    fn census_counters_share_the_entry_limit_and_the_digest_binds_their_address() {
        let counter = CensusCounter {
            name: "balance".into(), table: TableRef::new("public", "accounts"),
            key: b"a".to_vec(), field: COUNTER_FIELD.into(),
        };
        let groups: Vec<_> = (0..63).map(|id| group(&id.to_string(), &[id])).collect();
        let register = CensusRegister::with_counters(1, groups.clone(), vec![counter.clone()]).unwrap();
        let amended = CensusRegister::with_counters(1, groups.clone(), vec![CensusCounter {
            key: b"b".to_vec(), ..counter.clone()
        }]).unwrap();
        assert_ne!(register.digest(), amended.digest());
        assert_ne!(register.digest(), CensusRegister::new(1, groups.clone()).unwrap().digest());
        assert!(CensusRegister::with_counters(1, groups, vec![counter.clone(), CensusCounter {
            name: "other".into(), ..counter
        }]).is_err());
    }

    #[test]
    fn census_register_refuses_overlaps_and_duplicate_names_on_admission_and_decode() {
        for groups in [
            vec![group("a", b"x"), group("b", b"xy")],
            vec![group("a", b"x"), group("b", b"x")],
            vec![group("a", b"x"), group("a", b"y")],
            vec![group("", b"x")],
            (0..=64).map(|id| group(&id.to_string(), &[id])).collect(),
        ] {
            assert!(CensusRegister::new(1, groups.clone()).is_err());
            assert!(serde_json::from_value::<CensusRegister>(serde_json::json!({ "version": 1, "groups": groups, "counters": [] })).is_err());
        }
        assert!(CensusRegister::new(0, Vec::new()).is_err());
        assert!(CensusRegister::new(1, vec![group("all", b"")]).is_ok());
    }
}

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const MAX_CENSUS_GROUPS: usize = 64;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CensusGroup {
    pub name: String,
    pub prefix: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Declaration")]
pub struct CensusRegister {
    version: u32,
    groups: Vec<CensusGroup>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Declaration {
    version: u32,
    groups: Vec<CensusGroup>,
}

impl TryFrom<Declaration> for CensusRegister {
    type Error = Anomaly;

    fn try_from(declaration: Declaration) -> Result<Self> {
        Self::new(declaration.version, declaration.groups)
    }
}

impl CensusRegister {
    pub fn new(version: u32, mut groups: Vec<CensusGroup>) -> Result<Self> {
        if version == 0 || groups.len() > MAX_CENSUS_GROUPS {
            return Err(invalid("A census register requires a positive version and at most 64 groups"));
        }
        groups.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        if groups.first().is_some_and(|group| group.name.is_empty())
            || groups.windows(2).any(|pair| pair[0].name == pair[1].name)
        {
            return Err(invalid("Census group names must be nonempty and unique"));
        }
        let mut prefixes: Vec<&[u8]> = groups.iter().map(|group| group.prefix.as_slice()).collect();
        prefixes.sort_unstable();
        if prefixes.windows(2).any(|pair| pair[1].starts_with(pair[0])) {
            return Err(invalid("Census group prefixes must be disjoint"));
        }
        Ok(Self { version, groups })
    }

    pub fn ungrouped() -> Self { Self { version: 1, groups: Vec::new() } }

    pub fn version(&self) -> u32 { self.version }

    pub fn groups(&self) -> &[CensusGroup] { &self.groups }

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
    fn census_register_refuses_overlaps_and_duplicate_names_on_admission_and_decode() {
        for groups in [
            vec![group("a", b"x"), group("b", b"xy")],
            vec![group("a", b"x"), group("b", b"x")],
            vec![group("a", b"x"), group("a", b"y")],
            vec![group("", b"x")],
            (0..=64).map(|id| group(&id.to_string(), &[id])).collect(),
        ] {
            assert!(CensusRegister::new(1, groups.clone()).is_err());
            assert!(serde_json::from_value::<CensusRegister>(serde_json::json!({ "version": 1, "groups": groups })).is_err());
        }
        assert!(CensusRegister::new(0, Vec::new()).is_err());
        assert!(CensusRegister::new(1, vec![group("all", b"")]).is_ok());
    }
}

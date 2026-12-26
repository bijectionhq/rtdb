#[path = "census_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod census_step;
use census_step as step;

use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use rtdb_value::place::{Selector, split_key};

pub const MAX_CENSUS_ENTRIES: usize = 64;
pub const MAX_CENSUS_NAME_BYTES: usize = 64;
pub const COUNTER_FIELD: &str = "n";

/// Whether `name` has the form of a fixed name: 1 to 64 bytes of lowercase ASCII letters, digits, `_` and `-`. That keeps out
/// free text, addresses and long values. It does not tell a constant from an identifier of the same form.
fn is_fixed_name(name: &str) -> bool {
    step::name_length(name.len(), MAX_CENSUS_NAME_BYTES) && name.bytes().all(step::name_byte)
}

/// The rows of one table at the places a selector admits.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CensusGroup {
    /// A fixed name the caller chose. It must carry no row data: it stays in the history of every kept root, logs and alerts
    /// print it, and no erase finds it. Only its form is checked: up to 64 lowercase ASCII letters, digits, `_` and `-`. An
    /// identifier of a person can have that form, so the caller still answers for what it says.
    pub name: String,
    pub table: TableRef,
    pub selector: Selector,
}

impl CensusGroup {
    /// Whether the row of `table` at storage key `key` ([`rtdb_value::place::row_key`]) is in this group.
    pub fn admits(&self, table: &TableRef, key: &[u8]) -> bool {
        self.table == *table && split_key(key).is_some_and(|(place, _)| self.selector.admits(place))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CensusCounter {
    /// A fixed name with no row data, as for [`CensusGroup::name`].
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

fn check_names(groups: &[CensusGroup], counters: &[CensusCounter]) -> Result<()> {
    let mut names = std::collections::BTreeSet::new();
    if groups.iter().map(|group| &group.name).chain(counters.iter().map(|counter| &counter.name))
        .any(|name| !is_fixed_name(name) || !names.insert(name))
    {
        return Err(invalid("Census entry names must be unique, and 1 to 64 lowercase ASCII letters, digits, '_' or '-'"));
    }
    Ok(())
}

fn check_tables(groups: &[CensusGroup], counters: &[CensusCounter]) -> Result<()> {
    if counters.iter().any(|counter| {
        !step::valid_counter(counter.field == COUNTER_FIELD, step::names_table(counter.table.schema.len(), counter.table.table.len()))
    }) {
        return Err(invalid("A census counter must name a table and its BoundedAdd field"));
    }
    for group in groups {
        if !step::names_table(group.table.schema.len(), group.table.table.len()) {
            return Err(invalid("A census group must name a table"));
        }
        group.selector.check().map_err(invalid)?;
    }
    Ok(())
}

fn overlapping_groups(groups: &[CensusGroup]) -> bool {
    groups.iter().enumerate().any(|(index, group)| groups.iter().skip(index + 1)
        .any(|other| step::intersects(other.table == group.table, other.selector.overlaps(&group.selector))))
}

impl CensusRegister {
    pub fn new(version: u32, groups: Vec<CensusGroup>) -> Result<Self> {
        Self::with_counters(version, groups, Vec::new())
    }

    pub fn with_counters(version: u32, mut groups: Vec<CensusGroup>, mut counters: Vec<CensusCounter>) -> Result<Self> {
        if !step::valid_version(version) || !step::entries_fit(groups.len(), counters.len(), MAX_CENSUS_ENTRIES) {
            return Err(invalid("A census register requires a positive version and at most 64 entries"));
        }
        groups.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        counters.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        check_names(&groups, &counters)?;
        check_tables(&groups, &counters)?;
        if overlapping_groups(&groups) {
            return Err(invalid("Census groups must be disjoint"));
        }
        Ok(Self { version, groups, counters })
    }

    pub fn ungrouped() -> Self { Self { version: 1, groups: Vec::new(), counters: Vec::new() } }

    pub fn version(&self) -> u32 { self.version }

    pub fn groups(&self) -> &[CensusGroup] { &self.groups }

    pub fn counters(&self) -> &[CensusCounter] { &self.counters }

    /// The index of the group holding the row of `table` at storage key `key`, or the group count for the ungrouped
    /// remainder.
    pub fn bucket(&self, table: &TableRef, key: &[u8]) -> usize {
        step::bucket_index(self.groups.iter().position(|group| group.admits(table, key)), self.groups.len())
    }

    pub fn digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"rtdb/census-register/v2\0");
        hash.update(self.version.to_be_bytes());
        hash.update((self.groups.len() as u64).to_be_bytes());
        for group in &self.groups {
            for bytes in [group.name.as_bytes(), group.table.schema.as_bytes(), group.table.table.as_bytes()] {
                hash.update((bytes.len() as u64).to_be_bytes());
                hash.update(bytes);
            }
            hash.update(group.selector.digest_bytes());
        }
        if step::hash_counters(self.counters.len()) {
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

fn invalid(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::REGISTER, message) }

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::place::row_key;

    fn table() -> TableRef { TableRef::new("app", "rows") }

    fn group(name: &str, selector: Selector) -> CensusGroup {
        CensusGroup { name: name.into(), table: table(), selector }
    }

    fn family(bytes: &[u8]) -> Selector { Selector::Family(bytes.to_vec()) }

    fn places(places: &[&[u8]]) -> Selector { Selector::Places(places.iter().map(|place| place.to_vec()).collect()) }

    #[test]
    fn census_register_canonicalizes_order_and_binds_the_version_tables_and_selectors() {
        let groups = vec![group("rows", places(&[b"x"])), group("search", family(b"y"))];
        let register = CensusRegister::new(1, groups.clone()).unwrap();
        assert_eq!(register, CensusRegister::new(1, groups.iter().rev().cloned().collect()).unwrap());
        assert_eq!(register.digest(), [
            0xea, 0x26, 0xba, 0x71, 0xd5, 0xcf, 0xbd, 0x19, 0xa0, 0xfd, 0xcd, 0x3a, 0x62, 0x50, 0x46, 0x67,
            0x65, 0x4b, 0xe6, 0x28, 0x20, 0x53, 0x32, 0xb9, 0xc2, 0x10, 0x4f, 0xe0, 0x1e, 0x7d, 0x82, 0x9b,
        ]);
        assert!(register.digest() != CensusRegister::new(2, groups).unwrap().digest());
        assert!(register.digest() != CensusRegister::new(1, vec![group("rows", places(&[b"z"])), group("search", family(b"y"))]).unwrap().digest());
        assert!(register.digest() != CensusRegister::new(1, vec![group("rows", family(b"x")), group("search", family(b"y"))]).unwrap().digest());
        let elsewhere = CensusGroup { table: TableRef::new("app", "other"), ..group("rows", places(&[b"x"])) };
        assert!(register.digest() != CensusRegister::new(1, vec![elsewhere, group("search", family(b"y"))]).unwrap().digest());
    }

    #[test]
    fn a_census_name_has_the_form_of_a_fixed_name() {
        let counter = |name: &str| CensusCounter { name: name.into(), table: table(), key: b"k".to_vec(), field: COUNTER_FIELD.into() };
        let longest = "a".repeat(MAX_CENSUS_NAME_BYTES);
        for name in ["files_live", "ward-1", longest.as_str()] {
            assert!(CensusRegister::new(1, vec![group(name, family(b"x"))]).is_ok(), "{name}");
            assert!(CensusRegister::with_counters(1, Vec::new(), vec![counter(name)]).is_ok(), "{name}");
        }
        let long = "a".repeat(MAX_CENSUS_NAME_BYTES + 1);
        for name in ["", "Ada", "ada@example.com", "two words", "caf\u{e9}", "a\nb", "a/b", long.as_str()] {
            assert!(CensusRegister::new(1, vec![group(name, family(b"x"))]).is_err(), "{name:?}");
            assert!(CensusRegister::with_counters(1, Vec::new(), vec![counter(name)]).is_err(), "{name:?}");
        }
    }

    #[test]
    fn a_row_falls_in_the_group_whose_table_and_selector_admit_its_place() {
        let register = CensusRegister::new(1, vec![group("accounts", family(b"acct")), group("home", places(&[b"home"]))]).unwrap();
        assert_eq!(register.bucket(&table(), &row_key(b"acct\0eu", b"1")), 0);
        assert_eq!(register.bucket(&table(), &row_key(b"acct", b"2")), 0);
        assert_eq!(register.bucket(&table(), &row_key(b"home", b"acct")), 1);
        assert_eq!(register.bucket(&table(), &row_key(b"accts", b"3")), 2);
        assert_eq!(register.bucket(&TableRef::new("app", "other"), &row_key(b"acct", b"4")), 2);
        assert_eq!(register.bucket(&table(), b"\x00"), 2, "a key with no place is ungrouped");
    }

    #[test]
    fn census_counters_share_the_entry_limit_and_the_digest_binds_their_address() {
        let counter = CensusCounter {
            name: "balance".into(), table: TableRef::new("public", "accounts"),
            key: b"a".to_vec(), field: COUNTER_FIELD.into(),
        };
        let groups: Vec<_> = (0..63).map(|id| group(&id.to_string(), places(&[&[id]]))).collect();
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
    fn census_register_refuses_overlaps_duplicate_names_and_malformed_selectors_on_admission_and_decode() {
        for groups in [
            vec![group("a", family(b"x")), group("b", places(&[b"x\0y"]))],
            vec![group("a", family(b"x")), group("b", family(b"x"))],
            vec![group("a", places(&[b"x", b"y"])), group("b", places(&[b"y"]))],
            vec![group("a", family(b"x")), group("a", family(b"y"))],
            vec![group("", family(b"x"))],
            vec![group("a", family(b"x\0"))],
            vec![group("a", places(&[]))],
            vec![CensusGroup { table: TableRef::new("", "rows"), ..group("a", family(b"x")) }],
            (0..=64).map(|id| group(&id.to_string(), places(&[&[id]]))).collect(),
        ] {
            assert!(CensusRegister::new(1, groups.clone()).is_err());
            assert!(serde_json::from_value::<CensusRegister>(serde_json::json!({ "version": 1, "groups": groups, "counters": [] })).is_err());
        }
        assert!(CensusRegister::new(0, Vec::new()).is_err());
        assert!(CensusRegister::new(1, vec![group("all", family(b"")), group("x", family(b"x"))]).is_ok());
        let other = CensusGroup { table: TableRef::new("app", "other"), ..group("b", family(b"x")) };
        assert!(CensusRegister::new(1, vec![group("a", family(b"x")), other]).is_ok(), "groups of two tables never overlap");
    }
}

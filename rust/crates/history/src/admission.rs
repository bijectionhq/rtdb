#![allow(unexpected_cfgs)]

use std::collections::{BTreeMap, btree_map::Entry as MapEntry};
use std::sync::Arc;

use rtdb_storage_encoding::proto_field::put_bytes;
use rtdb_storage_encoding::schema::{Framed, Schema, SchemaId, behind_schema};
use rtdb_value::error::{Anomaly, Result};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{Register, Section, proto::Fields};

use crate::schemas::{ADMISSION_ID, ADMISSION_NAME};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;

#[derive(Clone, Debug, Default)]
pub struct SchemaInventory {
    families: BTreeMap<&'static str, FamilySchemas>,
}

#[derive(Clone, Debug)]
struct FamilySchemas {
    write: SchemaId,
    /// Read like any family, but admitted only where a path that first writes it says so ([`SchemaInventory::add_lazy`]).
    lazy: bool,
}

impl SchemaInventory {
    pub fn add<S: Schema>(&mut self) -> Result<()> {
        self.insert::<S>(false)
    }

    /// Registers a family this build reads and writes, but whose admission an open does not append: the path that
    /// first writes it appends it ([`AdmittedSchemas::lazy_admissions_for`]), so a database that never writes it never
    /// admits it and its bytes stay unchanged.
    pub fn add_lazy<S: Schema>(&mut self) -> Result<()> {
        self.insert::<S>(true)
    }

    fn insert<S: Schema>(&mut self, lazy: bool) -> Result<()> {
        let MapEntry::Vacant(slot) = self.families.entry(S::NAME) else {
            return Err(Anomaly::from_code(crate::errors::DUPLICATE_CLAIM, format!("Two schemas claim {}", S::NAME)));
        };
        slot.insert(FamilySchemas { write: S::ID, lazy });
        Ok(())
    }

    pub fn reads(&self, family: &str, id: SchemaId) -> bool {
        self.families.get(family).is_some_and(|schemas| schemas.write == id)
    }

    /// The write schemas an open admits: every family but the lazy ones.
    pub fn write_schemas(&self) -> impl Iterator<Item = (&'static str, SchemaId)> + '_ {
        self.families.iter().filter_map(|(&family, schemas)| {
            (!schemas.lazy).then_some((family, schemas.write))
        })
    }

    /// The write schemas of the lazy families, admitted by the path that first writes them.
    pub fn lazy_write_schemas(&self) -> impl Iterator<Item = (&'static str, SchemaId)> + '_ {
        self.families.iter().filter(|(_, schemas)| schemas.lazy).map(|(&family, schemas)| (family, schemas.write))
    }

    pub fn advertised(&self) -> AdvertisedSchemas {
        let families = self.families.iter().map(|(&family, schemas)| (family.to_owned(), vec![schemas.write.0])).collect();
        AdvertisedSchemas(families)
    }

    pub fn require_reads(&self, admission: &SchemaAdmitted) -> Result<()> {
        for (family, schema) in admission.schemas() {
            if !self.reads(family, schema) {
                return Err(behind_schema(family, schema));
            }
        }
        Ok(())
    }
}

/// Wire-serializable advertisement of every schema id a pool member reads, per family (Pass B §3.3).
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AdvertisedSchemas(BTreeMap<String, Vec<[u8; 32]>>);

impl AdvertisedSchemas {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn reads(&self, family: &str, id: SchemaId) -> bool {
        self.0.get(family).is_some_and(|ids| ids.contains(&id.0))
    }

    pub fn reads_admitted(&self, admitted: &AdmittedSchemas) -> bool {
        admitted.schemas().all(|(family, schema)| self.reads(family, schema))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SchemaAdmitted(BTreeMap<String, SchemaId>);

impl SchemaAdmitted {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn from_single(family: impl Into<String>, id: SchemaId) -> Self {
        let mut map = BTreeMap::new();
        map.insert(family.into(), id);
        Self(map)
    }

    pub fn schemas(&self) -> impl Iterator<Item = (&str, SchemaId)> {
        self.0.iter().map(|(family, &id)| (family.as_str(), id))
    }
}

impl Schema for SchemaAdmitted {
    const NAME: &'static str = ADMISSION_NAME;
    const ID: SchemaId = ADMISSION_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut entry = Vec::new();
        for (family, id) in self.schemas() {
            entry.clear();
            put_bytes(&mut entry, 10, family.as_bytes());
            put_bytes(&mut entry, 18, &id.0);
            put_bytes(&mut out, 10, &entry);
        }
        Ok(out)
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let mut admissions = BTreeMap::new();
        let mut record = Fields(bytes);
        while let Some((tag, value)) = record.next().map_err(invalid)? {
            if tag != 1 { continue; }
            let mut entry = Fields(value.bytes().map_err(invalid)?);
            let (mut family, mut schema) = (None, None);
            while let Some((tag, value)) = entry.next().map_err(invalid)? {
                match tag {
                    1 => family = Some(value.text().map_err(invalid)?),
                    2 => schema = Some(value.bytes().map_err(invalid)?),
                    _ => {}
                }
            }
            let family = admission_step::family_step(family.map(|name| (name.len(), name)))
                .ok_or_else(|| invalid("Admission family is absent"))?;
            let bad_schema = || invalid("Admitted schema must contain 32 bytes");
            let schema = SchemaId(schema.ok_or_else(bad_schema)?.try_into().map_err(|_| bad_schema())?);
            let MapEntry::Vacant(slot) = admissions.entry(family) else {
                return Err(invalid("The same family is admitted twice"));
            };
            slot.insert(schema);
        }
        Ok(Self(admissions))
    }
}

#[derive(Clone, Debug, Default, Eq)]
pub struct AdmittedSchemas(Arc<SchemaAdmitted>);

impl PartialEq for AdmittedSchemas {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || *self.0 == *other.0
    }
}

impl AdmittedSchemas {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn schemas(&self) -> impl Iterator<Item = (&str, SchemaId)> {
        self.0.schemas()
    }

    /// States the admissions that a birth must repeat in its own stream.
    pub fn repeat_for_birth(&self, families: &[&str]) -> Result<SchemaAdmitted> {
        let mut admissions = BTreeMap::new();
        for &family in families {
            let schema = self.0.0.get(family).copied()
                .ok_or_else(|| invalid(format!("The birth root does not admit its inherited family {family}")))?;
            admissions.insert(family.to_owned(), schema);
        }
        Ok(SchemaAdmitted(admissions))
    }

    pub fn decode_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() { return Ok(Self::default()); }
        Ok(Self(Arc::new(SchemaAdmitted::try_decode(bytes)?)))
    }

    pub fn require<S: Schema>(&self) -> Result<()> {
        if crate::pin_charge::schema_id_matches(self.0.0.get(S::NAME).map(|id| &id.0), &S::ID.0) { return Ok(()); }
        Err(behind_schema(S::NAME, S::ID))
    }

    pub fn require_readable_by(&self, inventory: &SchemaInventory) -> Result<()> {
        inventory.require_reads(&self.0)
    }

    pub fn eligible<'a>(
        &self,
        candidate: &SchemaInventory,
        unexpired_members: impl IntoIterator<Item = &'a SchemaInventory>,
    ) -> bool {
        let reads_admitted = |member: &SchemaInventory| {
            self.schemas().all(|(family, schema)| member.reads(family, schema))
        };
        reads_admitted(candidate) && unexpired_members.into_iter()
            .filter(|member| reads_admitted(member))
            .all(|member| candidate.write_schemas().all(|(family, schema)| member.reads(family, schema)))
    }

    pub fn eligible_advertised<'a>(
        &self,
        candidate: &SchemaInventory,
        unexpired_members: impl IntoIterator<Item = &'a AdvertisedSchemas>,
    ) -> bool {
        self.schemas().all(|(family, schema)| candidate.reads(family, schema))
            && unexpired_members.into_iter()
                .filter(|member| member.reads_admitted(self))
                .all(|member| candidate.write_schemas().all(|(family, schema)| member.reads(family, schema)))
    }

    pub fn admissions(&self, candidate: &SchemaInventory) -> Result<Option<SchemaAdmitted>> {
        candidate.require_reads(&self.0)?;
        let schemas: BTreeMap<_, _> = candidate.write_schemas().filter(|(family, schema)| {
            self.0.0.get(*family) != Some(schema)
        }).map(|(family, schema)| (family.into(), schema)).collect();
        Ok((!schemas.is_empty()).then_some(SchemaAdmitted(schemas)))
    }

    /// The missing lazy schemas used by the current write path.
    pub fn lazy_admissions_for(
        &self, candidate: &SchemaInventory, uses: impl Fn(&str) -> bool,
    ) -> Result<Option<SchemaAdmitted>> {
        candidate.require_reads(&self.0)?;
        let schemas: BTreeMap<_, _> = candidate.lazy_write_schemas().filter(|(family, schema)| {
            uses(family) && self.0.0.get(*family) != Some(schema)
        }).map(|(family, schema)| (family.into(), schema)).collect();
        Ok((!schemas.is_empty()).then_some(SchemaAdmitted(schemas)))
    }

    /// The admitted schemas as their snapshot section.
    pub fn section(&self) -> Result<Section> { Ok(Framed::encode(self.0.as_ref())?) }

    /// This set and each of `families` that it lacks.
    pub fn including(
        &self, families: impl IntoIterator<Item = (&'static str, SchemaId)>, inventory: &SchemaInventory,
    ) -> Result<Self> {
        let lacking: BTreeMap<_, _> = families.into_iter().filter(|family| !self.schemas().any(|held| held == *family))
            .map(|(family, id)| (family.to_owned(), id)).collect();
        if lacking.is_empty() { return Ok(self.clone()); }
        self.apply(SchemaAdmitted(lacking), inventory)
    }

    pub fn apply(&self, admission: SchemaAdmitted, inventory: &SchemaInventory) -> Result<Self> {
        inventory.require_reads(&self.0)?;
        inventory.require_reads(&admission)?;
        let mut admitted = self.clone();
        Arc::make_mut(&mut admitted.0).0.extend(admission.0);
        Ok(admitted)
    }
}

impl Register<SchemaInventory> for AdmittedSchemas {
    const FAMILIES: &'static [&'static str] = &[SchemaAdmitted::NAME];
    const SNAPSHOT: &'static str = SchemaAdmitted::NAME;

    fn fold(&self, section: &Section, inventory: &SchemaInventory) -> Result<Self> {
        self.apply(section.decode()?, inventory)
    }

    fn snapshot(&self, _: &SchemaInventory) -> Result<Section> { self.section() }

    fn restore(snapshot: &Section, inventory: &SchemaInventory) -> Result<Self> {
        let admitted = snapshot.decode()?;
        inventory.require_reads(&admitted)?;
        Ok(Self(Arc::new(admitted)))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_ADMISSION)))]
fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_ADMISSION, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Entry, RegisterSet, reference as proto};
    use prost::Message;

    struct Current;
    struct Earlier;
    struct Unrelated;

    impl Schema for Current {
        const NAME: &'static str = Earlier::NAME;
        const ID: SchemaId = SchemaId([2; 32]);

        fn encode(&self) -> Result<Vec<u8>> { Ok(Vec::new()) }
        fn try_decode(_: &[u8]) -> Result<Self> { Ok(Self) }
    }

    impl Schema for Earlier {
        const NAME: &'static str = "rtdb.test.Record";
        const ID: SchemaId = SchemaId([1; 32]);

        fn encode(&self) -> Result<Vec<u8>> { Ok(Vec::new()) }
        fn try_decode(_: &[u8]) -> Result<Self> { Ok(Self) }
    }

    impl Schema for Unrelated {
        const NAME: &'static str = Earlier::NAME;
        const ID: SchemaId = SchemaId([3; 32]);

        fn encode(&self) -> Result<Vec<u8>> { Ok(Vec::new()) }
        fn try_decode(_: &[u8]) -> Result<Self> { Ok(Self) }
    }

    #[test]
    fn candidate_refuses_predecessor_admissions_and_snapshots() {
        let mut old = SchemaInventory::default();
        old.add::<Earlier>().unwrap();
        let mut new = SchemaInventory::default();
        new.add::<Current>().unwrap();
        let empty = AdmittedSchemas::default();
        let previous = empty.apply(empty.admissions(&old).unwrap().unwrap(), &old).unwrap();
        assert_eq!(previous.admissions(&new).unwrap_err().code, rtdb_value::errors::BEHIND_SCHEMA);
        let snapshot = previous.snapshot(&old).unwrap();
        assert_eq!(AdmittedSchemas::restore(&snapshot, &new).unwrap_err().code, rtdb_value::errors::BEHIND_SCHEMA);
    }

    #[test]
    fn the_host_tuple_routes_admissions_and_refuses_duplicate_claims() {
        let mut inventory = SchemaInventory::default();
        inventory.add::<Current>().unwrap();
        let initial = AdmittedSchemas::default();
        let record = initial.admissions(&inventory).unwrap().unwrap();
        let section = Framed::encode(&record).unwrap();
        let folded = (initial,).fold(&section, &inventory).unwrap().unwrap();
        let snapshots = Entry::new(folded.snapshots(&inventory).unwrap()).unwrap();
        assert_eq!(<(AdmittedSchemas,)>::restore(&snapshots, &inventory).unwrap(), folded);
        assert_eq!(<(AdmittedSchemas, AdmittedSchemas)>::families().unwrap_err().code.name, "rtdb.history/duplicate-claim");
    }

    #[test]
    fn a_candidate_and_its_members_must_read_the_admitted_and_proposed_identities() {
        let mut old = SchemaInventory::default();
        old.add::<Earlier>().unwrap();
        let mut new = SchemaInventory::default();
        new.add::<Current>().unwrap();
        let empty = AdmittedSchemas::default();
        let earlier = empty.apply(empty.admissions(&old).unwrap().unwrap(), &old).unwrap();
        assert!(!earlier.eligible(&new, [&old, &new]));
        assert!(!earlier.eligible(&new, [&new]));
        assert!(!earlier.eligible_advertised(&new, [&old.advertised(), &new.advertised()]));
        assert!(!earlier.eligible_advertised(&new, [&new.advertised()]));
        let mut unrelated = SchemaInventory::default();
        unrelated.add::<Unrelated>().unwrap();
        let unknown = SchemaAdmitted::from_single(Unrelated::NAME, Unrelated::ID);
        let unknown = empty.apply(unknown, &unrelated).unwrap();
        assert!(!unknown.eligible(&new, [&new]));
        assert_eq!(
            unknown.apply(SchemaAdmitted::from_single(Current::NAME, Current::ID), &new)
                .unwrap_err().code.name,
            "rtdb.history/behind-schema",
        );
        let advanced = empty.apply(empty.admissions(&new).unwrap().unwrap(), &new).unwrap();
        assert!(advanced.eligible(&new, [&old, &new]));
        assert!(!advanced.eligible(&old, [&old]));
    }

    #[test]
    fn admission_decoder_refuses_a_missing_identity() {
        let family = "rtdb.test.Record";
        let record = SchemaAdmitted::from_single(family, SchemaId([2; 32]));
        let expected = proto::SchemaAdmitted { admissions: vec![proto::Admission {
            family: Some(family.into()), schema: Some(vec![2; 32]),
        }] }.encode_to_vec();
        assert_eq!(record.encode().unwrap(), expected);
        assert_eq!(SchemaAdmitted::try_decode(&expected).unwrap(), record);
        for (family, size) in [(None, 32), (Some(""), 32), (Some("a"), 31), (Some("a"), 33)] {
            let bytes = proto::SchemaAdmitted { admissions: vec![proto::Admission {
                family: family.map(str::to_owned), schema: Some(vec![2; size]),
            }] }.encode_to_vec();
            assert!(SchemaAdmitted::try_decode(&bytes).is_err());
        }
        let invalid = proto::SchemaAdmitted { admissions: vec![proto::Admission { family: Some("rtdb.test.Record".into()), schema: None }] };
        assert_eq!(SchemaAdmitted::try_decode(&invalid.encode_to_vec()).unwrap_err().code.name, "rtdb.history/invalid-admission");
    }
}

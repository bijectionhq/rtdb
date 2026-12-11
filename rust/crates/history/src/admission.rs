use std::collections::{BTreeMap, HashSet, btree_map::Entry as MapEntry};

use prost::Message;
use rtdb_value::schema::{Framed, Schema, SchemaId, behind_schema};
use rtdb_value::error::{Anomaly, Result};

use crate::{Register, Section, proto};

use crate::schemas::{ADMISSION_ID, ADMISSION_NAME};

#[derive(Clone, Debug, Default)]
pub struct SchemaInventory {
    families: BTreeMap<&'static str, FamilySchemas>,
}

#[derive(Clone, Debug)]
struct FamilySchemas {
    write: SchemaId,
    ancestors: HashSet<SchemaId>,
    /// Read like any family, but admitted only where a path that first writes it says so ([`SchemaInventory::add_lazy`]).
    lazy: bool,
    eager_ancestor: Option<SchemaId>,
}

impl SchemaInventory {
    pub fn add<S: Schema>(&mut self) -> Result<()> {
        self.insert::<S>(false, None)
    }

    /// Registers a family this build reads and writes, but whose admission an open does not append: the path that
    /// first writes it appends it ([`AdmittedSchemas::lazy_admissions`]), so a database that never writes it never
    /// admits it and its bytes stay unchanged.
    pub fn add_lazy<S: Schema>(&mut self) -> Result<()> {
        self.insert::<S>(true, None)
    }

    /// Admits the base schema on open and reserves the current schema for a lazy admission.
    pub fn add_lazy_revision<S: Schema>(&mut self, base: SchemaId) -> Result<()> {
        self.insert::<S>(true, Some(base))
    }

    fn insert<S: Schema>(&mut self, lazy: bool, eager_ancestor: Option<SchemaId>) -> Result<()> {
        let MapEntry::Vacant(slot) = self.families.entry(S::NAME) else {
            return Err(Anomaly::from_code(crate::errors::DUPLICATE_CLAIM, format!("Two schemas claim {}", S::NAME)));
        };
        let ancestors: HashSet<_> = S::ANCESTORS.iter().map(|ancestor| ancestor.id).collect();
        if ancestors.len() != S::ANCESTORS.len() || ancestors.contains(&S::ID) {
            return Err(invalid(format!("Duplicate schema identity in the lineage of {}", S::NAME)));
        }
        if eager_ancestor.is_some_and(|id| !ancestors.contains(&id)) {
            return Err(invalid(format!("The eager schema of {} must be a readable ancestor", S::NAME)));
        }
        slot.insert(FamilySchemas { write: S::ID, ancestors, lazy, eager_ancestor });
        Ok(())
    }

    pub fn reads(&self, family: &str, id: SchemaId) -> bool {
        self.families.get(family).is_some_and(|schemas| schemas.write == id || schemas.ancestors.contains(&id))
    }

    /// The write schemas an open admits: every family but the lazy ones.
    pub fn write_schemas(&self) -> impl Iterator<Item = (&'static str, SchemaId)> + '_ {
        self.families.iter().filter_map(|(&family, schemas)| {
            schemas.eager_ancestor.or_else(|| (!schemas.lazy).then_some(schemas.write)).map(|schema| (family, schema))
        })
    }

    /// The write schemas of the lazy families, admitted by the path that first writes them.
    pub fn lazy_write_schemas(&self) -> impl Iterator<Item = (&'static str, SchemaId)> + '_ {
        self.families.iter().filter(|(_, schemas)| schemas.lazy).map(|(&family, schemas)| (family, schemas.write))
    }

    pub fn advertised(&self) -> AdvertisedSchemas {
        let families = self.families.iter().map(|(&family, schemas)| {
            let mut ids = Vec::with_capacity(1 + schemas.ancestors.len());
            ids.push(schemas.write.0);
            ids.extend(schemas.ancestors.iter().map(|ancestor| ancestor.0));
            ids.sort_unstable();
            (family.to_owned(), ids)
        }).collect();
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
        Ok(proto::SchemaAdmitted {
            admissions: self.schemas().map(|(family, id)| proto::Admission {
                family: Some(family.into()),
                schema: Some(id.0.to_vec()),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::SchemaAdmitted::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::SchemaAdmitted> for SchemaAdmitted {
    type Error = Anomaly;

    fn try_from(record: proto::SchemaAdmitted) -> Result<Self> {
        let mut admissions = BTreeMap::new();
        for admission in record.admissions {
            let family = admission.family.filter(|family| !family.is_empty()).ok_or_else(|| invalid("Admission family is absent"))?;
            let schema = admission.schema.and_then(|schema| schema.try_into().ok()).map(SchemaId)
                .ok_or_else(|| invalid("Admitted schema must contain 32 bytes"))?;
            let MapEntry::Vacant(slot) = admissions.entry(family) else {
                return Err(invalid("The same family is admitted twice"));
            };
            slot.insert(schema);
        }
        Ok(Self(admissions))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AdmittedSchemas(SchemaAdmitted);

impl AdmittedSchemas {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn schemas(&self) -> impl Iterator<Item = (&str, SchemaId)> {
        self.0.schemas()
    }

    pub fn encode_bytes(&self) -> Result<Vec<u8>> {
        if self.0.is_empty() { return Ok(Vec::new()); }
        self.0.encode()
    }

    pub fn decode_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() { return Ok(Self::default()); }
        Ok(Self(SchemaAdmitted::try_decode(bytes)?))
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
            let installed = self.0.0.get(*family);
            let revision = &candidate.families[*family];
            installed != Some(schema) && !(revision.eager_ancestor.is_some() && installed == Some(&revision.write))
        }).map(|(family, schema)| (family.into(), schema)).collect();
        Ok((!schemas.is_empty()).then_some(SchemaAdmitted(schemas)))
    }

    /// The admission of every lazy family `candidate` writes that this database has not admitted at its write schema,
    /// if any: what the first path to write one appends, once.
    pub fn lazy_admissions(&self, candidate: &SchemaInventory) -> Result<Option<SchemaAdmitted>> {
        candidate.require_reads(&self.0)?;
        let schemas: BTreeMap<_, _> = candidate.lazy_write_schemas().filter(|(family, schema)| {
            self.0.0.get(*family) != Some(schema)
        }).map(|(family, schema)| (family.into(), schema)).collect();
        Ok((!schemas.is_empty()).then_some(SchemaAdmitted(schemas)))
    }

    /// The admitted schemas as their snapshot section.
    pub fn section(&self) -> Result<Section> { Ok(Framed::encode(&self.0)?.into_untyped()) }

    pub fn apply(&self, admission: SchemaAdmitted, inventory: &SchemaInventory) -> Result<Self> {
        inventory.require_reads(&self.0)?;
        inventory.require_reads(&admission)?;
        let mut admitted = self.clone();
        admitted.0.0.extend(admission.0);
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
        Ok(Self(admitted))
    }
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_ADMISSION, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Entry, RegisterSet};
    use rtdb_value::schema::Ancestor;

    struct Current;
    struct Earlier;
    struct Unrelated;

    impl Schema for Current {
        const NAME: &'static str = Earlier::NAME;
        const ID: SchemaId = SchemaId([2; 32]);
        const ANCESTORS: &'static [Ancestor<Self>] = &[
            Ancestor { id: Earlier::ID, decode_and_upgrade: |bytes| Earlier::try_decode(bytes).map(|_| Current) },
        ];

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
    fn candidate_admits_its_write_schema_and_older_member_cannot_fold_or_restore_it() {
        let mut old = SchemaInventory::default();
        old.add::<Earlier>().unwrap();
        let mut new = SchemaInventory::default();
        new.add::<Current>().unwrap();
        let empty = AdmittedSchemas::default();
        let first = empty.admissions(&old).unwrap().unwrap();
        let previous = empty.apply(first, &old).unwrap();
        assert_eq!(AdmittedSchemas::restore(&previous.snapshot(&old).unwrap(), &new).unwrap(), previous);
        let next = previous.admissions(&new).unwrap().unwrap();
        let frame = Framed::encode(&next).unwrap().into_untyped();
        assert_eq!(previous.fold(&frame, &old).unwrap_err().code.name, "rtdb.history/behind-schema");
        let advanced = previous.fold(&frame, &new).unwrap();
        assert_eq!(advanced.schemas().collect::<Vec<_>>(), vec![(Current::NAME, Current::ID)]);
        assert!(advanced.admissions(&new).unwrap().is_none());
        assert_eq!(advanced.admissions(&old).unwrap_err().code.name, "rtdb.history/behind-schema");
        let snapshot = advanced.snapshot(&new).unwrap();
        assert_eq!(AdmittedSchemas::restore(&snapshot, &new).unwrap(), advanced);
        assert_eq!(AdmittedSchemas::restore(&snapshot, &old).unwrap_err().code.name, "rtdb.history/behind-schema");
    }

    #[test]
    fn the_host_tuple_routes_admissions_and_refuses_duplicate_claims() {
        let mut inventory = SchemaInventory::default();
        inventory.add::<Current>().unwrap();
        let initial = AdmittedSchemas::default();
        let record = initial.admissions(&inventory).unwrap().unwrap();
        let section = Framed::encode(&record).unwrap().into_untyped();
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
        assert!(earlier.eligible(&new, [&new]));
        assert!(!earlier.eligible_advertised(&new, [&old.advertised(), &new.advertised()]));
        assert!(earlier.eligible_advertised(&new, [&new.advertised()]));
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
        let advanced = earlier.apply(earlier.admissions(&new).unwrap().unwrap(), &new).unwrap();
        assert!(advanced.eligible(&new, [&old, &new]));
        assert!(!advanced.eligible(&old, [&old]));
    }

    #[test]
    fn admission_decoder_refuses_a_missing_identity() {
        let invalid = proto::SchemaAdmitted { admissions: vec![proto::Admission { family: Some("rtdb.test.Record".into()), schema: None }] };
        assert_eq!(SchemaAdmitted::try_decode(&invalid.encode_to_vec()).unwrap_err().code.name, "rtdb.history/invalid-admission");
    }
}

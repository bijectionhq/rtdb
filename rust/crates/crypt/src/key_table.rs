use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use rtdb_reclaim::{
    Name,
    erase::{ErasureState, ManifestEntry, RotationPlan, admit_publish},
};
use rtdb_types::{Anomaly, Result, kernel::Incarnation};
use zeroize::Zeroizing;

use crate::{
    Context, DataKey, KeyFailure, KeyService, ObjectName, SealedRecord, ServiceGeneration,
    open_in_generation, open_with_object_key, open_with_service, seal_with_service,
    unwrap_object_key,
};

const HEADER: &[u8] = b"RTDBKT\x02";
const ENTRY_BYTES: usize = 113;

pub fn object_context(name: ObjectName) -> Context {
    Context::Object {
        producer: name.incarnation.0,
        sequence: name.seq,
    }
}

fn table_context(name: ObjectName) -> Context {
    Context::ManifestKeyTable {
        producer: name.incarnation.0,
        sequence: name.seq,
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum UnitEncoding {
    Record = 1,
    Framed = 2,
}

#[derive(Clone)]
struct UnitKey {
    birth: ServiceGeneration,
    encoding: UnitEncoding,
    key: DataKey,
}

#[derive(Default)]
pub struct KeyTable {
    entries: BTreeMap<ObjectName, UnitKey>,
}

impl KeyTable {
    pub fn objects(&self) -> impl Iterator<Item = ObjectName> + '_ {
        self.entries.keys().copied()
    }

    pub async fn add_envelope(
        &mut self,
        service: &dyn KeyService,
        database: Incarnation,
        name: ObjectName,
        envelope: &[u8],
    ) -> Result<()> {
        let (birth, key) =
            unwrap_object_key(service, database, object_context(name), envelope).await?;
        self.add(
            name,
            UnitKey {
                birth,
                encoding: UnitEncoding::Record,
                key,
            },
        )
    }

    pub async fn add_framed_key(
        &mut self,
        service: &dyn KeyService,
        birth: ServiceGeneration,
        name: ObjectName,
        header: &[u8],
    ) -> Result<()> {
        let key = crate::open_framed_key(service, birth, name, header).await?;
        self.add(
            name,
            UnitKey {
                birth,
                encoding: UnitEncoding::Framed,
                key,
            },
        )
    }

    pub fn framed_data_key(&self, name: ObjectName, birth: ServiceGeneration) -> Result<&DataKey> {
        let entry = self.entries.get(&name).ok_or_else(missing_key)?;
        if entry.birth != birth || entry.encoding != UnitEncoding::Framed {
            return Err(invalid_table());
        }
        Ok(&entry.key)
    }

    pub fn copy_entry(&mut self, previous: &Self, name: ObjectName) -> Result<()> {
        let entry = previous.entries.get(&name).ok_or_else(missing_key)?;
        self.add(name, entry.clone())
    }

    fn add(&mut self, name: ObjectName, key: UnitKey) -> Result<()> {
        match self.entries.entry(name) {
            Entry::Vacant(slot) => {
                slot.insert(key);
                Ok(())
            }
            Entry::Occupied(_) => Err(Anomaly::fault(
                "rtdb.crypt/duplicate-table-key",
                "A manifest key table contains two keys for the same object name",
            )),
        }
    }

    pub fn open_object(&self, name: ObjectName, envelope: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        let entry = self.entries.get(&name).ok_or_else(missing_key)?;
        if entry.encoding != UnitEncoding::Record {
            return Err(invalid_table());
        }
        open_with_object_key(entry.birth, object_context(name), &entry.key, envelope)
    }

    /// Seal the table for the checked publication using its committed erasure snapshot.
    pub async fn seal_publication(
        &self,
        service: &dyn KeyService,
        generation: ServiceGeneration,
        manifest: ObjectName,
        state: &ErasureState,
        references: &BTreeMap<Name, ManifestEntry<'_>>,
        rotation: Option<(&RotationPlan<Name>, &BTreeMap<Name, BTreeSet<Name>>)>,
    ) -> Result<SealedRecord> {
        if state.identity() != generation.domain
            || state.current() != generation.generation
            || !self
                .objects()
                .map(Some)
                .eq(references.keys().map(|name| match name {
                    Name::Obj(object) => Some(*object),
                    _ => None,
                }))
            || admit_publish(state, references, rotation).is_err()
        {
            return Err(Anomaly::incorrect(
                "rtdb.crypt/key-table-publication-refused",
                "The manifest key table does not match an admissible publication",
            ));
        }
        let bytes = self.encode()?;
        seal_with_service(service, generation, table_context(manifest), &bytes).await
    }

    pub async fn open(
        service: &dyn KeyService,
        database: Incarnation,
        manifest: ObjectName,
        envelope: &[u8],
    ) -> Result<(ServiceGeneration, Self)> {
        let clear = open_with_service(service, database, table_context(manifest), envelope).await?;
        Ok((clear.generation, Self::decode(&clear.bytes)?))
    }

    /// Open against the generation named by the authenticated manifest reference.
    pub async fn open_at_generation(
        service: &dyn KeyService,
        expected: ServiceGeneration,
        manifest: ObjectName,
        envelope: &[u8],
    ) -> std::result::Result<Self, KeyFailure> {
        let clear =
            open_in_generation(service, expected, table_context(manifest), envelope).await?;
        Self::decode(&clear.bytes).map_err(KeyFailure::InvalidEnvelope)
    }

    fn encode(&self) -> Result<Zeroizing<Vec<u8>>> {
        let count = u32::try_from(self.entries.len()).map_err(|_| invalid_table())?;
        let length = self
            .entries
            .len()
            .checked_mul(ENTRY_BYTES)
            .and_then(|entries| entries.checked_add(HEADER.len() + 4))
            .ok_or_else(invalid_table)?;
        let mut bytes = Zeroizing::new(Vec::with_capacity(length));
        bytes.extend_from_slice(HEADER);
        bytes.extend_from_slice(&count.to_be_bytes());
        for (name, entry) in &self.entries {
            bytes.extend_from_slice(&name.incarnation.0);
            bytes.extend_from_slice(&name.seq.to_be_bytes());
            bytes.extend_from_slice(&entry.birth.domain.0);
            bytes.extend_from_slice(&entry.birth.generation.to_be_bytes());
            bytes.push(entry.encoding as u8);
            bytes.extend_from_slice(&*entry.key);
        }
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let bytes = bytes.strip_prefix(HEADER).ok_or_else(invalid_table)?;
        let (count, bytes) = bytes.split_first_chunk::<4>().ok_or_else(invalid_table)?;
        let (chunks, rest) = bytes.as_chunks::<ENTRY_BYTES>();
        if chunks.len() != u32::from_be_bytes(*count) as usize || !rest.is_empty() {
            return Err(invalid_table());
        }
        let mut table = Self::default();
        let mut previous = None;
        for chunk in chunks {
            let (producer, suffix) = chunk.split_first_chunk::<32>().ok_or_else(invalid_table)?;
            let (seq, suffix) = suffix.split_first_chunk::<8>().ok_or_else(invalid_table)?;
            let (database, suffix) = suffix.split_first_chunk::<32>().ok_or_else(invalid_table)?;
            let (number, suffix) = suffix.split_first_chunk::<8>().ok_or_else(invalid_table)?;
            let (encoding, key) = suffix.split_first().ok_or_else(invalid_table)?;
            let encoding = match encoding {
                1 => UnitEncoding::Record,
                2 => UnitEncoding::Framed,
                _ => return Err(invalid_table()),
            };
            let name = ObjectName {
                incarnation: Incarnation(*producer),
                seq: u64::from_be_bytes(*seq),
            };
            if previous.is_some_and(|earlier| earlier >= name) {
                return Err(invalid_table());
            }
            table.add(
                name,
                UnitKey {
                    birth: ServiceGeneration {
                        domain: Incarnation(*database),
                        generation: u64::from_be_bytes(*number),
                    },
                    encoding,
                    key: DataKey::new(key.try_into().map_err(|_| invalid_table())?),
                },
            )?;
            previous = Some(name);
        }
        Ok(table)
    }
}

fn missing_key() -> Anomaly {
    Anomaly::fault(
        "rtdb.crypt/missing-table-key",
        "The key table does not cover the requested object",
    )
}

fn invalid_table() -> Anomaly {
    Anomaly::fault(
        "rtdb.crypt/invalid-key-table",
        "Invalid manifest key table encoding",
    )
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, ops::RangeInclusive};

    use rtdb_reclaim::{
        EdgeSet, Edges, Incarnation, Name, Position, SourcePosition, SourceWatermarks, Src, State,
        erase::CondemnedKey, grant, install, release_allocation,
    };

    use super::*;
    use crate::LocalKeyService;
    use rtdb_reclaim::erase::{
        Arm, ArmPolicy, ArmSample, CommittedErase, Erase, ErasureProfile, Scope, Summary, arm,
    };
    use rtdb_types::{Iid, TableRef};

    #[derive(Default)]
    struct EmptyDatabase(BTreeMap<Src, SourcePosition>);

    impl SourceWatermarks for EmptyDatabase {
        fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> {
            None
        }
    }

    impl Edges for EmptyDatabase {
        fn catalog(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn replica(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
            Some(&self.0)
        }
    }

    fn condemn(generation: ServiceGeneration) -> CondemnedKey {
        let database = generation.domain;
        let producer = Incarnation([99; 32]);
        let name = Name::Key(generation);
        let initial = install(&State::new(database), 1).unwrap();
        let allocated = initial
            .allocate_key(
                initial.require_installed(1).unwrap(),
                producer,
                database,
                generation.generation,
            )
            .unwrap();
        let released = release_allocation(&allocated, producer, &name).unwrap();
        let (committed, grants) = grant(
            released.require_installed(1).unwrap(),
            &EmptyDatabase::default(),
            &[name],
        );
        CondemnedKey::from_committed(&committed, grants.into_iter().next().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn service_envelopes_authenticate_the_full_domain() {
        let local = LocalKeyService::default();
        let domain = Incarnation([3; 32]);
        let mut other = domain;
        other.0[0] ^= 0x80;
        let first = ServiceGeneration {
            domain,
            generation: 1,
        };
        let second = ServiceGeneration {
            domain: other,
            generation: 1,
        };
        let context = Context::Journal { lsn: 10 };
        local.create(first).await.unwrap();
        local.create(second).await.unwrap();
        let sealed = seal_with_service(&local, first, context, b"record")
            .await
            .unwrap();
        assert_eq!(
            crate::sealed_service_record_size_bound(&local, b"record".len()),
            Some(sealed.as_bytes().len())
        );
        assert_eq!(
            crate::sealed_service_record_size_bound(&local, usize::MAX),
            None
        );
        assert_eq!(
            &*open_in_generation(&local, first, context, sealed.as_bytes())
                .await
                .unwrap()
                .bytes,
            b"record"
        );
        assert!(matches!(
            open_in_generation(&local, second, context, sealed.as_bytes()).await,
            Err(KeyFailure::InvalidEnvelope(_))
        ));
        assert_eq!(context.service_aad(first)[6], domain.0[0]);
        assert_eq!(context.service_aad(second)[6], other.0[0]);
    }

    #[tokio::test]
    async fn framed_key_keeps_its_birth_binding_when_rewrapped() {
        let service = LocalKeyService::default();
        let database = Incarnation([19; 32]);
        let birth = ServiceGeneration {
            domain: database,
            generation: 1,
        };
        let current = ServiceGeneration {
            domain: database,
            generation: 2,
        };
        let object = ObjectName {
            incarnation: Incarnation([4; 32]),
            seq: 100,
        };
        let other = ObjectName { seq: 101, ..object };
        service.create(birth).await.unwrap();
        service.create(current).await.unwrap();
        let (key, header) = crate::prepare_framed_key(&service, birth, object)
            .await
            .unwrap();
        let mut table = KeyTable::default();
        assert!(
            table
                .add_framed_key(&service, birth, other, &header)
                .await
                .is_err()
        );
        table
            .add_framed_key(&service, birth, object, &header)
            .await
            .unwrap();
        let state = ErasureState::new(database, current.generation, ErasureProfile::Qualified);
        let references = BTreeMap::from([(
            Name::Obj(object),
            ManifestEntry {
                wrapped_under: current.generation,
                summary: Summary::Known(&[]),
            },
        )]);
        let sealed = table
            .seal_publication(&service, current, other, &state, &references, None)
            .await
            .unwrap();
        drop(table);
        service.destroy(&condemn(birth)).await.unwrap();
        assert!(matches!(
            crate::open_framed_key(&service, birth, object, &header).await,
            Err(KeyFailure::Destroyed)
        ));
        let table = KeyTable::open_at_generation(&service, current, other, sealed.as_bytes())
            .await
            .unwrap();
        assert_eq!(&**table.framed_data_key(object, birth).unwrap(), &*key);
        assert!(table.framed_data_key(object, current).is_err());
        assert!(table.framed_data_key(other, birth).is_err());
    }

    #[tokio::test]
    async fn rewrapped_manifest_opens_only_the_named_survivor_after_birth_key_destruction() {
        let service = LocalKeyService::default();
        let database = Incarnation([17; 32]);
        let birth = ServiceGeneration {
            domain: database,
            generation: 1,
        };
        let current = ServiceGeneration {
            domain: database,
            generation: 2,
        };
        service.create(birth).await.unwrap();
        service.create(current).await.unwrap();
        let object = ObjectName {
            incarnation: Incarnation([11; 32]),
            seq: 3,
        };
        let erased = ObjectName { seq: 4, ..object };
        let manifest = ObjectName { seq: 5, ..object };
        let survivor = seal_with_service(&service, birth, object_context(object), b"survivor")
            .await
            .unwrap();
        let erased_bytes = seal_with_service(&service, birth, object_context(erased), b"erased")
            .await
            .unwrap();

        let mut table = KeyTable::default();
        table
            .add_envelope(&service, database, object, survivor.as_bytes())
            .await
            .unwrap();
        let identity = database;
        let initial = ErasureState::new(identity, birth.generation, ErasureProfile::Qualified);
        let Arm::Propose { next: state, .. } = arm(
            &initial,
            Erase {
                at: 9,
                scope: Scope::from_entities([(TableRef::new("public", "people"), Iid([9; 16]))]),
                bound: 9,
            },
            CommittedErase {
                incarnation: identity,
                position: 9,
                digest: [1; 32],
            },
            ArmSample {
                wall_micros: 1,
                monotonic_ns: 1,
            },
            ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap(),
        )
        .unwrap() else {
            panic!()
        };
        let name = Name::Obj(object);
        let expected = BTreeMap::from([(
            name.clone(),
            ManifestEntry {
                wrapped_under: current.generation,
                summary: Summary::Known(&[]),
            },
        )]);
        assert!(
            table
                .seal_publication(&service, current, manifest, &state, &BTreeMap::new(), None)
                .await
                .is_err()
        );
        assert!(
            table
                .seal_publication(&service, birth, manifest, &state, &expected, None)
                .await
                .is_err()
        );
        let tainted = BTreeMap::from([(
            name,
            ManifestEntry {
                wrapped_under: current.generation,
                summary: Summary::Opaque,
            },
        )]);
        assert!(
            table
                .seal_publication(&service, current, manifest, &state, &tainted, None)
                .await
                .is_err()
        );
        let sealed = table
            .seal_publication(&service, current, manifest, &state, &expected, None)
            .await
            .unwrap();
        drop(table);
        service.destroy(&condemn(birth)).await.unwrap();
        assert!(matches!(
            open_in_generation(&service, birth, object_context(object), survivor.as_bytes()).await,
            Err(KeyFailure::Destroyed)
        ));
        assert!(matches!(
            open_in_generation(
                &service,
                current,
                object_context(object),
                survivor.as_bytes()
            )
            .await,
            Err(KeyFailure::InvalidEnvelope(_))
        ));
        let checked = KeyTable::open_at_generation(&service, current, manifest, sealed.as_bytes())
            .await
            .unwrap();
        assert_eq!(checked.objects().collect::<Vec<_>>(), [object]);

        assert!(
            open_with_service(
                &service,
                database,
                object_context(object),
                survivor.as_bytes()
            )
            .await
            .is_err()
        );
        assert!(
            open_with_service(
                &service,
                database,
                object_context(erased),
                erased_bytes.as_bytes()
            )
            .await
            .is_err()
        );

        let (generation, table) = KeyTable::open(&service, database, manifest, sealed.as_bytes())
            .await
            .unwrap();
        assert_eq!(generation, current);
        assert_eq!(
            &*table.open_object(object, survivor.as_bytes()).unwrap(),
            b"survivor"
        );
        assert!(table.open_object(erased, erased_bytes.as_bytes()).is_err());
        assert!(table.open_object(object, erased_bytes.as_bytes()).is_err());
        assert!(
            KeyTable::open(&service, database, erased, sealed.as_bytes())
                .await
                .is_err()
        );
    }
}

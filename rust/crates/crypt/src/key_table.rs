use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use rtdb_reclaim::{
    Incarnation, Name,
    erase::{ErasureState, ManifestEntry, RotationPlan, admit_publish},
};
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    Context, DataKey, Generation, KeyService, SealedRecord, open_with_object_key,
    open_with_service, seal_with_service, unwrap_object_key,
};

const HEADER: &[u8] = b"RTDBKT\x01";
const ENTRY_BYTES: usize = 80;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ObjectName {
    pub producer: [u8; 16],
    pub sequence: u64,
}

impl ObjectName {
    pub fn context(self) -> Context {
        Context::Object {
            producer: self.producer,
            sequence: self.sequence,
        }
    }

    fn key_table_context(self) -> Context {
        Context::ManifestKeyTable {
            producer: self.producer,
            sequence: self.sequence,
        }
    }
}

#[derive(Clone)]
struct UnitKey {
    birth: Generation,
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
        database: Uuid,
        name: ObjectName,
        envelope: &[u8],
    ) -> Result<()> {
        let (birth, key) = unwrap_object_key(service, database, name.context(), envelope).await?;
        self.add(name, UnitKey { birth, key })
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
        open_with_object_key(entry.birth, name.context(), &entry.key, envelope)
    }

    /// Seal the table for the checked publication using its committed erasure snapshot.
    pub async fn seal_publication(
        &self,
        service: &dyn KeyService,
        generation: Generation,
        manifest: ObjectName,
        state: &ErasureState,
        references: &BTreeMap<Name, ManifestEntry<'_>>,
        rotation: Option<(&RotationPlan<Name>, &BTreeMap<Name, BTreeSet<Name>>)>,
    ) -> Result<SealedRecord> {
        if state.identity().ledger != Incarnation(generation.database.as_u128())
            || state.current() != generation.number
            || !self
                .objects()
                .map(Some)
                .eq(references.keys().map(|name| match name {
                    Name::Obj(producer, sequence) => Some(ObjectName {
                        producer: producer.0.to_be_bytes(),
                        sequence: *sequence,
                    }),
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
        seal_with_service(service, generation, manifest.key_table_context(), &bytes).await
    }

    pub async fn open(
        service: &dyn KeyService,
        database: Uuid,
        manifest: ObjectName,
        envelope: &[u8],
    ) -> Result<(Generation, Self)> {
        let clear =
            open_with_service(service, database, manifest.key_table_context(), envelope).await?;
        Ok((clear.generation, Self::decode(&clear.bytes)?))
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
            bytes.extend_from_slice(&name.producer);
            bytes.extend_from_slice(&name.sequence.to_be_bytes());
            bytes.extend_from_slice(entry.birth.database.as_bytes());
            bytes.extend_from_slice(&entry.birth.number.to_be_bytes());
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
            let (producer, suffix) = chunk.split_first_chunk::<16>().ok_or_else(invalid_table)?;
            let (seq, suffix) = suffix.split_first_chunk::<8>().ok_or_else(invalid_table)?;
            let (database, suffix) = suffix.split_first_chunk::<16>().ok_or_else(invalid_table)?;
            let (number, key) = suffix.split_first_chunk::<8>().ok_or_else(invalid_table)?;
            let name = ObjectName {
                producer: *producer,
                sequence: u64::from_be_bytes(*seq),
            };
            if previous.is_some_and(|earlier| earlier >= name) {
                return Err(invalid_table());
            }
            table.add(
                name,
                UnitKey {
                    birth: Generation {
                        database: Uuid::from_bytes(*database),
                        number: u64::from_be_bytes(*number),
                    },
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
        Arm, ArmPolicy, ArmSample, CommittedErase, Erase, ErasureIdentity, ErasureProfile, Scope,
        Summary, arm,
    };
    use rtdb_types::kernel::Incarnation as HistoryIncarnation;
    use rtdb_types::{Iid, TableRef};

    #[derive(Default)]
    struct EmptyDatabase(BTreeMap<Src, SourcePosition>);

    impl SourceWatermarks for EmptyDatabase {
        fn intake_at(&self, _: Src, _: Position) -> Option<SourcePosition> {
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
        fn source(&self, _: Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
            Some(&self.0)
        }
    }

    fn condemn(generation: Generation) -> CondemnedKey {
        let database = Incarnation(generation.database.as_u128());
        let producer = Incarnation(99);
        let name = Name::Key(database, generation.number);
        let initial = install(&State::new(database), 1).unwrap();
        let allocated = initial
            .allocate_key(
                initial.require_installed(1).unwrap(),
                producer,
                database,
                generation.number,
            )
            .unwrap();
        let released = release_allocation(&allocated, producer, name).unwrap();
        let (committed, grants) = grant(
            released.require_installed(1).unwrap(),
            &EmptyDatabase::default(),
            &[name],
        );
        CondemnedKey::from_committed(&committed, grants.into_iter().next().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn rewrapped_manifest_opens_only_the_named_survivor_after_birth_key_destruction() {
        let service = LocalKeyService::default();
        let database = Uuid::from_u128(17);
        let birth = Generation {
            database,
            number: 1,
        };
        let current = Generation {
            database,
            number: 2,
        };
        service.create(birth).await.unwrap();
        service.create(current).await.unwrap();
        let object = ObjectName {
            producer: [11; 16],
            sequence: 3,
        };
        let erased = ObjectName {
            sequence: 4,
            ..object
        };
        let manifest = ObjectName {
            sequence: 5,
            ..object
        };
        let survivor = seal_with_service(&service, birth, object.context(), b"survivor")
            .await
            .unwrap();
        let erased_bytes = seal_with_service(&service, birth, erased.context(), b"erased")
            .await
            .unwrap();

        let mut table = KeyTable::default();
        table
            .add_envelope(&service, database, object, survivor.as_bytes())
            .await
            .unwrap();
        let identity = ErasureIdentity {
            history: HistoryIncarnation([7; 32]),
            ledger: Incarnation(database.as_u128()),
        };
        let initial = ErasureState::new(identity, birth.number, ErasureProfile::Qualified);
        let Arm::Propose { next: state, .. } = arm(
            &initial,
            Erase {
                at: 9,
                scope: Scope::from_entities([(TableRef::new("public", "people"), Iid([9; 16]))]),
                bound: 9,
            },
            CommittedErase {
                incarnation: identity.history,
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
        let name = Name::Obj(
            Incarnation(u128::from_be_bytes(object.producer)),
            object.sequence,
        );
        let expected = BTreeMap::from([(
            name,
            ManifestEntry {
                wrapped_under: current.number,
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
                wrapped_under: current.number,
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
        assert!(
            open_with_service(&service, database, object.context(), survivor.as_bytes())
                .await
                .is_err()
        );
        assert!(
            open_with_service(
                &service,
                database,
                erased.context(),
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

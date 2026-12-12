//! Lazy companions for member-coordinate table declarations.

use std::{collections::BTreeMap, sync::Arc};

use prost::Message;
use rtdb_typed::fence::FenceNamespace;
use rtdb_value::{
    error::Result,
    id::TableRef,
    schema::{Schema, SchemaId},
};

use crate::{
    proto,
    schemas::{SLICED_DEFINITIONS_ID, SLICED_DEFINITIONS_NAME, SLICED_DEFINITIONS_SNAPSHOT_ID, SLICED_DEFINITIONS_SNAPSHOT_NAME},
};

use super::{Definitions, snapshots::{id32, invalid, malformed, required}};

/// A member-coordinate placement qualifier for one definition in the companion table definitions section.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlicedDefinitions(BTreeMap<u32, FenceNamespace>);

impl SlicedDefinitions {
    pub fn new(qualifiers: BTreeMap<u32, FenceNamespace>) -> Option<Self> {
        (!qualifiers.is_empty()).then_some(Self(qualifiers))
    }

    pub fn namespace(&self, ordinal: usize) -> Option<FenceNamespace> {
        self.0.get(&u32::try_from(ordinal).ok()?).copied()
    }

    pub fn insert(&mut self, ordinal: u32, namespace: FenceNamespace) {
        self.0.insert(ordinal, namespace);
    }

    pub fn validate_count(&self, definitions: usize) -> Result<()> {
        if self.0.last_key_value().is_some_and(|(&ordinal, _)| ordinal as usize >= definitions) {
            return Err(invalid("A sliced qualifier names no definition in its transaction"));
        }
        Ok(())
    }
}

fn placement_wire(namespace: FenceNamespace) -> proto::SlicedPlacement {
    proto::SlicedPlacement {
        slice: proto::sliced_placement::Slice::MemberCoordinate as i32,
        tenancy_namespace: namespace.0.to_vec(),
    }
}

fn placement_read(wire: Option<proto::SlicedPlacement>) -> Result<FenceNamespace> {
    let wire = required(wire, "a sliced placement")?;
    if wire.slice != proto::sliced_placement::Slice::MemberCoordinate as i32 {
        return Err(invalid("A sliced placement qualifier requires member coordinates"));
    }
    Ok(FenceNamespace(id32(Some(wire.tenancy_namespace), "a tenancy namespace")?))
}

impl Schema for SlicedDefinitions {
    const NAME: &'static str = SLICED_DEFINITIONS_NAME;
    const ID: SchemaId = SLICED_DEFINITIONS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.0.is_empty() { return Err(invalid("An empty sliced definition section is omitted")); }
        Ok(proto::SlicedDefinitions {
            entries: self.0.iter().map(|(&ordinal, &namespace)| proto::sliced_definitions::Entry {
                definition: Some(ordinal),
                placement: Some(placement_wire(namespace)),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::SlicedDefinitions::decode(bytes).map_err(malformed)?;
        let mut entries = BTreeMap::new();
        for entry in wire.entries {
            let ordinal = required(entry.definition, "the ordinal of a sliced definition")?;
            if entries.insert(ordinal, placement_read(entry.placement)?).is_some() {
                return Err(invalid("A definition has two sliced placement qualifiers"));
            }
        }
        Self::new(entries).ok_or_else(|| invalid("An empty sliced definition section is omitted"))
    }
}

/// The sliced qualifiers of the retained table definitions at a checkpoint.
pub(crate) struct SlicedDefinitionsSnapshot(BTreeMap<(TableRef, u32), FenceNamespace>);

impl SlicedDefinitionsSnapshot {
    pub(super) fn capture(definitions: &Definitions) -> Result<Option<Self>> {
        let mut entries = BTreeMap::new();
        for (table, history) in &definitions.tables {
            for (ordinal, defined) in history.iter().enumerate() {
                if let Some(namespace) = defined.tenancy_namespace {
                    let ordinal = u32::try_from(ordinal).map_err(|_| invalid("A sliced definition ordinal exceeds u32"))?;
                    entries.insert((table.clone(), ordinal), namespace);
                }
            }
        }
        Ok((!entries.is_empty()).then_some(Self(entries)))
    }

    pub(super) fn install(self, definitions: &mut Definitions) -> Result<()> {
        for ((table, ordinal), namespace) in self.0 {
            let history = definitions.tables.get_mut(&table)
                .ok_or_else(|| invalid("A sliced definition snapshot names an absent table"))?;
            let definition = Arc::make_mut(history).get_mut(ordinal as usize)
                .filter(|defined| !defined.definition.dropped)
                .ok_or_else(|| invalid("A sliced definition snapshot names an absent or dropped definition"))?;
            definition.tenancy_namespace = Some(namespace);
        }
        Ok(())
    }
}

impl Schema for SlicedDefinitionsSnapshot {
    const NAME: &'static str = SLICED_DEFINITIONS_SNAPSHOT_NAME;
    const ID: SchemaId = SLICED_DEFINITIONS_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::SlicedDefinitionsSnapshot {
            entries: self.0.iter().map(|((table, ordinal), &namespace)| proto::sliced_definitions_snapshot::Entry {
                schema: Some(table.schema.clone()),
                table: Some(table.table.clone()),
                definition: Some(*ordinal),
                placement: Some(placement_wire(namespace)),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::SlicedDefinitionsSnapshot::decode(bytes).map_err(malformed)?;
        let mut entries = BTreeMap::new();
        for entry in wire.entries {
            let table = TableRef::new(required(entry.schema, "a sliced table's schema")?, required(entry.table, "a sliced table's name")?);
            let ordinal = required(entry.definition, "a retained sliced definition's ordinal")?;
            if entries.insert((table, ordinal), placement_read(entry.placement)?).is_some() {
                return Err(invalid("A retained definition has two sliced placement qualifiers"));
            }
        }
        if entries.is_empty() { return Err(invalid("An empty sliced definition snapshot is omitted")); }
        Ok(Self(entries))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_history::{Entry, admission::SchemaInventory};
    use rtdb_value::{coord::{Cut, SpaceId, TimedCut, Version}, schema::Framed, timestamp::Timestamp};

    use crate::{
        catalog::{publish::ForkEdge, roots::host_inventory},
        history::{DbHead, Head, IndexHead, TableDefinitions},
        meta::{BranchTable, HeadLimits},
        sections::TxBatch,
    };

    use super::*;

    const DATABASE: [u8; 16] = [9; 16];
    const NAMESPACE: FenceNamespace = FenceNamespace([4; 32]);

    fn definition(table: TableRef) -> Result<Vec<rtdb_history::Section>> {
        Ok(vec![
            Framed::encode(&TableDefinitions {
                floor: Timestamp::MIN, defines: vec![(table, BranchTable::default())],
            })?.into_untyped(),
            Framed::encode(&TxBatch { payload: Vec::new(), objects: Vec::new() })?.into_untyped(),
        ])
    }

    #[test]
    fn sliced_definition_qualifier_is_lazy_and_survives_a_checkpoint() -> Result<()> {
        let inventory = host_inventory();
        let table = TableRef::new("app", "custody");
        let genesis = TimedCut { basis: Cut::new(DATABASE, 0), system_time: Timestamp(0) };
        let initial = Head::new(genesis, ())?;
        let opened = initial.index().admitted().admissions(&inventory)?.unwrap();
        assert!(opened.schemas().all(|(family, _)| family != SlicedDefinitions::NAME && family != SlicedDefinitionsSnapshot::NAME));
        let initial = initial.fold(Cut::new(DATABASE, 1), None, None, &Entry::single(&opened)?, &inventory)?;
        assert!(initial.snapshots()?.section(SlicedDefinitionsSnapshot::NAME).is_none());
        let admission = initial.index().admitted().lazy_admissions(&inventory)?.unwrap();
        let admission = Entry::single(&admission)?;
        let admitted_cut = Cut::new(DATABASE, 2);
        assert!(initial.fold(admitted_cut, None, None, &admission, &SchemaInventory::default()).is_err());
        let admitted = initial.fold(admitted_cut, None, None, &admission, &inventory)?;
        let at = Cut::new(DATABASE, 3);
        let mut sections = definition(table.clone())?;
        let section = Framed::encode(&SlicedDefinitions(BTreeMap::from([(0, NAMESPACE)])))?.into_untyped();
        sections.insert(1, section.clone());
        let entry = Entry::new(sections)?;
        assert!(initial.fold(at, Some(Timestamp(3)), None, &entry, &inventory).is_err());
        assert!(admitted.fold(at, Some(Timestamp(3)), None, &Entry::new(vec![section])?, &inventory).is_err());
        let sliced = admitted.fold(at, Some(Timestamp(3)), None, &entry, &inventory)?;
        assert_eq!(sliced.index().tenancy_namespace(&table, admitted_cut), None);
        assert_eq!(sliced.index().tenancy_namespace(&table, at), Some(NAMESPACE));
        let checkpoint = sliced.snapshots()?;
        let restored = Head::<()>::restore(&checkpoint, &inventory)?;
        assert_eq!(restored.index().tenancy_namespace(&table, at), Some(NAMESPACE));
        assert!(restored.index().definition_at(&table, Timestamp(2)).is_none());
        assert!(restored.index().definition_at(&table, Timestamp(3)).is_some());
        assert!(restored.fold(Cut::new(DATABASE, 4), Some(Timestamp(4)), None,
            &Entry::new(definition(table)?)?, &inventory).is_err());
        assert!(IndexHead::is_named_snapshot(SlicedDefinitionsSnapshot::NAME));
        Ok(())
    }

    #[test]
    fn a_fork_repeats_sliced_admissions_only_for_definitions_in_its_birth_root() -> Result<()> {
        let inventory = host_inventory();
        let table = TableRef::new("app", "custody");
        let cut = |version| TimedCut { basis: Cut::new(DATABASE, version), system_time: Timestamp(version as i64) };
        let parent = DbHead::genesis(DATABASE).advance(cut(1))?;
        let parent = parent.admit_schemas(parent.admitted_schemas().lazy_admissions(&inventory)?.unwrap(), &inventory)?
            .advance(cut(2))?
            .with_table_definitions(&[(table, BranchTable::default())],
                SlicedDefinitions::new([(0, NAMESPACE)].into()).as_ref(), Timestamp::MIN)?;
        let edge = ForkEdge { predecessor: SpaceId([9; 32]), through: rtdb_value::coord::Lsn(2), evidence: [5; 32] };
        let child = DbHead::fork_child(&parent, DATABASE, [8; 16], 2, None, edge.clone(), HeadLimits::default())?;
        let before_definition = DbHead::fork_child(&parent, DATABASE, [7; 16], 2, Some(cut(1)), edge, HeadLimits::default())?;
        let admission = child.inherited_birth_admission()?.unwrap();
        assert_eq!(admission.schemas().collect::<Vec<_>>(), [
            (SlicedDefinitions::NAME, SlicedDefinitions::ID), (SlicedDefinitionsSnapshot::NAME, SlicedDefinitionsSnapshot::ID),
        ]);
        assert!(before_definition.inherited_birth_admission()?.is_none());
        Ok(())
    }
}

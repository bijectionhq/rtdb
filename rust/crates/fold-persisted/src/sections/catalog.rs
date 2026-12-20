use prost::Message;
use {rtdb_value::object::ObjectName, rtdb_catalog::publish::RootPublish as KernelRootPublish};
use rtdb_format::catalog::entry::DroppedSketches;
use rtdb_value::schema::{Schema, SchemaId};
use rtdb_catalog::{PublishRecord, proto as catalog_pb};
use rtdb_value::{
    coord::{Lsn, Version},
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

use crate::{
    proto,
    schemas::{
        CATALOG_PUBLISH_ID, CATALOG_PUBLISH_NAME, FLUSH_CUT_ID, FLUSH_CUT_NAME,
        REMOVED_ID, REMOVED_NAME, ROOT_PUBLISH_ID, ROOT_PUBLISH_NAME,
        SKETCHES_DROPPED_ID, SKETCHES_DROPPED_NAME,
    },
};

/// Coverage names a physical publication, even on a stream with a version offset.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RootCovered {
    pub publication: u64,
    pub through: u64,
    pub root: [u8; 32],
}

impl Schema for RootCovered {
    const NAME: &'static str = crate::schemas::ROOT_COVERED_NAME;
    const ID: SchemaId = crate::schemas::ROOT_COVERED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.through >= self.publication { return Err(invalid("Coverage requires a preceding cut")); }
        Ok(proto::RootCovered {
            publication: Some(self.publication), through: Some(self.through), root: Some(self.root.to_vec()),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::RootCovered::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        let missing = || invalid("Coverage requires a publication and exact catalog identity");
        let through = wire.through.ok_or_else(missing)?;
        let publication = wire.publication.filter(|at| through < *at).ok_or_else(missing)?;
        let root = wire.root.and_then(|digest| digest.try_into().ok()).ok_or_else(missing)?;
        Ok(Self { publication, through, root })
    }
}

/// The bytes of a [`FlushCut`]'s seal: Logkeeper's batch seal, `last ‖ previous_last ‖ previous ‖ chain ‖ commit ‖ signature`.
pub const BATCH_SEAL_BYTES: usize = 8 + 8 + 32 + 32 + 32 + 8 + 64;

/// Files a flush or a compaction added to one table's catalog, with each output's catalog descriptor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogPublish(pub PublishRecord);

fn cold_commitment(wire: &catalog_pb::Publication) -> Option<Vec<u8>> {
    use sha2::{Digest as _, Sha256};
    (wire.cold_replacement.is_some() || wire.cold_successor.is_some()).then(|| Sha256::digest(wire.encode_to_vec()).to_vec())
}

impl Schema for CatalogPublish {
    const NAME: &'static str = CATALOG_PUBLISH_NAME;
    const ID: SchemaId = CATALOG_PUBLISH_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        self.0.check_planned()?;
        let wire = catalog_pb::Publication::from(&self.0);
        Ok(proto::CatalogPublish { cold_commitment: cold_commitment(&wire), publication: Some(wire) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::CatalogPublish::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::CatalogPublish> for CatalogPublish {
    type Error = Anomaly;

    fn try_from(publish: proto::CatalogPublish) -> Result<Self> {
        let wire = publish.publication.ok_or_else(|| invalid("A catalog publish requires its publication"))?;
        if cold_commitment(&wire) != publish.cold_commitment {
            return Err(invalid("Cold publication commitment does not match the ordered replacement"));
        }
        let record: PublishRecord = wire.try_into()?;
        record.check_planned()?;
        Ok(Self(record))
    }
}

/// A catalog root covering every position through `through`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootPublish(pub KernelRootPublish);

impl RootPublish {
    pub(crate) fn to_proto(&self) -> Result<proto::RootPublish> {
        if self.0.writer_history_floor > self.0.through.0 {
            return Err(invalid("Root publish writer history floor exceeds its covered position"));
        }
        let frontier = (self.0.frontier != Version(self.0.through.0)).then_some(self.0.frontier.0);
        Ok(proto::RootPublish {
            through: Some(self.0.through.0),
            root: Some(self.0.root.to_vec()),
            codec: Some(self.0.codec),
            chain: Some(self.0.chain.to_vec()),
            fold: Some(self.0.fold.to_vec()),
            t_through: Some(self.0.t_through.0),
            reader_lease_floor: Some(self.0.reader_lease_floor.0),
            writer_history_floor: Some(self.0.writer_history_floor),
            frontier,
        })
    }
}

impl Schema for RootPublish {
    const NAME: &'static str = ROOT_PUBLISH_NAME;
    const ID: SchemaId = ROOT_PUBLISH_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.to_proto()?.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::RootPublish::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::RootPublish> for RootPublish {
    type Error = Anomaly;

    fn try_from(wire: proto::RootPublish) -> Result<Self> {
        let missing = || invalid("A root publish section is missing a required field");
        let digest = |bytes: Option<Vec<u8>>| {
            bytes
                .ok_or_else(missing)?
                .try_into()
                .map_err(|_| invalid("A root publish digest has 32 bytes"))
        };
        let through = wire.through.ok_or_else(missing)?;
        let writer_history_floor = wire.writer_history_floor.ok_or_else(missing)?;
        if writer_history_floor > through {
            return Err(invalid("Root publish writer history floor exceeds its covered position"));
        }
        if wire.frontier == Some(through) {
            return Err(invalid("Root publish repeats its covered position as its frontier"));
        }
        Ok(Self(KernelRootPublish {
            frontier: Version(wire.frontier.unwrap_or(through)),
            through: Lsn(through),
            root: digest(wire.root)?,
            codec: wire.codec.ok_or_else(missing)?,
            chain: digest(wire.chain)?,
            fold: digest(wire.fold)?,
            t_through: Timestamp(wire.t_through.ok_or_else(missing)?),
            reader_lease_floor: Timestamp(wire.reader_lease_floor.ok_or_else(missing)?),
            writer_history_floor,
        }))
    }
}

/// Files garbage collection deleted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Removed {
    pub names: Vec<ObjectName>,
}

impl Schema for Removed {
    const NAME: &'static str = REMOVED_NAME;
    const ID: SchemaId = REMOVED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::Removed {
            names: self.names.iter().map(|name| proto::RemovedObject {
                database_id: Some(name.space.bytes().to_vec()),
                sequence: Some(name.seq),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::Removed::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::Removed> for Removed {
    type Error = Anomaly;

    fn try_from(removed: proto::Removed) -> Result<Self> {
        let names = removed.names.into_iter().map(|name| {
            let space = name.database_id
                .and_then(|bytes| bytes.try_into().ok())
                .map(rtdb_value::object::ObjectSpace::from_bytes)
                .ok_or_else(|| invalid("A removed object requires a 32-byte database id"))?;
            let seq = name.sequence.ok_or_else(|| invalid("A removed object requires its sequence"))?;
            Ok(ObjectName { space, seq })
        }).collect::<Result<_>>()?;
        Ok(Self { names })
    }
}

/// Freezes the live rows through `through_tx` for a flush cut, at the tip the cut's root covers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FlushCut {
    /// A writer's cut of its own tip, the record after it, with its committed seal over that tip.
    Own { through_tx: Version, seal: [u8; BATCH_SEAL_BYTES] },
    /// A claim's cut at the boundary `end`, the predecessor end of the segment whose first record it is: it freezes every
    /// row not yet in files through `end`, and has no `through_tx` when there is none.
    Boundary { end: Lsn, through_tx: Option<Version> },
}

impl FlushCut {
    /// The newest transaction the cut freezes, if any.
    pub fn through_tx(&self) -> Option<Version> {
        match self {
            Self::Own { through_tx, .. } => Some(*through_tx),
            Self::Boundary { through_tx, .. } => *through_tx,
        }
    }

    pub(crate) fn to_proto(&self) -> proto::FlushCut {
        use proto::flush_cut::Tip;
        match self {
            Self::Own { through_tx, seal } => proto::FlushCut { through_tx: Some(through_tx.0), tip: Some(Tip::Seal(seal.to_vec())) },
            Self::Boundary { end, through_tx } => proto::FlushCut { through_tx: through_tx.map(|tx| tx.0), tip: Some(Tip::BoundaryEnd(end.0)) },
        }
    }
}

impl Schema for FlushCut {
    const NAME: &'static str = FLUSH_CUT_NAME;
    const ID: SchemaId = FLUSH_CUT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.to_proto().encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::FlushCut::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::FlushCut> for FlushCut {
    type Error = Anomaly;

    fn try_from(cut: proto::FlushCut) -> Result<Self> {
        use proto::flush_cut::Tip;
        match cut.tip {
            Some(Tip::Seal(seal)) => {
                let through_tx = cut.through_tx.ok_or_else(|| invalid("A flush cut requires its through_tx version"))?;
                let seal = seal.try_into().map_err(|_| invalid("A flush cut's seal has a batch seal's bytes"))?;
                Ok(Self::Own { through_tx: Version(through_tx), seal })
            }
            Some(Tip::BoundaryEnd(end)) => Ok(Self::Boundary { end: Lsn(end), through_tx: cut.through_tx.map(Version) }),
            None => Err(invalid("A flush cut names no tip")),
        }
    }
}

/// Drops column sketches per table through the erased timestamp.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SketchesDropped {
    pub tables: Vec<DroppedSketches>,
}

impl Schema for SketchesDropped {
    const NAME: &'static str = SKETCHES_DROPPED_NAME;
    const ID: SchemaId = SKETCHES_DROPPED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.tables.is_empty() {
            return Err(invalid("A sketch drop names no table"));
        }
        Ok(proto::SketchesDropped {
            tables: self.tables.iter().map(|table| proto::DroppedSketches {
                oid: Some(table.oid),
                through: Some(table.through),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::SketchesDropped::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::SketchesDropped> for SketchesDropped {
    type Error = Anomaly;

    fn try_from(dropped: proto::SketchesDropped) -> Result<Self> {
        if dropped.tables.is_empty() {
            return Err(invalid("A sketch drop names no table"));
        }
        let tables = dropped.tables.into_iter().map(|table| {
            let oid = table.oid.ok_or_else(|| invalid("A sketch drop requires its table oid"))?;
            let through = table.through.ok_or_else(|| invalid("A sketch drop requires its through timestamp"))?;
            Ok(DroppedSketches { oid, through })
        }).collect::<Result<_>>()?;
        Ok(Self { tables })
    }
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SECTION, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use {rtdb_value::object::ObjectRef, rtdb_catalog::publish::Publication};

    fn name(seq: u64) -> ObjectName {
        ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([9; 32]), seq }
    }

    fn publication() -> PublishRecord {
        let pub_ = Publication {
            table_oid: 1,
            base: Lsn(3),
            inputs: vec![],
            tail: Some((Version(3), Version(8))),
            outputs: vec![ObjectRef { name: name(4), digest: [5; 32] }],
            drop_markers_below: None,
            absorbs_erase: Some(Version(2)),
            horizon: None,
        };
        let files = vec![catalog_pb::publication::File {
            data: Some(catalog_pb::publication::PhysicalObject {
                sealed: None,
                name: Some(name(4).into()),
                sha256: Some(vec![5; 32]),
                length: Some(16),
                version: None,
            }),
            trie_key: Some(rtdb_format::table_keys::TrieKey::l0(Version(8)).unwrap().to_string()),
            ..Default::default()
        }];
        PublishRecord::new(&pub_, files).unwrap()
    }

    #[test]
    fn catalog_sections_round_trip_and_refuse_malformed_wire() {
        let publish = CatalogPublish(publication());
        assert_eq!(CatalogPublish::try_decode(&publish.encode().unwrap()).unwrap(), publish);
        assert!(CatalogPublish::try_decode(&proto::CatalogPublish::default().encode_to_vec()).is_err());

        let root = RootPublish(KernelRootPublish {
            frontier: Version(8),
            through: Lsn(8),
            root: [1; 32],
            codec: 2,
            chain: [3; 32],
            fold: [4; 32],
            t_through: Timestamp(-5),
            reader_lease_floor: Timestamp::MIN,
            writer_history_floor: 0,
        });
        assert_eq!(RootPublish::try_decode(&root.encode().unwrap()).unwrap(), root);
        assert!(RootPublish::try_decode(&proto::RootPublish {
            through: Some(8),
            root: Some(vec![1; 32]),
            codec: Some(2),
            chain: Some(vec![3; 32]),
            fold: Some(vec![4; 32]),
            t_through: Some(-5),
            reader_lease_floor: Some(Timestamp::MIN.0),
            writer_history_floor: Some(0),
            frontier: Some(8),
        }.encode_to_vec()).is_err());

        let removed = Removed { names: vec![name(1), name(2)] };
        assert_eq!(Removed::try_decode(&removed.encode().unwrap()).unwrap(), removed);

        let cut = FlushCut::Own { through_tx: Version(11), seal: [12; BATCH_SEAL_BYTES] };
        assert_eq!(FlushCut::try_decode(&cut.encode().unwrap()).unwrap(), cut);
        use proto::flush_cut::Tip;
        assert!(FlushCut::try_decode(&proto::FlushCut { through_tx: Some(11), tip: Some(Tip::Seal(vec![12; 16])) }.encode_to_vec()).is_err());
        assert!(FlushCut::try_decode(&proto::FlushCut { through_tx: None, tip: Some(Tip::Seal(vec![12; BATCH_SEAL_BYTES])) }.encode_to_vec()).is_err(),
            "a writer's own cut names the transaction it freezes through");
        assert!(FlushCut::try_decode(&proto::FlushCut { through_tx: Some(11), tip: None }.encode_to_vec()).is_err());
        for boundary in [FlushCut::Boundary { end: Lsn(7), through_tx: Some(Version(6)) }, FlushCut::Boundary { end: Lsn(7), through_tx: None }] {
            assert_eq!(FlushCut::try_decode(&boundary.encode().unwrap()).unwrap(), boundary);
        }

        let sketches = SketchesDropped {
            tables: vec![DroppedSketches { oid: 3, through: 150 }, DroppedSketches { oid: 9, through: i64::MAX }],
        };
        assert_eq!(SketchesDropped::try_decode(&sketches.encode().unwrap()).unwrap(), sketches);
        assert!(SketchesDropped { tables: vec![] }.encode().is_err());
        assert!(SketchesDropped::try_decode(&proto::SketchesDropped { tables: vec![] }.encode_to_vec()).is_err());
    }

    #[test]
    fn a_publish_adding_a_derived_file_with_no_planned_mark_is_refused() {
        use rtdb_format::trie::proto::ArtefactRecord;
        use rtdb_catalog::proto::publication;
        let derived = publication::DerivedFile {
            object: Some(publication::PhysicalObject {
                sealed: None,
                name: Some(name(40).into()),
                sha256: Some(vec![9; 32]),
                length: Some(16),
                version: None,
            }),
            metadata: Some(ArtefactRecord { kind: Some("entity-history".into()), ..Default::default() }),
            planned: None,
        };
        let unplanned = rtdb_catalog::derived_publication(1, Version(6), vec![(name(7), vec![derived])]).unwrap();
        assert!(CatalogPublish(unplanned.clone()).encode().is_err(), "a writer never appends a derived file with no mark");

        let raw = proto::CatalogPublish {
            publication: Some(catalog_pb::Publication::from(&unplanned)), cold_commitment: None,
        }.encode_to_vec();
        assert!(CatalogPublish::try_decode(&raw).is_err(), "an erase could not tell such a file from one built after it");

        let planned = CatalogPublish(unplanned.planned_under(&[([3; 16], Some(5)), ([4; 16], None)]).unwrap());
        assert_eq!(CatalogPublish::try_decode(&planned.encode().unwrap()).unwrap(), planned);
    }
}

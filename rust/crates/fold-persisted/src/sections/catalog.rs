use prost::Message;
use {rtdb_value::object::{ObjectName, ObjectSpace}, rtdb_catalog::publish::RootPublish as KernelRootPublish};
use rtdb_format::catalog::entry::DroppedSketches;
use rtdb_value::schema::{Schema, SchemaId};
use rtdb_catalog::{PublishRecord, proto as catalog_pb};
use rtdb_value::{
    coord::{Lsn, Version},
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

use root_fields::{RootFields, RootRow};

use crate::{
    proto,
    sections::{RootCovered, fields::{read_many, write_many}},
    schemas::{
        CATALOG_PUBLISH_ID, CATALOG_PUBLISH_NAME, FLUSH_CUT_ID, FLUSH_CUT_NAME,
        REMOVED_ID, REMOVED_NAME, ROOT_PUBLISH_ID, ROOT_PUBLISH_NAME,
        SKETCHES_DROPPED_ID, SKETCHES_DROPPED_NAME,
    },
};

/// Gives back `body`, the contents of a base that names fold encoder `named`, if this build folds with that encoder.
/// A decoder of a base reads its contents only from here, so no state another encoder folded is ever opened.
pub(crate) fn opened_base<T>(named: u64, body: T) -> Result<T> {
    encoder::base(named, body).map_err(|foreign| Anomaly::from_code(
        crate::errors::FOLD_ENCODER, format!(
            "Fold encoder {foreign} wrote this database and this node folds with {FOLD_ENCODER}. The data is whole. \
             Open it with a build of encoder {foreign}, or start a new database",
        ),
    ))
}

impl Schema for RootCovered {
    const NAME: &'static str = crate::schemas::ROOT_COVERED_NAME;
    const ID: SchemaId = crate::schemas::ROOT_COVERED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        self.payload().ok_or_else(|| invalid("Coverage requires a preceding cut"))
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::read_payload(bytes)
            .map_err(|error| invalid(format!("Coverage requires a publication and exact catalog identity: {error}")))
    }
}

mod root_fields;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_wire;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod encoder;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod head_wire;
pub use cut::{BATCH_SEAL_BYTES, FlushCut};
pub use encoder::FOLD_ENCODER;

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
        if !crate::catalog::readback::representable(self.0.through.0) {
            return Err(invalid("Root publish cut exceeds the top-page name space"));
        }
        if self.0.writer_history_floor > self.0.frontier.0 {
            return Err(invalid("Root publish writer history floor exceeds its covered version"));
        }
        Ok(root_fields::root_message(RootRow {
            through: self.0.through,
            root: self.0.root.to_vec(),
            codec: FOLD_ENCODER,
            chain: self.0.chain.to_vec(),
            fold: self.0.fold.to_vec(),
            t_through: self.0.t_through.0,
            reader_lease_floor: self.0.reader_lease_floor.0,
            writer_history_floor: self.0.writer_history_floor,
            frontier: self.0.frontier,
        }))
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
        let stored = root_fields::root(wire);
        let named = stored.codec.ok_or_else(missing)?;
        let RootFields { through, root, codec: _, chain, fold, t_through, reader_lease_floor, writer_history_floor, frontier } =
            opened_base(named, stored)?;
        let digest = |bytes: Option<Vec<u8>>| {
            bytes
                .ok_or_else(missing)?
                .try_into()
                .map_err(|_| invalid("A root publish digest has 32 bytes"))
        };
        let through = through.ok_or_else(missing)?;
        if !crate::catalog::readback::representable(through) {
            return Err(invalid("Root publish cut exceeds the top-page name space"));
        }
        let writer_history_floor = writer_history_floor.ok_or_else(missing)?;
        // The floor is a version, as the frontier is. The versions of an imported or forked line run ahead of its positions.
        let frontier = root_fields::covered_version(through, frontier)
            .ok_or_else(|| invalid("Root publish repeats its covered position as its frontier"))?;
        if writer_history_floor > frontier {
            return Err(invalid("Root publish writer history floor exceeds its covered version"));
        }
        Ok(Self(KernelRootPublish {
            frontier: Version(frontier),
            through: Lsn(through),
            root: digest(root)?,
            chain: digest(chain)?,
            fold: digest(fold)?,
            t_through: Timestamp(t_through.ok_or_else(missing)?),
            reader_lease_floor: Timestamp(reader_lease_floor.ok_or_else(missing)?),
            writer_history_floor,
        }))
    }
}

/// Files of a table that publications took and whose lifetimes its catalog forgets.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Removed {
    pub table_oid: u32,
    pub names: Vec<ObjectName>,
}

impl Schema for Removed {
    const NAME: &'static str = REMOVED_NAME;
    const ID: SchemaId = REMOVED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let names = self.names.iter().map(|name| proto::RemovedObject {
            database_id: Some(name.space.bytes().to_vec()), sequence: Some(name.seq),
        }).collect();
        Ok(proto::Removed { names, table_oid: Some(self.table_oid) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::Removed::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        let table_oid = wire.table_oid.ok_or_else(|| invalid("A removal names no table"))?;
        let names = wire.names.into_iter().map(|name| {
            let space = name.database_id.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| invalid("A removed file lacks its space"))?;
            let seq = name.sequence.ok_or_else(|| invalid("A removed file lacks its number"))?;
            Ok(ObjectName { space: ObjectSpace::from_bytes(space), seq })
        }).collect::<Result<_>>()?;
        let removed = Self { table_oid, names };
        // One form for each content, as the other sections have.
        if removed.encode()? != bytes { return Err(invalid("A removal is not in its one form")); }
        Ok(removed)
    }
}

impl Schema for FlushCut {
    const NAME: &'static str = FLUSH_CUT_NAME;
    const ID: SchemaId = FLUSH_CUT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.payload())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::read_payload(bytes).ok_or_else(|| invalid("A flush cut requires one canonical tip and its applicable version"))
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
        let tables: Vec<_> = self.tables.iter().map(|table| (table.oid, table.through)).collect();
        Ok(write_many(&tables))
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let tables = read_many(bytes).map_err(unread)?;
        if tables.is_empty() {
            return Err(invalid("A sketch drop names no table"));
        }
        Ok(Self { tables: tables.into_iter().map(|(oid, through)| DroppedSketches { oid, through }).collect() })
    }
}

/// Bytes that are not the message of the section that names them.
fn unread(error: rtdb_value::proto_field::FieldError) -> Anomaly { invalid(format!("A section does not decode: {error}")) }

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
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
        PublishRecord::fixture(&pub_, files).unwrap()
    }

    #[test]
    fn flush_cut_matches_the_declared_schema_and_consumes_one_complete_payload() {
        use proto::flush_cut::Tip;

        fn check(cut: FlushCut, through_tx: Option<u64>, tip: Tip) {
            let at = proto::FlushCut { through_tx, tip: None }.encoded_len();
            let wire = proto::FlushCut { through_tx, tip: Some(tip) }.encode_to_vec();
            assert_eq!(cut.encode().unwrap(), wire);
            assert_eq!(FlushCut::try_decode(&wire).unwrap(), cut);
            for end in 0..wire.len() {
                assert!(FlushCut::try_decode(&wire[..end]).is_err());
            }
            for index in [0, at] {
                let mut changed = wire.clone();
                for tag in 0..=u8::MAX {
                    if tag == wire[index] { continue; }
                    changed[index] = tag;
                    assert!(FlushCut::try_decode(&changed).is_err(), "replaced byte {index} with {tag}");
                }
            }
            for trailing in [&[0][..], &[24, 0], &[8, 1], &wire[at..]] {
                assert!(FlushCut::try_decode(&[wire.as_slice(), trailing].concat()).is_err());
            }
        }

        for n in [0, 1, 127, 128, 16_383, 16_384, u64::MAX] {
            let seal = std::array::from_fn(|i| (i as u8).wrapping_add(n as u8));
            check(FlushCut::Own { through_tx: Version(n), seal }, Some(n), Tip::Seal(seal.to_vec()));
            for through_tx in [None, Some(0), Some(n), Some(u64::MAX)] {
                let cut = FlushCut::Boundary { end: Lsn(n), through_tx: through_tx.map(Version) };
                check(cut, through_tx, Tip::BoundaryEnd(n));
            }
        }
    }

    #[test]
    fn flush_cut_refuses_noncanonical_numbers_and_inexact_seal_lengths() {
        for malformed in [
            &[8, 128, 0, 24, 1][..],
            &[24, 128, 0],
            &[24, 255, 255, 255, 255, 255, 255, 255, 255, 255, 2],
            &[8, 1, 8, 1, 24, 1],
            &[24, 1, 8, 1],
        ] {
            assert!(FlushCut::try_decode(malformed).is_err());
        }
        let seal = [0; BATCH_SEAL_BYTES];
        for length in [&[183, 1][..], &[185, 1], &[184, 129, 0]] {
            let wire = [&[8, 0, 18][..], length, &seal].concat();
            assert!(FlushCut::try_decode(&wire).is_err());
        }
        for width in [BATCH_SEAL_BYTES - 1, BATCH_SEAL_BYTES + 1] {
            let wire = proto::FlushCut {
                through_tx: Some(0), tip: Some(proto::flush_cut::Tip::Seal(vec![0; width])),
            }.encode_to_vec();
            assert!(FlushCut::try_decode(&wire).is_err());
        }
    }

    #[test]
    fn the_history_floor_of_a_root_is_bounded_by_its_version_and_not_by_its_log_position() {
        let root = |through, frontier, writer_history_floor| RootPublish(KernelRootPublish {
            frontier: Version(frontier), through: Lsn(through), root: [1; 32], chain: [3; 32], fold: [4; 32],
            t_through: Timestamp(5), reader_lease_floor: Timestamp::MIN, writer_history_floor,
        });
        for held in [root(8, 8, 8), root(0, 40, 40), root(3, 43, 41)] {
            assert_eq!(RootPublish::try_decode(&held.encode().unwrap()).unwrap(), held);
        }
        for (past, bounded) in [(root(8, 8, 9), root(8, 8, 8)), (root(0, 40, 41), root(0, 40, 40))] {
            assert!(past.encode().is_err());
            let mut wire = bounded.to_proto().unwrap();
            wire.writer_history_floor = Some(past.0.writer_history_floor);
            assert!(RootPublish::try_decode(&wire.encode_to_vec()).is_err());
        }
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
            chain: [3; 32],
            fold: [4; 32],
            t_through: Timestamp(-5),
            reader_lease_floor: Timestamp::MIN,
            writer_history_floor: 0,
        });
        assert_eq!(RootPublish::try_decode(&root.encode().unwrap()).unwrap(), root);
        let last = (1_u64 << 62) - 1;
        let upper = RootPublish(KernelRootPublish { through: Lsn(last), frontier: Version(last + 1), ..root.0.clone() });
        assert_eq!(RootPublish::try_decode(&upper.encode().unwrap()).unwrap(), upper);
        let oversized = RootPublish(KernelRootPublish { through: Lsn(last + 1), ..root.0.clone() });
        assert!(oversized.encode().is_err());
        for encoder in [FOLD_ENCODER - 1, FOLD_ENCODER + 1] {
            let foreign = proto::RootPublish { codec: Some(encoder), ..root.to_proto().unwrap() };
            assert_eq!(RootPublish::try_decode(&foreign.encode_to_vec()).unwrap_err().code, crate::errors::FOLD_ENCODER);
        }
        let mut wire = root.to_proto().unwrap();
        wire.through = Some(last + 1);
        assert!(RootPublish::try_decode(&wire.encode_to_vec()).is_err());
        assert!(RootPublish::try_decode(&proto::RootPublish {
            through: Some(8),
            root: Some(vec![1; 32]),
            codec: Some(FOLD_ENCODER),
            chain: Some(vec![3; 32]),
            fold: Some(vec![4; 32]),
            t_through: Some(-5),
            reader_lease_floor: Some(Timestamp::MIN.0),
            writer_history_floor: Some(0),
            frontier: Some(8),
        }.encode_to_vec()).is_err());

        let removed = Removed { table_oid: 7, names: vec![name(1), name(2)] };
        assert_eq!(Removed::try_decode(&removed.encode().unwrap()).unwrap(), removed);
        assert!(Removed::try_decode(&proto::Removed { names: vec![], table_oid: None }.encode_to_vec()).is_err());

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
            metadata: Some(ArtefactRecord { kind: Some("entity-history".into()), scope: Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32), ..Default::default() }),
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

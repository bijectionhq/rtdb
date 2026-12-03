use prost::Message;
use rtdb_types::{Anomaly, Result, TableRef, kernel::{self, Digest, Incarnation, ObjectRef, Pos}};
use sha2::{Digest as _, Sha256};

use crate::log::proto::{self, publication};

impl publication::File {
    /// The exact descriptor bytes retained by a catalog image.
    pub fn descriptor_body(&self) -> Vec<u8> {
        self.encode_to_vec()
    }

    /// Decodes the canonical file body stored by a catalog image.
    pub fn decode_descriptor_body(bytes: &[u8]) -> Result<Self> {
        let file = Self::decode(bytes).map_err(invalid_descriptor)?;
        if file.descriptor_body() != bytes {
            return Err(invalid_descriptor(
                "Noncanonical publication file descriptor",
            ));
        }
        Ok(file)
    }

    /// Commits to the canonical Rust protobuf body of one published file descriptor.
    pub fn descriptor_digest(&self) -> Digest {
        Sha256::digest(self.descriptor_body()).into()
    }
}

impl From<kernel::ObjectName> for publication::ObjectName {
    fn from(name: kernel::ObjectName) -> Self {
        Self { incarnation: Some(name.incarnation.0.to_vec()), sequence: Some(name.seq) }
    }
}

impl TryFrom<publication::ObjectName> for kernel::ObjectName {
    type Error = Anomaly;

    fn try_from(wire: publication::ObjectName) -> Result<Self> {
        Ok(Self {
            incarnation: Incarnation(digest(wire.incarnation, "object name incarnation")?),
            seq: wire.sequence.ok_or_else(|| missing("object name sequence"))?,
        })
    }
}

/// A kernel output names its data object and the object's digest; the descriptor's other fields stay unset.
impl From<ObjectRef> for publication::File {
    fn from(output: ObjectRef) -> Self {
        Self {
            data: Some(publication::PhysicalObject {
                name: Some(output.name.into()),
                sha256: Some(output.digest.to_vec()),
                ..Default::default()
            }),
            ..Default::default()
        }
    }
}

/// Projects a file descriptor onto the kernel's view of it: the data object's name and digest.
impl TryFrom<publication::File> for ObjectRef {
    type Error = Anomaly;

    fn try_from(file: publication::File) -> Result<Self> {
        let data = file.data.ok_or_else(|| missing("output data object"))?;
        Ok(Self {
            name: data.name.ok_or_else(|| missing("output data object name"))?.try_into()?,
            digest: digest(data.sha256, "output data object digest")?,
        })
    }
}

impl From<kernel::Publication> for proto::Publication {
    fn from(publication: kernel::Publication) -> Self {
        let kernel::Publication { table, base, inputs, tail, outputs, drop_markers_below, absorbs_erase } = publication;
        Self {
            table: Some(publication::Table { schema: Some(table.schema), name: Some(table.table) }),
            base: Some(base.0),
            inputs: inputs.into_iter().map(Into::into).collect(),
            tail: tail.map(|(lower, upper)| publication::Tail { lower: Some(lower.0), upper: Some(upper.0) }),
            outputs: outputs.into_iter().map(Into::into).collect(),
            drop_markers_below: drop_markers_below.map(|position| position.0),
            absorbs_erase: absorbs_erase.map(|position| position.0),
        }
    }
}

impl TryFrom<proto::Publication> for kernel::Publication {
    type Error = Anomaly;

    fn try_from(wire: proto::Publication) -> Result<Self> {
        let table = wire.table.ok_or_else(|| missing("publication table"))?;
        let tail = wire.tail.map(|tail| -> Result<_> {
            let lower = Pos(tail.lower.ok_or_else(|| missing("publication tail lower bound"))?);
            let upper = Pos(tail.upper.ok_or_else(|| missing("publication tail upper bound"))?);
            if lower >= upper {
                return Err(invalid_publication("Publication tail is empty or reversed"));
            }
            Ok((lower, upper))
        }).transpose()?;
        Ok(Self {
            table: TableRef::new(table.schema.ok_or_else(|| missing("publication table schema"))?,
                table.name.ok_or_else(|| missing("publication table name"))?),
            base: Pos(wire.base.ok_or_else(|| missing("publication base"))?),
            inputs: wire.inputs.into_iter().map(kernel::ObjectName::try_from).collect::<Result<_>>()?,
            tail,
            outputs: wire.outputs.into_iter().map(ObjectRef::try_from).collect::<Result<_>>()?,
            drop_markers_below: wire.drop_markers_below.map(Pos),
            absorbs_erase: wire.absorbs_erase.map(Pos),
        })
    }
}

impl From<kernel::Removed> for proto::Removed {
    fn from(removed: kernel::Removed) -> Self {
        Self { names: removed.names.into_iter().map(Into::into).collect() }
    }
}

impl TryFrom<proto::Removed> for kernel::Removed {
    type Error = Anomaly;

    fn try_from(wire: proto::Removed) -> Result<Self> {
        Ok(Self { names: wire.names.into_iter().map(kernel::ObjectName::try_from).collect::<Result<_>>()? })
    }
}

fn digest(bytes: Option<Vec<u8>>, field: &str) -> Result<Digest> {
    bytes.ok_or_else(|| missing(field))?.try_into()
        .map_err(|_| invalid_publication(format!("Publication {field} is not 32 bytes")))
}

fn missing(field: &str) -> Anomaly {
    invalid_publication(format!("Publication is missing its {field}"))
}

fn invalid_publication(message: impl Into<String>) -> Anomaly {
    Anomaly::incorrect("rtdb.format/invalid-publication", message)
}

fn invalid_descriptor(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.format/publication-descriptor", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publication_descriptor_digest_hashes_only_the_file_body() {
        let file = publication::File {
            trie_key: Some("test".into()),
            ..Default::default()
        };
        let body = file.descriptor_body();
        assert_eq!(body.as_slice(), b"\x22\x04test");
        assert_eq!(
            publication::File::decode_descriptor_body(&body).unwrap(),
            file
        );
        assert_eq!(
            file.descriptor_digest(),
            [
                0xce, 0xd4, 0xdd, 0x9c, 0xbb, 0xcc, 0x37, 0x14, 0xf7, 0x18, 0x46, 0x2b, 0xb5, 0x78,
                0x7a, 0x6a, 0x6d, 0x7e, 0x70, 0xd0, 0x3c, 0x56, 0xe7, 0x99, 0xfb, 0x0c, 0xd1, 0x7f,
                0x41, 0x99, 0xde, 0x47,
            ]
        );
        let metadata = publication::PhysicalObject {
            sha256: Some(vec![1; 32]),
            ..Default::default()
        };
        assert_ne!(
            publication::File {
                metadata: Some(metadata),
                ..file.clone()
            }
            .descriptor_digest(),
            file.descriptor_digest(),
        );
    }

    fn kernel_publication() -> kernel::Publication {
        let name = |seq| kernel::ObjectName { incarnation: Incarnation([3; 32]), seq };
        kernel::Publication {
            table: TableRef::new("public", "inventory"),
            base: Pos(4),
            inputs: vec![name(1), name(2)],
            tail: Some((Pos(4), Pos(9))),
            outputs: vec![ObjectRef { name: name(7), digest: [8; 32] }],
            drop_markers_below: Some(Pos(2)),
            absorbs_erase: None,
        }
    }

    #[test]
    fn kernel_publication_round_trips_through_its_wire_form() {
        let publication = kernel_publication();
        let wire = proto::Publication::from(publication.clone());
        let decoded = proto::Publication::decode(wire.encode_to_vec().as_slice()).unwrap();
        assert_eq!(kernel::Publication::try_from(decoded).unwrap(), publication);
        let removed = kernel::Removed { names: publication.inputs.clone() };
        assert_eq!(kernel::Removed::try_from(proto::Removed::from(removed.clone())).unwrap(), removed);
    }

    #[test]
    fn kernel_publication_refuses_a_missing_field_or_an_empty_tail() {
        let wire = proto::Publication::from(kernel_publication());
        assert!(kernel::Publication::try_from(proto::Publication { base: None, ..wire.clone() }).is_err());
        assert!(kernel::Publication::try_from(proto::Publication {
            tail: Some(publication::Tail { lower: Some(9), upper: Some(9) }),
            ..wire.clone()
        }).is_err());
        let mut short = wire;
        short.inputs[0].incarnation = Some(vec![3; 31]);
        assert!(kernel::Publication::try_from(short).is_err());
    }

    #[test]
    fn publication_descriptor_decode_requires_the_exact_canonical_body() {
        let file = publication::File {
            trie_key: Some("test".into()),
            ..Default::default()
        };
        let body = file.descriptor_body();
        for suffix in [body.as_slice(), b"\xa0\x06\x01".as_slice()] {
            let reencoded = [body.as_slice(), suffix].concat();
            assert_eq!(
                publication::File::decode(reencoded.as_slice()).unwrap(),
                file
            );
            assert!(publication::File::decode_descriptor_body(&reencoded).is_err());
        }
        let truncated = &body[..body.len() - 1];
        assert!(publication::File::decode_descriptor_body(truncated).is_err());
    }
}

//! A published object's physical identity, as a trie's catalog entry records it.

use super::proto;
use rtdb_format_keys::DataFormat;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod version;

impl proto::TrieMetadata {
    pub fn record_format(&mut self, format: DataFormat) {
        use proto::trie_metadata::Encoding;
        self.data_format = Some(match format {
            DataFormat::ArrowIpc => Encoding::ArrowIpc,
            DataFormat::Parquet => Encoding::Parquet,
        } as i32);
    }
}

impl From<rtdb_storage_encoding::position::PhysicalObjectVersion> for proto::PublishedObjectVersion {
    fn from(object: rtdb_storage_encoding::position::PhysicalObjectVersion) -> Self {
        let rtdb_storage_encoding::position::PhysicalObjectVersion { namespace, key, version } = object;
        let version::Fields { bucket, key, version, terminal } = version::write(namespace.bucket, key, version);
        Self { bucket, endpoint: namespace.endpoint, region: namespace.region, key, version, terminal }
    }
}

impl From<rtdb_storage_encoding::position::PhysicalObjectPublication> for proto::PublishedObjectVersion {
    fn from(publication: rtdb_storage_encoding::position::PhysicalObjectPublication) -> Self {
        match publication {
            rtdb_storage_encoding::position::PhysicalObjectPublication::Version(version) => version.into(),
            rtdb_storage_encoding::position::PhysicalObjectPublication::Terminal(publication) => {
                let rtdb_storage_encoding::position::TerminalObjectPublication { namespace, key, allocation, etag } = publication;
                Self { bucket: Some(namespace.bucket), endpoint: namespace.endpoint, region: namespace.region,
                    key: Some(key), version: None, terminal: Some(proto::TerminalPublication {
                        allocation: Some(allocation.as_bytes().to_vec()), etag: Some(etag),
                    }) }
            }
        }
    }
}

impl proto::PublishedObjectVersion {
    pub fn physical_version(&self) -> Option<rtdb_storage_encoding::position::PhysicalObjectVersion> {
        let (bucket, key, version) = version::read(version::Fields {
            bucket: self.bucket.as_ref(), key: self.key.as_ref(),
            version: self.version.as_ref(), terminal: self.terminal.as_ref(),
        })?;
        Some(rtdb_storage_encoding::position::PhysicalObjectVersion {
            namespace: rtdb_storage_encoding::position::ObjectNamespace {
                bucket: bucket.clone(), endpoint: self.endpoint.clone(), region: self.region.clone(),
            },
            key: key.clone(), version: version.clone(),
        })
    }
}

#[cfg(test)]
#[test]
fn a_physical_version_survives_the_wire_only_with_all_fields_and_no_terminal() {
    use prost::Message;
    use rtdb_storage_encoding::position::{ObjectNamespace, PhysicalObjectVersion};
    use proto::PublishedObjectVersion;

    let object = PhysicalObjectVersion {
        namespace: ObjectNamespace { bucket: "b".into(), endpoint: Some("host".into()), region: None },
        key: "a%2Fb".into(), version: "v".into(),
    };
    let bytes = PublishedObjectVersion::from(object.clone()).encode_to_vec();
    let stored = PublishedObjectVersion::decode(bytes.as_slice()).unwrap();
    assert_eq!(stored.physical_version(), Some(object));
    for incomplete in [
        PublishedObjectVersion { bucket: None, ..stored.clone() },
        PublishedObjectVersion { key: None, ..stored.clone() },
        PublishedObjectVersion { version: None, ..stored.clone() },
        PublishedObjectVersion { terminal: Some(proto::TerminalPublication::default()), ..stored },
    ] {
        assert_eq!(incomplete.physical_version(), None);
    }
}

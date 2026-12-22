//! A published object's physical identity, as a trie's catalog entry records it.

use super::proto;
use crate::DataFormat;

impl proto::TrieMetadata {
    pub fn record_format(&mut self, format: DataFormat) {
        use proto::trie_metadata::Encoding;
        self.data_format = Some(match format {
            DataFormat::ArrowIpc => Encoding::ArrowIpc,
            DataFormat::Parquet => Encoding::Parquet,
        } as i32);
    }
}

impl From<rtdb_value::position::PhysicalObjectVersion> for proto::PublishedObjectVersion {
    fn from(object: rtdb_value::position::PhysicalObjectVersion) -> Self {
        let rtdb_value::position::PhysicalObjectVersion { namespace, key, version } = object;
        Self { bucket: Some(namespace.bucket), endpoint: namespace.endpoint, region: namespace.region,
            key: Some(key), version: Some(version), terminal: None }
    }
}

impl From<rtdb_value::position::PhysicalObjectPublication> for proto::PublishedObjectVersion {
    fn from(publication: rtdb_value::position::PhysicalObjectPublication) -> Self {
        match publication {
            rtdb_value::position::PhysicalObjectPublication::Version(version) => version.into(),
            rtdb_value::position::PhysicalObjectPublication::Terminal(publication) => {
                let rtdb_value::position::TerminalObjectPublication { namespace, key, allocation, etag } = publication;
                Self { bucket: Some(namespace.bucket), endpoint: namespace.endpoint, region: namespace.region,
                    key: Some(key), version: None, terminal: Some(proto::TerminalPublication {
                        allocation: Some(allocation.as_bytes().to_vec()), etag: Some(etag),
                    }) }
            }
        }
    }
}

impl proto::PublishedObjectVersion {
    pub fn physical_version(&self) -> Option<rtdb_value::position::PhysicalObjectVersion> {
        if self.terminal.is_some() { return None; }
        Some(rtdb_value::position::PhysicalObjectVersion {
            namespace: rtdb_value::position::ObjectNamespace {
                bucket: self.bucket.clone()?, endpoint: self.endpoint.clone(), region: self.region.clone(),
            },
            key: self.key.clone()?, version: self.version.clone()?,
        })
    }

    pub fn terminal_publication(&self) -> Option<rtdb_value::position::TerminalObjectPublication> {
        if self.version.is_some() { return None; }
        let terminal = self.terminal.as_ref()?;
        let allocation = uuid::Uuid::from_slice(terminal.allocation.as_deref()?).ok()?;
        if allocation.is_nil() { return None; }
        Some(rtdb_value::position::TerminalObjectPublication {
            namespace: rtdb_value::position::ObjectNamespace {
                bucket: self.bucket.clone()?, endpoint: self.endpoint.clone(), region: self.region.clone(),
            },
            key: self.key.clone()?, allocation, etag: terminal.etag.clone()?,
        })
    }
}

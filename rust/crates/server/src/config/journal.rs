use std::{
    fs::File,
    io::{Read, Write},
    num::NonZeroU64,
    path::{Path, PathBuf},
};

use rtdb_stream_journal::{
    Credentials, Genesis, JournalBinding, JournalTrustAnchor, StreamId,
    text::{genesis_from_text, genesis_to_text, stream_from_text, stream_to_text},
};
use rtdb_types::{Anomaly, Result};
use serde::Deserialize;

use super::invalid;

#[cfg(feature = "s3")]
mod installed;
#[cfg(feature = "s3")]
pub(crate) use installed::InstalledJournal;

const MAX_BINDING_BYTES: u64 = 64 * 1024;

/// The journal binding supplied to Multi describes where its
/// Logkeeper journal is, what it trusts and which stream is its root. RTDB
/// does no placement, so the URL only discovers keepers; streams go where
/// Logkeeper's roster puts them.
///
/// ```json
/// { "url": "logkeeper+tls://UUID@HOST:PORT,...", "anchor": "anchor",
///   "tls_dir": "clients/rtdb",
///   "root": "<32 hex digits>", "root_genesis": "<hex>" }
/// ```
///
/// Relative paths are relative to the file's directory. `rtdb multi-journal
/// init` writes `root` and `root_genesis`, the root stream's record, before it
/// creates the stream; Multi refuses a file without them.
#[derive(Clone, Debug)]
pub struct JournalFile {
    pub url: String,
    pub anchor: JournalTrustAnchor,
    pub tls_dir: PathBuf,
    pub root: StreamId,
    pub root_genesis: Genesis,
    pub stream_quota_bytes: Option<NonZeroU64>,
}

/// A binding file as `logkeeper dev` leaves it, with or without its root.
#[derive(Clone, Debug)]
pub(crate) struct JournalSite {
    pub url: String,
    pub anchor: JournalTrustAnchor,
    pub tls_dir: PathBuf,
    pub root: Option<(StreamId, Genesis)>,
    pub stream_quota_bytes: Option<NonZeroU64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Raw {
    url: String,
    anchor: PathBuf,
    tls_dir: PathBuf,
    root: Option<String>,
    root_genesis: Option<String>,
    stream_quota_bytes: Option<NonZeroU64>,
}

impl JournalSite {
    /// - Errors: an unreadable or oversized file, an unknown or missing key
    ///   (including `anchor`), a URL that is not `logkeeper+tls://`, an anchor
    ///   file that is missing or is not a Logkeeper anchor, a `tls_dir` that is
    ///   not a directory, or a `root` without its `root_genesis` (or the
    ///   reverse) or whose stream is not the ID of its genesis.
    pub(crate) fn read(path: &Path) -> Result<Self> {
        let bytes = read_limited(path)?;
        let raw: Raw = serde_json::from_slice(&bytes).map_err(|error| invalid(format!("Invalid journal binding {}: {error}", path.display())))?;
        let base = path.parent().unwrap_or_else(|| Path::new("."));
        validate_url(&raw.url)?;
        let anchor_path = base.join(&raw.anchor);
        let anchor = JournalTrustAnchor::read(&anchor_path)
            .map_err(|error| invalid(format!("Invalid journal anchor {}: {error}", anchor_path.display())))?;
        let tls_dir = base.join(&raw.tls_dir);
        if !tls_dir.is_dir() {
            return Err(invalid("A journal binding tls_dir is a directory of client credentials"));
        }
        let root = match (raw.root, raw.root_genesis) {
            (None, None) => None,
            (Some(root), Some(genesis)) => Some(parse_root(&root, &genesis)?),
            _ => return Err(invalid("A journal binding records root and root_genesis together")),
        };
        Ok(Self { url: raw.url, anchor, tls_dir, root, stream_quota_bytes: raw.stream_quota_bytes })
    }

    /// The client credentials in `tls_dir`: `certificate.pem`,
    /// `private-key.pem` and `ca.pem`.
    pub(crate) fn credentials(&self) -> Credentials {
        Credentials {
            certificate: self.tls_dir.join("certificate.pem"),
            private_key: self.tls_dir.join("private-key.pem"),
            ca: self.tls_dir.join("ca.pem"),
        }
    }

    /// Adds `root` and `root_genesis` to the file at `path`, durably and
    /// atomically, keeping its other keys. This is the root stream's record:
    /// it commits before the stream is created.
    pub(crate) fn record_root(&self, path: &Path, root: StreamId, genesis: &Genesis) -> Result<()> {
        let unwritable = |error: std::io::Error| Anomaly::incorrect("rtdb/journal-binding", format!("Write journal binding {}: {error}", path.display()));
        let mut file: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(&read_limited(path)?)
            .map_err(|error| invalid(format!("Invalid journal binding {}: {error}", path.display())))?;
        file.insert("root".into(), stream_to_text(root).into());
        file.insert("root_genesis".into(), genesis_to_text(genesis).into());
        let mut text = serde_json::to_vec_pretty(&file).map_err(|error| invalid(error.to_string()))?;
        text.push(b'\n');
        let temporary = path.with_extension("root.tmp");
        let mut written = File::create(&temporary).map_err(unwritable)?;
        written.write_all(&text).and_then(|()| written.sync_all()).map_err(unwritable)?;
        std::fs::rename(&temporary, path).map_err(unwritable)?;
        if let Some(directory) = path.parent().filter(|directory| !directory.as_os_str().is_empty()) {
            File::open(directory).and_then(|directory| directory.sync_all()).map_err(unwritable)?;
        }
        Ok(())
    }
}

impl JournalFile {
    /// - Errors: those of the site, and a file that records no root stream:
    ///   run `rtdb multi-journal init` first.
    pub fn read(path: &Path) -> Result<Self> {
        let JournalSite { url, anchor, tls_dir, root, stream_quota_bytes } = JournalSite::read(path)?;
        let (root, root_genesis) = root.ok_or_else(|| {
            invalid(format!("Journal binding {} has no root stream: run `rtdb multi-journal init --journal FILE`", path.display()))
        })?;
        Ok(Self { url, anchor, tls_dir, root, root_genesis, stream_quota_bytes })
    }

    /// The client credentials in `tls_dir`: `certificate.pem`,
    /// `private-key.pem` and `ca.pem`.
    pub fn credentials(&self) -> Credentials {
        Credentials {
            certificate: self.tls_dir.join("certificate.pem"),
            private_key: self.tls_dir.join("private-key.pem"),
            ca: self.tls_dir.join("ca.pem"),
        }
    }

    /// The binding `StreamJournal::connect` takes.
    pub fn binding(&self) -> JournalBinding {
        JournalBinding {
            url: self.url.clone(),
            anchor: self.anchor.clone(),
            root: self.root,
            root_genesis: self.root_genesis.clone(),
            stream_quota_bytes: self.stream_quota_bytes,
            tls_dir: self.tls_dir.clone(),
        }
    }
}

fn validate_url(url: &str) -> Result<()> {
    rtdb_stream_journal::validate_named_url(url)
        .map_err(|_| invalid("A journal binding requires named keepers in logkeeper+tls://UUID@HOST:PORT,..."))
}

fn parse_root(root: &str, genesis: &str) -> Result<(StreamId, Genesis)> {
    let (Some(root), Some(genesis)) = (stream_from_text(root), genesis_from_text(genesis)) else {
        return Err(invalid("A journal binding root is 32 hex digits and its root_genesis is hex"));
    };
    if genesis.stream_id() != root {
        return Err(invalid("A journal binding root is not the ID of its root_genesis"));
    }
    Ok((root, genesis))
}

fn read_limited(path: &Path) -> Result<Vec<u8>> {
    let unreadable = |error: std::io::Error| Anomaly::incorrect("rtdb/journal-binding", format!("Read journal binding {}: {error}", path.display()));
    let mut bytes = Vec::new();
    File::open(path).map_err(unreadable)?.take(MAX_BINDING_BYTES + 1).read_to_end(&mut bytes).map_err(unreadable)?;
    if bytes.len() as u64 > MAX_BINDING_BYTES {
        return Err(invalid("A journal binding file exceeds 64 KiB"));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    const URL: &str = concat!(
        "logkeeper+tls://00000000-0000-0000-0000-000000000001@127.0.0.1:7001,",
        "00000000-0000-0000-0000-000000000002@127.0.0.1:7002,",
        "00000000-0000-0000-0000-000000000003@127.0.0.1:7003",
    );

    /// A binding in a fresh directory whose anchor is `anchor` (None omits the key).
    fn write(directory: &Path, anchor: Option<&str>, extra: &str) -> PathBuf {
        std::fs::create_dir_all(directory.join("tls")).unwrap();
        let anchor = anchor.map(|name| format!(r#""anchor": "{name}","#)).unwrap_or_default();
        let path = directory.join("journal.json");
        std::fs::write(&path, format!(r#"{{ "url": "{URL}", {anchor} {extra} "tls_dir": "tls" }}"#)).unwrap();
        path
    }

    #[test]
    fn refuses_a_missing_anchor() {
        let directory = tempfile::tempdir().unwrap();
        let error = JournalSite::read(&write(directory.path(), None, "")).err().unwrap();
        assert!(error.to_string().contains("anchor"), "{error}");
    }

    #[test]
    fn refuses_an_anchor_file_that_is_absent_or_not_an_anchor() {
        let directory = tempfile::tempdir().unwrap();
        assert!(JournalSite::read(&write(directory.path(), Some("anchor"), "")).is_err());
        std::fs::write(directory.path().join("anchor"), b"not an anchor").unwrap();
        assert!(JournalSite::read(&write(directory.path(), Some("anchor"), "")).is_err());
    }

    #[test]
    fn refuses_foreign_urls_unknown_keys_and_a_missing_credentials_directory() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("anchor"), b"x").unwrap();
        let path = write(directory.path(), Some("anchor"), r#""consensus": true,"#);
        assert!(JournalSite::read(&path).err().unwrap().to_string().contains("consensus"));
        std::fs::write(&path, r#"{ "url": "logkeeper-consensus:///journal.json", "anchor": "anchor", "tls_dir": "tls" }"#).unwrap();
        assert!(JournalSite::read(&path).err().unwrap().to_string().contains("logkeeper+tls"));
        std::fs::write(&path, format!(r#"{{ "url": "{URL}", "anchor": "anchor", "tls_dir": "absent" }}"#)).unwrap();
        assert!(JournalSite::read(&path).is_err());
    }

    #[tokio::test]
    async fn the_root_is_required_by_multi_and_checked_against_its_genesis() {
        use rtdb_stream_journal::testing::{Cluster, Options};

        let directory = tempfile::tempdir().unwrap();
        let cluster = Cluster::in_memory(Options::new(["urn:logkeeper:client:test"])).await.unwrap();
        cluster.anchor().write_to(&mut File::create(directory.path().join("anchor")).unwrap()).unwrap();
        let unrooted = write(directory.path(), Some("anchor"), "");
        assert!(JournalSite::read(&unrooted).unwrap().root.is_none());
        let error = JournalFile::read(&unrooted).err().unwrap();
        assert!(error.to_string().contains("multi-journal init"), "{error}");

        let genesis = Genesis::new(Bytes::from_static(b"root genesis"));
        let site = JournalSite::read(&unrooted).unwrap();
        site.record_root(&unrooted, genesis.stream_id(), &genesis).unwrap();
        let rooted = JournalFile::read(&unrooted).unwrap();
        assert_eq!((rooted.root, rooted.root_genesis.clone()), (genesis.stream_id(), genesis.clone()));
        assert_eq!(rooted.binding().root, genesis.stream_id());
        // The other keys survive the record.
        assert_eq!(rooted.tls_dir, directory.path().join("tls"));

        let halves = [
            format!(r#""root": "{}","#, stream_to_text(genesis.stream_id())),
            format!(r#""root_genesis": "{}","#, genesis_to_text(&genesis)),
            format!(r#""root": "{}", "root_genesis": "{}","#, stream_to_text(StreamId(1)), genesis_to_text(&genesis)),
            format!(r#""root": "xyz", "root_genesis": "{}","#, genesis_to_text(&genesis)),
        ];
        for extra in halves {
            assert!(JournalSite::read(&write(directory.path(), Some("anchor"), &extra)).is_err(), "{extra}");
        }
    }
}

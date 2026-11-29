use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};

use rtdb_stream_journal::{Anchor, Credentials};
use rtdb_types::{Anomaly, Result};
use serde::Deserialize;

use super::invalid;

const MAX_BINDING_BYTES: u64 = 64 * 1024;
const SCHEME: &str = "logkeeper+tls://";

/// The journal binding file named by `journal: FILE`: where Multi's
/// Logkeeper journal is and what it trusts. RTDB does no placement, so the
/// URL only discovers keepers; streams go where Logkeeper's roster puts them.
///
/// ```json
/// { "url": "logkeeper+tls://UUID@HOST:PORT,...", "anchor": "anchor",
///   "root": "<stream id>", "root_genesis": "<base64>", "tls_dir": "clients/rtdb" }
/// ```
///
/// Relative paths are relative to the file's directory. `root` and
/// `root_genesis` are written by `rtdb multi-journal init` (R1) and are
/// absent before it.
#[derive(Clone, Debug)]
pub struct JournalFile {
    pub url: String,
    pub anchor: Anchor,
    pub tls_dir: PathBuf,
    pub root: Option<String>,
    pub root_genesis: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Raw {
    url: String,
    anchor: PathBuf,
    tls_dir: PathBuf,
    root: Option<String>,
    root_genesis: Option<String>,
}

impl JournalFile {
    /// - Errors: an unreadable or oversized file, an unknown or missing key
    ///   (including `anchor`), a URL that is not `logkeeper+tls://`, an anchor
    ///   file that is missing or is not a Logkeeper anchor, or a `tls_dir`
    ///   that is not a directory.
    pub fn read(path: &Path) -> Result<Self> {
        let bytes = read_limited(path)?;
        let raw: Raw = serde_json::from_slice(&bytes).map_err(|error| invalid(format!("Invalid journal binding {}: {error}", path.display())))?;
        let base = path.parent().unwrap_or_else(|| Path::new("."));
        if !raw.url.strip_prefix(SCHEME).is_some_and(|entries| entries.split(',').all(|entry| !entry.is_empty())) {
            return Err(invalid("A journal binding url is logkeeper+tls://HOST:PORT,..."));
        }
        let anchor_path = base.join(&raw.anchor);
        let anchor = File::open(&anchor_path)
            .and_then(|mut file| Anchor::read(&mut file))
            .map_err(|error| invalid(format!("Invalid journal anchor {}: {error}", anchor_path.display())))?;
        let tls_dir = base.join(&raw.tls_dir);
        if !tls_dir.is_dir() {
            return Err(invalid("A journal binding tls_dir is a directory of client credentials"));
        }
        Ok(Self { url: raw.url, anchor, tls_dir, root: raw.root, root_genesis: raw.root_genesis })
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
    use super::*;

    /// A binding in a fresh directory whose anchor is `anchor` (None omits the key).
    fn write(directory: &Path, anchor: Option<&str>, extra: &str) -> PathBuf {
        std::fs::create_dir_all(directory.join("tls")).unwrap();
        let anchor = anchor.map(|name| format!(r#""anchor": "{name}","#)).unwrap_or_default();
        let path = directory.join("journal.json");
        std::fs::write(&path, format!(r#"{{ "url": "logkeeper+tls://127.0.0.1:7001,127.0.0.1:7002", {anchor} {extra} "tls_dir": "tls" }}"#)).unwrap();
        path
    }

    #[test]
    fn refuses_a_missing_anchor() {
        let directory = tempfile::tempdir().unwrap();
        let error = JournalFile::read(&write(directory.path(), None, "")).err().unwrap();
        assert!(error.to_string().contains("anchor"), "{error}");
    }

    #[test]
    fn refuses_an_anchor_file_that_is_absent_or_not_an_anchor() {
        let directory = tempfile::tempdir().unwrap();
        assert!(JournalFile::read(&write(directory.path(), Some("anchor"), "")).is_err());
        std::fs::write(directory.path().join("anchor"), b"not an anchor").unwrap();
        assert!(JournalFile::read(&write(directory.path(), Some("anchor"), "")).is_err());
    }

    #[test]
    fn refuses_foreign_urls_unknown_keys_and_a_missing_credentials_directory() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("anchor"), b"x").unwrap();
        let path = write(directory.path(), Some("anchor"), r#""consensus": true,"#);
        assert!(JournalFile::read(&path).err().unwrap().to_string().contains("consensus"));
        std::fs::write(&path, r#"{ "url": "logkeeper-consensus:///journal.json", "anchor": "anchor", "tls_dir": "tls" }"#).unwrap();
        assert!(JournalFile::read(&path).err().unwrap().to_string().contains("logkeeper+tls"));
        std::fs::write(&path, r#"{ "url": "logkeeper+tls://127.0.0.1:7001", "anchor": "anchor", "tls_dir": "absent" }"#).unwrap();
        assert!(JournalFile::read(&path).is_err());
    }
}

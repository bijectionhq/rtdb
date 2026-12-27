//! Passive inspection of a quiescent site. No session, key, replay, repair or scratch directory.
use std::{
    collections::BTreeSet,
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
};

use rtdb_value::ordered_hex::hex_bytes;
use sha2::{Digest as _, Sha256};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScrubSeverity {
    Error,
    /// Unpublished work. Leave it for the owner to settle.
    Recoverable,
}

/// Structural findings only. An intact envelope can still fail authentication.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScrubIssue {
    Io(io::ErrorKind),
    UnsupportedDirectory,
    InvalidLayout,
    UnexpectedEntry,
    WrongLength,
    InvalidHeader,
    RootDigestMismatch,
    MissingCheckpoint,
    MissingManifest,
    InterruptedCreation,
    StagedWrite,
    OrphanImage,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScrubFinding {
    /// Relative to the requested directory. A dot denotes the directory itself.
    pub file: PathBuf,
    pub issue: ScrubIssue,
}

impl ScrubFinding {
    pub fn severity(&self) -> ScrubSeverity {
        use ScrubIssue as Issue;
        match self.issue {
            Issue::InterruptedCreation | Issue::StagedWrite | Issue::OrphanImage => ScrubSeverity::Recoverable,
            Issue::Io(_) | Issue::UnsupportedDirectory | Issue::InvalidLayout | Issue::UnexpectedEntry
            | Issue::WrongLength | Issue::InvalidHeader | Issue::RootDigestMismatch | Issue::MissingCheckpoint
            | Issue::MissingManifest => ScrubSeverity::Error,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScrubReport {
    pub findings: Vec<ScrubFinding>,
}

impl ScrubReport {
    /// Recoverable findings also need attention.
    pub fn is_ok(&self) -> bool { self.findings.is_empty() }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Media { Log, Journal }

enum Store<'a> {
    Site(&'a str, Media),
    Local(Media),
    Invalid,
}

// The publication markers of rtdb_local_log::site. A cache lock alone does not identify a store.
fn identify(names: &BTreeSet<String>) -> Option<Store<'_>> {
    let mut site = None;
    for name in names {
        let Some(("ready" | "creating", profile)) = name.split_once('.') else { continue };
        let media = match profile {
            "standalone" => Media::Log,
            "family" | "installation" | "attachment" => Media::Journal,
            _ => continue,
        };
        if site.is_some() { return Some(Store::Invalid); }
        site = Some(Store::Site(name, media));
    }
    if site.is_some() { return site; }
    if (names.contains("keeper.next") || (names.contains("keys-primary") && names.contains("keys-secondary")))
        && (names.contains("keeper") || names.contains("register")) {
        let media = if names.contains("generation") || names.contains("lock") { Media::Journal } else { Media::Log };
        return Some(Store::Local(media));
    }
    if names.contains("cache.lock") && (names.contains("journal") || names.contains("log") || names.contains("images")) {
        return Some(Store::Invalid);
    }
    None
}

fn entries(path: &Path) -> io::Result<BTreeSet<String>> {
    if !path.symlink_metadata()?.is_dir() { return Err(io::ErrorKind::NotADirectory.into()); }
    fs::read_dir(path)?.map(|entry| {
        entry?.file_name().into_string().map_err(|_| io::ErrorKind::InvalidData.into())
    }).collect()
}

/// Recognize an embedded site or a local Logkeeper directory by its immediate entries.
/// This includes interrupted creations. Use [`scrub_directory`] for damage or I/O diagnostics.
pub fn is_store_directory(path: &Path) -> bool {
    entries(path).is_ok_and(|names| identify(&names).is_some())
}

/// Inspect a quiescent directory without opening a session, taking locks or writing files.
/// Checks site publication, local log structure and public envelope fields.
/// Only a keyed scrub can authenticate sealed contents and check replay.
#[must_use]
pub fn scrub_directory(path: &Path) -> ScrubReport {
    let mut scan = Scan { root: path, findings: Vec::new() };
    let root = Path::new("");
    match entries(path) {
        Err(error) => scan.record(root, ScrubIssue::Io(error.kind())),
        Ok(names) => match identify(&names) {
            None => scan.record(root, ScrubIssue::UnsupportedDirectory),
            Some(Store::Invalid) => scan.record(root, ScrubIssue::InvalidLayout),
            Some(Store::Local(media)) => scan.media(root, &names, media),
            Some(Store::Site(marker, media)) => scan.site(&names, marker, media),
        },
    }
    scan.findings.sort_by(|a, b| a.file.cmp(&b.file));
    ScrubReport { findings: scan.findings }
}

struct Scan<'a> {
    root: &'a Path,
    findings: Vec<ScrubFinding>,
}

impl Scan<'_> {
    fn record(&mut self, file: &Path, issue: ScrubIssue) {
        let file = if file.as_os_str().is_empty() { PathBuf::from(".") } else { file.to_owned() };
        self.findings.push(ScrubFinding { file, issue });
    }

    fn directory(&mut self, dir: &Path) -> Option<BTreeSet<String>> {
        match entries(&self.root.join(dir)) {
            Ok(names) => Some(names),
            Err(error) => {
                self.record(dir, ScrubIssue::Io(error.kind()));
                None
            }
        }
    }

    // Only read a bounded public prefix, even when the file claims an unreasonable size.
    fn file<const N: usize>(&mut self, file: &Path, size: impl FnOnce(u64) -> bool) -> Option<[u8; N]> {
        let path = self.root.join(file);
        let read = || {
            let metadata = path.symlink_metadata().map_err(|error| ScrubIssue::Io(error.kind()))?;
            if !metadata.is_file() { return Err(ScrubIssue::UnexpectedEntry); }
            if !size(metadata.len()) { return Err(ScrubIssue::WrongLength); }
            let mut prefix = [0; N];
            if N != 0 {
                fs::File::open(path).and_then(|mut input| input.read_exact(&mut prefix))
                    .map_err(|error| ScrubIssue::Io(error.kind()))?;
            }
            Ok(prefix)
        };
        match read() {
            Ok(bytes) => Some(bytes),
            Err(issue) => { self.record(file, issue); None }
        }
    }

    fn empty(&mut self, file: &Path) { self.file::<0>(file, |len| len == 0); }

    fn header<const N: usize>(&mut self, file: &Path, magic: &[u8; N], size: impl FnOnce(u64) -> bool) {
        if self.file::<N>(file, size).is_some_and(|bytes| &bytes != magic) {
            self.record(file, ScrubIssue::InvalidHeader);
        }
    }

    fn site(&mut self, names: &BTreeSet<String>, marker: &str, media: Media) {
        self.empty(Path::new(marker));
        self.empty(Path::new("cache.lock"));
        for name in names {
            let part = match name.as_str() {
                "log" | "images" | "session.lock" | "images.lock" => media == Media::Log,
                "journal" => media == Media::Journal,
                other => other == marker || other == "cache.lock",
            };
            if !part { self.record(Path::new(name), ScrubIssue::UnexpectedEntry); }
        }
        if marker.starts_with("creating.") {
            self.record(Path::new(marker), ScrubIssue::InterruptedCreation);
            return;
        }
        let dir = match media {
            Media::Log => {
                self.empty(Path::new("session.lock"));
                self.empty(Path::new("images.lock"));
                self.images(Path::new("images"));
                Path::new("log")
            }
            Media::Journal => Path::new("journal"),
        };
        if let Some(entries) = self.directory(dir) {
            self.media(dir, &entries, media);
        }
    }

    // Check required paths one component at a time. The remaining keeper and bucket files
    // are opaque, but a link or special file anywhere in the tree is a finding.
    fn media(&mut self, dir: &Path, names: &BTreeSet<String>, media: Media) {
        self.empty(&dir.join("keeper.next"));
        let keeper = dir.join("keeper");
        let register = dir.join("register");
        let local = register.join("local");
        let mut pending = vec![dir.join("keys-primary"), dir.join("keys-secondary"), keeper.clone(), register.clone()];
        while let Some(folder) = pending.pop() {
            let Some(mut children) = self.directory(&folder) else { continue };
            if folder == keeper {
                children.remove("witness");
                self.header(&folder.join("witness"), b"LKWITN:", |len| len == 36);
            } else if folder == register {
                children.remove("local");
                pending.push(local.clone());
            } else if folder == local {
                children.remove("root.obj");
                self.header(&folder.join("root.obj"), b"LKLROOT\x02\x01", |len| len >= 36 + 80 + 48);
            }
            for name in children {
                let file = folder.join(name);
                match self.root.join(&file).symlink_metadata() {
                    Ok(meta) if meta.is_dir() => pending.push(file),
                    Ok(meta) if meta.is_file() => {}
                    Ok(_) => self.record(&file, ScrubIssue::UnexpectedEntry),
                    Err(error) => self.record(&file, ScrubIssue::Io(error.kind())),
                }
            }
        }
        let objects = names.iter().map(String::as_str).filter(|name| !matches!(*name,
            "keeper" | "register" | "keys-primary" | "keys-secondary" | "keeper.next"));
        match media {
            Media::Log => for name in objects { self.record(&dir.join(name), ScrubIssue::UnexpectedEntry); },
            Media::Journal => self.journal(dir, objects),
        }
    }

    fn journal<'a>(&mut self, dir: &Path, objects: impl Iterator<Item = &'a str>) {
        self.empty(&dir.join("lock"));
        // Public object header, directory generation, salt and tag, then the 32-byte writer generation.
        let header = b"LKLOBJT\x01\x01";
        let overhead = 9 + 8 + 48;
        self.header(&dir.join("generation"), header, |len| len == overhead + 32);
        let mut manifest = false;
        for name in objects {
            let file = dir.join(name);
            if matches!(name, "generation" | "lock") {
                continue;
            } else if name == "staged" {
                if self.file::<0>(&file, |_| true).is_some() { self.record(&file, ScrubIssue::StagedWrite); }
            } else if let Some(id) = name.strip_prefix("manifest-") {
                if digest_name(id) { manifest = true; } else { self.record(&file, ScrubIssue::UnexpectedEntry); }
                self.header(&file, header, |len| len > overhead);
            } else if name.starts_with("key-") {
                self.header(&file, header, |len| len == overhead + 32);
            } else if name == "rekey" {
                self.file::<0>(&file, |len| len == 80);
            } else if name.starts_with("data-") {
                self.file::<0>(&file, |len| len >= 48);
            } else if name.starts_with("receipt-") || name.starts_with("register-")
                || matches!(name, "intent" | "reservations") {
                self.header(&file, header, |len| len >= overhead);
            } else {
                self.record(&file, ScrubIssue::UnexpectedEntry);
            }
        }
        if !manifest { self.record(dir, ScrubIssue::MissingManifest); }
    }

    fn images(&mut self, dir: &Path) {
        let Some(names) = self.directory(dir) else { return };
        // Logkeeper payload header, id, salt and tag. A sealed RTDB root carries the fixed 68-byte manifest.
        const PAYLOAD: &[u8; 9] = b"LKLPAYL\x01\x01";
        const OVERHEAD: usize = 9 + 16 + 48;
        const ROOT: usize = OVERHEAD + 68;
        let mut checkpoint = false;
        for name in &names {
            let file = dir.join(name);
            let published = name.strip_suffix(".tmp").unwrap_or(name);
            let Some((id, kind)) = published.rsplit_once('.').filter(|(id, _)| *id == "birth" || digest_name(id)) else {
                self.record(&file, ScrubIssue::UnexpectedEntry);
                continue;
            };
            if published != name && matches!(kind, "image" | "root") {
                if self.file::<0>(&file, |_| true).is_some() { self.record(&file, ScrubIssue::StagedWrite); }
                continue;
            }
            match kind {
                "root" => {
                    let Some(bytes) = self.file::<ROOT>(&file, |len| len == ROOT as u64) else { continue };
                    if !bytes.starts_with(PAYLOAD) {
                        self.record(&file, ScrubIssue::InvalidHeader);
                    } else if id != "birth" && hex_bytes(&Sha256::digest(bytes)) != id {
                        self.record(&file, ScrubIssue::RootDigestMismatch);
                    }
                    if names.contains(&format!("{id}.image")) {
                        checkpoint = true;
                    } else {
                        self.record(&dir.join(format!("{id}.image")), ScrubIssue::Io(io::ErrorKind::NotFound));
                    }
                }
                "image" => {
                    self.header(&file, PAYLOAD, |len| len >= OVERHEAD as u64);
                    if !names.contains(&format!("{id}.root")) { self.record(&file, ScrubIssue::OrphanImage); }
                }
                _ => self.record(&file, ScrubIssue::UnexpectedEntry),
            }
        }
        if !checkpoint { self.record(dir, ScrubIssue::MissingCheckpoint); }
    }
}

fn digest_name(name: &str) -> bool {
    name.len() == 64 && name.bytes().all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, fs, io, path::{Path, PathBuf}};

    use rtdb_journal::{JournalDirectory, Kind};
    use rtdb_local_log::Directory;
    use sha2::{Digest as _, Sha256};

    use crate::{EmbeddedConfig, ScrubIssue, ScrubReport, ScrubSeverity, Standalone, is_store_directory, scrub_directory};

    fn inventory(path: &Path) -> io::Result<BTreeMap<PathBuf, Option<[u8; 32]>>> {
        let mut files = BTreeMap::new();
        for entry in fs::read_dir(path)? {
            let path = entry?.path();
            if path.is_dir() {
                files.extend(inventory(&path)?);
                files.insert(path, None);
            } else {
                let mut digest = Sha256::new();
                io::copy(&mut fs::File::open(&path)?, &mut digest)?;
                files.insert(path, Some(digest.finalize().into()));
            }
        }
        Ok(files)
    }

    fn inspect(path: &Path) -> io::Result<ScrubReport> {
        let before = inventory(path)?;
        assert!(is_store_directory(path));
        let report = scrub_directory(path);
        assert_eq!(before, inventory(path)?);
        Ok(report)
    }

    #[test]
    fn missing_foreign_and_unpublished_directories() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("db");
        assert!(!is_store_directory(&path));
        assert_eq!(scrub_directory(&path).findings[0].issue, ScrubIssue::Io(io::ErrorKind::NotFound));
        assert!(!path.exists());
        fs::create_dir(&path)?;
        assert!(!is_store_directory(&path));
        fs::write(path.join("cache.lock"), [])?;
        assert!(!is_store_directory(&path));
        assert_eq!(scrub_directory(&path).findings[0].issue, ScrubIssue::UnsupportedDirectory);
        fs::write(path.join("creating.attachment"), [])?;
        let report = inspect(&path)?;
        assert!(!report.is_ok());
        assert_eq!(report.findings[0].issue, ScrubIssue::InterruptedCreation);
        assert_eq!(report.findings[0].severity(), ScrubSeverity::Recoverable);
        fs::write(path.join("ready.standalone"), [])?;
        assert_eq!(inspect(&path)?.findings[0].issue, ScrubIssue::InvalidLayout);
        Ok(())
    }

    #[test]
    fn standalone_does_not_take_a_session_or_repair_missing_files() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("db");
        let db = Standalone::open_local(&path, EmbeddedConfig::new([1; 16], [2; 32])).map_err(io::Error::other)?;
        let report = inspect(&path)?;
        assert!(report.is_ok(), "{report:?}");
        drop(db);
        assert!(inspect(&path.join("log"))?.is_ok());
        fs::remove_file(path.join("session.lock"))?;
        fs::write(path.join("images/birth.root"), b"short")?;
        fs::write(path.join("log/keeper/witness"), b"short")?;
        let report = inspect(&path)?;
        assert_eq!(report.findings.iter().filter(|f| f.issue == ScrubIssue::WrongLength).count(), 2);
        assert!(report.findings.iter().any(|f| f.file == Path::new("session.lock")
            && f.issue == ScrubIssue::Io(io::ErrorKind::NotFound) && f.severity() == ScrubSeverity::Error));
        Ok(())
    }

    #[test]
    fn a_checkpoint_name_must_match_its_root_and_have_an_image() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("db");
        drop(Standalone::open_local(&path, EmbeddedConfig::new([1; 16], [2; 32])).map_err(io::Error::other)?);
        let id = "0".repeat(64);
        fs::copy(path.join("images/birth.root"), path.join(format!("images/{id}.root")))?;
        let report = inspect(&path)?;
        assert!(report.findings.iter().any(|f| f.issue == ScrubIssue::RootDigestMismatch));
        assert!(report.findings.iter().any(|f| f.file == PathBuf::from(format!("images/{id}.image"))
            && f.issue == ScrubIssue::Io(io::ErrorKind::NotFound)));
        Ok(())
    }

    #[test]
    fn journal_profiles_preserve_staging_and_report_damage() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        for kind in [Kind::Family, Kind::Installation, Kind::Attachment] {
            let slot = tempfile::tempdir_in(home.path())?;
            let path = slot.path().join("db");
            drop(Directory::new(&path).create(kind, [1; 16], [2; 32], b"first")?);
            let report = inspect(&path)?;
            assert!(report.is_ok(), "{report:?}");
            let journal = path.join("journal");
            assert!(inspect(&journal)?.is_ok());
            fs::write(journal.join("staged"), b"unfinished")?;
            fs::write(journal.join("generation"), [0; 97])?;
            let report = inspect(&path)?;
            assert_eq!(report.findings.len(), 2, "{report:?}");
            assert_eq!(report.findings[0].issue, ScrubIssue::InvalidHeader);
            assert_eq!(report.findings[1].issue, ScrubIssue::StagedWrite);
            assert_eq!(report.findings[1].severity(), ScrubSeverity::Recoverable);
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn refuses_links_at_the_root_and_inside_media() -> io::Result<()> {
        use std::os::unix::fs::symlink;
        let home = tempfile::tempdir()?;
        let path = home.path().join("db");
        drop(Directory::new(&path).create(Kind::Attachment, [1; 16], [2; 32], b"first")?);
        let link = home.path().join("link");
        symlink(&path, &link)?;
        assert!(!is_store_directory(&link));
        assert!(!scrub_directory(&link).is_ok());
        let local = path.join("journal/register/local");
        let outside = home.path().join("outside");
        fs::rename(&local, &outside)?;
        symlink(&outside, &local)?;
        symlink(&path, path.join("journal/keys-primary/loop"))?;
        let report = scrub_directory(&path);
        assert_eq!(report.findings.len(), 2, "{report:?}");
        assert_eq!(report.findings[0].file, Path::new("journal/keys-primary/loop"));
        assert_eq!(report.findings[1].file, Path::new("journal/register/local"));
        Ok(())
    }
}

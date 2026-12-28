//! Passive inspection of a quiescent site. No session, key, replay, repair or scratch directory.
use std::{
    collections::BTreeSet,
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
};

use rtdb_storage_encoding::ordered_hex::hex_bytes;
use sha2::{Digest as _, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod offline_w49_step;
use offline_w49_step::{self as step, Envelope, ImageEntry, Layout, OpaqueEntry, RootCheck};

const OBJECT_HEADER: &[u8; 9] = b"LKLOBJT\x01\x01";
// Public header, directory generation, salt and tag.
const OBJECT_OVERHEAD: u64 = 9 + 8 + 48;
const PAYLOAD: &[u8; 9] = b"LKLPAYL\x01\x01";
// Logkeeper payload header, id, salt and tag.
const PAYLOAD_OVERHEAD: usize = 9 + 16 + 48;
// A sealed RTDB root carries the fixed 68-byte manifest.
const ROOT_SIZE: usize = PAYLOAD_OVERHEAD + 68;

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
    pub fn is_ok(&self) -> bool { step::report_clean(&self.findings) }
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
    unmarked_store(names)
}

fn unmarked_store(names: &BTreeSet<String>) -> Option<Store<'_>> {
    let store = step::local_store(
        names.contains("keeper.next"), names.contains("keys-primary"), names.contains("keys-secondary"),
        names.contains("keeper"), names.contains("register"),
    );
    let layout = step::unmarked(
        store, names.contains("generation") || names.contains("lock"),
        names.contains("cache.lock"), names.contains("journal") || names.contains("log") || names.contains("images"),
    );
    match layout {
        Layout::Log => Some(Store::Local(Media::Log)),
        Layout::Journal => Some(Store::Local(Media::Journal)),
        Layout::Invalid => Some(Store::Invalid),
        Layout::Unknown => None,
    }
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
        self.site_entries(names, marker, media);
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

    fn site_entries(&mut self, names: &BTreeSet<String>, marker: &str, media: Media) {
        for name in names {
            let part = step::site_member(
                media == Media::Log, name == marker || name == "cache.lock",
                matches!(name.as_str(), "log" | "images" | "session.lock" | "images.lock"), name == "journal",
            );
            if !part { self.record(Path::new(name), ScrubIssue::UnexpectedEntry); }
        }
    }

    // Check required paths one component at a time. The remaining keeper and bucket files
    // are opaque, but a link or special file anywhere in the tree is a finding.
    fn media(&mut self, dir: &Path, names: &BTreeSet<String>, media: Media) {
        self.empty(&dir.join("keeper.next"));
        self.walk_media(dir);
        let objects = names.iter().map(String::as_str).filter(|name| !matches!(*name,
            "keeper" | "register" | "keys-primary" | "keys-secondary" | "keeper.next"));
        match media {
            Media::Log => for name in objects { self.record(&dir.join(name), ScrubIssue::UnexpectedEntry); },
            Media::Journal => self.journal(dir, objects),
        }
    }

    fn walk_media(&mut self, dir: &Path) {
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
                self.opaque_entry(folder.join(name), &mut pending);
            }
        }
    }

    fn opaque_entry(&mut self, file: PathBuf, pending: &mut Vec<PathBuf>) {
        match self.root.join(&file).symlink_metadata() {
            Ok(meta) => match step::opaque_entry(meta.is_dir(), meta.is_file()) {
                OpaqueEntry::Directory => pending.push(file),
                OpaqueEntry::File => {}
                OpaqueEntry::Unexpected => self.record(&file, ScrubIssue::UnexpectedEntry),
            },
            Err(error) => self.record(&file, ScrubIssue::Io(error.kind())),
        }
    }

    fn envelope(&mut self, file: &Path, kind: Envelope) {
        self.header(file, OBJECT_HEADER, |len| step::fits(kind, len, OBJECT_OVERHEAD));
    }

    fn staged(&mut self, file: &Path) {
        if self.file::<0>(file, |_| true).is_some() { self.record(file, ScrubIssue::StagedWrite); }
    }

    fn journal<'a>(&mut self, dir: &Path, objects: impl Iterator<Item = &'a str>) {
        self.empty(&dir.join("lock"));
        self.envelope(&dir.join("generation"), Envelope::Key);
        let mut manifest = false;
        for name in objects {
            let file = dir.join(name);
            if matches!(name, "generation" | "lock") {
                continue;
            } else if name == "staged" {
                self.staged(&file);
            } else if let Some(id) = name.strip_prefix("manifest-") {
                if step::digest_name(id.as_bytes()) { manifest = true; } else { self.record(&file, ScrubIssue::UnexpectedEntry); }
                self.envelope(&file, Envelope::Manifest);
            } else {
                self.journal_object(&file, name);
            }
        }
        if !manifest { self.record(dir, ScrubIssue::MissingManifest); }
    }

    fn journal_object(&mut self, file: &Path, name: &str) {
        if name.starts_with("key-") {
            self.envelope(file, Envelope::Key);
        } else if name == "rekey" {
            self.file::<0>(file, |len| len == 80);
        } else if name.starts_with("data-") {
            self.file::<0>(file, |len| len >= 48);
        } else if name.starts_with("receipt-") || name.starts_with("register-")
            || matches!(name, "intent" | "reservations") {
            self.envelope(file, Envelope::Object);
        } else {
            self.record(file, ScrubIssue::UnexpectedEntry);
        }
    }

    fn images(&mut self, dir: &Path) {
        let Some(names) = self.directory(dir) else { return };
        let mut checkpoint = false;
        for name in &names {
            let file = dir.join(name);
            let Some((id, kind)) = image_entry(name) else {
                self.record(&file, ScrubIssue::UnexpectedEntry);
                continue;
            };
            match kind {
                ImageEntry::Root => checkpoint |= self.checkpoint(dir, &file, id, &names),
                ImageEntry::Image => self.image(&file, id, &names),
                ImageEntry::Staged => self.staged(&file),
                ImageEntry::Unexpected => self.record(&file, ScrubIssue::UnexpectedEntry),
            }
        }
        if !checkpoint { self.record(dir, ScrubIssue::MissingCheckpoint); }
    }

    fn image(&mut self, file: &Path, id: &str, names: &BTreeSet<String>) {
        self.header(file, PAYLOAD, |len| len >= PAYLOAD_OVERHEAD as u64);
        if !names.contains(&format!("{id}.root")) { self.record(file, ScrubIssue::OrphanImage); }
    }

    fn checkpoint(&mut self, dir: &Path, file: &Path, id: &str, names: &BTreeSet<String>) -> bool {
        let Some(bytes) = self.file::<ROOT_SIZE>(file, |len| len == ROOT_SIZE as u64) else { return false };
        match step::root_check(bytes.starts_with(PAYLOAD), id == "birth") {
            RootCheck::InvalidHeader => self.record(file, ScrubIssue::InvalidHeader),
            RootCheck::Birth => {}
            RootCheck::VerifyDigest => {
                if hex_bytes(&Sha256::digest(bytes)) != id {
                    self.record(file, ScrubIssue::RootDigestMismatch);
                }
            }
        }
        let image = format!("{id}.image");
        if names.contains(&image) { return true; }
        self.record(&dir.join(image), ScrubIssue::Io(io::ErrorKind::NotFound));
        false
    }
}

fn image_entry(name: &str) -> Option<(&str, ImageEntry)> {
    let published = name.strip_suffix(".tmp").unwrap_or(name);
    let (id, kind) = published.rsplit_once('.')?;
    let entry = step::classify_image(id == "birth" || step::digest_name(id.as_bytes()), published != name, kind == "root", kind == "image");
    Some((id, entry))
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
    fn manifest_and_image_ids_require_a_complete_lowercase_digest() {
        use super::{ImageEntry, image_entry, step};

        let id = "0123456789abcdef".repeat(4);
        assert!(step::digest_name(id.as_bytes()));
        assert!(matches!(image_entry(&format!("{id}.root")), Some((_, ImageEntry::Root))));
        for invalid in ["0".repeat(63), "0".repeat(65), id.to_uppercase(), format!("{}g", "0".repeat(63))] {
            assert!(!step::digest_name(invalid.as_bytes()));
            assert!(matches!(image_entry(&format!("{invalid}.image.tmp")), Some((_, ImageEntry::Unexpected))));
        }
    }

    #[test]
    fn a_key_envelope_never_wraps_its_length() {
        use super::{Envelope, step};

        assert!(step::fits(Envelope::Key, u64::MAX, u64::MAX - 32));
        assert!(!step::fits(Envelope::Key, u64::MAX, u64::MAX - 31));
        assert!(!step::fits(Envelope::Key, 0, u64::MAX - 31));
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
    fn a_birth_root_still_requires_a_valid_header() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("db");
        drop(Standalone::open_local(&path, EmbeddedConfig::new([1; 16], [2; 32])).map_err(io::Error::other)?);
        fs::write(path.join("images/birth.root"), [0; super::ROOT_SIZE])?;
        let report = inspect(&path)?;
        assert!(!report.is_ok());
        assert_eq!(report.findings.len(), 1);
        assert_eq!(report.findings[0].issue, ScrubIssue::InvalidHeader);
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
    fn staged_roots_do_not_publish_a_checkpoint_or_hide_bad_names() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let images = home.path().join("images");
        fs::create_dir(&images)?;
        let mut payload = [0; super::PAYLOAD_OVERHEAD];
        payload[..super::PAYLOAD.len()].copy_from_slice(super::PAYLOAD);
        fs::write(images.join("birth.image"), payload)?;
        fs::write(images.join("birth.root.tmp"), [])?;
        fs::write(images.join("invalid.image.tmp"), [])?;
        let mut scan = super::Scan { root: home.path(), findings: Vec::new() };
        scan.images(Path::new("images"));
        let issues: Vec<_> = scan.findings.iter().map(|finding| (finding.file.as_path(), finding.issue)).collect();
        assert_eq!(issues, vec![
            (Path::new("images/birth.image"), ScrubIssue::OrphanImage),
            (Path::new("images/birth.root.tmp"), ScrubIssue::StagedWrite),
            (Path::new("images/invalid.image.tmp"), ScrubIssue::UnexpectedEntry),
            (Path::new("images"), ScrubIssue::MissingCheckpoint),
        ]);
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

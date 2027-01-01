//! Passive inspection of a quiescent site. No session, key, replay, repair or scratch directory.
use std::{
    collections::BTreeSet,
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
};

use rtdb_local_log::{LogDamage, scrub_log};
use rtdb_storage_encoding::ordered_hex::hex_bytes;
use sha2::{Digest as _, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod offline_w49_step;
use offline_w49_step::{self as step, FileCheck, FileKind, ImageEntry, Layout, Marker, ROOT_SIZE, RootCheck, SiteCheck};

const PAYLOAD: &[u8; 9] = b"LKLPAYL\x01\x01";

pub use step::ScrubSeverity;

/// Structural findings retain the filesystem error kind without opening the store.
pub type ScrubIssue = step::ScrubIssue<io::ErrorKind, String>;

/// A structural finding at a relative path in the inspected store.
pub type ScrubFinding = step::ScrubFinding<PathBuf, io::ErrorKind, String>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScrubReport {
    pub findings: Vec<ScrubFinding>,
}

impl ScrubReport {
    /// Recoverable findings also need attention.
    pub fn is_ok(&self) -> bool { step::report_clean(&self.findings) }
}

enum Store<'a> {
    Site { marker: &'a str, standalone: bool },
    Log,
    Invalid,
}

// The publication markers of crate::site. A cache lock alone does not identify a store.
fn identify(names: &BTreeSet<String>) -> Option<Store<'_>> {
    marked_site(names).or_else(|| unmarked_store(names))
}

fn marked_site(names: &BTreeSet<String>) -> Option<Store<'_>> {
    let mut site = None;
    for name in names {
        match publication_marker(name, site.is_some()) {
            None => {}
            Some(Store::Invalid) => return Some(Store::Invalid),
            next @ Some(_) => site = next,
        }
    }
    site
}

fn publication_marker(name: &str, seen: bool) -> Option<Store<'_>> {
    let Some(("ready" | "creating", profile)) = name.split_once('.') else { return None };
    match profile_marker(profile, seen) {
        Marker::Ignore => None,
        Marker::Conflict => Some(Store::Invalid),
        Marker::Standalone => Some(Store::Site { marker: name, standalone: true }),
        Marker::Shared => Some(Store::Site { marker: name, standalone: false }),
    }
}

fn profile_marker(profile: &str, seen: bool) -> Marker {
    let shared = matches!(profile, "family" | "installation" | "attachment");
    step::marker(seen, profile == "standalone", shared)
}

fn unmarked_store(names: &BTreeSet<String>) -> Option<Store<'_>> {
    let store = step::local_store(
        names.contains("keeper.next"), names.contains("keys-primary"), names.contains("keys-secondary"),
        names.contains("keeper"), names.contains("register"),
    );
    match step::unmarked(store, names.contains("cache.lock"), names.contains("log") || names.contains("images")) {
        Layout::Log => Some(Store::Log),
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

/// Inspect a closed directory without opening a session or writing files. An open log gives a finding.
/// Checks site publication, image names and public fields, and has the local log inspect itself.
/// Only a keyed scrub can authenticate sealed contents and check replay.
#[must_use]
pub fn scrub_directory(path: &Path) -> ScrubReport {
    let mut scan = Scan { root: path, findings: Vec::new() };
    let root = Path::new("");
    match entries(path) {
        Err(error) => scan.record(root, ScrubIssue::Io(error.kind())),
        Ok(names) => scan.store(root, &names),
    }
    scan.findings.sort_by(|a, b| a.file.cmp(&b.file));
    ScrubReport { findings: scan.findings }
}

struct Scan<'a> {
    root: &'a Path,
    findings: Vec<ScrubFinding>,
}

impl Scan<'_> {
    fn store(&mut self, root: &Path, names: &BTreeSet<String>) {
        match identify(names) {
            None => self.record(root, ScrubIssue::UnsupportedDirectory),
            Some(Store::Invalid) => self.record(root, ScrubIssue::InvalidLayout),
            Some(Store::Log) => self.log(root),
            Some(Store::Site { marker, standalone }) => self.site(names, marker, standalone),
        }
    }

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
    fn file<const N: usize>(&mut self, file: &Path, kind: FileKind) -> Option<[u8; N]> {
        let path = self.root.join(file);
        match Self::prefix(&path, kind) {
            Ok(bytes) => Some(bytes),
            Err(issue) => { self.record(file, issue); None }
        }
    }

    fn prefix<const N: usize>(path: &Path, kind: FileKind) -> Result<[u8; N], ScrubIssue> {
        let metadata = path.symlink_metadata().map_err(|error| ScrubIssue::Io(error.kind()))?;
        let mut prefix = [0; N];
        match step::file_check(metadata.is_file(), step::valid_length(kind, metadata.len()), N) {
            FileCheck::Unexpected => return Err(ScrubIssue::UnexpectedEntry),
            FileCheck::WrongLength => return Err(ScrubIssue::WrongLength),
            FileCheck::MetadataOnly => {}
            FileCheck::Read => fs::File::open(path).and_then(|mut input| input.read_exact(&mut prefix))
                .map_err(|error| ScrubIssue::Io(error.kind()))?,
        }
        Ok(prefix)
    }

    fn empty(&mut self, file: &Path) { self.file::<0>(file, FileKind::Marker); }

    fn header<const N: usize>(&mut self, file: &Path, magic: &[u8; N], kind: FileKind) {
        if self.file::<N>(file, kind).is_some_and(|bytes| &bytes != magic) {
            self.record(file, ScrubIssue::InvalidHeader);
        }
    }

    fn site_entries(&mut self, names: &BTreeSet<String>, marker: &str, standalone: bool) {
        for name in names {
            let shared = name == marker || matches!(name.as_str(), "cache.lock" | "images.lock" | "log" | "images");
            if !step::site_member(shared, standalone, name == "session.lock") {
                self.record(Path::new(name), ScrubIssue::UnexpectedEntry);
            }
        }
    }

    fn site(&mut self, names: &BTreeSet<String>, marker: &str, standalone: bool) {
        self.empty(Path::new(marker));
        self.empty(Path::new("cache.lock"));
        self.site_entries(names, marker, standalone);
        match step::site_check(marker.starts_with("creating."), standalone) {
            SiteCheck::Interrupted => {
                self.record(Path::new(marker), ScrubIssue::InterruptedCreation);
                return;
            }
            SiteCheck::WithSession => self.empty(Path::new("session.lock")),
            SiteCheck::WithoutSession => {}
        }
        self.empty(Path::new("images.lock"));
        self.images(Path::new("images"));
        self.log(Path::new("log"));
    }

    // The files of the log are its own, so it alone says what is wrong with them.
    fn log(&mut self, dir: &Path) {
        for LogDamage { file, offset, message } in scrub_log(&self.root.join(dir)) {
            let file = file.strip_prefix(self.root).unwrap_or(&file).to_owned();
            self.record(&file, ScrubIssue::Log(format!("byte {offset}: {message}")));
        }
    }

    fn staged(&mut self, file: &Path) {
        if self.file::<0>(file, FileKind::Staged).is_some() { self.record(file, ScrubIssue::StagedWrite); }
    }

    fn images(&mut self, dir: &Path) {
        let Some(names) = self.directory(dir) else { return };
        let mut checkpoint = false;
        for name in &names {
            let found = self.inspect_image(dir, name, &names);
            checkpoint = crate::storage_step::has_checkpoint(checkpoint, found);
        }
        if !checkpoint { self.record(dir, ScrubIssue::MissingCheckpoint); }
    }

    fn inspect_image(&mut self, dir: &Path, name: &str, names: &BTreeSet<String>) -> bool {
        let file = dir.join(name);
        match image_entry(name) {
            Some((id, ImageEntry::Root)) => return self.checkpoint(dir, &file, id, names),
            Some((id, ImageEntry::Image)) => self.image(&file, id, names),
            Some((_, ImageEntry::Staged)) => self.staged(&file),
            Some((_, ImageEntry::Unexpected)) | None => self.record(&file, ScrubIssue::UnexpectedEntry),
        }
        false
    }

    fn image(&mut self, file: &Path, id: &str, names: &BTreeSet<String>) {
        self.header(file, PAYLOAD, FileKind::Image);
        if !names.contains(&format!("{id}.root")) { self.record(file, ScrubIssue::OrphanImage); }
    }

    fn check_header(&mut self, file: &Path, id: &str, bytes: [u8; ROOT_SIZE]) {
        match step::root_check(bytes.starts_with(PAYLOAD), id == "birth") {
            RootCheck::InvalidHeader => self.record(file, ScrubIssue::InvalidHeader),
            RootCheck::Birth => {}
            RootCheck::VerifyDigest => {
                if hex_bytes(&Sha256::digest(bytes)) != id {
                    self.record(file, ScrubIssue::RootDigestMismatch);
                }
            }
        }
    }

    fn checkpoint(&mut self, dir: &Path, file: &Path, id: &str, names: &BTreeSet<String>) -> bool {
        let Some(bytes) = self.file::<ROOT_SIZE>(file, FileKind::Checkpoint) else { return false };
        self.check_header(file, id, bytes);
        let image = format!("{id}.image");
        if names.contains(&image) { return true; }
        self.record(&dir.join(image), ScrubIssue::Io(io::ErrorKind::NotFound));
        false
    }
}

fn image_entry(name: &str) -> Option<(&str, ImageEntry)> {
    let published = name.strip_suffix(".tmp").unwrap_or(name);
    let (id, kind) = published.rsplit_once('.')?;
    let valid = step::image_identity(id == "birth", step::digest_name(id.as_bytes()));
    let entry = step::classify_image(valid, published != name, kind == "root", kind == "image");
    Some((id, entry))
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, fs, io, path::{Path, PathBuf}};

    use crate::site::Kind;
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
    fn image_ids_require_a_complete_lowercase_digest() {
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
    fn images_can_grow_but_checkpoint_roots_have_a_fixed_size() {
        use super::{FileKind, step};

        assert!(!step::valid_length(FileKind::Image, 72));
        assert!(step::valid_length(FileKind::Image, 73));
        assert!(step::valid_length(FileKind::Image, u64::MAX));
        assert!(!step::valid_length(FileKind::Checkpoint, 140));
        assert!(step::valid_length(FileKind::Checkpoint, 141));
        assert!(!step::valid_length(FileKind::Checkpoint, 142));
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
        let conflicting = inspect(&path)?;
        assert_eq!(conflicting.findings[0].issue, ScrubIssue::InvalidLayout);
        assert_eq!(conflicting.findings[0].severity(), ScrubSeverity::Error);
        Ok(())
    }

    #[test]
    fn a_standalone_is_inspected_closed_and_never_repaired() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("db");
        let db = Standalone::open_local(&path, EmbeddedConfig::new([1; 16], [2; 32], rtdb_effects::system::effects())).map_err(io::Error::other)?;
        let report = inspect(&path)?;
        assert!(!report.is_ok());
        assert!(report.findings.iter().all(|f| matches!(f.issue, ScrubIssue::Log(_)) && f.file.starts_with("log")), "{report:?}");
        drop(db);
        let report = inspect(&path)?;
        assert!(report.is_ok(), "{report:?}");
        assert!(inspect(&path.join("log"))?.is_ok());
        fs::remove_file(path.join("session.lock"))?;
        fs::write(path.join("images/birth.root"), b"short")?;
        fs::write(path.join("log/keeper/witness"), b"short")?;
        let report = inspect(&path)?;
        assert_eq!(report.findings.iter().filter(|f| f.issue == ScrubIssue::WrongLength).count(), 1);
        assert!(report.findings.iter().any(|f| f.file.starts_with("log/keeper") && matches!(f.issue, ScrubIssue::Log(_))), "{report:?}");
        assert!(report.findings.iter().any(|f| f.file == Path::new("session.lock")
            && f.issue == ScrubIssue::Io(io::ErrorKind::NotFound) && f.severity() == ScrubSeverity::Error));
        Ok(())
    }

    #[test]
    fn a_birth_root_still_requires_a_valid_header() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("db");
        drop(Standalone::open_local(&path, EmbeddedConfig::new([1; 16], [2; 32], rtdb_effects::system::effects())).map_err(io::Error::other)?);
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
        drop(Standalone::open_local(&path, EmbeddedConfig::new([1; 16], [2; 32], rtdb_effects::system::effects())).map_err(io::Error::other)?);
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
        let mut payload = [0; super::step::PAYLOAD_OVERHEAD];
        payload[..super::PAYLOAD.len()].copy_from_slice(super::PAYLOAD);
        fs::write(images.join("birth.image"), payload)?;
        fs::write(images.join("birth.root.tmp"), [])?;
        fs::write(images.join("invalid.image.tmp"), [])?;
        let mut scan = super::Scan { root: home.path(), findings: Vec::new() };
        scan.images(Path::new("images"));
        let issues: Vec<_> = scan.findings.iter().map(|finding| {
            (finding.file.as_path(), finding.issue.clone(), finding.severity())
        }).collect();
        assert_eq!(issues, vec![
            (Path::new("images/birth.image"), ScrubIssue::OrphanImage, ScrubSeverity::Recoverable),
            (Path::new("images/birth.root.tmp"), ScrubIssue::StagedWrite, ScrubSeverity::Recoverable),
            (Path::new("images/invalid.image.tmp"), ScrubIssue::UnexpectedEntry, ScrubSeverity::Error),
            (Path::new("images"), ScrubIssue::MissingCheckpoint, ScrubSeverity::Error),
        ]);
        Ok(())
    }

    #[test]
    fn every_journal_profile_is_inspected_as_a_site_without_a_session() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        for kind in [Kind::Family, Kind::Installation, Kind::Attachment] {
            let slot = tempfile::tempdir_in(home.path())?;
            let path = slot.path().join("db");
            drop(crate::journal::create(&path, kind, [1; 16], &[2; 32], rtdb_effects::system::effects(), b"first")?);
            let report = inspect(&path)?;
            assert!(report.is_ok(), "{report:?}");
            assert!(inspect(&path.join("log"))?.is_ok());
            fs::write(path.join("images/birth.root.tmp"), b"unfinished")?;
            fs::write(path.join("session.lock"), [])?;
            let report = inspect(&path)?;
            let issues: Vec<_> = report.findings.iter().map(|f| (f.file.as_path(), f.issue.clone(), f.severity())).collect();
            assert_eq!(issues, vec![
                (Path::new("images/birth.root.tmp"), ScrubIssue::StagedWrite, ScrubSeverity::Recoverable),
                (Path::new("session.lock"), ScrubIssue::UnexpectedEntry, ScrubSeverity::Error),
            ]);
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn refuses_links_in_place_of_the_site_its_log_or_its_images() -> io::Result<()> {
        use std::os::unix::fs::symlink;
        let home = tempfile::tempdir()?;
        let path = home.path().join("db");
        drop(crate::journal::create(&path, Kind::Attachment, [1; 16], &[2; 32], rtdb_effects::system::effects(), b"first")?);
        let link = home.path().join("link");
        symlink(&path, &link)?;
        assert!(!is_store_directory(&link));
        assert!(!scrub_directory(&link).is_ok());
        for linked in ["log", "images"] {
            let (inside, outside) = (path.join(linked), home.path().join("outside"));
            fs::rename(&inside, &outside)?;
            symlink(&outside, &inside)?;
            let report = scrub_directory(&path);
            assert!(report.findings.iter().any(|f| f.file == Path::new(linked)), "{report:?}");
            fs::remove_file(&inside)?;
            fs::rename(&outside, &inside)?;
        }
        assert!(scrub_directory(&path).is_ok());
        Ok(())
    }
}

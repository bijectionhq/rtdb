//! Checkpoint segments: immutable files under `~segments` that each hold several objects in the pack encoding.
//!
//! A segment is named `<base>-<generation>.seg`.
//! Removing a member while others live rewrites them as the next generation and unlinks the previous one,
//! so a removed member's bytes leave the disk as a removed file's do, and a restart takes the highest generation of each base.
//!
//! One process owns a storage root's segments at a time: its stores share one registry, which is the only record of
//! which generation is current, and only the owner writes, rewrites or removes segment files.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::future::Future;
use std::io::{BufWriter, Read};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use bytes::Bytes;

use rtdb_keys::storage::pack::{PackEntry, PackIndex, PackWriter};
use rtdb_keys::storage::AppleSync;
use rtdb_types::store::{Error, ObjectKey, Result};

pub(crate) const SEGMENT_DIRECTORY: &str = "~segments";
const SEGMENT_SUFFIX: &str = ".seg";
const MAXIMUM_INDEX_BYTES: usize = 64 << 20;

/// Whether `key` names a segment file rather than an object.
pub(crate) fn reserved(key: &ObjectKey) -> bool { key.as_str().split('/').next() == Some(SEGMENT_DIRECTORY) }

/// One generation of a segment, shared by the members it holds.
#[derive(Debug)]
pub(crate) struct SegmentFile {
    pub(crate) path: PathBuf,
    base: String,
    generation: u64,
}

impl SegmentFile {
    fn name(base: &str, generation: u64) -> String { format!("{base}-{generation:016x}{SEGMENT_SUFFIX}") }

    fn parse(path: &Path) -> Option<(String, u64)> {
        let stem = path.file_name()?.to_str()?.strip_suffix(SEGMENT_SUFFIX)?;
        let (base, generation) = stem.rsplit_once('-')?;
        Some((base.to_owned(), u64::from_str_radix(generation, 16).ok()?))
    }

    /// The first generation of a new segment in `directory`.
    pub(crate) fn first(directory: &Path) -> PathBuf {
        directory.join(Self::name(&uuid::Uuid::new_v4().simple().to_string(), 0))
    }
}

/// Where a member's bytes are.
#[derive(Clone, Debug)]
pub(crate) struct SegmentMember {
    pub(crate) segment: Arc<SegmentFile>,
    pub(crate) entry: PackEntry,
}

impl SegmentMember {
    pub(crate) fn len(&self) -> u64 { self.entry.length }

    pub(crate) fn window(&self) -> Range<u64> { self.entry.offset..self.entry.offset + self.entry.length }

    fn open(&self, key: &ObjectKey) -> Result<File> {
        File::open(&self.segment.path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound { Error::MissingObject(key.to_string()) } else { Error::io(&self.segment.path, error) }
        })
    }
}

/// A member's segment, opened while it was current: the open file keeps the member through a later rewrite or removal.
pub(crate) struct OpenedMember {
    pub(crate) file: File,
    pub(crate) window: Range<u64>,
    pub(crate) path: PathBuf,
}

impl OpenedMember {
    pub(crate) fn len(&self) -> u64 { self.window.end - self.window.start }

    /// Reads `range` of the member, relative to its own start.
    pub(crate) fn read_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        if range.start > range.end || range.end > self.len() {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length: self.len() });
        }
        let mut bytes = vec![0; (range.end - range.start) as usize];
        read_exact_at(&self.file, &mut bytes, self.window.start + range.start).map_err(|error| Error::io(&self.path, error))?;
        Ok(Bytes::from(bytes))
    }

    pub(crate) fn read(&self, key: &ObjectKey) -> Result<Bytes> { self.read_range(key, 0..self.len()) }

    /// Whether the member holds exactly what `other` reads, compared a buffer at a time.
    pub(crate) fn same_as(&self, other: &mut impl Read) -> Result<bool> {
        let mut ours = MemberReader { file: &self.file, position: self.window.start, end: self.window.end };
        same_streams(&mut ours, other).map_err(|error| Error::io(&self.path, error))
    }
}

pub(crate) fn same_streams(left: &mut impl Read, right: &mut impl Read) -> std::io::Result<bool> {
    let mut ours = vec![0u8; 64 * 1024];
    let mut theirs = vec![0u8; 64 * 1024];
    loop {
        let count = read_full(left, &mut ours)?;
        if read_full(right, &mut theirs[..count])? != count || ours[..count] != theirs[..count] { return Ok(false); }
        if count < ours.len() { return Ok(right.read(&mut [0])? == 0); }
    }
}

fn read_full(reader: &mut impl Read, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut done = 0;
    while done < buf.len() {
        match reader.read(&mut buf[done..])? {
            0 => break,
            count => done += count,
        }
    }
    Ok(done)
}

#[derive(Default)]
struct SegmentMap {
    members: HashMap<String, SegmentMember>,
    /// The keys each current segment generation holds.
    files: HashMap<PathBuf, (Arc<SegmentFile>, HashSet<String>)>,
}

/// Every segment member under one storage root.
/// Reads hold the lock only to resolve and open a segment; installs and removals do their file work outside it and swap under it.
pub(crate) struct Segments {
    root: PathBuf,
    state: parking_lot::RwLock<Option<SegmentMap>>,
    /// Serializes removals and loading, which read and then replace segment generations.
    writing: parking_lot::Mutex<()>,
    /// Serializes publications from their check of existing keys through their registration.
    publishing: parking_lot::Mutex<()>,
    root_synced: AtomicBool,
}

/// The segments of every local store on one root, so that sibling stores agree on which members exist.
pub(crate) fn root_segments(root: &Path) -> Arc<Segments> {
    static ROOTS: LazyLock<parking_lot::Mutex<HashMap<PathBuf, Weak<Segments>>>> = LazyLock::new(Default::default);
    let mut roots = ROOTS.lock();
    roots.retain(|_, segments| segments.strong_count() > 0);
    if let Some(segments) = roots.get(root).and_then(Weak::upgrade) { return segments; }
    let segments = Arc::new(Segments {
        root: root.to_path_buf(), state: parking_lot::RwLock::new(None),
        writing: parking_lot::Mutex::new(()), publishing: parking_lot::Mutex::new(()), root_synced: AtomicBool::new(false),
    });
    roots.insert(root.to_path_buf(), Arc::downgrade(&segments));
    segments
}

impl Segments {
    pub(crate) fn directory(&self) -> PathBuf { self.root.join(SEGMENT_DIRECTORY) }

    /// Opens the segment holding `key`, or returns `None` when no segment holds it.
    pub(crate) fn open(&self, key: &ObjectKey) -> Result<Option<OpenedMember>> {
        self.with_member(key, |member| Ok(OpenedMember { file: member.open(key)?, window: member.window(), path: member.segment.path.clone() }))
    }

    /// Runs `read` on the member at `key` under the read lock, or returns `None` when no segment holds it.
    /// `read` resolves and opens; it does no I/O beyond that.
    pub(crate) fn with_member<T>(&self, key: &ObjectKey, read: impl FnOnce(&SegmentMember) -> Result<T>) -> Result<Option<T>> {
        self.ensure_loaded()?;
        let state = self.state.read();
        match state.as_ref().expect("loaded above").members.get(key.as_str()) {
            Some(member) => read(member).map(Some),
            None => Ok(None),
        }
    }

    pub(crate) fn holds(&self, key: &ObjectKey) -> Result<bool> { Ok(self.with_member(key, |_| Ok(()))?.is_some()) }

    /// Every member under `directory`, with its logical size.
    pub(crate) fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<(ObjectKey, u64)>> {
        self.ensure_loaded()?;
        let state = self.state.read();
        state.as_ref().expect("loaded above").members.iter()
            .filter(|(key, _)| directory.is_none_or(|directory| key.as_str() == directory.as_str()
                || key.strip_prefix(directory.as_str()).is_some_and(|suffix| suffix.starts_with('/'))))
            .map(|(key, member)| Ok((ObjectKey::new(key.clone())?, member.len())))
            .collect()
    }

    /// Held from a publication's check of existing keys through its registration.
    pub(crate) fn publishing(&self) -> parking_lot::MutexGuard<'_, ()> { self.publishing.lock() }

    /// Whether this process has yet to make the segment directory's own entry durable.
    pub(crate) fn root_unsynced(&self) -> bool { !self.root_synced.load(Ordering::Acquire) }

    pub(crate) fn note_root_synced(&self) { self.root_synced.store(true, Ordering::Release); }

    /// Registers the members of durable segment files together, refusing them all when any key is already held.
    pub(crate) fn install(&self, written: &[(PathBuf, PackIndex)]) -> Result<()> {
        self.ensure_loaded()?;
        let mut segments = Vec::with_capacity(written.len());
        for (path, index) in written {
            let (base, generation) = SegmentFile::parse(path).ok_or_else(|| Error::Task(format!("{} is not a segment name", path.display())))?;
            segments.push((Arc::new(SegmentFile { path: path.clone(), base, generation }), index));
        }
        let _writing = self.writing.lock();
        let mut state = self.state.write();
        let map = state.as_mut().expect("loaded above");
        let mut keys = HashSet::new();
        for (_, index) in written {
            for key in index.entries.keys() {
                if map.members.contains_key(key) || !keys.insert(key) { return Err(Error::ConflictingObject(key.clone())); }
            }
        }
        for (segment, index) in segments {
            register(map, segment, index.entries.iter().map(|(key, entry)| (key.clone(), entry.clone())));
        }
        Ok(())
    }

    /// Removes a member, returning `false` when no segment holds `key`.
    /// The others in its segment are rewritten as the next generation before the previous one is unlinked;
    /// `remove_file` unlinks a segment and syncs its directory, releasing any mapping of it.
    pub(crate) fn remove(&self, key: &ObjectKey, scratch: &Path, apple_sync: AppleSync, remove_file: impl Fn(&Path) -> Result<()>) -> Result<bool> {
        self.ensure_loaded()?;
        let _writing = self.writing.lock();
        let found = {
            let state = self.state.read();
            let map = state.as_ref().expect("loaded above");
            map.members.get(key.as_str()).map(|member| {
                let (_, keys) = &map.files[&member.segment.path];
                let survivors: Vec<(String, PackEntry)> = keys.iter().filter(|other| other.as_str() != key.as_str())
                    .map(|other| (other.clone(), map.members[other].entry.clone())).collect();
                (Arc::clone(&member.segment), survivors)
            })
        };
        let Some((segment, survivors)) = found else { return Ok(false); };

        let replacement = if survivors.is_empty() {
            // The last member's bytes leave with the file before the registry forgets them, so a failed unlink can be retried.
            remove_file(&segment.path)?;
            None
        } else {
            let generation = segment.generation + 1;
            let path = self.directory().join(SegmentFile::name(&segment.base, generation));
            let index = rewrite(&segment.path, &path, &survivors, scratch, apple_sync)?;
            Some((Arc::new(SegmentFile { path, base: segment.base.clone(), generation }), index))
        };
        {
            let mut state = self.state.write();
            let map = state.as_mut().expect("loaded above");
            map.files.remove(&segment.path);
            map.members.remove(key.as_str());
            for (survivor, _) in &survivors { map.members.remove(survivor); }
            if let Some((replacement, index)) = &replacement {
                register(map, Arc::clone(replacement), index.entries.iter().map(|(key, entry)| (key.clone(), entry.clone())));
            }
        }
        // A replaced generation left behind by a failed unlink is superseded, and the next load removes it.
        if replacement.is_some() { remove_file(&segment.path)?; }
        Ok(true)
    }

    fn ensure_loaded(&self) -> Result<()> {
        if self.state.read().is_some() { return Ok(()); }
        let _writing = self.writing.lock();
        if self.state.read().is_some() { return Ok(()); }
        let mut map = SegmentMap::default();
        load(&mut map, &self.directory(), &self.root.join(".tmp"))?;
        *self.state.write() = Some(map);
        Ok(())
    }
}

/// Copies `survivors` from `source` into a new segment at `destination`, durable before it returns.
/// A file already at `destination` is a rewrite that failed before it was registered, and is replaced.
fn rewrite(source: &Path, destination: &Path, survivors: &[(String, PackEntry)], scratch: &Path, apple_sync: AppleSync) -> Result<PackIndex> {
    let input = File::open(source).map_err(|error| Error::io(source, error))?;
    fs::create_dir_all(scratch).map_err(|error| Error::io(scratch, error))?;
    let upload = tempfile::NamedTempFile::new_in(scratch).map_err(|error| Error::io(scratch, error))?;
    let mut writer = PackWriter::new(BufWriter::new(upload));
    for (key, entry) in survivors {
        let mut member = MemberReader { file: &input, position: entry.offset, end: entry.offset + entry.length };
        writer.append(key, &mut member).map_err(|error| Error::io(source, error))?;
    }
    let (buffered, index) = writer.finish().map_err(|error| Error::io(destination, error))?;
    let upload = buffered.into_inner().map_err(|error| Error::io(destination, error.into_error()))?;
    rtdb_keys::storage::sync_file(upload.as_file(), apple_sync).map_err(|error| Error::io(upload.path(), error))?;
    upload.persist(destination).map_err(|error| Error::io(destination, error.error))?;
    let directory = destination.parent().expect("a segment is in the segment directory");
    rtdb_keys::storage::sync_directory(directory, apple_sync).map_err(|error| Error::io(directory, error))?;
    Ok(index)
}

struct MemberReader<'a> { file: &'a File, position: u64, end: u64 }

impl Read for MemberReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let count = buf.len().min((self.end - self.position) as usize);
        if count == 0 { return Ok(0); }
        read_exact_at(self.file, &mut buf[..count], self.position)?;
        self.position += count as u64;
        Ok(count)
    }
}

fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    #[cfg(unix)]
    return std::os::unix::fs::FileExt::read_exact_at(file, buf, offset);
    #[cfg(windows)]
    {
        let mut done = 0;
        while done < buf.len() {
            match std::os::windows::fs::FileExt::seek_read(file, &mut buf[done..], offset + done as u64)? {
                0 => return Err(std::io::ErrorKind::UnexpectedEof.into()),
                count => done += count,
            }
        }
        Ok(())
    }
}

fn register(map: &mut SegmentMap, segment: Arc<SegmentFile>, entries: impl Iterator<Item = (String, PackEntry)>) {
    let mut keys = HashSet::new();
    for (key, entry) in entries {
        map.members.insert(key.clone(), SegmentMember { segment: Arc::clone(&segment), entry });
        keys.insert(key);
    }
    map.files.insert(segment.path.clone(), (segment, keys));
}

/// Reads the index of a segment file, refusing one that is torn or malformed.
pub(crate) fn read_index(path: &Path) -> Result<PackIndex> {
    let file = File::open(path).map_err(|error| Error::io(path, error))?;
    let size = file.metadata().map_err(|error| Error::io(path, error))?.len();
    let name = ObjectKey::new(format!("{SEGMENT_DIRECTORY}/{}", path.file_name().and_then(|name| name.to_str()).unwrap_or("segment")))
        .unwrap_or_else(|_| ObjectKey::new(SEGMENT_DIRECTORY).expect("a valid key"));
    let index = std::pin::pin!(rtdb_keys::storage::pack::read_pack_index_with(&name, size, MAXIMUM_INDEX_BYTES, |range| {
        let mut bytes = vec![0; (range.end - range.start) as usize];
        let read = read_exact_at(&file, &mut bytes, range.start).map(|()| Bytes::from(bytes)).map_err(|error| Error::io(path, error));
        std::future::ready(read)
    }));
    // Every read above is already complete, so the index decodes in a single poll.
    match index.poll(&mut std::task::Context::from_waker(std::task::Waker::noop())) {
        std::task::Poll::Ready(index) => index,
        std::task::Poll::Pending => unreachable!("segment index reads are synchronous"),
    }
}

fn same_member(left: (&Path, &PackEntry), right: (&Path, &PackEntry)) -> Result<bool> {
    if left.1.length != right.1.length { return Ok(false); }
    let open = |path: &Path| File::open(path).map_err(|error| Error::io(path, error));
    let (left_file, right_file) = (open(left.0)?, open(right.0)?);
    let mut ours = MemberReader { file: &left_file, position: left.1.offset, end: left.1.offset + left.1.length };
    let mut theirs = MemberReader { file: &right_file, position: right.1.offset, end: right.1.offset + right.1.length };
    same_streams(&mut ours, &mut theirs).map_err(|error| Error::io(left.0, error))
}

/// Registers the latest decodable generation of each segment in `directory`.
/// Earlier generations are removed. A key a segment shares with one registered before it keeps that first segment,
/// and the later segment is rewritten without it, or removed when nothing else remains in it; bytes that differ are refused.
fn load(map: &mut SegmentMap, directory: &Path, scratch: &Path) -> Result<()> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(Error::io(directory, error)),
    };
    let mut generations: BTreeMap<String, BTreeMap<u64, PathBuf>> = BTreeMap::new();
    for entry in entries {
        let path = entry.map_err(|error| Error::io(directory, error))?.path();
        if let Some((base, generation)) = SegmentFile::parse(&path) {
            generations.entry(base).or_default().insert(generation, path);
        }
    }
    let mut superseded = Vec::new();
    for (base, mut files) in generations {
        let mut chosen = None;
        while let Some((generation, path)) = files.pop_last() {
            match read_index(&path) {
                Ok(index) => { chosen = Some((generation, path, index)); break; }
                Err(error @ Error::Io { .. }) => return Err(error),
                // A generation is renamed into place only once complete, so one that does not decode was never published.
                Err(error) => tracing::warn!(segment = %path.display(), %error, "skipping a checkpoint segment that does not decode"),
            }
        }
        superseded.extend(files.into_values());
        let Some((generation, path, mut index)) = chosen else { continue };
        let mut shared = Vec::new();
        for (key, entry) in &index.entries {
            if let Some(held) = map.members.get(key) {
                if !same_member((&held.segment.path, &held.entry), (&path, entry))? {
                    return Err(Error::Task(format!("Checkpoint segments {} and {} hold different bytes for {key}", held.segment.path.display(), path.display())));
                }
                shared.push(key.clone());
            }
        }
        let (path, generation) = if shared.is_empty() { (path, generation) } else {
            for key in &shared { index.entries.remove(key); }
            superseded.push(path.clone());
            if index.entries.is_empty() { continue; }
            let survivors: Vec<_> = index.entries.iter().map(|(key, entry)| (key.clone(), entry.clone())).collect();
            let rewritten = directory.join(SegmentFile::name(&base, generation + 1));
            index = rewrite(&path, &rewritten, &survivors, scratch, AppleSync::Full)?;
            (rewritten, generation + 1)
        };
        let segment = Arc::new(SegmentFile { path, base, generation });
        register(map, segment, index.entries.into_iter());
    }
    for path in superseded {
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => tracing::warn!(segment = %path.display(), %error, "could not remove a superseded checkpoint segment"),
        }
    }
    Ok(())
}

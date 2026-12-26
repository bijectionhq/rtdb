//! A checkpoint selects one journal generation and one set of immutable tables.
//! Only the checkpoint name changes atomically. Hold the sibling lock across it.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, DirBuilder, File},
    io::{Cursor, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

use anyhow::{ensure, Context, Result};
use logkeeper_durable::{Disk, SyncPolicy};
use rtdb_lsm_compactor::{Level, ManifestLog, VersionEdit};
use crate::sha256_bytes;
use rtdb_vlog::UnitId;
use serde::{Deserialize, Serialize};

use crate::{decode, tables::Summary, Durability};

const FORMAT: &[u8] = b"rtdb.fact-store.v1\0";

pub(crate) fn sync_directory(path: &Path) -> std::io::Result<()> {
    logkeeper_durable::sync_directory(path, SyncPolicy::Full)
}

pub(crate) fn open_private(path: &Path, options: &mut fs::OpenOptions) -> Result<File> {
    let file = options.mode(0o600).custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK).open(path)?;
    let meta = file.metadata()?;
    ensure!(
        meta.is_file() && meta.uid() == rustix::process::geteuid().as_raw() && meta.mode() & 0o077 == 0,
        "expected a private regular file"
    );
    Ok(file)
}

type Log = ManifestLog<Cursor<Vec<u8>>>;

pub(crate) struct Directory {
    pub root: PathBuf,
    path: PathBuf,
    _lock: File,
}

impl Directory {
    pub fn acquire(path: &Path) -> Result<(Self, bool)> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = parent.canonicalize()?;
        let path = parent.join(path.file_name().context("missing checkpoint name")?);
        let mut name = path.as_os_str().to_owned();
        name.push(".d");
        let root = PathBuf::from(name);
        let new = !path.try_exists()?;
        if new {
            // Refuse to reinitialize or adopt a detached set of tables.
            DirBuilder::new().mode(0o700).create(&root)?;
            sync_directory(&parent)?;
        } else {
            ensure!(fs::symlink_metadata(&path)?.is_file(), "invalid checkpoint");
            ensure!(
                fs::symlink_metadata(&root)?.is_dir(),
                "missing storage directory"
            );
        }
        let lock = crate::checkpoint::open_private(
            &root.join("LOCK"),
            File::options().write(true).create_new(new),
        )?;
        lock.try_lock().context("storage writer already active")?;
        // Settle a previous publisher's rename before retiring any files.
        sync_directory(&parent)?;
        let values = root.join("values");
        if new {
            DirBuilder::new().mode(0o700).create(values)?;
            sync_directory(&root)?;
        } else {
            ensure!(
                values.join("MANIFEST").is_file(),
                "missing value log manifest"
            );
        }
        Ok((
            Self {
                root,
                path,
                _lock: lock,
            },
            new,
        ))
    }

    pub fn journal(&self, through: u64, mode: Durability) -> PathBuf {
        let suffix = match mode {
            Durability::Wal => "wal",
            Durability::Shadow => "pages",
        };
        self.root.join(format!("{through}.{suffix}"))
    }

    pub fn table(&self, number: u64) -> PathBuf {
        self.root.join(format!("{number}.sst"))
    }

    /// Reclaim interrupted outputs and retired generations only after the
    /// checkpoint and its referenced journal have been recovered.
    pub fn retire(&self, catalog: &Catalog) -> Result<()> {
        let current = self.journal(catalog.through, catalog.inventory.mode);
        for entry in fs::read_dir(&self.root)? {
            let path = entry?.path();
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let retired = match name.split_once('.') {
                Some((stem, ext)) => {
                    let Ok(id) = stem.parse::<u64>() else {
                        continue;
                    };
                    match ext {
                        "sst" => {
                            path == self.table(id) && !catalog.inventory.tables.contains_key(&id)
                        },
                        "wal" | "pages" => path != current && name == format!("{id}.{ext}"),
                        _ => false,
                    }
                },
                None => name == "pending",
            };
            if retired {
                fs::remove_file(path)?;
            }
        }
        sync_directory(&self.root)?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Inventory {
    mode: Durability,
    pub erased: BTreeSet<UnitId>,
    pub tables: BTreeMap<u64, Summary>,
}

pub(crate) struct Catalog {
    pub through: u64,
    pub inventory: Inventory,
    pub log: Log,
}

impl Catalog {
    pub fn empty(mode: Durability) -> Result<Self> {
        Ok(Self {
            through: 0,
            inventory: Inventory {
                mode,
                erased: BTreeSet::new(),
                tables: BTreeMap::new(),
            },
            log: Log::replay(Cursor::default())?,
        })
    }

    pub fn open(dir: &Directory, mode: Durability) -> Result<Self> {
        let mut bytes = Vec::new();
        open_private(&dir.path, File::options().read(true))?.read_to_end(&mut bytes)?;
        let (body, checksum) = bytes.split_last_chunk::<32>().context("short checkpoint")?;
        ensure!(&sha256_bytes(body) == checksum, "damaged checkpoint");
        let payload = body.strip_prefix(FORMAT).context("unknown checkpoint format")?;
        let (through, inventory, snapshot): (u64, Inventory, Vec<u8>) = decode(payload)?;
        ensure!(inventory.mode == mode, "durability mode mismatch");
        let log = Log::replay(Cursor::new(snapshot))?;
        let version = log.version();
        ensure!(
            version.revision() == 1 && version.files().count() == inventory.tables.len(),
            "invalid storage snapshot"
        );
        for meta in version.files() {
            let summary = inventory
                .tables
                .get(&meta.number)
                .context("missing table summary")?;
            ensure!(summary.zone.block_id == meta.number, "mismatched zone map");
            ensure!(
                fs::metadata(dir.table(meta.number))?.len() == meta.size_bytes,
                "invalid SSTable length"
            );
        }
        Ok(Self {
            through,
            inventory,
            log,
        })
    }

    /// Persist only the live version. Keeping history here would retain old key
    /// bounds across erasure and turn every mount into a manifest history scan.
    pub fn publish(&mut self, dir: &Directory, create: bool) -> Result<()> {
        let version = self.log.version();
        let mut edits = vec![VersionEdit::NextFileNum(version.next_file_num())];
        edits.extend(version.files().cloned().map(VersionEdit::AddFile));
        for level in [Level::L0, Level::L1] {
            if let Some(key) = version.compaction_pointer(level) {
                edits.push(VersionEdit::CompactionPointer {
                    level,
                    key: key.to_vec(),
                });
            }
        }
        let mut compact = Log::replay(Cursor::default())?;
        compact.append(compact.version().edit(edits))?;
        let snapshot = compact.into_storage().into_inner();
        let bytes = postcard::to_extend(&(self.through, &self.inventory, &snapshot), FORMAT.to_vec())?;
        let staging = dir.root.join("pending");
        let mut output = Disk(SyncPolicy::Full).create(
            File::options().write(true).create_new(true).mode(0o600),
            &staging,
            &dir.path,
        )?;
        let file = output.file();
        file.write_all(&bytes)?;
        file.write_all(&sha256_bytes(&bytes))?;
        let synced = output.sync()?;
        if create {
            let published = synced.publish_new()?.context("checkpoint already exists")?;
            published.settle()?.into_file();
            fs::remove_file(staging)?;
        } else {
            synced.publish()?.settle()?.into_file();
        }
        self.log = Log::replay(Cursor::new(snapshot))?;
        Ok(())
    }
}

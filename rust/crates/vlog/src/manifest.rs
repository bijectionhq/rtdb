//! Durable segment membership and append boundaries. The LSM owns key visibility.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::UnitId;

mod manifest_step;
use manifest_step::Tail;

#[derive(Clone, Copy, Deserialize, Serialize)]
pub(crate) struct Segment {
    pub unit: UnitId,
    pub len: u64,
}

#[derive(Default, Deserialize, Serialize)]
pub(crate) struct Manifest {
    pub last_id: u32,
    pub segments: BTreeMap<u32, Segment>,
    pub erased: BTreeSet<UnitId>,
}

pub(crate) struct Directory {
    root: PathBuf,
    _lock: File,
}

#[derive(Clone, Copy)]
pub(crate) enum Disposal {
    Reclaim,
    Erase,
}

impl Directory {
    pub fn open(root: &Path) -> Result<(Self, Manifest)> {
        let root = root.canonicalize()?;
        let lock = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("LOCK"))?;
        lock.try_lock().context("cannot acquire value log lock")?;
        let dir = Self { root, _lock: lock };
        let manifest = match fs::read(dir.root.join("MANIFEST")) {
            Ok(bytes) => dir.reopen(&bytes)?,
            Err(err) if err.kind() == io::ErrorKind::NotFound => dir.found()?,
            Err(err) => return Err(err.into()),
        };
        Ok((dir, manifest))
    }

    /// Check the manifest that a previous owner published, and recover the files that it names.
    fn reopen(&self, bytes: &[u8]) -> Result<Manifest> {
        let (body, checksum) = bytes.split_last_chunk::<32>().context("short manifest")?;
        let digest: [u8; 32] = Sha256::digest(body).into();
        ensure!(manifest_step::is_intact(&digest, checksum), "damaged value log manifest");
        let manifest = serde_json::from_slice(body)?;
        self.recover(&manifest)?;
        Ok(manifest)
    }

    /// Publish the first manifest of a directory that no log has used.
    fn found(&self) -> Result<Manifest> {
        for entry in fs::read_dir(&self.root)? {
            let name = entry?.file_name();
            ensure!(
                manifest_step::is_of_new_log(name == "LOCK", name == "MANIFEST.tmp"),
                "missing manifest in nonempty directory"
            );
        }
        let manifest = Manifest::default();
        self.publish(&manifest)?;
        Ok(manifest)
    }

    pub fn path(&self, id: u32) -> PathBuf {
        self.root.join(format!("{id:08x}.vlog"))
    }

    fn sync(&self) -> Result<()> {
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }

    /// The caller has synced the files. Persist their names before referencing
    /// them and the new manifest name before permitting removal of old files.
    pub fn publish(&self, manifest: &Manifest) -> Result<()> {
        let tmp = self.root.join("MANIFEST.tmp");
        let body = serde_json::to_vec(manifest)?;
        let mut file = File::create(&tmp)?;
        file.write_all(&body)?;
        file.write_all(&Sha256::digest(&body))?;
        file.sync_all()?;
        self.sync()?;
        fs::rename(tmp, self.root.join("MANIFEST"))?;
        self.sync()
    }

    pub fn discard(&self, ids: &[u32], disposal: Disposal) -> Result<()> {
        // A failure on one file must not prevent wiping the remaining files.
        let mut result = Ok(());
        for &id in ids {
            result = result.and(self.discard_file(id, disposal));
        }
        result.and(self.sync())
    }

    fn discard_file(&self, id: u32, disposal: Disposal) -> Result<()> {
        let path = self.path(id);
        if matches!(disposal, Disposal::Erase) {
            let mut file = File::options().write(true).open(&path)?;
            let len = file.metadata()?.len();
            let written = io::copy(&mut io::repeat(0).take(len), &mut file)?;
            ensure!(manifest_step::is_wiped(written, len), "short erase of segment {id}");
            file.sync_all()?;
        }
        fs::remove_file(path)?;
        Ok(())
    }

    fn recover(&self, manifest: &Manifest) -> Result<()> {
        // A crash after a rename can leave either manifest. Make the observed
        // choice durable before removing anything outside it.
        self.sync()?;
        self.discard(&self.orphans(manifest)?, Disposal::Erase)?;
        for (&id, segment) in &manifest.segments {
            self.recover_segment(id, segment, manifest)?;
        }
        Ok(())
    }

    /// The segment files that the manifest does not name.
    fn orphans(&self, manifest: &Manifest) -> Result<Vec<u32>> {
        let mut orphans = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(stem) = name.to_str().and_then(|s| s.strip_suffix(".vlog")) else {
                continue;
            };
            let id = u32::from_str_radix(stem, 16)?;
            ensure!(entry.path() == self.path(id), "noncanonical segment name");
            if !manifest.segments.contains_key(&id) {
                // Includes interrupted erasures and never-published GC output.
                orphans.push(id);
            }
        }
        Ok(orphans)
    }

    /// Cut the file of a segment back to its committed length.
    fn recover_segment(&self, id: u32, segment: &Segment, manifest: &Manifest) -> Result<()> {
        let erased = manifest.erased.contains(&segment.unit);
        ensure!(
            manifest_step::is_valid_segment(id, manifest.last_id, segment.len, erased),
            "invalid segment {id} in manifest"
        );
        let file = File::options().write(true).open(self.path(id))?;
        match manifest_step::tail_of(file.metadata()?.len(), segment.len) {
            Tail::Short => bail!("short committed segment {id}"),
            Tail::Exact => {},
            Tail::Excess => {
                file.set_len(segment.len)?;
                file.sync_all()?;
            },
        }
        Ok(())
    }
}

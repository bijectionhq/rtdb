use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

use rtdb_crypt::{DataKey, ServiceGeneration, key_state::KeyState};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

pub(crate) struct Slot<'a> {
    root: &'a Path,
    base: PathBuf,
    _lock: File,
}

impl<'a> Slot<'a> {
    pub(crate) fn lock(root: &'a Path, generation: ServiceGeneration) -> Result<Self> {
        let base = slot_base(root, generation);
        let lock = private_file(&base.with_extension("lock"), false)?;
        lock.lock().map_err(io_error)?;
        Ok(Self {
            root,
            base,
            _lock: lock,
        })
    }

    pub(crate) fn state(&self) -> Result<KeyState> {
        if exists(&self.base.with_extension("destroyed"))? {
            Ok(KeyState::Destroyed)
        } else if exists(&self.base.with_extension("key"))? {
            Ok(KeyState::Live)
        } else {
            Ok(KeyState::Absent)
        }
    }

    pub(crate) fn read_key(&self) -> Result<DataKey> {
        let mut file = File::open(self.base.with_extension("key")).map_err(io_error)?;
        let mut key = DataKey::new([0; 32]);
        if file.metadata().map_err(io_error)?.len() != key.len() as u64 {
            return Err(Anomaly::fault(
                "rtdb.keystore-file/slot",
                "Invalid generation key slot",
            ));
        }
        file.read_exact(&mut *key).map_err(io_error)?;
        Ok(key)
    }

    pub(crate) fn write_key(&self, key: &DataKey) -> Result<()> {
        let staging = self.base.with_extension("staging");
        let mut file = private_file(&staging, true)?;
        file.write_all(&**key).map_err(io_error)?;
        file.sync_all().map_err(io_error)?;
        fs::rename(staging, self.base.with_extension("key")).map_err(io_error)?;
        self.sync()
    }

    pub(crate) fn write_tombstone(&self) -> Result<()> {
        let marker = private_file(&self.base.with_extension("destroyed"), false)?;
        marker.sync_all().map_err(io_error)?;
        self.sync()
    }

    pub(crate) fn remove_key_files(&self) -> Result<()> {
        for extension in ["key", "staging"] {
            match fs::remove_file(self.base.with_extension(extension)) {
                Ok(()) => (),
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(io_error(error)),
            }
        }
        self.sync()
    }

    pub(crate) fn destroyed(&self) -> Result<bool> {
        if self.state()? != KeyState::Destroyed
            || exists(&self.base.with_extension("key"))?
            || exists(&self.base.with_extension("staging"))?
        {
            return Ok(false);
        }
        self.sync()?;
        Ok(true)
    }

    pub(crate) fn sync(&self) -> Result<()> {
        File::open(self.root)
            .and_then(|directory| directory.sync_all())
            .map_err(io_error)
    }
}

fn exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(Anomaly::fault(
            "rtdb.keystore-file/slot",
            "A key slot contains an unexpected filesystem entry",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error(error)),
    }
}

fn private_file(path: &Path, truncate: bool) -> Result<File> {
    let mut options = OpenOptions::new();
    options
        .read(true)
        .write(true)
        .create(true)
        .truncate(truncate);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path).map_err(io_error)
}

pub(crate) fn io_error(error: io::Error) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb.keystore-file/io",
        error.to_string(),
    )
}

pub(crate) fn slot_base(root: &Path, generation: ServiceGeneration) -> PathBuf {
    let (upper, lower) = generation.domain.0.split_first_chunk::<16>().unwrap();
    let lower: [u8; 16] = lower.try_into().unwrap();
    root.join(format!(
        "{:032x}{:032x}-{:016x}",
        u128::from_be_bytes(*upper),
        u128::from_be_bytes(lower),
        generation.generation
    ))
}

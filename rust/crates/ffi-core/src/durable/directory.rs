//! The directory that a host gives: a lock, the wrapped key of the database, and the database.
//!
//! The key is durable before the database exists. So a directory without its key never had a database, or lost its key, and
//! the presence of the database tells which.
#![forbid(unsafe_code)]

use std::{fs::{self, File, OpenOptions, TryLockError}, io::{self, Read as _, Write as _}, path::{Path, PathBuf}};
use logkeeper_durable::{Disk, SyncPolicy, sync_entry};
use zeroize::Zeroizing;
use crate::{errors, fault::{Answer, Fault}, keystore::{Bridge, HostKey, MAX_WRAPPED, WRAP_AES_256_GCM, WRAP_CHACHA20_POLY1305}, wire};
use super::{absent, already_open, storage};

const LOCK: &str = "rtdb.lock";
const KEY: &str = "rtdb.key";
const NEW_KEY: &str = "rtdb.key.new";
const DATABASE: &str = "db";
const MAGIC: &[u8; 16] = b"rtdb/ffi/key/v1\n";
/// What the host's key wraps, for [`Bridge::wrap`]. The database's identity follows it.
const WRAP_CONTEXT: &[u8] = b"rtdb/ffi/directory-key/v1";
const MAX_KEY_ID: usize = 1024;

pub(super) struct Place<'a> {
    root: &'a Path,
    pub id: [u8; 16],
    host: HostKey<'a>,
    must_exist: bool,
}

impl<'a> Place<'a> {
    pub(super) fn of(config: &'a wire::OpenConfig) -> Answer<Self> {
        let root = Path::new(&config.directory);
        if !root.is_absolute() || root.parent().is_none() { return Err(crate::invalid("The directory needs an absolute path, below the root").into()); }
        let id = <[u8; 16]>::try_from(config.database_id.as_slice()).ok().filter(|id| *id != [0; 16])
            .ok_or_else(|| crate::invalid("The database identity is 16 bytes that are not all zero"))?;
        let host = config.host_key.as_ref().ok_or_else(|| crate::invalid("The host key is missing"))?;
        if host.id.is_empty() || host.id.len() > MAX_KEY_ID { return Err(crate::invalid("The identity of a host key is 1 to 1024 bytes").into()); }
        if !matches!(host.algorithm, WRAP_AES_256_GCM | WRAP_CHACHA20_POLY1305) {
            return Err(crate::invalid("The host key's algorithm wraps no keys").into());
        }
        Ok(Self { root, id, host: HostKey { id: &host.id, algorithm: host.algorithm }, must_exist: config.must_exist })
    }

    pub(super) fn database(&self) -> PathBuf { self.root.join(DATABASE) }

    /// Takes the directory for this process, and opens or makes the key of its database.
    pub(super) fn claim(&self, keys: &Bridge) -> Answer<(File, Zeroizing<[u8; 32]>)> {
        if self.must_exist {
            if !exists(self.root)? { return Err(absent()); }
        } else {
            self.create_root().map_err(|error| storage(&error))?;
        }
        let lock = private().read(true).write(true).create(true).truncate(false).open(self.root.join(LOCK)).map_err(|error| storage(&error))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(already_open()),
            Err(TryLockError::Error(error)) => return Err(storage(&error)),
        }
        let key = match self.read_key()? {
            Some(sealed) => keys.unwrap(&self.host, &self.context(), &self.wrapped(&sealed)?)?,
            None => self.make_key(keys)?,
        };
        Ok((lock, key))
    }

    fn create_root(&self) -> io::Result<()> {
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        match builder.create(self.root) {
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
            created => created.and_then(|()| sync_entry(self.root, SyncPolicy::Full)),
        }
    }

    fn read_key(&self) -> Answer<Option<Vec<u8>>> {
        let file = match File::open(self.root.join(KEY)) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(storage(&error)),
        };
        let longest = MAGIC.len() + 16 + 8 + MAX_KEY_ID + MAX_WRAPPED;
        let mut sealed = Vec::new();
        file.take(longest as u64 + 1).read_to_end(&mut sealed).map_err(|error| storage(&error))?;
        Ok(Some(sealed))
    }

    fn make_key(&self, keys: &Bridge) -> Answer<Zeroizing<[u8; 32]>> {
        if exists(&self.database())? {
            return Err(Fault::failed(errors::DIRECTORY_KEY, "The directory has a database and has lost its key"));
        }
        if self.must_exist { return Err(absent()); }
        for entry in fs::read_dir(self.root).map_err(|error| storage(&error))? {
            let name = entry.map_err(|error| storage(&error))?.file_name();
            if name != LOCK && name != NEW_KEY {
                return Err(crate::invalid("The directory holds files of somebody else").into());
            }
        }
        let mut key = Zeroizing::new([0; 32]);
        rtdb_effects::system::entropy().fill_bytes(key.as_mut_slice())
            .map_err(|_| rtdb_value::errors::entropy_failed())?;
        let wrapped = keys.wrap(&self.host, &self.context(), &key)?;
        self.publish(&wrapped).map_err(|error| storage(&error))?;
        Ok(key)
    }

    fn publish(&self, wrapped: &[u8]) -> io::Result<()> {
        let mut options = private();
        options.write(true).create(true).truncate(true);
        let mut staged = Disk(SyncPolicy::Full).create(&options, self.root.join(NEW_KEY), self.root.join(KEY))?;
        staged.file().write_all(&[self.head().as_slice(), wrapped].concat())?;
        staged.sync()?.publish()?.settle()?;
        Ok(())
    }

    /// What stands before the wrapped key: whose it is, and which key of the host opens it.
    fn head(&self) -> Vec<u8> {
        let length = self.host.id.len() as u32;
        [MAGIC.as_slice(), &self.id, &self.host.algorithm.to_le_bytes(), &length.to_le_bytes(), self.host.id].concat()
    }

    fn wrapped(&self, sealed: &[u8]) -> Answer<Vec<u8>> {
        if !sealed.starts_with(MAGIC) { return Err(Fault::failed(errors::DIRECTORY_KEY, "The key of the directory is damaged")); }
        let wrapped = sealed.strip_prefix(self.head().as_slice())
            .ok_or_else(|| crate::invalid("The directory was created under another database identity or another host key"))?;
        if wrapped.is_empty() || wrapped.len() > MAX_WRAPPED {
            return Err(Fault::failed(errors::DIRECTORY_KEY, "The key of the directory is damaged"));
        }
        Ok(wrapped.to_vec())
    }

    fn context(&self) -> Vec<u8> { [WRAP_CONTEXT, self.id.as_slice()].concat() }
}

fn exists(path: &Path) -> Answer<bool> { path.try_exists().map_err(|error| storage(&error)) }

fn private() -> OpenOptions {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
}

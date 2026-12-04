use std::{collections::HashMap, fs::File, os::unix::fs::MetadataExt, path::Path, thread};

use rtdb_keys::storage::{AppleSync, durability::unsupported_full_sync, sync_file};
use rtdb_types::store::{Error, Result};

use super::{Directory, StagedObject, open_destination_directories};

pub(super) struct InstalledPhase {
    directories: Vec<Directory>,
    pub(super) object_count: usize,
}

pub(super) fn install_phase(
    root: &Directory,
    preceding: Option<InstalledPhase>,
    staged: Vec<StagedObject>,
    policy: AppleSync,
) -> Result<InstalledPhase> {
    let directories = open_destination_directories(&root.path, &staged)?;
    let preceding_dirs = preceding.as_ref().map_or(&[][..], |phase| phase.directories.as_slice());
    sync_phase(root, preceding_dirs, &staged, policy)?;
    drop(preceding);
    let object_count = staged.len();
    install_names(&directories, staged, policy)?;
    Ok(InstalledPhase { directories, object_count })
}

fn install_names(directories: &[Directory], staged: Vec<StagedObject>, policy: AppleSync) -> Result<()> {
    const WORKERS: usize = 4;
    if policy != AppleSync::Full || staged.len() < WORKERS * 4 {
        return install_serial(staged);
    }
    let mut identities = HashMap::new();
    for directory in directories {
        let meta = directory.file.metadata().map_err(|error| Error::io(&directory.path, error))?;
        identities.insert(directory.path.as_path(), (meta.dev(), meta.ino()));
    }
    let mut directory_workers = HashMap::new();
    let mut assignments: [Vec<StagedObject>; WORKERS] = Default::default();
    for object in staged {
        let parent = object.path.parent().expect("checkpoint objects have destination directories");
        let identity = identities[parent];
        let next = directory_workers.len() % WORKERS;
        // Directory aliases and case-insensitive name collisions must stay in staging order.
        let worker = *directory_workers.entry(identity).or_insert(next);
        assignments[worker].push(object);
    }
    thread::scope(|scope| {
        let mut workers = Vec::new();
        for files in assignments.into_iter().filter(|files| !files.is_empty()) {
            let worker = thread::Builder::new().spawn_scoped(scope, move || install_serial(files))
                .map_err(|error| Error::Task(error.to_string()))?;
            workers.push(worker);
        }
        for worker in workers {
            worker.join().map_err(|_| Error::Task("Checkpoint namespace worker panicked".into()))??;
        }
        Ok(())
    })
}

fn install_serial(staged: Vec<StagedObject>) -> Result<()> {
    for object in staged {
        crate::local::install_local_file(object.upload, &object.path, &object.key)?;
    }
    Ok(())
}

pub(super) fn finish(
    root: &Directory,
    preceding: Option<InstalledPhase>,
    pending: Vec<StagedObject>,
    policy: AppleSync,
) -> Result<()> {
    let last = if pending.is_empty() { preceding } else { Some(install_phase(root, preceding, pending, policy)?) };
    match last {
        Some(phase) => sync_directories(root, &phase.directories, policy),
        None => Ok(()),
    }
}

fn sync_phase(
    root: &Directory,
    preceding_dirs: &[Directory],
    payloads: &[StagedObject],
    policy: AppleSync,
) -> Result<()> {
    if preceding_dirs.is_empty() {
        return sync_payloads(root, payloads, policy);
    }

    if let Some((last, preceding)) = payloads.split_last() {
        let directories = preceding_dirs.iter().map(|dir| (&dir.file, dir.path.as_path()));
        // The flush that settles these staged bytes also makes the preceding phase's names durable.
        if policy == AppleSync::Full && sync_group(root, directories, preceding, staged_contents(last))? {
            return Ok(());
        }
    }

    sync_directories(root, preceding_dirs, policy)?;
    sync_payloads(root, payloads, policy)
}

fn device(file: &File, path: &Path) -> Result<u64> {
    file.metadata()
        .map(|metadata| metadata.dev())
        .map_err(|error| Error::io(path, error))
}

fn sync_group<'a>(
    root: &Directory,
    directories: impl Iterator<Item = (&'a File, &'a Path)> + Clone,
    payloads: &'a [StagedObject],
    barrier: (&File, &Path),
) -> Result<bool> {
    let root_device = device(&root.file, &root.path)?;
    if device(barrier.0, barrier.1)? != root_device {
        return Ok(false);
    }
    for (file, path) in directories.clone().chain(payloads.iter().map(staged_contents)) {
        if device(file, path)? != root_device {
            return Ok(false);
        }
    }

    for (file, path) in directories {
        sync_file(file, AppleSync::Fsync).map_err(|error| Error::io(path, error))?;
    }
    sync_payload_group(payloads)?;
    // F_FULLFSYNC drains the device cache shared by the preceding fsync calls.
    Ok(unsupported_full_sync(barrier.0)
        .map_err(|error| Error::io(barrier.1, error))?
        .is_none())
}

fn sync_payloads(
    root: &Directory,
    files: &[StagedObject],
    policy: AppleSync,
) -> Result<()> {
    let Some((last, preceding)) = files.split_last() else {
        return Ok(());
    };
    if policy == AppleSync::Full
        && sync_group(
            root,
            std::iter::empty(),
            preceding,
            staged_contents(last),
        )?
    {
        return Ok(());
    }
    for staged in files {
        let (file, path) = staged_contents(staged);
        sync_file(file, policy).map_err(|error| Error::io(path, error))?;
    }
    Ok(())
}

fn staged_contents(staged: &StagedObject) -> (&File, &Path) {
    (staged.upload.as_file(), staged.upload.path())
}

fn sync_payload_group(files: &[StagedObject]) -> Result<()> {
    const WORKERS: usize = 4;
    let sync = |files: &[StagedObject]| -> Result<()> {
        for (file, path) in files.iter().map(staged_contents) {
            sync_file(file, AppleSync::Fsync).map_err(|error| Error::io(path, error))?;
        }
        Ok(())
    };
    if files.len() < WORKERS * 4 {
        return sync(files);
    }
    thread::scope(|scope| {
        let mut chunks = files.chunks(files.len().div_ceil(WORKERS));
        let first = chunks.next().expect("a populated payload group");
        let mut workers = Vec::with_capacity(WORKERS - 1);
        for chunk in chunks {
            match thread::Builder::new().spawn_scoped(scope, move || sync(chunk)) {
                Ok(worker) => workers.push(worker),
                Err(_) => sync(chunk)?,
            }
        }
        sync(first)?;
        for worker in workers {
            worker.join().map_err(|_| Error::Task("Checkpoint payload sync worker panicked".into()))??;
        }
        Ok(())
    })
}

fn sync_directories(
    root: &Directory,
    dirs: &[Directory],
    policy: AppleSync,
) -> Result<()> {
    if dirs.is_empty() {
        return Ok(());
    }
    let descendants = dirs
        .iter()
        .filter(|dir| dir.path != root.path)
        .map(|dir| (&dir.file, dir.path.as_path()));
    if policy == AppleSync::Full && sync_group(root, descendants, &[], (&root.file, &root.path))? {
        return Ok(());
    }
    for dir in dirs {
        sync_file(&dir.file, policy).map_err(|error| Error::io(&dir.path, error))?;
    }
    Ok(())
}

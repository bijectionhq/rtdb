use std::{fs::File, os::unix::fs::MetadataExt, path::Path};

use crate::{AppleSync, Error, Result, durability::unsupported_full_sync, sync_file};

use super::{Directory, StagedObject, open_destination_directories};

pub(super) fn publish_phases(
    root: &Directory,
    phases: impl Iterator<Item = Vec<StagedObject>>,
    policy: AppleSync,
) -> Result<()> {
    let mut preceding_dirs = Vec::new();
    for phase in phases.filter(|phase| !phase.is_empty()) {
        let directories = open_destination_directories(&root.path, &phase)?;
        sync_phase(root, &preceding_dirs, &phase, policy)?;

        for staged in phase {
            crate::object_store::install_local_file(staged.upload, &staged.path, &staged.key)?;
        }

        preceding_dirs = directories;
    }
    sync_directories(root, &preceding_dirs, policy)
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
        let files = preceding_dirs
            .iter()
            .map(|dir| (&dir.file, dir.path.as_path()))
            .chain(preceding.iter().map(staged_contents));
        // The flush that settles these staged bytes also makes the preceding phase's names durable.
        if policy == AppleSync::Full && sync_group(root, files, staged_contents(last))? {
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
    preceding: impl Iterator<Item = (&'a File, &'a Path)> + Clone,
    barrier: (&File, &Path),
) -> Result<bool> {
    let root_device = device(&root.file, &root.path)?;
    if device(barrier.0, barrier.1)? != root_device {
        return Ok(false);
    }
    for (file, path) in preceding.clone() {
        if device(file, path)? != root_device {
            return Ok(false);
        }
    }

    for (file, path) in preceding {
        sync_file(file, AppleSync::Fsync).map_err(|error| Error::io(path, error))?;
    }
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
            preceding.iter().map(staged_contents),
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
    if policy == AppleSync::Full && sync_group(root, descendants, (&root.file, &root.path))? {
        return Ok(());
    }
    for dir in dirs {
        sync_file(&dir.file, policy).map_err(|error| Error::io(&dir.path, error))?;
    }
    Ok(())
}

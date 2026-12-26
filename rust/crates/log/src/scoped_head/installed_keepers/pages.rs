//! The tagged directory publishes the entire edit, including the new contents
//! of changed slots. Readers can use those contents immediately. Before the
//! next edit, any writer can finish installing them and clear the redo data.
//! A losing proposal never writes a slot. Empty slots are reused, and a
//! revision in every slot prevents an old helper from overwriting its reuse.

use super::*;

mod tree;
pub(super) use tree::Directory;
use tree::{Replacement, PAGE, page_key};
pub(super) use tree::CAPACITY;

impl ScopedHeadRegisters {
    pub(in super::super) async fn provision_installed_keepers(&self, db: &DbRef) -> Result<(), RegisterError> {
        let empty = tagged_json(INSTALLED, &Directory::default())?;
        self.provision_if_absent(&installed_keepers_key(db), empty).await
    }

    async fn directory(&self, db: &DbRef) -> Result<(Directory, Tag), RegisterError> {
        let key = installed_keepers_key(db);
        let (bytes, tag) = self.store.get(&key).await?.ok_or_else(|| RegisterError::unprovisioned(&key))?;
        let directory: Directory = read_tagged_json(INSTALLED, &bytes)?;
        directory.validate(db)?;
        Ok((directory, tag))
    }

    pub(super) async fn installation_entries(
        &self, db: &DbRef, after: Option<DepartureCursor>, limit: usize, only: Option<Uuid>,
    ) -> ReadResult<(Vec<(Uuid, Installation)>, Option<DepartureCursor>)> {
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let decode = |error| if error == malformed() { Refusal::Corrupted } else { read_error(error) };
            let (directory, _) = self.directory(db).await.map_err(decode)?;
            match directory.entries(self, db, after, limit, only).await {
                Err(RegisterError::Busy) => continue,
                other => return other.map_err(decode),
            }
        }
        Err(Refusal::Busy)
    }

    async fn install_page(&self, db: &DbRef, slot: u64, edit: &Replacement) -> Result<bool, RegisterError> {
        let key = page_key(db, slot);
        let bytes = tagged_json(PAGE, &edit.page)?;
        let Some(prior) = &edit.prior else {
            // Only a new high-water slot uses create. Vacancies are part of
            // the free list and always carry their previous conditional tag.
            return Ok(create_idempotent(self.store.as_ref(), &key, bytes).await?.is_none());
        };
        let tag = Tag(prior.clone());
        match put_if_exact(self.store.as_ref(), &key, bytes.clone(), Condition::Matches(tag)).await {
            Ok(_) => Ok(true),
            Err(RegisterError::Lost) => Ok(self.store.get(&key).await?.is_some_and(|(held, _)| held == bytes)),
            Err(error) => Err(error),
        }
    }

    async fn write_directory(&self, db: &DbRef, directory: &Directory, tag: Tag) -> Result<Option<Tag>, RegisterError> {
        let bytes = tagged_json(INSTALLED, directory)?;
        let put = put_if_exact(self.store.as_ref(), &installed_keepers_key(db), bytes, Condition::Matches(tag)).await;
        match draft_step::swapped(super::super::annex_records::told(&put), true) {
            draft_step::After::Written => put.map(Some),
            draft_step::After::Again => Ok(None),
            draft_step::After::Failed => put.map(Some),
        }
    }

    async fn finish_pages(&self, db: &DbRef, mut directory: Directory, tag: Tag) -> Result<Option<(Directory, Tag)>, RegisterError> {
        for (slot, edit) in std::mem::take(&mut directory.pending) {
            if !self.install_page(db, slot, &edit).await? { return Ok(None); }
        }
        Ok(self.write_directory(db, &directory, tag).await?.map(|tag| (directory, tag)))
    }

    pub(super) async fn edit_directory(&self, db: &DbRef) -> Result<(Directory, Tag), RegisterError> {
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (directory, tag) = self.directory(db).await?;
            if !directory.changed() { return Ok((directory, tag)); }
            if let Some(clean) = self.finish_pages(db, directory, tag).await? { return Ok(clean); }
        }
        Err(RegisterError::Busy)
    }

    pub(super) async fn save_installed(&self, db: &DbRef, directory: Directory, tag: Tag) -> Result<bool, RegisterError> {
        directory.validate(db)?;
        let Some(published) = self.write_directory(db, &directory, tag).await? else { return Ok(false) };
        // The publication stands even if another writer completes its slots
        // and wins the comparison that clears the redo data.
        if directory.changed() { let _ = self.finish_pages(db, directory, published).await?; }
        Ok(true)
    }
}

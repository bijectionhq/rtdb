//! The tagged directory publishes the entire edit, including the new contents
//! of changed slots. Readers can use those contents immediately. Before the
//! next edit, any writer can finish installing them and clear the redo data.
//! A losing proposal never writes a slot. Empty slots are reused, and a
//! revision in every slot prevents an old helper from overwriting its reuse.

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pages_step;
mod tree;
pub(super) use tree::Directory;
use tree::{Replacement, PAGE, page_key};
pub(super) use tree::CAPACITY;
use pages_step::{Published, Slot};

/// What a reader of the installed keepers is told of an error.
fn reader_refusal(error: RegisterError) -> Refusal {
    if error == malformed() { Refusal::Corrupted } else { read_error(error) }
}

impl ScopedHeadRegisters {
    #[cfg(test)]
    pub(in super::super) async fn provision_installed_keepers(&self, db: &LogRef) -> Result<(), RegisterError> {
        let (key, empty) = birth_slot(db)?;
        self.store.put_if(&key, empty, Condition::Absent).await.map(drop)
    }

    async fn directory(&self, db: &LogRef) -> Result<(Directory, Tag), RegisterError> {
        let key = installed_keepers_key(db);
        let (bytes, tag) = self.store.get(&key).await?.ok_or_else(|| RegisterError::unprovisioned(&key))?;
        let directory: Directory = read_tagged_json(INSTALLED, &bytes)?;
        directory.validate(db)?;
        Ok((directory, tag))
    }

    async fn birth_stands(&self, db: &LogRef) -> ReadResult<bool> {
        let head = self.head_object(&head_key(db)).await.map_err(reader_refusal)?;
        Ok(head.is_some_and(|object| object.is_gated()))
    }

    pub(super) async fn installation_entries(
        &self, db: &LogRef, after: Option<DepartureCursor>, limit: usize, only: Option<Uuid>,
    ) -> ReadResult<(Vec<(Uuid, Installation)>, Option<DepartureCursor>)> {
        for attempt in 0..MAX_HEAD_CAS_ATTEMPTS {
            let directory = match self.directory(db).await {
                Ok((directory, _)) => directory,
                // A head whose birth is not finished has installed no segment, so its missing directory is an empty one.
                Err(_) if self.birth_stands(db).await? => return Ok((Vec::new(), None)),
                // The birth can finish between the two reads.
                Err(_) if attempt == 0 => continue,
                Err(error) => return Err(reader_refusal(error)),
            };
            match directory.entries(self, db, after, limit, only).await {
                Err(RegisterError::Busy) => continue,
                other => return other.map_err(reader_refusal),
            }
        }
        Err(Refusal::Busy)
    }

    async fn install_page(&self, db: &LogRef, slot: u64, edit: &Replacement) -> Result<bool, RegisterError> {
        let key = page_key(db, slot);
        let bytes = tagged_json(PAGE, &edit.page)?;
        let Some(prior) = &edit.prior else {
            // Only a new high-water slot uses create. Vacancies are part of
            // the free list and always carry their previous conditional tag.
            return Ok(create_idempotent(self.store.as_ref(), &key, bytes).await?.is_none());
        };
        let tag = Tag(prior.clone());
        let put = put_if_exact(self.store.as_ref(), &key, bytes.clone(), Condition::Matches(tag)).await;
        let lost = matches!(put, Err(RegisterError::Lost));
        let same_bytes = lost && self.store.get(&key).await?.is_some_and(|(held, _)| held == bytes);
        match pages_step::slot_after(put.is_ok(), lost, same_bytes) {
            Slot::Installed => Ok(true),
            Slot::Taken => Ok(false),
            Slot::Failed => put.map(|_| false),
        }
    }

    async fn write_directory(&self, db: &LogRef, directory: &Directory, tag: Tag) -> Result<Option<Tag>, RegisterError> {
        let bytes = tagged_json(INSTALLED, directory)?;
        let put = put_if_exact(self.store.as_ref(), &installed_keepers_key(db), bytes, Condition::Matches(tag)).await;
        match draft_step::swapped(super::super::seal_preparations::told(&put), true) {
            draft_step::After::Written => put.map(Some),
            draft_step::After::Again => Ok(None),
            draft_step::After::Failed => put.map(Some),
        }
    }

    async fn finish_pages(&self, db: &LogRef, mut directory: Directory, tag: Tag) -> Result<Option<(Directory, Tag)>, RegisterError> {
        for (slot, edit) in std::mem::take(&mut directory.pending) {
            if !self.install_page(db, slot, &edit).await? { return Ok(None); }
        }
        Ok(self.write_directory(db, &directory, tag).await?.map(|tag| (directory, tag)))
    }

    pub(super) async fn edit_directory(&self, db: &LogRef) -> Result<(Directory, Tag), RegisterError> {
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (directory, tag) = self.directory(db).await?;
            if !directory.changed() { return Ok((directory, tag)); }
            if let Some(clean) = self.finish_pages(db, directory, tag).await? { return Ok(clean); }
        }
        Err(RegisterError::Busy)
    }

    pub(super) async fn save_installed(&self, db: &LogRef, directory: Directory, tag: Tag) -> Result<bool, RegisterError> {
        directory.validate(db)?;
        let published = self.write_directory(db, &directory, tag).await?;
        match (pages_step::publication(published.is_some(), directory.changed()), published) {
            // The publication stands even if another writer completes its slots
            // and wins the comparison that clears the redo data.
            (Published::Owing, Some(published)) => self.finish_pages(db, directory, published).await.map(|_| true),
            (Published::Complete, _) => Ok(true),
            (Published::Superseded | Published::Owing, _) => Ok(false),
        }
    }
}

//! The archive of a database of this process, and a directory for the image of one derived copy.
use std::io;

use async_trait::async_trait;
use rtdb_client_api::archive::{
    ArchiveError, ArchiveJournal, ArchiveRequest, ArchiveSource, CheckpointReceipt, Delivery, JournalError, provider,
};
use rtdb_effects::journal::{CommitError, Expectation, Position};
use rtdb_typed::replication::observation::PublicationSource;
use rtdb_typed_memory::durable::decisions::AttachmentJournal;
use rtdb_domain::scope::ScopeFilter;

use crate::{Bound, Directory, EmbeddedDatabase, inline::run_inline};

mod archive_step;

#[async_trait]
impl ArchiveSource for EmbeddedDatabase<Bound> {
    /// The database is held until `deliver` returns, so nothing commits, erases or takes the log over in between.
    async fn capture(&self, request: ArchiveRequest, deliver: Delivery<'_>) -> Result<(), ArchiveError> {
        self.observe(&request, deliver)
    }
}

impl EmbeddedDatabase<Bound> {
    fn observe(&self, request: &ArchiveRequest, deliver: Delivery<'_>) -> Result<(), ArchiveError> {
        if *self.scope() != ScopeFilter::Unrestricted { return Err(ArchiveError::GrantRevoked); }
        self.held(|database| {
            database.observe_source::<Result<(), ArchiveError>>(|source| {
                let (_, _, closure_revision) = source.custody_stamp().map_err(|_| ArchiveError::Unavailable)?;
                run_inline(source.with_capture(provider::request(request).clone(), |captured| {
                    provider::admit(request, captured, closure_revision).map(deliver)
                }))
                .map_err(|_| ArchiveError::Unavailable)?
                .map_err(provider::refused)?
            })
        })
        .map_err(|_| ArchiveError::Unavailable)?
    }
}

/// The image of one derived copy in a directory of its own, sealed under its own key.
pub struct DirectoryJournal(AttachmentJournal);

impl DirectoryJournal {
    /// An empty journal. The directory has none yet.
    pub fn create(directory: Directory, id: [u8; 16], key: [u8; 32]) -> io::Result<Self> {
        AttachmentJournal::create(directory, id, key, b"").map(Self)
    }

    /// Also settles a replacement whose outcome was unknown: the image is the old one or the new one.
    pub fn open(directory: Directory, id: [u8; 16], key: [u8; 32]) -> io::Result<Self> {
        AttachmentJournal::open(directory, id, key).and_then(Self::admit)
    }

    /// Such a journal has whole images and no turns after one.
    fn admit(journal: AttachmentJournal) -> io::Result<Self> {
        if !archive_step::has_whole_images(journal.records()) { return Err(io::ErrorKind::InvalidData.into()); }
        Ok(Self(journal))
    }
}

impl ArchiveJournal for DirectoryJournal {
    fn incarnation(&self) -> [u8; 16] { self.0.incarnation() }

    fn image(&self) -> io::Result<&[u8]> { self.0.root() }

    fn generation(&self) -> u64 { self.0.generation() }

    fn check(&self, bytes: usize) -> Result<(), JournalError> { self.0.check_append(0, bytes).map_err(refused) }

    fn replace(&mut self, image: &[u8]) -> Result<CheckpointReceipt, JournalError> {
        self.0.checkpoint(image).map(receipt).map_err(refused)
    }
}

fn receipt(held: Expectation) -> CheckpointReceipt {
    let (Position::Checkpoint(position) | Position::Decision(position)) = held.position;
    CheckpointReceipt { installation: held.installation, incarnation: held.incarnation, position, digest: held.digest }
}

fn refused(error: CommitError) -> JournalError {
    match error {
        CommitError::Refused(error) => JournalError::Refused(error),
        CommitError::Unknown(held, error) => JournalError::Unknown(receipt(held), error),
    }
}

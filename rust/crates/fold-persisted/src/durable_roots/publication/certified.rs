//! A root whose records the log has acknowledged.

use rtdb_log::LogCursor;
use rtdb_reclaim_ledger::collection::RegisteredRoot;
use rtdb_value::error::Result;
use uuid::Uuid;

use super::super::{ColdImage, ColdRoot, RootRef, malformed};
use super::super::root_identity::{Uncertified, acknowledges_position, uncertified};

/// A root of the database whose log acknowledged every record that its image folds. A root object is put only from this
/// ([`super::put_root`]).
///
/// The cursor is the evidence. The log gives one only for a verified append, a declared loss or the root that it goes on
/// from, so an image that took no record since it was opened rests on the cursor of the root it opened from.
#[derive(Debug)]
pub struct CertifiedRoot {
    root: RootRef,
    image: ColdImage,
}

impl CertifiedRoot {
    /// Refuses a root that ends elsewhere than `committed`, and one that does not read back from its bytes.
    pub fn of(root: RootRef, committed: &LogCursor) -> Result<Self> {
        if !acknowledges_position(committed.through().0, root.through.0) {
            return Err(malformed("a root ends at another position than its acknowledged records"));
        }
        Self::acknowledged(committed.database().uuid(), root)
    }

    /// A root of `database` for a test that has no log.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(database: Uuid, root: RootRef) -> Result<Self> { Self::acknowledged(database, root) }

    fn acknowledged(database: Uuid, root: RootRef) -> Result<Self> {
        let image = ColdImage::own(database, &root)?;
        let names_bytes = image.basis.own().is_some_and(|cut| cut.digest == image.digest());
        let reads_back = matches!(image.decode()?, ColdRoot::Root(read) if read == root);
        match uncertified(names_bytes, reads_back) {
            None => Ok(Self { root, image }),
            Some(Uncertified::Foreign) => Err(malformed("a root's basis names other root bytes")),
            Some(Uncertified::Unreadable) => Err(malformed("a root does not read back from its bytes")),
        }
    }

    pub fn root(&self) -> &RootRef { &self.root }

    /// What the register calls this root.
    pub fn identity(&self) -> RegisteredRoot { (self.root.root_publish.through.0, self.root.root_publish.root) }

    /// The image to store, whose digest the log is told at a trim or a park.
    pub fn image(&self) -> &ColdImage { &self.image }
}

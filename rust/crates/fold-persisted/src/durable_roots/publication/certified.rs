//! A root whose image ends on the history that its checkpoint certifies.

use logkeeper_contract::{Checkpoint, RootBasis, root_digest};
use rtdb_log::segment_log::ImageEnd;
use rtdb_reclaim_ledger::collection::RegisteredRoot;
use rtdb_value::error::Result;

use super::super::{ColdImage, ColdRoot, RootRef, malformed};
use super::super::root_identity::{Uncertified, uncertified};

/// A root, and the checkpoint its writer took over exactly these bytes. The records that the root's image folds end on the
/// digest the checkpoint names. A root object is put only from this ([`super::put_root`]).
///
/// The checkpoint's own evidence is Logkeeper's. What builds this took it from the log's writer or from a sealed segment's
/// fence, which both say that a quorum holds the records up to the cut. An image that took no record since it was opened
/// rests on the certificate of the root it opened from ([`ImageEnd::Opened`]).
#[derive(Debug)]
pub struct CertifiedRoot {
    root: RootRef,
    image: ColdImage,
}

impl CertifiedRoot {
    /// `None` when `checkpoint` names another history than the one `consumed` ends. Refuses a checkpoint over other bytes,
    /// another cut or another masking position, and a root that does not read back from its bytes.
    pub fn of(root: RootRef, checkpoint: Checkpoint, consumed: ImageEnd) -> Result<Option<Self>> {
        if !consumed.admits(&checkpoint) { return Ok(None); }
        let (digest, last_masking) = (checkpoint.root, checkpoint.last_masking);
        let image = ColdImage::of(&ColdRoot::Root(root.clone()), RootBasis::Checkpoint(Box::new(checkpoint)))?;
        let reads_back = matches!(image.decode()?, ColdRoot::Root(read) if read == root);
        match uncertified(digest == root_digest(&image.root), (last_masking.0, root.last_masking.0), reads_back) {
            None => Ok(Some(Self { root, image })),
            Some(Uncertified::Foreign) => Err(malformed("a root's checkpoint names other root bytes")),
            Some(Uncertified::Unreadable) => Err(malformed("a root does not read back from its bytes")),
        }
    }

    pub fn root(&self) -> &RootRef { &self.root }

    /// What the register calls this root.
    pub fn identity(&self) -> RegisteredRoot { (self.root.root_publish.through.0, self.root.root_publish.root) }

    pub(super) fn image(&self) -> &ColdImage { &self.image }
}

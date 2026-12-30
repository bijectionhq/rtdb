//! The claims of one job's uploads, which are renewed while the job runs.
//!
//! The builder tags its uploads under an [`UploadLease`] and renews it when the writer gives a later end. The writer counts
//! on that end only after [`UploadLease::renew`] returned, and only while keeper time leaves the former end its margin, so
//! no upload is ever without a claim. A lease that is not renewed ends by itself.

use std::sync::Arc;

use futures::{StreamExt as _, TryStreamExt as _};
use rtdb_unit_contract::error::Result;
use rtdb_value::error::Anomaly;

use super::{claims::{ClaimName, Claimant}, lease_step::Lease};
use crate::unit_store::UnitStore;

/// How many claims a renewal writes at once.
const RENEWALS: usize = 16;

/// Passive: the end of the claims of one job's uploads, and what it claimed so far.
#[derive(Clone)]
pub struct UploadLease(Arc<parking_lot::Mutex<Lease<Claimed>>>);

#[derive(Clone)]
struct Claimed {
    store: Arc<UnitStore>,
    claim: ClaimName,
}

impl UploadLease {
    /// A lease whose claims end at `expires`, in Unix microseconds of keeper time. 0 is a lease with no end.
    pub fn until(expires: u64) -> Self { Self(Arc::new(parking_lot::Mutex::new(Lease::until(expires)))) }

    pub fn expires(&self) -> u64 { self.0.lock().expires() }

    /// Enters the upload that `claim` names, and gives the end that its claim gets.
    pub(super) fn begin(&self, store: &Arc<UnitStore>, claim: ClaimName) -> u64 {
        self.0.lock().begin(Claimed { store: Arc::clone(store), claim })
    }

    /// Gives every upload of this lease a claim that ends at `to`, and every later one the same end. The former claims stay
    /// and end by themselves. The projection and the keyring of a claim stay as they were, because the content does.
    /// After an error the claims that were written stand, and the caller counts on the former end.
    pub async fn renew(&self, to: u64) -> Result<()> { self.later(to)?.publish().await }

    /// Moves the end of every later claim to `to`, and gives the claims that the uploads so far need for it.
    pub(super) fn later(&self, to: u64) -> Result<Owed> {
        let mut lease = self.0.lock();
        if !lease.renew(to) {
            return Err(Anomaly::from_code(rtdb_unit_contract::errors::LEASE_NOT_LATER, "A renewal needs an end later than the former one").into());
        }
        Ok(Owed(lease.begun().iter().map(|Claimed { store, claim }| Claimed { store: Arc::clone(store), claim: claim.clone().ending(to) }).collect()))
    }
}

/// The claims that a renewal still has to write.
#[must_use]
pub(super) struct Owed(Vec<Claimed>);

impl Owed {
    pub(super) fn claims(&self) -> impl Iterator<Item = &ClaimName> { self.0.iter().map(|owed| &owed.claim) }

    pub(super) async fn publish(self) -> Result<()> {
        futures::stream::iter(self.0.into_iter().map(|Claimed { store, claim }| async move {
            claim.publish(store.as_ref()).await.map(drop)
        })).buffer_unordered(RENEWALS).try_collect::<()>().await
    }
}

impl ClaimName {
    /// This claim with another end, where its claimant is a writer or an erase job.
    pub(super) fn ending(mut self, to: u64) -> Self {
        if let Claimant::WriterEpoch { expires, .. } | Claimant::EraseJob { expires, .. } = &mut self.claimant { *expires = to; }
        self
    }
}

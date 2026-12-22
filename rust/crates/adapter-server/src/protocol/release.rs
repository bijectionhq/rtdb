//! Unary answers that leave only under the release their read minted.

use std::sync::Arc;

use rtdb_auth::AnswerRelease;
use rtdb_database::delivery::{DeliveryCutoff, DeliveryGrant, cleared::{Cleared, NoErasable}, egress::stream::ReleasedFrames};
use logkeeper_contract::effects::{Monotonic, WallClock};
use tonic::Status;

use super::{RefusalEffect, status::{internal_status, status_from_anomaly}};

/// A unary reply as its handler answers it: an answer with its closure check and the release its read minted after
/// re-checking the caller's authority, or a reply that carries no answer.
/// Only the serving transport takes the reply by value, and only by spending its release.
pub struct UnaryAnswer<T> {
    reply: T,
    release: Option<AnswerRelease>,
    grants: Vec<DeliveryGrant>,
}

impl<T> UnaryAnswer<T> {
    /// An answer whose erasure closure was rechecked after its read, or that no erase can reach. The transport checks
    /// the custody the check left when it takes the reply.
    pub(crate) fn cleared(answer: Cleared<T>, release: AnswerRelease) -> Self {
        let (reply, grants) = answer.into_parts();
        Self { reply, release: Some(release), grants }
    }

    /// A reply that carries no answer: a refusal.
    pub(crate) fn refused(reply: T) -> Self {
        Self { reply, release: None, grants: Vec::new() }
    }

    /// Render a port outcome without separating the successful reply from its release and its closure check.
    pub(crate) fn from_read<R>(
        result: super::Outcome<(Cleared<R>, AnswerRelease)>, render: impl FnOnce(super::Outcome<R>) -> T,
    ) -> Self {
        match result {
            Ok((page, release)) => {
                let (page, closure) = page.split();
                Self::cleared(closure.over(render(Ok(page))), release)
            }
            Err(reason) => Self::refused(render(Err(reason))),
        }
    }

    /// [`Self::from_read`] for a read no erase can reach.
    pub(crate) fn from_unerasable<R>(
        result: super::Outcome<(R, AnswerRelease)>, why: NoErasable, render: impl FnOnce(super::Outcome<R>) -> T,
    ) -> Self {
        Self::from_read(result.map(|(page, release)| (Cleared::unerasable(page, why), release)), render)
    }

    pub(crate) fn map<U>(self, encode: impl FnOnce(T) -> U) -> UnaryAnswer<U> {
        UnaryAnswer { reply: encode(self.reply), release: self.release, grants: self.grants }
    }

    /// Keep every successful entry's window, even in a batch that also carries refusals.
    pub(crate) fn batch(entries: Vec<Self>) -> UnaryAnswer<Vec<T>> {
        let mut replies = Vec::with_capacity(entries.len());
        let mut grants = Vec::new();
        let release = entries.into_iter().filter_map(|entry| {
            replies.push(entry.reply);
            grants.extend(entry.grants);
            entry.release
        }).reduce(AnswerRelease::and);
        UnaryAnswer { reply: replies, release, grants }
    }

    /// The cutoff a routed reply announces to its next hop: one answer window, no later than the custody it holds or
    /// the release its read minted.
    pub(crate) fn relay_cutoff(&self, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>) -> Option<DeliveryCutoff> {
        let window = self.grants.iter().filter_map(DeliveryGrant::transport_deadline)
            .fold(DeliveryCutoff::answer_window(monotonic, wall), |window, custody| window.earlier(&custody));
        match &self.release {
            Some(release) => window.bounded_by(release),
            None => Some(window),
        }
    }

    pub fn reply(&self) -> &T {
        &self.reply
    }

    #[cfg(test)]
    pub(crate) fn into_parts(self) -> (T, Option<AnswerRelease>) {
        (self.reply, self.release)
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for UnaryAnswer<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnaryAnswer").field("reply", &self.reply).field("released", &self.release.is_some()).finish()
    }
}

/// A unary reply as its response carries it: an answer only by spending the release its read minted, which lets it in
/// while its window lasts; a reply that carries no answer as it is.
pub(crate) fn released_reply<T>(answer: UnaryAnswer<T>, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>) -> Result<T, Status> {
    let UnaryAnswer { reply, release, grants } = answer;
    let Some(release) = release else { return Ok(reply) };
    let refused = |error| status_from_anomaly(error, RefusalEffect::NotApplied);
    grants.iter().try_for_each(DeliveryGrant::check).map_err(refused)?;
    grants.iter().for_each(DeliveryGrant::observe_answer);
    ReleasedFrames::release(vec![reply], release, monotonic, wall).map_err(refused)?
        .next_frame()
        .ok_or_else(|| internal_status("A released reply was lost before it entered its stream", RefusalEffect::NotApplied))?
        .map_err(refused)
}

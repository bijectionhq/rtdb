//! The frozen request and the pins whose owner changes with its decision.
use crate::{Anomaly, Database, Decision, PinLease, Settlement, Submit, SubmitError, invalid, require_log};
use rtdb_value::error::Retry;

// Delayed retries belong to the transport that owns the clock. Never shorten a server's delay.
fn repeat(error: &Anomaly, remaining: u32) -> bool {
    remaining > 0 && matches!(error.kind.retry(), Retry::Now) && error.retry_after().unwrap_or_default().is_zero()
}

enum State {
    Ready(Vec<PinLease>),
    Sent(Vec<PinLease>),
    Done(Result<Settlement, SubmitError>),
}

/// Owns the exact submission across retries, cancellation and settlement.
/// Keep this value while the outcome is unknown. A restarted caller can recover with the original submission.
pub struct RetryKey {
    request: Submit,
    state: State,
}

impl RetryKey {
    pub fn new(request: Submit) -> Self { Self { request, state: State::Ready(Vec::new()) } }

    /// An earlier send may have applied. Never submit it as a fresh operation.
    pub fn unanswered(request: Submit) -> Self { Self { request, state: State::Sent(Vec::new()) } }

    pub fn identity(&self) -> &crate::RetryIdentity { &self.request.retry_key }

    pub fn request(&self) -> &Submit { &self.request }

    /// A placement is freed on refusal. A recorded pin is freed on commit.
    pub fn carry(&mut self, lease: PinLease) -> Result<(), Anomaly> {
        let State::Ready(leases) = &mut self.state else { return Err(invalid("The request has already been sent")); };
        require_log(lease.database(), &self.request).map_err(|error| error.anomaly().clone())?;
        leases.push(lease);
        Ok(())
    }

    pub(crate) async fn send(&mut self, database: &(impl Database + ?Sized)) -> Result<Settlement, SubmitError> {
        require_log(database.id(), &self.request)?;
        if let State::Done(result) = &self.state { return result.clone(); }
        if let State::Ready(leases) = &mut self.state {
            for lease in leases.iter_mut() { lease.hand_off(); }
            self.state = State::Sent(std::mem::take(leases));
            let mut remaining = 3;
            loop {
                match database.submit(&self.request).await {
                    Ok(decision) => return self.finish(Ok(Settlement::Decided(decision))),
                    Err(SubmitError::NotApplied(error)) if repeat(&error, remaining) => remaining -= 1,
                    Err(SubmitError::NotApplied(error)) => return self.finish(Err(SubmitError::NotApplied(error))),
                    Err(SubmitError::Forgotten(error)) => return self.finish(Ok(Settlement::Forgotten(error))),
                    Err(SubmitError::Unknown(_)) => break,
                }
            }
        }
        // Each transport already bounds its own sends and honors backoff. Only repeat immediate settlement failures here.
        let mut remaining = 3;
        loop {
            match database.settle(&self.request).await {
                Ok(answer) => return self.finish(Ok(answer)),
                Err(error) if repeat(&error, remaining) => remaining -= 1,
                Err(error) => return Err(SubmitError::Unknown(error.with_prior_use_unknown())),
            }
        }
    }

    fn finish(&mut self, result: Result<Settlement, SubmitError>) -> Result<Settlement, SubmitError> {
        let applied = match &result {
            Ok(Settlement::Decided(Decision::Applied(_))) => Some(true),
            Ok(Settlement::Decided(Decision::Validated { .. } | Decision::Refused { .. }) | Settlement::Excluded)
            | Err(SubmitError::NotApplied(_)) => Some(false),
            Ok(Settlement::Forgotten(_)) | Err(SubmitError::Unknown(_) | SubmitError::Forgotten(_)) => None,
        };
        if let (State::Sent(pins), Some(applied)) = (&mut self.state, applied) {
            for lease in pins { lease.settle(applied); }
        }
        self.state = State::Done(result.clone());
        result
    }
}

//! The frozen request and the pins whose owner changes with its decision.
use crate::{Anomaly, Database, Decision, PinLease, Settlement, Submit, SubmitError, invalid, require_log};
use rtdb_value::error::Retry;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retry_step;
use retry_step::Terminal;

const IMMEDIATE_RETRIES: u32 = 3;

fn repeat(error: &Anomaly, remaining: &mut u32) -> bool {
    retry_step::spend(remaining, matches!(error.kind.retry(), Retry::Now), error.retry_after().map(|delay| delay.as_nanos()))
}

enum State {
    Ready(Vec<PinLease>),
    Sent(Vec<PinLease>),
    Done(Result<Settlement, Anomaly>),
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
        if let State::Done(result) = &self.state { return result.clone().map_err(SubmitError::NotApplied); }
        if let State::Ready(leases) = &mut self.state {
            for lease in leases.iter_mut() { lease.hand_off(); }
            self.state = State::Sent(std::mem::take(leases));
            if let Some(result) = self.submit(database).await { return self.finish(result); }
        }
        let answer = self.settle(database).await?;
        self.finish(Ok(answer))
    }

    /// Only a lost answer needs settlement. A definite refusal ends the original send.
    async fn submit(&self, database: &(impl Database + ?Sized)) -> Option<Result<Settlement, Anomaly>> {
        let mut remaining = IMMEDIATE_RETRIES;
        loop {
            let answer = database.submit(&self.request).await;
            if let Err(SubmitError::NotApplied(error)) = &answer {
                if repeat(error, &mut remaining) { continue; }
            }
            return submission_result(answer);
        }
    }

    async fn settle(&self, database: &(impl Database + ?Sized)) -> Result<Settlement, SubmitError> {
        let mut remaining = IMMEDIATE_RETRIES;
        loop {
            match database.settle(&self.request).await {
                Ok(answer) => return Ok(answer),
                Err(error) if repeat(&error, &mut remaining) => continue,
                Err(error) => return Err(SubmitError::Unknown(error.with_prior_use_unknown())),
            }
        }
    }

    fn finish(&mut self, result: Result<Settlement, Anomaly>) -> Result<Settlement, SubmitError> {
        if let (State::Sent(pins), Some(applied)) = (&mut self.state, retry_step::pin_effect(terminal(&result))) {
            for lease in pins { lease.settle(applied); }
        }
        self.state = State::Done(result.clone());
        result.map_err(SubmitError::NotApplied)
    }
}

fn submission_result(answer: Result<Decision, SubmitError>) -> Option<Result<Settlement, Anomaly>> {
    match answer {
        Ok(decision) => Some(Ok(Settlement::Decided(decision))),
        Err(SubmitError::NotApplied(error)) => Some(Err(error)),
        Err(SubmitError::Forgotten(error)) => Some(Ok(Settlement::Forgotten(error))),
        Err(SubmitError::Unknown(_)) => None,
    }
}

fn terminal(result: &Result<Settlement, Anomaly>) -> Terminal {
    match result {
        Ok(Settlement::Decided(decision)) => decided_terminal(decision),
        Ok(Settlement::Excluded) => Terminal::Excluded,
        Ok(Settlement::Forgotten(_)) => Terminal::Forgotten,
        Err(_anomaly) => Terminal::NotApplied,
    }
}

fn decided_terminal(decision: &Decision) -> Terminal {
    match decision {
        Decision::Applied(_) => Terminal::Applied,
        Decision::Validated { .. } => Terminal::Validated,
        Decision::Refused { .. } => Terminal::Refused,
    }
}

//! Bind the staged parts and their checked guard prefixes to a guarded write.

use rtdb_domain::scope::DecisionScope;
use rtdb_value::error::Result;

use crate::{errors::invalid_record, model::{AdapterSubmission, GuardedWrite}};
use super::{Part, publish_intent};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;

impl<Work, Replay> GuardedWrite<Work, Replay> {
    pub fn with_publication_premises<'a>(mut self, parts: impl IntoIterator<Item = &'a Part>) -> Result<Self> {
        let adapter = self.adapter.as_mut().filter(|submission| admission_step::publishes(submission))
            .ok_or_else(invalid_record)?;
        for part in parts {
            if let Some(expected) = part.expected_incarnation() {
                let agreed = admission_step::agree_incarnation(adapter.expected_incarnation, expected)
                    .ok_or_else(|| rtdb_value::error::Anomaly::from_code(
                        rtdb_schema::errors::INCARNATION_CHANGED, "Publication parts name different database incarnations",
                    ))?;
                adapter.expected_incarnation = Some(agreed);
            }
        }
        Ok(self)
    }

    pub fn publication_admitted(
        principal: [u8; 32], submit: rtdb_submit::submit::Submit, manifest: [u8; 32],
        tail: Option<&Part>, visibility: DecisionScope,
    ) -> Self {
        let intent = publish_intent(manifest, tail, submit.within);
        Self::typed_request(principal, submit, Some((manifest, intent)), visibility)
    }

    pub fn reuse_staged_guards<'a>(
        mut self, entries: impl IntoIterator<Item = (&'a Part, &'a rtdb_fold_persisted::history::StagedUnchangedPrefix)>,
    ) -> Result<Self> {
        let submission = self.adapter.as_mut().filter(|submission| admission_step::publishes(submission))
            .ok_or_else(invalid_record)?;
        for (part, prefix) in entries {
            let guards: Vec<_> = part.guards().collect();
            Self::reuse_unchanged(submission, &guards, prefix)?;
            Self::reuse_absent(submission, &guards, prefix)?;
        }
        Ok(self)
    }

    fn reuse_unchanged(
        submission: &mut AdapterSubmission<Work, Replay>, guards: &[&rtdb_submit::submit::Guard],
        prefix: &rtdb_fold_persisted::history::StagedUnchangedPrefix,
    ) -> Result<()> {
        for &index in &prefix.guards {
            let Some(rtdb_submit::submit::Guard::Unchanged { predicate, since }) = guards.get(index as usize).copied()
                else { return Err(invalid_record()); };
            let (predicate, since) = admission_step::unchanged_key(predicate, *since, prefix.through)
                .ok_or_else(invalid_record)?;
            let offered = (prefix.through, prefix.mask);
            let cached = submission.staged_unchanged.entry((predicate.clone(), since)).or_insert(offered);
            *cached = admission_step::strongest(*cached, offered);
        }
        Ok(())
    }

    fn reuse_absent(
        submission: &mut AdapterSubmission<Work, Replay>, guards: &[&rtdb_submit::submit::Guard],
        prefix: &rtdb_fold_persisted::history::StagedUnchangedPrefix,
    ) -> Result<()> {
        for &index in &prefix.absent_guards {
            let Some(rtdb_submit::submit::Guard::Absent { predicate }) = guards.get(index as usize).copied()
                else { return Err(invalid_record()); };
            let predicate = admission_step::absent_key(predicate, predicate.pinned_keys().is_some())
                .ok_or_else(invalid_record)?;
            let offered = (prefix.through, prefix.mask);
            let cached = submission.staged_absent.entry(predicate.clone()).or_insert(offered);
            *cached = admission_step::strongest(*cached, offered);
        }
        Ok(())
    }
}

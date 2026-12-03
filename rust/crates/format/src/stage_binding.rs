#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) struct StageCoordinates {
    pub source: i64,
    pub ordered_at: i64,
    pub upper: i64,
    pub cutoff: i64,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (source, ordered_at, upper, cutoff) {
        (Some(source), Some(ordered_at), Some(upper), Some(cutoff)) =>
            Some(StageCoordinates { source, ordered_at, upper, cutoff }),
        _ => None,
    },
))]
pub(crate) fn stage_coordinates(
    source: Option<i64>,
    ordered_at: Option<i64>,
    upper: Option<i64>,
    cutoff: Option<i64>,
) -> Option<StageCoordinates> {
    Some(StageCoordinates {
        source: source?,
        ordered_at: ordered_at?,
        upper: upper?,
        cutoff: cutoff?,
    })
}

impl StageCoordinates {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (committed == Some(true)
            && (match tx_id { Some(at) => 0 < at, None => false })
            && attempt_source == self.source
            && !has_control
            && 0 < self.upper < self.cutoff
            && self.ordered_at < self.cutoff),
    ))]
    fn binds_outcome(
        &self,
        committed: Option<bool>,
        tx_id: Option<i64>,
        attempt_source: i64,
        has_control: bool,
    ) -> bool {
        committed == Some(true)
            && matches!(tx_id, Some(at) if at > 0)
            && attempt_source == self.source
            && !has_control
            && self.upper > 0
            && self.upper < self.cutoff
            && self.ordered_at < self.cutoff
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == if committed == Some(true)
            && (match tx_id { Some(at) => 0 < at, None => false })
            && attempt_source == self.source
            && !has_control
            && 0 < self.upper < self.cutoff
            && self.ordered_at < self.cutoff
        {
            match (before, certificate) {
                (None, None) => Ok(None),
                (Some(before), Some(certificate)) if before >= self.cutoff =>
                    if certificate@.len() == 32 { Ok(Some((before, certificate))) }
                    else { Err(InvalidStageBinding::DigestLength) },
                _ => Err(InvalidStageBinding::Incomplete),
            }
        } else {
            Err(InvalidStageBinding::OutcomeMismatch)
        },
    ))]
    pub(crate) fn check_binding<'certificate>(
        &self,
        committed: Option<bool>,
        tx_id: Option<i64>,
        attempt_source: i64,
        has_control: bool,
        before: Option<i64>,
        certificate: Option<&'certificate [u8]>,
    ) -> Result<Option<(i64, &'certificate [u8])>, InvalidStageBinding> {
        if !self.binds_outcome(committed, tx_id, attempt_source, has_control) {
            return Err(InvalidStageBinding::OutcomeMismatch);
        }
        checked_journal_fields(self.cutoff, before, certificate)
    }
}

pub(crate) enum InvalidStageBinding {
    OutcomeMismatch,
    Incomplete,
    DigestLength,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (before, certificate) {
        (None, None) => Ok(None),
        (Some(before), Some(certificate)) if before >= stage_cutoff =>
            if certificate@.len() == 32 { Ok(Some((before, certificate))) }
            else { Err(InvalidStageBinding::DigestLength) },
        _ => Err(InvalidStageBinding::Incomplete),
    },
))]
fn checked_journal_fields(
    stage_cutoff: i64,
    before: Option<i64>,
    certificate: Option<&[u8]>,
) -> Result<Option<(i64, &[u8])>, InvalidStageBinding> {
    match (before, certificate) {
        (None, None) => Ok(None),
        (Some(before), Some(certificate)) if before >= stage_cutoff => {
            if certificate.len() != 32 {
                return Err(InvalidStageBinding::DigestLength);
            }
            Ok(Some((before, certificate)))
        }
        _ => Err(InvalidStageBinding::Incomplete),
    }
}

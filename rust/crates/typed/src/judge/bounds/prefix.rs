use crate::submit::{BoundDisposition, SubmitSite};

/// The greatest opening exposure that still fits at this particular debit.
pub(super) struct Candidate {
    pub(super) ceiling: i128,
    pub(super) order: usize,
    pub(super) site: SubmitSite,
    pub(super) ordinal: u32,
    pub(super) max: u64,
}

/// Summarize before opening the ledger so named groups still take precedence.
/// Extrema include zero (the opening itself) and every non-refusable movement.
#[derive(Default)]
pub(super) struct Prefix {
    delta: i128,
    low: i128,
    high: i128,
    candidates: Vec<Candidate>,
}

impl Prefix {
    pub(super) fn record(
        &mut self, max: u64, delta: i128, disposition: BoundDisposition, order: usize, site: SubmitSite, ordinal: u32,
    ) -> Option<()> {
        self.delta = self.delta.checked_add(delta)?;
        self.low = self.low.min(self.delta);
        self.high = self.high.max(self.delta);
        if delta > 0 && disposition == BoundDisposition::Refuse {
            let ceiling = i128::from(max).checked_sub(self.delta)?;
            // An opening above a previous, tighter ceiling already failed there.
            if self.candidates.last().is_none_or(|last| ceiling < last.ceiling) {
                self.candidates.push(Candidate { ceiling, order, site, ordinal, max });
            }
        }
        Some(())
    }

    pub(super) fn first(&self, exposure: i128) -> Result<Option<&Candidate>, crate::submit::Refusal> {
        for delta in [self.low, self.high] {
            exposure.checked_add(delta).and_then(|value| i64::try_from(value).ok())
                .ok_or(crate::submit::Refusal::EvidenceUnavailable)?;
        }
        let index = self.candidates.partition_point(|step| exposure <= step.ceiling);
        Ok(self.candidates.get(index))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use BoundDisposition::{OweDebt, Refuse};

    #[test]
    fn first_crossing_depends_on_opening_and_each_declarations_limit() {
        let mut prefix = Prefix::default();
        for (i, (max, delta, disposition)) in [
            (10, -3, OweDebt), (10, 1, Refuse), (10, -1, OweDebt), (10, 1, Refuse),
            (20, 2, Refuse), (8, 1, Refuse), (8, -1, OweDebt),
        ].into_iter().enumerate() {
            prefix.record(max, delta, disposition, i, SubmitSite::Primary, i as u32).unwrap();
        }
        assert_eq!(prefix.candidates.len(), 2);
        assert_eq!(prefix.first(15).unwrap().unwrap().order, 1);
        assert_eq!(prefix.first(12).unwrap().unwrap().order, 5);
        assert!(prefix.first(7).unwrap().is_none());
    }

    #[test]
    fn compressed_crossings_match_ordered_debits_including_equal_final_balances() {
        for deltas in [[3, -2, 2, -3], [3, 2, -2, -3], [0, -2, 2, 0], [1, 1, -1, -1]] {
            let mut prefix = Prefix::default();
            let limits = [4, 4, 3, 5];
            let dispositions = [OweDebt, Refuse, Refuse, Refuse];
            for (i, delta) in deltas.into_iter().enumerate() {
                let (site, ordinal) = if i == 0 { (SubmitSite::Condition, 0) } else { (SubmitSite::Primary, i as u32 - 1) };
                prefix.record(limits[i], delta, dispositions[i], i, site, ordinal).unwrap();
            }
            for opening in -4..=6 {
                let mut exposure = opening;
                let first = deltas.into_iter().enumerate().find_map(|(i, delta)| {
                    exposure += delta;
                    (delta > 0 && dispositions[i] == Refuse && exposure > i128::from(limits[i])).then_some(i)
                });
                assert_eq!(prefix.first(opening).unwrap().map(|step| step.order), first);
            }
        }
    }

    #[test]
    fn debt_and_later_cancellation_do_not_hide_a_crossing_or_overflow() {
        let mut prefix = Prefix::default();
        prefix.record(10, 12, OweDebt, 0, SubmitSite::Condition, 0).unwrap();
        prefix.record(10, 1, Refuse, 1, SubmitSite::Primary, 0).unwrap();
        prefix.record(10, -13, OweDebt, 2, SubmitSite::Primary, 1).unwrap();
        assert_eq!(prefix.first(0).unwrap().unwrap().order, 1);
        assert!(prefix.first(i128::from(i64::MAX) - 12).is_err());
        assert!(prefix.first(i128::from(i64::MIN) - 1).is_err());
        prefix.record(10, -1, OweDebt, 3, SubmitSite::Primary, 2).unwrap();
        assert!(prefix.first(i128::from(i64::MIN)).is_err());
    }
}

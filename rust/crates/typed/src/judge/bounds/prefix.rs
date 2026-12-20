use crate::submit::BoundDisposition;

/// Exact ordered stock at one authenticated predecessor.
/// The prefix is signed so credits must clear any existing deficit before a refusable debit fits.
#[derive(Clone, Copy, Default)]
pub(super) struct Prefix {
    delta: i128,
}

impl Prefix {
    /// Returns whether this operation crosses the current declaration's maximum.
    pub(super) fn judge(
        &mut self, exposure: i128, max: u64, delta: i128, disposition: BoundDisposition,
    ) -> Option<bool> {
        let next = self.delta.checked_add(delta)?;
        let ordered = exposure.checked_add(next)?;
        if i64::try_from(ordered).is_err() {
            return None;
        }
        let crossing = delta > 0 && disposition == BoundDisposition::Refuse && ordered > i128::from(max);
        self.delta = next;
        Some(crossing)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use BoundDisposition::{OweDebt, Refuse};

    #[test]
    fn signed_deficit_and_actual_positive_delta_determine_crossing() {
        for (credit, crosses) in [(-3, true), (-6, false)] {
            let mut prefix = Prefix::default();
            assert_eq!(prefix.judge(15, 10, credit, Refuse), Some(false));
            assert_eq!(prefix.judge(15, 10, 1, Refuse), Some(crosses));
        }
    }

    #[test]
    fn a_later_cancellation_cannot_erase_an_earlier_crossing() {
        let mut prefix = Prefix::default();
        assert_eq!(prefix.judge(0, 10, 11, Refuse), Some(true));
        assert_eq!(prefix.judge(0, 10, -11, Refuse), Some(false));
    }

    #[test]
    fn admitted_debt_counts_toward_the_next_refusable_debit() {
        let mut prefix = Prefix::default();
        assert_eq!(prefix.judge(0, 10, 12, OweDebt), Some(false));
        assert_eq!(prefix.judge(0, 10, 1, Refuse), Some(true));
        let mut prefix = Prefix::default();
        assert_eq!(prefix.judge(0, 10, 12, OweDebt), Some(false));
        assert_eq!(prefix.judge(0, 10, -3, Refuse), Some(false));
        assert_eq!(prefix.judge(0, 10, 1, Refuse), Some(false));
    }

    #[test]
    fn an_unrepresentable_prefix_has_no_capacity_outcome() {
        let mut prefix = Prefix::default();
        assert_eq!(prefix.judge(i128::from(u64::MAX), 10, i128::MAX, OweDebt), None);
        assert_eq!(prefix.judge(i128::from(i64::MAX), 10, 1, OweDebt), None);
        assert_eq!(prefix.judge(i128::from(i64::MIN), 10, -1, Refuse), None);
        assert_eq!(prefix.judge(0, 10, 10, Refuse), Some(false));
    }
}

//! The newest entry of each erase ledger of a lineage chain and pure publication admission.

use serde::{Deserialize, Serialize};

/// The newest entry of each erase ledger of a lineage chain, by issuer, ascending; `None` for a
/// ledger with no entry. Absent never defaults: callers construct a mark explicitly from observed
/// ledgers or [`Self::empty`] when a chain has no issuers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerMark(pub Vec<([u8; 16], Option<u64>)>);

impl LedgerMark {
    /// A mark covering no issuers (only for empty/unplanned chains).
    pub fn empty() -> Self {
        Self(Vec::new())
    }

    /// The recorded state of `issuer` in this mark: `None` when `issuer` is absent from the mark,
    /// `Some(newest)` when `issuer` is present (with `None` meaning no entry at that point).
    pub fn entry(&self, issuer: [u8; 16]) -> Option<Option<u64>> {
        self.0.iter().find(|(db, _)| *db == issuer).map(|(_, newest)| *newest)
    }

    /// The newest entry of `issuer`'s ledger this mark records; `None` where the ledger had none or
    /// the mark names no such issuer.
    pub fn newest(&self, issuer: [u8; 16]) -> Option<u64> {
        self.entry(issuer).flatten()
    }

    /// The older of two marks, ledger by ledger: what a root holding versions masked under either
    /// was masked under.
    pub fn earliest(&self, other: &Self) -> Self {
        let mut issuers: Vec<[u8; 16]> = self.0.iter().chain(&other.0).map(|(db, _)| *db).collect();
        issuers.sort_unstable();
        issuers.dedup();
        Self(issuers.into_iter().map(|db| (db, self.newest(db).min(other.newest(db)))).collect())
    }
}

/// Whether a compaction or rewrite job planned under a [`LedgerMark`] may publish against the
/// current chain's [`LedgerMark`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationAdmission {
    Admit,
    Overtaken,
    /// The job applied an entry of an issuer that does not count now: one its database never acknowledged.
    Uncounted,
}

/// Pure admission decision for a rewrite publication planned under `planned` against the current
/// chain mark `current`. Any issuer in `current` whose newest entry advanced past `planned` (or
/// any issuer carrying an entry that `planned` did not record) overtakes the publication. An issuer
/// of `current` that `planned` records past what counts now refuses it too: the job removed rows for
/// an erase that no read applies.
pub fn admit_publication(planned: &LedgerMark, current: &LedgerMark) -> PublicationAdmission {
    for (issuer, newest) in &current.0 {
        if *newest > planned.newest(*issuer) {
            return PublicationAdmission::Overtaken;
        }
        if *newest < planned.newest(*issuer) {
            return PublicationAdmission::Uncounted;
        }
    }
    PublicationAdmission::Admit
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admit_publication_admits_only_a_job_that_applied_exactly_what_counts() {
        let a = [1u8; 16];
        let b = [2u8; 16];
        let planned = LedgerMark(vec![(a, Some(5)), (b, None)]);

        assert_eq!(admit_publication(&planned, &LedgerMark(vec![(a, Some(5)), (b, None)])), PublicationAdmission::Admit);
        assert_eq!(admit_publication(&planned, &LedgerMark(vec![(a, Some(4)), (b, None)])), PublicationAdmission::Uncounted);
        assert_eq!(admit_publication(&planned, &LedgerMark(vec![(a, Some(6)), (b, None)])), PublicationAdmission::Overtaken);
        assert_eq!(admit_publication(&planned, &LedgerMark(vec![(a, Some(5)), (b, Some(1))])), PublicationAdmission::Overtaken);
        assert_eq!(admit_publication(&LedgerMark::empty(), &LedgerMark(vec![(a, Some(1))])), PublicationAdmission::Overtaken);
    }
}

use rtdb_storage_encoding::coord::{Cut, Version};
use rtdb_value::error::Result;

pub use super::batch_cut::CursorCut;
use super::batch_cut::{Stands, joined, stands_at};

/// Reduces carrier coordinates to one cut requirement for the typed batch.
/// Agreement is a coordinate check. The serving path separately establishes authority for the cut.
#[derive(Default)]
pub struct CursorCuts(Option<CursorCut>);

impl CursorCuts {
    pub fn include(&mut self, next: CursorCut, requested_database: Option<&[u8]>) -> Result<()> {
        let Some(held) = joined(self.0, next, requested_database) else { return Err(disagrees()) };
        self.0 = Some(held);
        Ok(())
    }

    pub fn common(&self) -> Option<Cut> {
        self.0.map(CursorCut::cut)
    }

    pub fn require_exact(&self, position: Version) -> Result<()> {
        match stands_at(self.0, position) {
            Stands::AtCut => Ok(()),
            Stands::PageEnded => Err(crate::query::page_ended()),
            Stands::Disagrees => Err(disagrees()),
        }
    }
}

fn disagrees() -> rtdb_value::error::Anomaly {
    super::invalid_predicate("a cursor must agree with the exact cut of the read")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::{ConflictKind, Kind};

    #[test]
    fn a_foreign_cursor_cannot_install_or_upgrade_the_held_cut() {
        let cut = Cut::new([1; 16], 7);
        let mut other = [1; 16];
        other[15] = 2;
        for asked in [&[][..], &[1; 15][..], &[1; 17][..], &other[..]] {
            let mut cuts = CursorCuts::default();
            let refused = cuts.include(CursorCut::Ranked(cut), Some(asked)).unwrap_err();
            assert_eq!(refused.code, rtdb_schema::errors::INVALID_PREDICATE);
            assert_eq!(cuts.common(), None);
            cuts.require_exact(Version(8)).unwrap();
            cuts.include(CursorCut::Section(cut), None).unwrap();
            assert!(cuts.include(CursorCut::Ranked(cut), Some(asked)).is_err());
            assert_eq!(cuts.common(), Some(cut));
            assert_eq!(cuts.require_exact(Version(8)).unwrap_err().code, rtdb_schema::errors::INVALID_PREDICATE);
        }
    }

    #[test]
    fn cursor_cuts_check_batch_agreement_before_exact_staleness() {
        let zero = Cut::new([1; 16], 0);
        let next = Cut::new([1; 16], 1);
        for batch in [
            [CursorCut::Section(zero), CursorCut::Ranked(zero)],
            [CursorCut::Ranked(zero), CursorCut::Section(zero)],
        ] {
            let mut cuts = CursorCuts::default();
            for intent in batch { cuts.include(intent, Some(&[1; 16])).unwrap(); }
            assert_eq!(cuts.common(), Some(zero));
            cuts.require_exact(Version(0)).unwrap();
            assert!(cuts.require_exact(Version(1)).unwrap_err().is(&Kind::Conflict(ConflictKind::RankedContinuationStale)));
        }
        for batch in [
            [CursorCut::Section(zero), CursorCut::Ranked(next)],
            [CursorCut::Ranked(next), CursorCut::Section(zero)],
        ] {
            let mut cuts = CursorCuts::default();
            cuts.include(batch[0], None).unwrap();
            let conflict = cuts.include(batch[1], None).unwrap_err();
            assert!(!conflict.is(&Kind::Conflict(ConflictKind::RankedContinuationStale)));
        }
    }
}

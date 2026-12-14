use rtdb_value::{coord::{Cut, Version}, error::Result};

/// A coordinate named by a continuation carrier.
#[derive(Clone, Copy)]
pub enum CursorCut {
    Section(Cut),
    Ranked(Cut),
}

impl CursorCut {
    fn cut(self) -> Cut {
        match self {
            Self::Section(cut) | Self::Ranked(cut) => cut,
        }
    }
}

/// Reduces carrier coordinates to one cut requirement for the typed batch.
/// Agreement is a coordinate check. The serving path separately establishes authority for the cut.
#[derive(Default)]
pub struct CursorCuts(Option<CursorCut>);

impl CursorCuts {
    pub fn include(&mut self, next: CursorCut, requested_database: Option<&[u8]>) -> Result<()> {
        let cut = next.cut();
        if requested_database.is_some_and(|asked| asked != cut.database_id().as_slice())
            || self.common().is_some_and(|previous| previous != cut)
        {
            return Err(super::invalid_predicate("a cursor must agree with the exact cut of the read"));
        }
        if !matches!(self.0, Some(CursorCut::Ranked(_))) {
            self.0 = Some(next);
        }
        Ok(())
    }

    pub fn common(&self) -> Option<Cut> {
        self.0.map(CursorCut::cut)
    }

    pub fn require_exact(&self, position: Version) -> Result<()> {
        match self.0 {
            Some(CursorCut::Ranked(cut)) =>
                crate::query::check_ranked_cut(cut, Cut::new(cut.database_id(), position.0)),
            Some(CursorCut::Section(cut)) if cut.version() != position =>
                Err(super::invalid_predicate("a cursor must agree with the exact cut of the read")),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::{ConflictKind, Kind};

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

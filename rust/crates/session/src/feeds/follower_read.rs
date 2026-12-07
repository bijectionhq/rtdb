use rtdb_value::coord::TimedCut as Cut;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, coord::Cut as Basis};

pub struct MultiFollowerProgress {
    pub applied_position: u64,
    pub retained_from: Basis,
    pub writer_head: Basis,
    pub writer_head_position: u64,
}

impl MultiFollowerProgress {
    pub fn selected(cut: Cut, writer_head: Basis, writer_head_position: u64) -> Result<Self> {
        let applied_position = cut.basis.position();
        let retained_from = Basis::new(cut.basis.database_id(), 0);
        if writer_head.database_id() != cut.basis.database_id() || writer_head_position < applied_position {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/follower-progress-unavailable", "The writer head does not cover the selected follower cut"));
        }
        Ok(Self { applied_position, retained_from, writer_head, writer_head_position })
    }
}

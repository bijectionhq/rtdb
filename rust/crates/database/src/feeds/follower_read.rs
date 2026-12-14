use rtdb_value::{error::{Anomaly, Result}, coord::Cut as Basis};

pub struct MultiFollowerProgress {
    pub applied_position: u64,
    pub retained_from: Basis,
    pub writer_head: Basis,
    pub writer_head_position: u64,
}

impl MultiFollowerProgress {
    pub fn selected(cut: Basis, writer_head: Basis, writer_head_position: u64) -> Result<Self> {
        let applied_position = cut.position();
        let retained_from = Basis::new(cut.database_id(), 0);
        if writer_head.database_id() != cut.database_id() || writer_head_position < applied_position {
            return Err(Anomaly::from_code(crate::errors::FOLLOWER_PROGRESS_UNAVAILABLE, "The writer head does not cover the selected follower cut"));
        }
        Ok(Self { applied_position, retained_from, writer_head, writer_head_position })
    }
}

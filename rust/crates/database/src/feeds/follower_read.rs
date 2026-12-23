use rtdb_value::{coord::Cut as Basis, error::{Anomaly, Result}};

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
            return Err(Anomaly::from_code(
                crate::errors::FOLLOWER_PROGRESS_UNAVAILABLE,
                "The writer head does not cover the selected follower cut",
            ));
        }
        Ok(Self { applied_position, retained_from, writer_head, writer_head_position })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follower_progress_refuses_a_writer_head_behind_the_selected_cut() {
        let head = Basis::new([17; 16], 9);
        let progress = MultiFollowerProgress::selected(Basis::new([17; 16], 7), head, head.position()).unwrap();
        assert_eq!((progress.applied_position, progress.writer_head_position), (7, 9));
        assert_eq!(progress.writer_head, head);

        let err = MultiFollowerProgress::selected(Basis::new([17; 16], 10), head, head.position()).err().unwrap();
        assert_eq!(err.code, crate::errors::FOLLOWER_PROGRESS_UNAVAILABLE);
    }
}

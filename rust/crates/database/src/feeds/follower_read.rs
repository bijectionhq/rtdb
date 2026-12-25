use rtdb_value::{coord::Cut as Basis, error::{Anomaly, Result}};

use crate::{head_choice::tells_the_writer_head, replica::ReplicaProgress};

pub struct MultiFollowerProgress {
    pub applied_position: u64,
    pub retained_from: Basis,
    pub writer_head: Basis,
    pub writer_head_position: u64,
}

impl MultiFollowerProgress {
    /// Reports `progress` to a reader of `cut`. Refused where the replica ended, because its successor can have committed more.
    pub fn selected(cut: Basis, progress: ReplicaProgress) -> Result<Self> {
        if !tells_the_writer_head(progress.ended, cut, progress.cut, progress.position) {
            return Err(Anomaly::from_code(
                crate::errors::FOLLOWER_PROGRESS_UNAVAILABLE,
                "The replica holds no writer head that covers the selected cut",
            ));
        }
        let applied_position = cut.position();
        let retained_from = Basis::new(cut.database_id(), 0);
        let (writer_head, writer_head_position) = (progress.cut, progress.position);
        Ok(Self { applied_position, retained_from, writer_head, writer_head_position })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follower_progress_refuses_a_writer_head_behind_the_selected_cut_and_the_prefix_of_an_ended_replica() {
        let head = Basis::new([17; 16], 9);
        let at = |ended| ReplicaProgress { cut: head, position: head.position(), ended };
        let progress = MultiFollowerProgress::selected(Basis::new([17; 16], 7), at(false)).unwrap();
        assert_eq!((progress.applied_position, progress.writer_head_position), (7, 9));
        assert_eq!(progress.writer_head, head);

        for (read, ended) in [(10, false), (7, true)] {
            let err = MultiFollowerProgress::selected(Basis::new([17; 16], read), at(ended)).err().unwrap();
            assert_eq!(err.code, crate::errors::FOLLOWER_PROGRESS_UNAVAILABLE);
        }
    }
}

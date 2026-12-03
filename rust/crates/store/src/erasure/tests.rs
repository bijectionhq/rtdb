use uuid::Uuid;

use super::*;

#[test]
fn erasure_plan_rejects_position_generation_and_deadline_overflow() {
    let old = Generation {
        database: Uuid::nil(),
        number: 1,
    };
    assert!(ErasurePlan::new(old, 0, 0, 0).is_err());
    assert!(ErasurePlan::new(old, u64::MAX, 0, 0).is_err());
    assert!(
        ErasurePlan::new(
            Generation {
                number: u64::MAX,
                ..old
            },
            1,
            0,
            0
        )
        .is_err()
    );
    assert!(ErasurePlan::new(old, 1, 1, u64::MAX).is_err());
    assert!(
        ErasurePlan::new(old, 1, 1, 1)
            .unwrap()
            .retirement(i64::MAX)
            .is_err()
    );
}

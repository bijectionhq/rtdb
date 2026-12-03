use rtdb_types::kernel::Incarnation;

use super::*;

#[test]
fn erasure_plan_rejects_position_generation_and_deadline_overflow() {
    let old = KeyName {
        domain: Incarnation([0; 32]),
        generation: 1,
    };
    assert!(ErasurePlan::new(old, 0, 0, 0).is_err());
    assert!(ErasurePlan::new(old, u64::MAX, 0, 0).is_err());
    assert!(
        ErasurePlan::new(
            KeyName {
                generation: u64::MAX,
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

//! Operator identity proved by an admitted Control channel.

use rtdb_effects::WallTime;
use rtdb_identity::network_caps::ControlOperator;
use rtdb_trust::operator::FramedOperator;

/// The operator actor that an admitted Cell control channel proved, framed or HTTP/2.
pub(crate) fn actor(operator: &ControlOperator) -> FramedOperator {
    FramedOperator::authenticated_control_member(
        operator.cell().clone(),
        *operator.node().as_uuid().as_bytes(),
        operator.key(),
        WallTime::from_system_time(operator.not_after()),
    )
}

/// A fixture actor standing in for one admitted control channel.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn fixture_actor(cell: rtdb_domain::names::CellName, node: u8, key: u8, not_after: WallTime) -> FramedOperator {
    FramedOperator::authenticated_control_member(cell, [node; 16], [key; 32], not_after)
}

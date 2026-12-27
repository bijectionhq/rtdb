//! The binder and constant folder share one interpretation of each plan operator.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_lang::ScalarId;
use rtdb_plan::BinaryOp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Binary {
    And,
    Or,
    Kernel(ScalarId),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn lowering(op: BinaryOp) -> Binary {
    match op {
        BinaryOp::And => Binary::And,
        BinaryOp::Or => Binary::Or,
        BinaryOp::Add => Binary::Kernel(ScalarId::Add),
        BinaryOp::Subtract => Binary::Kernel(ScalarId::Sub),
        BinaryOp::Multiply => Binary::Kernel(ScalarId::Mul),
        BinaryOp::Divide => Binary::Kernel(ScalarId::Div),
        BinaryOp::Modulo => Binary::Kernel(ScalarId::Mod),
        BinaryOp::Concat => Binary::Kernel(ScalarId::Concat),
        BinaryOp::Eq => Binary::Kernel(ScalarId::Eq),
        BinaryOp::NotEq => Binary::Kernel(ScalarId::NotEq),
        BinaryOp::IsDistinctFrom => Binary::Kernel(ScalarId::DistinctFrom),
        BinaryOp::IsNotDistinctFrom => Binary::Kernel(ScalarId::NullEq),
        BinaryOp::Lt => Binary::Kernel(ScalarId::Lt),
        BinaryOp::LtEq => Binary::Kernel(ScalarId::LtEq),
        BinaryOp::Gt => Binary::Kernel(ScalarId::Gt),
        BinaryOp::GtEq => Binary::Kernel(ScalarId::GtEq),
        BinaryOp::BitAnd => Binary::Kernel(ScalarId::BitAnd),
        BinaryOp::BitOr => Binary::Kernel(ScalarId::BitOr),
        BinaryOp::BitXor => Binary::Kernel(ScalarId::BitXor),
        BinaryOp::ShiftLeft => Binary::Kernel(ScalarId::BitShiftLeft),
        BinaryOp::ShiftRight => Binary::Kernel(ScalarId::BitShiftRight),
    }
}

pub(super) open spec fn kernel(route: Binary) -> Option<ScalarId> {
    match route {
        Binary::Kernel(id) => Some(id),
        Binary::And | Binary::Or => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lowering(op)))]
pub(super) fn lower_binary(op: BinaryOp) -> Binary {
    let id = match op {
        BinaryOp::And => return Binary::And,
        BinaryOp::Or => return Binary::Or,
        BinaryOp::Add => ScalarId::Add,
        BinaryOp::Subtract => ScalarId::Sub,
        BinaryOp::Multiply => ScalarId::Mul,
        BinaryOp::Divide => ScalarId::Div,
        BinaryOp::Modulo => ScalarId::Mod,
        BinaryOp::Concat => ScalarId::Concat,
        BinaryOp::Eq => ScalarId::Eq,
        BinaryOp::NotEq => ScalarId::NotEq,
        BinaryOp::IsDistinctFrom => ScalarId::DistinctFrom,
        BinaryOp::IsNotDistinctFrom => ScalarId::NullEq,
        BinaryOp::Lt => ScalarId::Lt,
        BinaryOp::LtEq => ScalarId::LtEq,
        BinaryOp::Gt => ScalarId::Gt,
        BinaryOp::GtEq => ScalarId::GtEq,
        BinaryOp::BitAnd => ScalarId::BitAnd,
        BinaryOp::BitOr => ScalarId::BitOr,
        BinaryOp::BitXor => ScalarId::BitXor,
        BinaryOp::ShiftLeft => ScalarId::BitShiftLeft,
        BinaryOp::ShiftRight => ScalarId::BitShiftRight,
    };
    Binary::Kernel(id)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kernel(route)))]
pub(super) fn scalar(route: Binary) -> Option<ScalarId> {
    match route {
        Binary::Kernel(scalar) => Some(scalar),
        Binary::And | Binary::Or => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn short_circuit_and_null_aware_comparisons_stay_distinct() {
    assert!(matches!(lower_binary(BinaryOp::And), Binary::And));
    assert!(matches!(lower_binary(BinaryOp::Or), Binary::Or));
    assert_eq!(scalar(lower_binary(BinaryOp::And)), None);
    assert_eq!(scalar(lower_binary(BinaryOp::IsDistinctFrom)), Some(ScalarId::DistinctFrom));
    assert_eq!(scalar(lower_binary(BinaryOp::IsNotDistinctFrom)), Some(ScalarId::NullEq));
}

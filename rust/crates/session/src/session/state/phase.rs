//! The phases of a session's transaction, and what each shows of itself. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{HeldReadFloor, ReadOptions, RetainedBasis, Scope, WriteBuffer, WriteOptions};
use crate::{connection::OpenWrite, session::TransactionStatus, txn::{ClientKey, basis::Stands}};
use std::sync::Arc;

/// How a read transaction reads: its access not yet declared (its first statement fixes it: a read pins it, a write
/// makes it a [`WriteTxn`]), declared read-only with its options, or pinned at the basis its first read took.
pub(super) enum ReadPin {
    Undeclared,
    Declared(ReadOptions),
    Pinned { basis: RetainedBasis, await_floor: Option<Arc<HeldReadFloor>> },
}

/// An open transaction that has not written.
pub struct ReadTxn {
    pub(super) pin: ReadPin,
    pub(super) scope: Scope,
}

/// An open read-write transaction: its client retry key, fixed before its first statement (Pass N §3.1), its buffered
/// writes, and, once its first statement ran where the service resolves statements as they run, its open resolution.
pub struct WriteTxn {
    pub(super) key: Option<ClientKey>,
    pub(super) buffer: WriteBuffer,
    pub(super) options: WriteOptions,
    pub(super) open: Option<OpenWrite>,
    pub(super) scope: Scope,
}

/// A transaction a statement failed in: it refuses work until it is rolled back, and holds no reads or writes.
pub struct FailedTxn {
    pub(super) scope: Scope,
    pub(super) by: FailedBy,
}

/// What a transaction failed by, and so whether its client knows.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum FailedBy {
    /// A statement, whose client was told.
    Statement,
    /// The snapshot it kept between statements, which an erase overtook. The client is told at its next request.
    Snapshot,
}

/// A session's transaction, swapped whole (Pass N §3.1): exactly one phase, `Failed` a phase of its own, and no closed
/// state (a closed session's token is cancelled).
#[cfg_attr(not(verus_keep_ghost), derive(Default))]
pub enum TxnState {
    #[cfg_attr(not(verus_keep_ghost), default)]
    Idle,
    Reading(ReadTxn),
    Writing(WriteTxn),
    Failed(FailedTxn),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The floor that a read transaction was declared with, which a pinned one keeps.
pub(super) open spec fn floor_of(txn: TxnState) -> Option<Arc<HeldReadFloor>> {
    match txn {
        TxnState::Reading(txn) => match txn.pin {
            ReadPin::Undeclared => None,
            ReadPin::Declared(options) => options.await_floor,
            ReadPin::Pinned { await_floor, .. } => await_floor,
        },
        _ => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TxnState {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(*self is Idle)))]
    pub fn is_open(&self) -> bool { !matches!(self, Self::Idle) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        TxnState::Idle => out is None,
        TxnState::Reading(txn) => out == Some(&txn.scope),
        TxnState::Writing(txn) => out == Some(&txn.scope),
        TxnState::Failed(txn) => out == Some(&txn.scope),
    }))]
    pub(super) fn scope(&self) -> Option<&Scope> {
        match self {
            Self::Idle => None,
            Self::Reading(txn) => Some(&txn.scope),
            Self::Writing(txn) => Some(&txn.scope),
            Self::Failed(txn) => Some(&txn.scope),
        }
    }

    /// Whether the transaction has failed and its client was told.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self matches TxnState::Failed(txn) && txn.by is Statement)))]
    pub(super) fn failure_is_told(&self) -> bool {
        matches!(self, Self::Failed(FailedTxn { by: FailedBy::Statement, .. }))
    }

    /// How far the transaction has fixed the basis of its statements.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        TxnState::Idle => out is Idle,
        TxnState::Reading(txn) => match txn.pin {
            ReadPin::Undeclared => out is Undeclared,
            ReadPin::Declared(_) => out is Declared,
            ReadPin::Pinned { .. } => out is Pinned,
        },
        TxnState::Writing(txn) => if txn.open is None { out == (Stands::Unopened { keyed: txn.key is Some }) } else { out is Staged },
        TxnState::Failed(_) => out is Failed,
    }))]
    pub(super) fn stands(&self) -> Stands {
        match self {
            Self::Idle => Stands::Idle,
            Self::Reading(txn) => match &txn.pin {
                ReadPin::Undeclared => Stands::Undeclared,
                ReadPin::Declared(_) => Stands::Declared,
                ReadPin::Pinned { .. } => Stands::Pinned,
            },
            Self::Writing(txn) => match &txn.open {
                None => Stands::Unopened { keyed: txn.key.is_some() },
                Some(open) => Stands::Staged { confirmed: open.is_confirmed() },
            },
            Self::Failed(_) => Stands::Failed,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        TxnState::Idle => out is Idle,
        TxnState::Reading(txn) => if txn.pin is Pinned { out is Reading } else { out is Pending },
        TxnState::Writing(_) => out is Writing,
        TxnState::Failed(_) => out is Failed,
    }))]
    pub(super) fn status(&self) -> TransactionStatus {
        match self {
            Self::Idle => TransactionStatus::Idle,
            Self::Reading(txn) => match &txn.pin {
                ReadPin::Pinned { .. } => TransactionStatus::Reading,
                ReadPin::Undeclared | ReadPin::Declared(_) => TransactionStatus::Pending,
            },
            Self::Writing(_) => TransactionStatus::Writing,
            Self::Failed(_) => TransactionStatus::Failed,
        }
    }

    /// Whether the transaction reads and can no longer write.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        TxnState::Reading(txn) => out == !(txn.pin is Undeclared),
        _ => !out,
    }))]
    pub(super) fn is_read_only(&self) -> bool {
        match self {
            Self::Reading(txn) => !matches!(&txn.pin, ReadPin::Undeclared),
            Self::Idle | Self::Writing(_) | Self::Failed(_) => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is Writing)))]
    pub(super) fn is_read_write(&self) -> bool { matches!(self, Self::Writing(_)) }

    /// The read floor that a read transaction was declared with.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (match floor_of(*self) { Some(floor) => Some(&floor), None => None })))]
    pub(super) fn await_floor(&self) -> Option<&Arc<HeldReadFloor>> {
        match self {
            Self::Reading(txn) => match &txn.pin {
                ReadPin::Undeclared => None,
                ReadPin::Declared(options) => options.await_floor.as_ref(),
                ReadPin::Pinned { await_floor, .. } => await_floor.as_ref(),
            },
            Self::Idle | Self::Writing(_) | Self::Failed(_) => None,
        }
    }

    /// Fails an open transaction, releasing its reads and writes. It keeps the settings that it began with.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures match *old(self) {
            TxnState::Idle => *final(self) is Idle,
            TxnState::Reading(txn) => *final(self) == TxnState::Failed(FailedTxn { scope: txn.scope, by }),
            TxnState::Writing(txn) => *final(self) == TxnState::Failed(FailedTxn { scope: txn.scope, by }),
            TxnState::Failed(txn) => *final(self) == TxnState::Failed(FailedTxn { scope: txn.scope, by }),
        },
    ))]
    pub(super) fn fail(&mut self, by: FailedBy) {
        let scope = match self.scope() {
            Some(scope) => scope.clone(),
            None => return,
        };
        *self = Self::Failed(FailedTxn { scope, by });
    }
}

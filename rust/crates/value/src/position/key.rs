#![allow(unexpected_cfgs)]

use crate::timestamp::Timestamp;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
pub struct TxId(pub i64);

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
pub struct TransactionKey { pub tx_id: TxId, pub system_time: Timestamp }

#![recursion_limit = "256"]

use std::{collections::BTreeSet, sync::{Arc, atomic::Ordering}};
use rtdb_keys::keyrings::UnitKeyrings;
use rtdb_store::ObjectRead;
use rtdb_tx::transact::{CatalogEffect, Cell as TxCell, Effects, Row, RowEffect, GuardedWrite, Window};
use rtdb_tx_contract::receipt::Receipt;
use {rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp}, rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value}};
use rtdb_writer::{DatabaseOpener, SeatGrant, WriterCore, WriterHandle};
use uuid::Uuid;

use rtdb_erasure::{Collector, Reclamation};

mod cases;
#[path = "../../src/pipeline/test_support/cell_logs.rs"]
pub mod cell_logs;
mod test_support;
pub(crate) use test_support::Cell;
use test_support::{CHILD, DATABASE, OTHER, SIBLING, collect_all, open_leaf};

cases::writer_case_helpers!();

mod differential;
mod erasure;

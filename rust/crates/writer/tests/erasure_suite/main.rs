use std::{collections::BTreeSet, sync::{Arc, atomic::Ordering}};
use rtdb_unit_store::keyrings::UnitKeyrings;
use rtdb_store::memory::MemoryStore;
use rtdb_store::{ObjectRead, ObjectStore as _};
use rtdb_tx::transact::{CatalogEffect, Cell as TxCell, Effects, Receipt, Row, RowEffect, GuardedWrite, Window};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use rtdb_writer::WriterHandle;
use uuid::Uuid;

use rtdb_erasure::{Collector, Reclamation};

mod cases;
mod cell_logs;
mod test_support;
pub(crate) use test_support::{Cell, erasure_storage};
use test_support::{CHILD, DATABASE, OTHER, SIBLING, collect_all};

cases::writer_case_helpers!();

mod differential;
mod erasure;

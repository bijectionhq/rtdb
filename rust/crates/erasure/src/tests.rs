use std::{collections::BTreeSet, sync::{Arc, atomic::Ordering}};
use rtdb_keys::keyrings::UnitKeyrings;
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_store::{ObjectRead, ObjectStore as _};
use rtdb_tx::transact::{Cell as TxCell, Op, Receipt, Row, Transact, Window};
use rtdb_types::transaction_api::settlement::Erasure;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use rtdb_writer::MultiDatabase;
use uuid::Uuid;

use crate::{Collector, Reclamation};

mod test_support;
use test_support::{Cell, CHILD, DATABASE, OTHER, SIBLING};

rtdb_testkit::writer_case_helpers!();

mod erasure;

mod adapter_erase;
mod source;
mod suspension;

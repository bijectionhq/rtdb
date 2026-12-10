//! The writer-level tests of a database of shards: a seated writer that runs the shard runtime.

use rtdb_unit_store::unit_store::UnitStore;
use futures::TryStreamExt;
use rtdb_store::ObjectRead;
use std::{collections::BTreeSet, sync::atomic::Ordering};

use rtdb_unit_store::keyrings::UnitKeyrings;
use rtdb_tx::transact::{CatalogEffect, Cell as TxCell, Effects, Receipt, Row, RowEffect, GuardedWrite, Window};
use rtdb_value::{error::AnomalyCategory, id::{EntityId, TableRef}, ordered::StructFields, value::Value};
use sha2::{Digest, Sha256};

use rtdb_writer::*;
use rtdb_erasure::{Audit, Collected, Collector, DisposalProgress, LossReleaseRefusal, Reclamation};
use rtdb_fold_persisted::placed_roots::ForkCut;
use crate::test_support::{Cell, CHILD, DATABASE, OTHER, SIBLING, collect_all, open_leaf};

crate::test_support::cases::writer_case_helpers!();

mod seated;
mod floor_raise;
mod adapter;
mod misc;
mod staged;

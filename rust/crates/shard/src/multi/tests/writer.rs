//! The writer-level tests of a database of shards: a seated writer that runs the shard runtime.

use rtdb_unit_store::unit_store::UnitStore;
use futures::TryStreamExt;
use rtdb_store::ObjectRead;
use std::{collections::BTreeSet, sync::{Arc, atomic::Ordering}, time::Duration};
use logkeeper_contract::Lsn;

use rtdb_unit_store::keyrings::UnitKeyrings;
use rtdb_tx::transact::{CatalogEffect, Cell as TxCell, Effects, Receipt, Row, RowEffect, GuardedWrite, Window};
use rtdb_value::{coord::WriterEpoch, error::AnomalyCategory, id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use rtdb_format::log_record::Record;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_writer::*;
use rtdb_erasure::{Audit, Collected, Collector, DisposalProgress, LossReleaseRefusal, Reclamation};
use rtdb_fold_persisted::durable_roots::ForkCut;
use crate::{RuntimeCore, ShardPlane, Sharded, ShardedCore, WriterShards, multi::own::own_db::OwnDbCore, multi::remote::stream_merge::MergeCore};
use rtdb_writer::plane::Plane as _;
use crate::test_support::{Cell, CHILD, DATABASE, OTHER, SIBLING, collect_all, open_leaf};

crate::test_support::cases::writer_case_helpers!();

mod seated;
mod floor_raise;
mod adapter;
mod misc;
mod staged;

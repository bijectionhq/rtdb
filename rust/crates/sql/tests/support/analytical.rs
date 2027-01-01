//! Shared input and independent answer checks for the analytical benchmark and allocation gate.
use std::{collections::{BTreeMap, BTreeSet}, hint::black_box, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_domain::{claim::footprint::ClaimRegion, scope::ScopeFilter};
use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
use rtdb_query::{
    Asker, CatalogSnapshot, DatabaseSnapshot, DeliveryGuard, Observation, PreparedQuery, QueryContext,
    QueryHost, QueryOptions, ReadSettings, Unguarded, test_storage,
};
use rtdb_storage_encoding::{
    id::{EntityId, Iid, TableRef},
    ordered::StructFields,
    position::{TransactionKey, TxId},
    value::Value,
};
use rtdb_unit_store::cache::{BufferPool, ReadIo};
use rtdb_value::{error::Result, time::Interval, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

const CLASSES: i64 = 32;
const WINDOW: usize = 64;
const SPARSE_IDS: [i64; 8] = [7, 64, 125, 699, 1000, 1599, 2019, 3007];

#[derive(Clone, Copy, Debug)]
pub enum Case {
    Filter,
    PrimaryRange,
    PrimaryIds,
    Groups,
    Join,
    Rebind,
}

pub const CASES: [Case; 6] = [
    Case::Filter, Case::PrimaryRange, Case::PrimaryIds, Case::Groups, Case::Join, Case::Rebind,
];

impl Case {
    fn sql(self) -> &'static str {
        match self {
            Self::Filter => "SELECT _id, amount FROM sales WHERE amount BETWEEN 512 AND 767",
            Self::PrimaryRange => "SELECT _id, amount FROM sales",
            Self::PrimaryIds => "SELECT _id, amount FROM sales WHERE _id IN (7, 64, 125, 699, 1000, 1599, 2019, 3007)",
            Self::Groups => "SELECT class_id, SUM(amount) FROM sales GROUP BY class_id",
            Self::Join => "SELECT s._id, w.units FROM sales s JOIN weights w ON s.class_id = w._id",
            Self::Rebind => "SELECT _id, amount FROM sales WHERE amount >= $1 AND amount < $2",
        }
    }
}

fn amount(id: i64, rows: i64) -> i64 { (id * 7919) % rows }
fn units(class: i64) -> i64 { 7 * class + 3 }

pub struct Fixture {
    catalog: CatalogSnapshot,
    pub io: Arc<ReadIo>,
    rows: i64,
    window: Vec<(Iid, i64)>,
}

impl Fixture {
    pub async fn load(rows: i64, payload_bytes: usize, persisted: bool) -> Result<Self> {
        assert!(rows >= 4096 && (rows as u64).is_power_of_two());
        let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let sales = TableRef::new("public", "sales");
        let weights = TableRef::new("public", "weights");
        let tx = TransactionKey { tx_id: TxId(1), system_time: Timestamp(1000) };
        let mut write = TransactionBuffer::new(state.value().snapshot(), tx, MemoryBudget::new(1 << 30))?;
        let payload = "x".repeat(payload_bytes);
        for id in 0..rows {
            write.put_ref(&sales, StructFields::from([
                ("_id".into(), Value::I64(id)),
                ("class_id".into(), Value::I64(id % CLASSES)),
                ("amount".into(), Value::I64(amount(id, rows))),
                ("unused".into(), Value::Utf8(payload.clone())),
            ]), Interval::ALL)?;
        }
        for class in 0..CLASSES {
            write.put_ref(&weights, StructFields::from([
                ("_id".into(), Value::I64(class)),
                ("units".into(), Value::I64(units(class))),
            ]), Interval::ALL)?;
        }
        state.apply(&write.stage()?)?;
        let clock = rtdb_effects::system::monotonic();
        let storage = if persisted {
            let store = test_storage::fixed_lease_writer();
            test_storage::persist(&state, &store, test_storage::Pages::Indexed, true).await;
            BufferPool::new(store, 128 << 20, clock)
        } else {
            BufferPool::in_memory(16 << 20, clock)
        };
        let snapshot = state.value().snapshot();
        let keys = snapshot.row_iids(&sales)?;
        let mut index: Vec<_> = (0..rows)
            .map(|id| (keys.of(&EntityId::Integer(id), None).unwrap(), id))
            .collect();
        index.sort_unstable();
        let middle = index.len() / 2;
        let window = index[middle..middle + WINDOW].to_vec();
        let (pool, io) = storage.observe_io();
        let database = DatabaseSnapshot::from_read(
            rtdb_fold_persisted::read::over_bare_snapshot(snapshot), pool, rtdb_query::open_source,
        );
        let catalog = CatalogSnapshot::new("rtdb", BTreeMap::from([("rtdb".into(), database)]))?;
        Ok(Self { catalog, io, rows, window })
    }

    pub fn prepare(&self, case: Case) -> Result<Run<'_>> {
        let mut settings = ReadSettings::at(
            Timestamp(2000), "UTC", Asker::nobody(), ScopeFilter::Database,
            DeliveryGuard::Unguarded(Unguarded::Internal),
        );
        if let Case::PrimaryRange = case {
            settings.scan_iid_range = Some((self.window[0].0, self.window[WINDOW - 1].0));
        }
        let cancel = CancellationToken::new();
        let context = QueryContext::hosted(
            self.catalog.clone(), QueryHost::detached(), Observation::unobserved(), settings,
            MemoryBudget::new(128 << 20), QueryOptions::default(), &cancel, &cancel,
        )?;
        let memory = MemoryBudget::new(16 << 20);
        let statement = rtdb_sql::prepare_in(
            case.sql(), &rtdb_xtql::Xtql, &context.catalog, &Default::default(), &memory,
        )?;
        let query = PreparedQuery::from_prepared_in(statement, &context.catalog, &memory)?;
        for node in query.relation().nodes() {
            if let rtdb_plan::RelationNode::Scan(scan) = node.node() {
                assert!(scan.columns.iter().all(|field| field.name != "unused"), "{case:?} projected the payload");
            }
        }
        if let Case::PrimaryIds = case {
            let table = TableRef::new("public", "sales");
            let keys = self.catalog.database("rtdb")?.row_iids(&table)?;
            let expected = SPARSE_IDS.map(|id| keys.of(&EntityId::Integer(id), None).unwrap());
            let footprint = query.claim_footprint(&context, rtdb_eval::Parameters::Values(&[]));
            let regions = footprint.regions().expect("point selection must have bounded read claims");
            let selected = regions.iter().map(|region| match region {
                ClaimRegion::Row { table: name, iid, .. } if *name == table => *iid,
                _ => panic!("unexpected sparse read claim {region:?}"),
            }).collect::<BTreeSet<_>>();
            assert_eq!(selected, BTreeSet::from(expected));
        }
        Ok(Run { fixture: self, case, query, context })
    }
}

pub struct Run<'a> {
    fixture: &'a Fixture,
    case: Case,
    query: PreparedQuery,
    pub context: Arc<QueryContext>,
}

impl Run<'_> {
    fn bounds(&self, sample: usize) -> (i64, i64) {
        let start = (sample as i64 * 347) % (self.fixture.rows - WINDOW as i64 + 1);
        (start, start + WINDOW as i64)
    }

    fn expected(&self, sample: usize) -> Vec<(i64, i64)> {
        let rows = self.fixture.rows;
        let sale = |id| (id, amount(id, rows));
        match self.case {
            Case::Filter => (0..rows).map(sale).filter(|(_, price)| (512..=767).contains(price)).collect(),
            Case::PrimaryRange => self.fixture.window.iter().map(|&(_, id)| sale(id)).collect(),
            Case::PrimaryIds => SPARSE_IDS.into_iter().map(sale).collect(),
            Case::Groups => (0..CLASSES).map(|class| {
                let total = (class..rows).step_by(CLASSES as usize).map(|id| amount(id, rows)).sum();
                (class, total)
            }).collect(),
            Case::Join => (0..rows).map(|id| (id, units(id % CLASSES))).collect(),
            Case::Rebind => {
                let (lo, hi) = self.bounds(sample);
                (0..rows).map(sale).filter(|(_, price)| (lo..hi).contains(price)).collect()
            }
        }
    }

    pub async fn verify(&self, sample: usize) -> Result<usize> {
        assert!(self.query.join_statistics_match(&self.context.catalog)?);
        let mut expected = self.expected(sample);
        let mut actual = Vec::new();
        let rows = self.drain(sample, Some(&mut actual)).await?;
        actual.sort_unstable();
        expected.sort_unstable();
        assert_eq!(actual, expected, "{:?} sample {sample}", self.case);
        assert_eq!(rows, expected.len());
        Ok(rows)
    }

    pub async fn drain(&self, sample: usize, mut check: Option<&mut Vec<(i64, i64)>>) -> Result<usize> {
        let args = if let Case::Rebind = self.case {
            let (lo, hi) = self.bounds(sample);
            vec![Value::I64(lo), Value::I64(hi)]
        } else {
            vec![]
        };
        let mut cursor = self.query.execute_columns(Arc::clone(&self.context), args).await?;
        let mut rows = 0;
        while let Some(page) = cursor.next_batch().await? {
            let batch = black_box(page.as_record_batch());
            rows += batch.num_rows();
            if let Some(output) = check.as_mut() {
                assert_eq!(batch.num_columns(), 2);
                for row in 0..batch.num_rows() {
                    let cell = |i| -> Result<i64> {
                        let field = batch.schema_ref().field(i);
                        let value = rtdb_columnar::read_value(field, batch.column(i).as_ref(), row)?;
                        let Value::I64(n) = value else { panic!("unexpected {value:?}") };
                        Ok(n)
                    };
                    output.push((cell(0)?, cell(1)?));
                }
            }
        }
        Ok(rows)
    }
}

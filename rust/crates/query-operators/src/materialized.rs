use std::sync::Arc;

use async_lock::Mutex;
use async_trait::async_trait;
use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::{BatchCursor, BatchWork, BoxBatchCursor, ColumnBatch, poll_nested_batch};
use rtdb_plan::{MaterializedBinding, Schema};
use rtdb_value::error::{Anomaly, Result};

use crate::{
    invalid,
    spill::{SpillFile, SpillReader, SpillWriter},
};

#[async_trait]
pub trait MaterializedWork: BatchWork + Send {
    fn materialized_spill_rows(&self) -> usize;
    fn materialized_memory_bytes(&self) -> usize;
    async fn create_spill(&self) -> Result<SpillWriter>;
    async fn spill_reader(&self, file: &Arc<SpillFile>) -> Result<SpillReader>;
}

pub struct BindingScope {
    binding: Arc<ReplayBinding>,
    parent: Option<Arc<Self>>,
}

impl BindingScope {
    pub fn columns(
        definition: Arc<MaterializedBinding>,
        input: BoxBatchCursor,
        schema: Schema,
        parent: Option<Arc<Self>>,
        context: Arc<dyn MaterializedWork>,
    ) -> Result<Arc<Self>> {
        let reservation = context.memory().reserve(4096)?;
        Ok(Arc::new(Self {
            binding: Arc::new(ReplayBinding {
                definition,
                state: Mutex::new(State::Unopened { input, schema }),
                context,
                _reservation: reservation,
            }),
            parent,
        }))
    }

    pub async fn open_columns(&self, definition: &MaterializedBinding) -> Result<BoxBatchCursor> {
        let binding = self.find(definition)?;
        let context = &binding.context;
        match binding.replay().await? {
            Replay::Memory(replay) => Ok(Box::new(MemoryReference { replay, context: Arc::clone(context), next: 0 })),
            Replay::Spill(file) => Ok(Box::new(ColumnReference::new(&file, context, definition.relation.schema().len()).await?)),
        }
    }

    fn find(&self, definition: &MaterializedBinding) -> Result<&ReplayBinding> {
        let mut scope = Some(self);
        while let Some(current) = scope {
            if current.binding.definition.name == definition.name {
                if current.binding.definition.relation != definition.relation {
                    return Err(invalid(crate::errors::MATERIALIZED_BINDING, "Reference definition differs from its lexical binding"));
                }
                return Ok(&current.binding);
            }
            scope = current.parent.as_deref();
        }
        Err(invalid(crate::errors::MISSING_RELATION, format!("Can't find relation '{}'", definition.name)))
    }
}

struct BufferedReplay {
    pages: Vec<ColumnBatch>,
    reservation: Arc<MemoryReservation>,
}

impl BufferedReplay {
    fn push(&mut self, page: ColumnBatch) -> Result<()> {
        if self.pages.len() == self.pages.capacity() {
            let capacity = self
                .pages
                .capacity()
                .checked_mul(2)
                .map(|n| n.max(1))
                .and_then(|n| n.checked_mul(std::mem::size_of::<ColumnBatch>()))
                .ok_or_else(materialized_size)?;
            let lease = Arc::get_mut(&mut self.reservation).expect("Unpublished materialization owns its page reservation");
            lease.grow_to(capacity)?;
            self.pages.reserve_exact(capacity / std::mem::size_of::<ColumnBatch>() - self.pages.len());
        }
        self.pages.push(page);
        Ok(())
    }
}

fn materialized_size() -> Anomaly { invalid(crate::errors::MATERIALIZED_SIZE, "Materialized pages exceed addressable memory") }

fn cancelled() -> Anomaly {
    Anomaly::from_code(crate::errors::QUERY_CANCELLED, "Query cancelled")
}

#[derive(Clone)]
enum Replay { Memory(Arc<BufferedReplay>), Spill(Arc<SpillFile>) }

enum State {
    Unopened { input: BoxBatchCursor, schema: Schema },
    Ready(Replay),
    Failed(Anomaly),
}

struct ReplayBinding {
    definition: Arc<MaterializedBinding>,
    state: Mutex<State>,
    context: Arc<dyn MaterializedWork>,
    _reservation: Arc<MemoryReservation>,
}

impl ReplayBinding {
    async fn replay(&self) -> Result<Replay> {
        self.context.check_cancelled()?;
        let mut state = self.state.lock().await;
        if matches!(&*state, State::Unopened { .. }) {
            let State::Unopened { input, schema } = std::mem::replace(&mut *state, State::Failed(cancelled())) else { unreachable!() };
            let result = self.write(input, schema).await;
            *state = match result { Ok(file) => State::Ready(file), Err(error) => State::Failed(error) };
        }
        match &*state {
            State::Ready(replay) => Ok(replay.clone()),
            State::Failed(error) => Err(error.clone()),
            State::Unopened { .. } => unreachable!(),
        }
    }

    async fn write(&self, mut input: BoxBatchCursor, schema: Schema) -> Result<Replay> {
        let memory = self.context.memory();
        let schema = Arc::new(schema);
        let spill_rows = self.context.materialized_spill_rows();
        let memory_bytes = self.context.materialized_memory_bytes();
        let mut buffered = BufferedReplay { pages: Vec::new(), reservation: memory.reserve(0)? };
        let mut rows = 0usize;
        let mut bytes = 0usize;
        while let Some(batch) = self.next_batch(&mut input).await? {
            rows = rows.saturating_add(batch.len);
            let retained = batch.working_set_bytes(memory)?;
            bytes = bytes.saturating_add(retained).saturating_add(std::mem::size_of::<ColumnBatch>());
            // XTDB's let spills past a row threshold alone; a budget that cannot hold the buffered pages fails the query.
            let spill = if rows > spill_rows || bytes > memory_bytes {
                Some(batch)
            } else {
                buffered.push(batch)?;
                None
            };
            if let Some(batch) = spill {
                let mut writer = self.context.create_spill().await?;
                for batch in buffered.pages.into_iter().chain(std::iter::once(batch)) {
                    self.context.check_cancelled()?;
                    writer.write_columns(batch, Arc::clone(&schema), memory).await?;
                }
                drop(buffered.reservation);
                while let Some(batch) = self.next_batch(&mut input).await? {
                    writer.write_columns(batch, Arc::clone(&schema), memory).await?;
                }
                return writer.finish().await.map(Replay::Spill);
            }
        }
        Ok(Replay::Memory(Arc::new(buffered)))
    }

    async fn next_batch(&self, input: &mut BoxBatchCursor) -> Result<Option<ColumnBatch>> {
        self.context.check_cancelled()?;
        let Some(batch) = poll_nested_batch(input.as_mut()).await? else { return Ok(None); };
        self.context.check_cancelled()?;
        batch.validate_readable(self.context.as_ref())?;
        Ok(Some(batch))
    }
}

struct MemoryReference {
    replay: Arc<BufferedReplay>,
    context: Arc<dyn MaterializedWork>,
    next: usize,
}

#[async_trait]
impl BatchCursor for MemoryReference {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.context.check_cancelled()?;
        let Some(batch) = self.replay.pages.get(self.next) else { return Ok(None); };
        let batch = batch.try_clone(self.context.memory())?;
        self.next += 1;
        Ok(Some(batch))
    }
}

pub struct ColumnReference {
    reader: SpillReader,
    context: Arc<dyn MaterializedWork>,
    width: usize,
}

impl ColumnReference {
    pub async fn new(file: &Arc<SpillFile>, context: &Arc<dyn MaterializedWork>, width: usize) -> Result<Self> {
        Ok(Self { reader: context.spill_reader(file).await?, context: Arc::clone(context), width })
    }
}

#[async_trait]
impl BatchCursor for ColumnReference {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.context.check_cancelled()?;
        self.reader.read_columns(self.width).await
    }
}

pub struct ColumnLetCursor {
    pub body: BoxBatchCursor,
    pub _binding: Arc<BindingScope>,
}

#[async_trait]
impl BatchCursor for ColumnLetCursor {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        poll_nested_batch(self.body.as_mut()).await
    }
}

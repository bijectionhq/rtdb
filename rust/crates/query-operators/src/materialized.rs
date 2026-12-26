use std::sync::Arc;

use async_lock::Mutex;
use async_trait::async_trait;
use rtdb_budget::{memory::MemoryReservation, paid::PaidVec};
use rtdb_columnar::{BatchCursor, BatchWork, BoxBatchCursor, ColumnBatch, poll_nested_batch};
use rtdb_plan::{MaterializedBinding, Schema};
use rtdb_value::error::{Anomaly, Result};

use crate::{
    batch_shape::{BindingStep, ReplayPage, ReplaySize, binding_step, replay_binding, replay_page, route_page},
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
        let mut current = self;
        loop {
            let binding = current.binding.as_ref();
            match binding_step(&binding.definition.name, &definition.name, binding, current.parent.as_deref()) {
                BindingStep::Search(parent) => current = parent,
                BindingStep::Missing => return Err(invalid(crate::errors::MISSING_RELATION, format!("Can't find relation '{}'", definition.name))),
                BindingStep::Check(found) => {
                    return replay_binding(found, found.definition.relation == definition.relation, crate::errors::MATERIALIZED_BINDING)
                        .map_err(|code| invalid(code, "Reference definition differs from its lexical binding"));
                }
            }
        }
    }
}

fn cancelled() -> Anomaly {
    Anomaly::from_code(crate::errors::QUERY_CANCELLED, "Query cancelled")
}

#[derive(Clone)]
enum Replay { Memory(Arc<PaidVec<ColumnBatch>>), Spill(Arc<SpillFile>) }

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
        let current = std::mem::replace(&mut *state, State::Failed(cancelled()));
        *state = match current {
            State::Unopened { input, schema } => match self.write(input, schema).await {
                Ok(file) => State::Ready(file),
                Err(error) => State::Failed(error),
            },
            settled => settled,
        };
        match &*state {
            State::Ready(replay) => Ok(replay.clone()),
            State::Failed(error) => Err(error.clone()),
            State::Unopened { .. } => Err(crate::broken("A materialized input stayed unopened")),
        }
    }

    async fn write(&self, mut input: BoxBatchCursor, schema: Schema) -> Result<Replay> {
        let memory = self.context.memory();
        let schema = Arc::new(schema);
        let limit = ReplaySize {
            rows: self.context.materialized_spill_rows(),
            bytes: self.context.materialized_memory_bytes(),
        };
        let mut buffered = PaidVec::new(memory);
        let mut held = ReplaySize { rows: 0, bytes: 0 };
        while let Some(batch) = self.next_batch(&mut input).await? {
            let page = ReplaySize { rows: batch.len, bytes: batch.working_set_bytes(memory)? };
            let crossing = match route_page(batch, held, page, std::mem::size_of::<ColumnBatch>(), limit) {
                ReplayPage::Buffer(kept, next) => {
                    buffered.push(kept)?;
                    held = next;
                    continue;
                }
                ReplayPage::Spill(crossing) => crossing,
            };
            let mut writer = self.context.create_spill().await?;
            for batch in buffered.into_iter().chain(std::iter::once(crossing)) {
                self.context.check_cancelled()?;
                writer.write_columns(batch, Arc::clone(&schema), memory).await?;
            }
            while let Some(batch) = self.next_batch(&mut input).await? {
                writer.write_columns(batch, Arc::clone(&schema), memory).await?;
            }
            return writer.finish().await.map(Replay::Spill);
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
    replay: Arc<PaidVec<ColumnBatch>>,
    context: Arc<dyn MaterializedWork>,
    next: usize,
}

#[async_trait]
impl BatchCursor for MemoryReference {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.context.check_cancelled()?;
        let Some((batch, next)) = replay_page(&self.replay, self.next) else { return Ok(None); };
        let batch = batch.try_clone(self.context.memory())?;
        self.next = next;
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

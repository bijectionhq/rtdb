use rtdb_budget::credit::{Credit, FundedVec, try_push};
use rtdb_plan::{RegexForm, RegexReplacement};
use rtdb_value::{error::Result, value::Value};
use crate::{Edn, EdnKind, FormAllocation};

pub(crate) fn metadata(arguments: &[Edn], allocation: FormAllocation<'_>) -> Result<RegexReplacement> {
    let field = |index| arguments.get(index).map(|value| form(value, allocation)).transpose().map(Option::unwrap_or_default);
    Ok(RegexReplacement { pattern: field(1)?, replacement: field(2)?, start: field(3)?, occurrence: field(4)?, flags: field(5)? })
}

enum Event<'a> { Form(&'a Edn), Sequence(&'a [Edn], usize), Pairs(&'a [(Edn, Edn)], usize), End }
enum Walk<'source> {
    Funded(FundedVec<Event<'source>>),
    Unbounded(Vec<Event<'source>>),
}
impl<'source> Walk<'source> {
    fn new(allocation: FormAllocation<'_>) -> Self {
        match allocation {
            FormAllocation::Tracked(memory) => Self::Funded(FundedVec::new_in(Credit::new(memory).allocator())),
            FormAllocation::Untracked => Self::Unbounded(Vec::new()),
        }
    }
    fn push(&mut self, event: Event<'source>) -> Result<()> {
        match self {
            Self::Funded(events) => try_push(events, event),
            Self::Unbounded(events) => {
                events.push(event);
                Ok(())
            }
        }
    }
    fn pop(&mut self) -> Option<Event<'source>> {
        match self {
            Self::Funded(events) => events.pop(),
            Self::Unbounded(events) => events.pop(),
        }
    }
}

fn form(value: &Edn, allocation: FormAllocation<'_>) -> Result<RegexForm> {
    if matches!(value.kind, EdnKind::Nil) { return Ok(RegexForm::default()); }
    let mut builder = allocation.builder();
    let mut walk = Walk::new(allocation);
    walk.push(Event::Form(value))?;
    while let Some(event) = walk.pop() {
        match event {
            Event::End => builder.end()?,
            Event::Sequence(values, index) => if let Some(value) = values.get(index) { walk.push(Event::Sequence(values, index + 1))?; walk.push(Event::Form(value))?; },
            Event::Pairs(values, index) => if let Some((key, value)) = values.get(index) { walk.push(Event::Pairs(values, index + 1))?; walk.push(Event::Form(value))?; walk.push(Event::Form(key))?; },
            Event::Form(value) => match &value.kind {
                EdnKind::Nil => builder.literal(&Value::Null)?,
                EdnKind::Bool(value) => builder.literal(&Value::Bool(*value))?,
                EdnKind::Integer(value) => builder.literal(&Value::I64(*value))?,
                EdnKind::Float(value) => builder.literal(&Value::F64(*value))?,
                EdnKind::String(value) => { builder.begin_literal()?; builder.value_text(value)?; builder.end()?; }
                EdnKind::Keyword(value) => { builder.begin_literal()?; builder.value_keyword(value)?; builder.end()?; }
                EdnKind::Symbol(value) => builder.symbol(value)?, EdnKind::Character(value) => builder.character(*value)?,
                EdnKind::BigInteger(value) => builder.big_integer(value)?, EdnKind::Decimal(value) => builder.decimal(value)?,
                EdnKind::Ratio(value) => builder.ratio(value)?,
                EdnKind::List(values) => { builder.begin_list()?; walk.push(Event::End)?; walk.push(Event::Sequence(values, 0))?; }
                EdnKind::Vector(values) => { builder.begin_vector()?; walk.push(Event::End)?; walk.push(Event::Sequence(values, 0))?; }
                EdnKind::Set(values) => { builder.begin_set()?; walk.push(Event::End)?; walk.push(Event::Sequence(values, 0))?; }
                EdnKind::Map(values) => { builder.begin_map()?; walk.push(Event::End)?; walk.push(Event::Pairs(values, 0))?; }
                EdnKind::Tagged { tag, value } => { builder.begin_tagged(tag)?; walk.push(Event::End)?; walk.push(Event::Form(value))?; }
                EdnKind::AnonymousFunction(value) => { builder.begin_anonymous()?; walk.push(Event::End)?; walk.push(Event::Form(value))?; }
            },
        }
    }
    drop(walk);
    builder.finish()
}

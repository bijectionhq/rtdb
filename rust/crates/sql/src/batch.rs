use std::{alloc::Layout, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::SourceSpan;
use rtdb_sql_syntax::{Lexer, ParseBudget, Punct, Span, Token, TokenKind};
use rtdb_value::error::{Anomaly, Result};

use crate::{
    DeferredStatementSyntax, ParsedControl,
    control::{RetainedControlSyntax, parse_control_tokens, prepare_name},
    parse::{RetainedStatementSyntax, StatementSource, parse_error_to_anomaly, parse_statement_syntax, sql_error},
};

/// The commands in a complete SQL batch and the reservation for their array.
#[derive(Debug)]
pub struct StatementBatch<'input> {
    statements: std::vec::IntoIter<BatchStatement<'input>>,
    prepare_source: BatchPrepareSource<'input>,
    _storage: Arc<MemoryReservation>,
}

impl<'input> StatementBatch<'input> {
    /// Takes the next command in source order.
    /// A pending PREPARE borrows this batch's source until its immediate child is selected.
    pub fn next_for_execution(&mut self) -> Option<BatchExecution<'_, 'input>> {
        let BatchStatement { preparations, command: syntax, allocation } = self.next()?;
        let mut layers = preparations.into_iter();
        Some(match layers.next() {
            Some(outer) => BatchExecution::Prepare(BatchPrepare {
                name: outer.name,
                statement: outer.source,
                layers,
                syntax,
                allocation,
                source: &mut self.prepare_source,
            }),
            None => BatchExecution::Command { syntax, allocation },
        })
    }
}

impl<'input> Iterator for StatementBatch<'input> {
    type Item = BatchStatement<'input>;

    fn next(&mut self) -> Option<Self::Item> {
        self.statements.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.statements.size_hint()
    }
}

impl ExactSizeIterator for StatementBatch<'_> {}

#[derive(Debug)]
pub struct BatchStatement<'input> {
    /// SQL PREPARE wrappers in source order, outermost first.
    pub preparations: Vec<PrepareSyntax<'input>>,
    pub command: ExecutableSyntax<'input>,
    /// Keep this reservation live until preparation consumes or discards the command.
    pub allocation: Arc<MemoryReservation>,
}

#[derive(Debug)]
pub struct PrepareSyntax<'input> {
    pub name: String,
    pub source: &'input str,
}

/// The next command or outer SQL PREPARE in a validated batch.
pub enum BatchExecution<'batch, 'input> {
    /// Keep the reservation live until preparation consumes or discards the syntax.
    Command { syntax: ExecutableSyntax<'input>, allocation: Arc<MemoryReservation> },
    Prepare(BatchPrepare<'batch, 'input>),
}

/// An outer PREPARE with access to the source of its immediate child.
pub struct BatchPrepare<'batch, 'input> {
    name: String,
    statement: &'input str,
    layers: std::vec::IntoIter<PrepareSyntax<'input>>,
    syntax: ExecutableSyntax<'input>,
    allocation: Arc<MemoryReservation>,
    source: &'batch mut BatchPrepareSource<'input>,
}

impl<'input> BatchPrepare<'_, 'input> {
    /// The original outer PREPARE without surrounding statement separators.
    pub fn source(&self) -> &'input str {
        self.statement
    }

    /// Returns the registration name and its immediate child.
    pub fn into_child(self) -> Result<(String, SqlPrepareChild<'input>)> {
        let Self { name, layers, syntax, allocation, source, .. } = self;
        let child = if layers.as_slice().is_empty() {
            SqlPrepareChild::Command { syntax, allocation }
        } else {
            let source = source.retain_in(allocation.budget())?;
            SqlPrepareChild::Prepare(SqlPrepareSyntax::from_parsed(source, layers, syntax, allocation))
        };
        Ok((name, child))
    }
}

#[derive(Debug)]
struct BatchPrepareSource<'input> {
    input: &'input str,
    retained: Option<Arc<SqlPrepareSource>>,
}

impl BatchPrepareSource<'_> {
    fn retain_in(&mut self, memory: &Arc<MemoryBudget>) -> Result<Arc<SqlPrepareSource>> {
        if let Some(source) = &self.retained {
            return Ok(Arc::clone(source));
        }
        let source = SqlPrepareSource::copy_in(self.input, memory)?;
        self.retained = Some(Arc::clone(&source));
        Ok(source)
    }
}

#[derive(Debug)]
pub enum ExecutableSyntax<'input> {
    Sql(DeferredStatementSyntax<'input>),
    Control(ParsedControl<'input>),
    /// The unparsed statement source selected for a frontend response.
    FrontendResponse(&'input str),
}

impl<'input> ExecutableSyntax<'input> {
    pub fn source(&self) -> &'input str {
        match self {
            Self::Sql(syntax) => syntax.source(),
            Self::Control(syntax) => syntax.source(),
            Self::FrontendResponse(source) => source,
        }
    }
}

/// Extended Parse classification retaining the per-command allowance.
#[derive(Debug)]
pub struct ExtendedParse<'input> {
    pub statement: ExtendedStatement<'input>,
    _allocation: Arc<MemoryReservation>,
}

#[derive(Debug)]
pub enum ExtendedStatement<'input> {
    Empty,
    Multiple,
    Ordinary(&'input str),
    Prepare(SqlPrepareSyntax),
}

/// One reusable PREPARE wrapper with its original input and admitted raw child syntax.
#[derive(Clone, Debug)]
pub struct SqlPrepareSyntax {
    input: Arc<SqlPrepareInput>,
    layer: usize,
}

#[derive(Debug)]
struct SqlPrepareInput {
    source: Arc<SqlPrepareSource>,
    layers: Vec<SqlPrepareLayer>,
    leaf: SqlPrepareLeaf,
    _syntax_allocation: Arc<MemoryReservation>,
}

#[derive(Debug)]
struct SqlPrepareSource {
    text: String,
    _allocation: Arc<MemoryReservation>,
}

impl SqlPrepareSource {
    fn copy_in(input: &str, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let allocation = memory.reserve(input.len().checked_add(256).ok_or_else(batch_size)?)?;
        Ok(Arc::new(Self { text: input.to_owned(), _allocation: allocation }))
    }
}

#[derive(Debug)]
struct SqlPrepareLayer {
    name: String,
    span: SourceSpan,
}

#[derive(Debug)]
enum SqlPrepareLeaf {
    Sql(RetainedStatementSyntax),
    Control(RetainedControlSyntax),
}

impl SqlPrepareLeaf {
    fn span(&self) -> SourceSpan {
        match self {
            Self::Sql(syntax) => syntax.span(),
            Self::Control(syntax) => syntax.span(),
        }
    }
}

#[derive(Debug)]
pub enum SqlPrepareChild<'input> {
    Prepare(SqlPrepareSyntax),
    Command { syntax: ExecutableSyntax<'input>, allocation: Arc<MemoryReservation> },
}

impl SqlPrepareSyntax {
    fn from_parsed<'input>(
        source: Arc<SqlPrepareSource>,
        layers: impl IntoIterator<Item = PrepareSyntax<'input>>,
        syntax: ExecutableSyntax<'input>,
        allocation: Arc<MemoryReservation>,
    ) -> Self {
        let leaf = match syntax {
            ExecutableSyntax::Sql(syntax) => SqlPrepareLeaf::Sql(syntax.into_retained()),
            ExecutableSyntax::Control(syntax) => SqlPrepareLeaf::Control(syntax.into_retained()),
            ExecutableSyntax::FrontendResponse(_) => unreachable!("PREPARE body grammar"),
        };
        let end = leaf.span().end;
        let layers = layers
            .into_iter()
            .map(|layer| SqlPrepareLayer { name: layer.name, span: SourceSpan { start: end - layer.source.len(), end } })
            .collect();
        Self { input: Arc::new(SqlPrepareInput { source, layers, leaf, _syntax_allocation: allocation }), layer: 0 }
    }

    pub fn name(&self) -> &str {
        &self.input.layers[self.layer].name
    }

    pub fn source(&self) -> &str {
        let span = self.input.layers[self.layer].span;
        &self.input.source.text[span.start..span.end]
    }

    pub fn child<'input>(&'input self, memory: &'input Arc<MemoryBudget>) -> Result<SqlPrepareChild<'input>> {
        let layer = self.layer + 1;
        if layer < self.input.layers.len() {
            return Ok(SqlPrepareChild::Prepare(Self { input: Arc::clone(&self.input), layer }));
        }
        let span = self.input.leaf.span();
        let allocation = memory.reserve(command_size(span.end - span.start)?)?;
        let input = &self.input.source.text;
        let syntax = match &self.input.leaf {
            SqlPrepareLeaf::Sql(syntax) => ExecutableSyntax::Sql(syntax.with_input(input)),
            SqlPrepareLeaf::Control(syntax) => ExecutableSyntax::Control(syntax.with_input(input, memory)),
        };
        Ok(SqlPrepareChild::Command { syntax, allocation })
    }
}

fn command_size(len: usize) -> Result<usize> {
    len.checked_add(256).ok_or_else(batch_size)
}

fn boundary_lexical_bytes(source: &str) -> Option<usize> {
    source.len().checked_mul(4)?.checked_add(256)
}

/// Lexes the complete input and classifies its nonempty ranges.
pub fn parse_extended_statement<'input>(source: &'input str, memory: &Arc<MemoryBudget>) -> Result<ExtendedParse<'input>> {
    let allocation = memory.reserve(command_size(source.len())?)?;
    let mut budget = ParseBudget::new(Arc::clone(memory));
    let mut tokens = Lexer::new(source)
        .tokenize(&mut budget)
        .map_err(|err| parse_error_to_anomaly(err, source))?;
    if matches!(tokens.last().map(|t| &t.kind), Some(TokenKind::Eof)) {
        tokens.pop();
    }
    let mut ranges = tokens
        .split(|token| token.kind == TokenKind::Punct(Punct::Semi))
        .filter(|range| !range.is_empty());
    let statement = match (ranges.next(), ranges.next()) {
        (None, _) => ExtendedStatement::Empty,
        (_, Some(_)) => ExtendedStatement::Multiple,
        (Some(range), None) => {
            let span = SourceSpan { start: range[0].span.start, end: range[range.len() - 1].span.end };
            let bounded = StatementSource::bounded(source, span);
            let is_prepare = matches!(
                &range[0].kind,
                TokenKind::Word { keyword: Some(kw), .. } if kw.canonical == "PREPARE"
            );
            if !is_prepare {
                ExtendedStatement::Ordinary(bounded.text())
            } else {
                let (layers, command) = parse_batch_statement(source, range, span.end, memory)?;
                let source = SqlPrepareSource::copy_in(source, memory)?;
                ExtendedStatement::Prepare(SqlPrepareSyntax::from_parsed(
                    source,
                    layers,
                    command,
                    Arc::clone(&allocation),
                ))
            }
        }
    };
    Ok(ExtendedParse { statement, _allocation: allocation })
}

/// Parses every statement before returning. Inline XTQL text and option values remain unresolved.
pub fn parse_statement_batch<'input>(source: &'input str, memory: &'input Arc<MemoryBudget>) -> Result<StatementBatch<'input>> {
    parse_statement_batch_with_frontend_response(source, memory, |_| false)
}

/// Validates the full batch lexically before classifying statement ranges.
pub fn parse_statement_batch_with_frontend_response<'input>(
    source: &'input str,
    memory: &'input Arc<MemoryBudget>,
    is_frontend_response: impl Fn(&str) -> bool,
) -> Result<StatementBatch<'input>> {
    let _lexical = memory.reserve(boundary_lexical_bytes(source).ok_or_else(batch_size)?)?;
    let mut budget = ParseBudget::new(Arc::clone(memory));
    let mut tokens = Lexer::new(source)
        .tokenize(&mut budget)
        .map_err(|err| parse_error_to_anomaly(err, source))?;
    if matches!(tokens.last().map(|t| &t.kind), Some(TokenKind::Eof)) {
        tokens.pop();
    }
    let mut end = tokens.len();
    if tokens.last().is_some_and(|token| token.kind == TokenKind::Punct(Punct::Semi)) {
        end -= 1;
    }
    if end == 0 {
        let span = tokens.last().map_or_else(|| Span::empty(0), |token| token.span);
        return Err(sql_error("Expected an SQL statement", source, span));
    }
    let tokens = &tokens[..end];
    let ranges = tokens.split(|token| token.kind == TokenKind::Punct(Punct::Semi));
    let count = ranges.clone().count();
    let bytes = Layout::array::<BatchStatement<'_>>(count).map_err(|_| batch_size())?.size();
    let storage = memory.reserve(bytes.checked_add(256).ok_or_else(batch_size)?)?;
    let mut statements = Vec::new();
    statements.try_reserve_exact(count).map_err(|error| {
        Anomaly::incorrect("rtdb/allocation-failed", error.to_string())
            .with_kind(rtdb_value::error::AnomalyKind::ResourceExhausted)
    })?;
    let mut next = 0;
    for range in ranges {
        let (Some(first), Some(last)) = (range.first(), range.last()) else {
            let span = tokens.get(next).or_else(|| tokens.last()).map_or_else(|| Span::empty(0), |t| t.span);
            return Err(sql_error("Expected an SQL statement between semicolons", source, span));
        };
        let start = first.span.start;
        let end = last.span.end;
        let range_source = &source[start..end];
        let frontend_response = is_frontend_response(range_source);
        let allocation = memory.reserve(end - start)?;
        let (preparations, command) = if frontend_response {
            (Vec::new(), ExecutableSyntax::FrontendResponse(range_source))
        } else {
            parse_batch_statement(source, range, end, memory)?
        };
        statements.push(BatchStatement { preparations, command, allocation });
        next += range.len() + 1;
    }
    Ok(StatementBatch {
        statements: statements.into_iter(),
        prepare_source: BatchPrepareSource { input: source, retained: None },
        _storage: storage,
    })
}

fn batch_size() -> Anomaly {
    Anomaly::incorrect("rtdb.sql/batch-size", "SQL batch exceeds addressable memory")
        .with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded)
}

fn parse_batch_statement<'input>(
    input: &'input str,
    mut tokens: &[Token],
    end: usize,
    memory: &'input Arc<MemoryBudget>,
) -> Result<(Vec<PrepareSyntax<'input>>, ExecutableSyntax<'input>)> {
    let mut preparations = Vec::new();
    while let Some(name) = prepare_name(input, tokens)? {
        let start = tokens[0].span.start;
        preparations.push(PrepareSyntax { name, source: &input[start..end] });
        tokens = &tokens[3..];
    }
    let start = tokens[0].span.start;
    let span = SourceSpan { start, end };
    let source = StatementSource::bounded(input, span);
    let command = match parse_control_tokens(source, tokens, memory)? {
        Some(control) => ExecutableSyntax::Control(control),
        None => ExecutableSyntax::Sql(parse_statement_syntax(source, span, tokens, memory)?),
    };
    Ok((preparations, command))
}

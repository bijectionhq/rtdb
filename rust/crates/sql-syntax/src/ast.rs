//! Exact RTDB-only SQL AST with spans (Pass I §3.1, M1, M3, D3).
//!
//! No variant exists for constructs outside RTDB SQL, so unsupported constructs fail during
//! parsing with [`SyntaxError`](crate::diagnostic::SyntaxError) rather than binder policing.
//! Niladic SQL value functions are a closed [`NiladicFunction`] syntax enum so this crate never
//! depends on `rtdb-lang`.

use crate::diagnostic::Span;

/// A single SQL identifier preserving quoting and source span.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ident {
    pub value: String,
    pub quoted: bool,
    pub span: Span,
}

impl Ident {
    pub fn normalized(&self) -> String {
        if self.quoted {
            self.value.clone()
        } else {
            rtdb_sql_ident::fold_unquoted_ident(&self.value)
        }
    }
}

/// Qualified SQL object name (`table`, `schema.table`, `db.schema.table`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectName {
    pub parts: Vec<Ident>,
    pub span: Span,
}

/// Closed syntax enum for SQL niladic value functions (mapped to builtin ids by the binder).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NiladicFunction {
    CurrentCatalog,
    CurrentDatabase,
    CurrentDate,
    CurrentSchema,
    CurrentTime,
    CurrentTimestamp,
    CurrentUser,
    LocalDate,
    LocalTime,
    LocalTimestamp,
    SessionUser,
    User,
}

/// One top-level RTDB SQL statement.
#[derive(Clone, Debug, PartialEq)]
pub enum Statement {
    Query(Box<Query>),
    Insert(Box<Insert>),
    Update(Box<Update>),
    Delete(Box<Delete>),
    Erase(Box<Erase>),
    Patch(Box<Patch>),
    Assert(Box<Assert>),
    CreateTable(Box<CreateTable>),
    CreateIndex(Box<CreateIndex>),
    DropIndex(Box<DropIndex>),
    Grant(Box<Grant>),
    Revoke(Box<Revoke>),
    AttachDatabase(Box<AttachDatabase>),
    DetachDatabase(Box<DetachDatabase>),
    AlterUser(Box<AlterUser>),
    Control(ControlStatement),
    Explain(Box<ExplainStatement>),
    Copy(Box<CopyStatement>),
}

/// A spanned statement from a SQL script.
#[derive(Clone, Debug, PartialEq)]
pub struct SpannedStatement {
    pub statement: Statement,
    pub span: Span,
}

/// Embedded XTQL text (`XTQL $$...$$`, `XTQL '...'`, or `XTQL($$...$$, ?, $2)`), parsed by `rtdb-xtql`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EmbeddedXtql {
    pub text: String,
    pub literal_span: Span,
    /// Optional explicit SQL parameter argument list `XTQL($$...$$, ?, $2)`.
    /// Each entry is `(Option<1-based $n index>, Span)`.
    pub args: Option<Vec<(Option<usize>, Span)>>,
    pub span: Span,
}

/// `SETTING <key> = <value>, ...` or `SETTING DEFAULT VALID_TIME|SYSTEM_TIME [TO] <spec>` query prefix.
#[derive(Clone, Debug, PartialEq)]
pub enum Setting {
    KeyValue {
        key: Ident,
        value: Expr,
        span: Span,
    },
    DefaultTemporal {
        axis: TemporalAxis,
        spec: TemporalSpec,
        span: Span,
    },
}

/// `EXPLAIN [ ( option, ... ) ] <statement>`.
#[derive(Clone, Debug, PartialEq)]
pub struct ExplainStatement {
    pub analyze: bool,
    pub options: Vec<(Ident, Option<Expr>)>,
    pub statement: Statement,
    pub span: Span,
}

/// `COPY ... FROM STDIN` / `COPY (query) TO STDOUT`.
#[derive(Clone, Debug, PartialEq)]
pub struct CopyStatement {
    pub target: CopyTarget,
    pub direction: CopyDirection,
    pub formats: Vec<String>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub enum CopyTarget {
    Table { name: ObjectName, columns: Vec<Ident> },
    Query { query: Box<Query>, open_paren_end: usize, query_span: Span },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CopyDirection {
    FromStdin,
    ToStdout,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessMode {
    ReadOnly,
    ReadWrite,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitMode {
    Sync,
    Async,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ControlOptionValue {
    Default,
    Expr(Expr),
}

/// Control statements parsed directly under the single [`ParseBudget`](crate::budget::ParseBudget) (Pass I §3.1, M3).
#[derive(Clone, Debug, PartialEq)]
pub enum ControlStatement {
    Begin {
        modes: Vec<TransactionMode>,
        span: Span,
    },
    SetTransaction {
        modes: Vec<TransactionMode>,
        span: Span,
    },
    SetSessionCharacteristics {
        access: Option<AccessMode>,
        span: Span,
    },
    Commit {
        mode: Option<CommitMode>,
        span: Span,
    },
    Rollback {
        span: Span,
    },
    /// `CLOSE ALL`. There is no `DECLARE`, so no single cursor has a name to close.
    CloseAll {
        span: Span,
    },
    /// `UNLISTEN *`. There is no `LISTEN`, so no single channel can be left.
    UnlistenAll {
        span: Span,
    },
    /// `SET CLOCK_TIME = TIMESTAMP '...' | DEFAULT` — its own variant; never starts an implicit tx (M3).
    SetClockTime {
        value: ClockTimeSetting,
        span: Span,
    },
    SetTimeZone {
        local: bool,
        value: TimeZoneSetting,
        span: Span,
    },
    SetAwaitToken {
        value: Expr,
        span: Span,
    },
    SetGeneric {
        local: bool,
        name: ObjectName,
        values: Vec<Expr>,
        is_default: bool,
        span: Span,
    },
    ShowTransactionIsolationLevel {
        span: Span,
    },
    Show {
        name: ObjectName,
        is_time_zone: bool,
        span: Span,
    },
    Reset {
        target: ResetTarget,
        span: Span,
    },
    Discard {
        target: DiscardTarget,
        span: Span,
    },
    Prepare {
        name: Ident,
        statement: Box<Statement>,
        span: Span,
    },
    Execute {
        name: Ident,
        args: Vec<Expr>,
        span: Span,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum ClockTimeSetting {
    Default,
    Expr(Expr),
}

#[derive(Clone, Debug, PartialEq)]
pub enum TimeZoneSetting {
    Default,
    Local,
    Expr(Expr),
}

/// What `RESET` returns to its value of when the session opened; `CLOCK_TIME` is a [`ControlStatement::SetClockTime`].
#[derive(Clone, Debug, PartialEq)]
pub enum ResetTarget {
    All,
    Setting(Ident),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiscardTarget {
    All,
    Plans,
    Sequences,
    Temp,
}

#[derive(Clone, Debug, PartialEq)]
pub enum TransactionMode {
    ReadOnly,
    ReadWrite,
    ReadOnlyWith(Vec<TransactionMode>),
    ReadWriteWith(Vec<TransactionMode>),
    IsolationLevel(IsolationLevel),
    SnapshotTime(ControlOptionValue),
    SnapshotToken(ControlOptionValue),
    ClockTime(ControlOptionValue),
    AwaitToken(ControlOptionValue),
    TimeZone(ControlOptionValue),
    SystemTime(ControlOptionValue),
    Metadata(ControlOptionValue),
    Async(ControlOptionValue),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsolationLevel {
    ReadUncommitted,
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

/// Top-level query expression (`[SETTING ...] [WITH ...] <body> [ORDER BY ...] [LIMIT/OFFSET/FETCH ...]`).
#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub settings: Vec<Setting>,
    pub with: Option<With>,
    pub body: QueryBody,
    pub order_by: Vec<OrderByExpr>,
    pub limit: Option<Expr>,
    pub offset: Option<Expr>,
    pub fetch: Option<Fetch>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct With {
    pub recursive: bool,
    pub ctes: Vec<Cte>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Cte {
    pub alias: Ident,
    pub columns: Vec<Ident>,
    pub materialized: Option<bool>,
    pub query: Box<Query>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Fetch {
    pub count: Option<Expr>,
    pub with_ties: bool,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub enum QueryBody {
    Select(Box<Select>),
    FromPipeline(Box<FromPipeline>),
    Values(Values),
    Records(Vec<Expr>),
    SetOperation {
        op: SetOperator,
        all: bool,
        left: Box<QueryBody>,
        right: Box<QueryBody>,
        span: Span,
    },
    Parenthesized(Box<Query>),
    Xtql(EmbeddedXtql),
}

#[derive(Clone, Debug, PartialEq)]
pub struct FromPipeline {
    pub from: Vec<TableWithJoins>,
    pub tails: Vec<FromPipelineTail>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub enum FromPipelineTail {
    Where(Expr),
    Select(Box<Select>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetOperator {
    Union,
    Intersect,
    Except,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Values {
    pub rows: Vec<ValuesRow>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ValuesRow {
    Tuple { exprs: Vec<Expr>, span: Span },
    Scalar(Expr),
}

impl ValuesRow {
    pub fn exprs(&self) -> &[Expr] {
        match self {
            Self::Tuple { exprs, .. } => exprs,
            Self::Scalar(expr) => std::slice::from_ref(expr),
        }
    }

    pub fn span(&self) -> Span {
        match self {
            Self::Tuple { span, .. } => *span,
            Self::Scalar(expr) => expr.span,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Select {
    pub distinct: bool,
    pub projection: Vec<SelectItem>,
    pub from: Vec<TableWithJoins>,
    pub selection: Option<Expr>,
    pub group_by: Vec<Expr>,
    pub having: Option<Expr>,
    pub named_windows: Vec<NamedWindow>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SelectItem {
    Expr {
        expr: Expr,
        alias: Option<Ident>,
        span: Span,
    },
    Wildcard {
        qualifier: Option<ObjectName>,
        modifiers: WildcardModifiers,
        span: Span,
    },
}

/// `* EXCLUDE (a, b) RENAME (c AS d)` wildcard modifiers (first-class AST, no token pre-pass).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WildcardModifiers {
    pub exclude: Vec<Ident>,
    pub rename: Vec<(ObjectName, Ident)>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TableWithJoins {
    pub relation: TableFactor,
    pub joins: Vec<Join>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub enum TableFactor {
    Table {
        name: ObjectName,
        temporal: Vec<TemporalClause>,
        alias: Option<TableAlias>,
        span: Span,
    },
    Derived {
        lateral: bool,
        subquery: Box<Query>,
        alias: Option<TableAlias>,
        span: Span,
    },
    Unnest {
        expr: Box<Expr>,
        with_ordinality: bool,
        alias: Option<TableAlias>,
        span: Span,
    },
    TableFunction {
        name: ObjectName,
        args: Vec<Expr>,
        with_ordinality: bool,
        alias: Option<TableAlias>,
        span: Span,
    },
    ExpressionDerived {
        expr: Box<Expr>,
        with_ordinality: bool,
        alias: Option<TableAlias>,
        span: Span,
    },
    NestedJoin {
        inner: Box<TableWithJoins>,
        alias: Option<TableAlias>,
        span: Span,
    },
    Xtql {
        xtql: EmbeddedXtql,
        alias: Option<TableAlias>,
        span: Span,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableAlias {
    pub name: Ident,
    pub columns: Vec<Ident>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Join {
    pub kind: JoinKind,
    pub natural: bool,
    pub relation: TableFactor,
    pub constraint: JoinConstraint,
    pub span: Span,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    Cross,
}

#[derive(Clone, Debug, PartialEq)]
pub enum JoinConstraint {
    On(Expr),
    Using(Vec<Ident>),
    None,
}

/// Bitemporal axis keyword in `FOR VALID_TIME ...` / `FOR SYSTEM_TIME ...`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TemporalAxis {
    ValidTime,
    SystemTime,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TemporalClause {
    pub axis: TemporalAxis,
    pub spec: TemporalSpec,
    pub clamp: bool,
    pub portion: bool,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub enum TemporalSpec {
    AsOf(Expr),
    FromTo { from: Expr, to: Option<Expr> },
    Between { start: Expr, end: Expr },
    All,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OrderByExpr {
    pub expr: Expr,
    pub descending: Option<bool>,
    pub nulls_first: Option<bool>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct NamedWindow {
    pub name: Ident,
    pub spec: WindowSpec,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WindowSpec {
    pub base_window: Option<Ident>,
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<OrderByExpr>,
    pub frame: Option<WindowFrame>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WindowFrame {
    pub units: FrameUnits,
    pub start: FrameBound,
    pub end: Option<FrameBound>,
    pub exclusion: Option<FrameExclusion>,
    pub span: Span,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameUnits {
    Rows,
    Range,
    Groups,
}

#[derive(Clone, Debug, PartialEq)]
pub enum FrameBound {
    UnboundedPreceding,
    Preceding(Box<Expr>),
    CurrentRow,
    Following(Box<Expr>),
    UnboundedFollowing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameExclusion {
    CurrentRow,
    Group,
    Ties,
    NoOthers,
}

// ---------------------------------------------------------------------------
// DML statements
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub struct Insert {
    pub table: ObjectName,
    pub columns: Vec<Ident>,
    pub source: InsertSource,
    pub returning: Vec<SelectItem>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub enum InsertSource {
    Query(Box<Query>),
    Records(Vec<Expr>),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Assignment {
    pub column: Ident,
    pub value: Expr,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Update {
    pub table: ObjectName,
    pub temporal: Vec<TemporalClause>,
    pub alias: Option<Ident>,
    pub assignments: Vec<Assignment>,
    pub from: Vec<TableWithJoins>,
    pub selection: Option<Expr>,
    pub returning: Vec<SelectItem>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Delete {
    pub table: ObjectName,
    pub temporal: Vec<TemporalClause>,
    pub alias: Option<Ident>,
    pub selection: Option<Expr>,
    pub returning: Vec<SelectItem>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Erase {
    pub table: ObjectName,
    pub temporal: Vec<TemporalClause>,
    pub alias: Option<Ident>,
    pub selection: Option<Expr>,
    pub returning: Vec<SelectItem>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Patch {
    pub table: ObjectName,
    pub temporal: Vec<TemporalClause>,
    pub columns: Vec<Ident>,
    pub source: InsertSource,
    pub returning: Vec<SelectItem>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Assert {
    pub expr: Expr,
    pub message: Option<String>,
    pub span: Span,
}

// ---------------------------------------------------------------------------
// DDL statements (including generic CREATE/DROP [<kind>] INDEX ... WITH (...))
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub struct ColumnDef {
    pub name: Ident,
    pub data_type: Option<DataType>,
    pub primary_key: bool,
    pub nullable: Option<bool>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CreateTable {
    pub or_alter: bool,
    pub if_not_exists: bool,
    pub name: ObjectName,
    pub columns: Vec<ColumnDef>,
    pub placement: Option<PlacementSpec>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlacementSpec {
    PlaceBy { column: Ident },
    Group { name: Ident, column: Ident },
}

/// Generic `CREATE [<kind>] INDEX [IF NOT EXISTS] name ON table (cols) [PARTITION BY (...)] [WITH (k = lit, ...)]` (Pass I D3).
/// The parser rejects duplicate option keys in `WITH (...)`.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateIndex {
    pub kind: Option<Ident>,
    pub if_not_exists: bool,
    pub name: Ident,
    pub table: ObjectName,
    pub columns: Vec<Expr>,
    pub partition_by: Vec<Ident>,
    pub options: Vec<(Ident, Literal)>,
    pub prepare: Option<PrepareIndexLease>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PrepareIndexLease {
    pub owner: String,
    pub expires_at_micros: i64,
}

/// Generic `DROP [<kind>] INDEX [IF EXISTS] name [ON table]` (Pass I D3).
#[derive(Clone, Debug, PartialEq)]
pub struct DropIndex {
    pub kind: Option<Ident>,
    pub if_exists: bool,
    pub name: Ident,
    pub table: Option<ObjectName>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Grant {
    pub privileges: Vec<Ident>,
    pub target: Option<ObjectName>,
    pub grantee: Ident,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Revoke {
    pub privileges: Vec<Ident>,
    pub target: Option<ObjectName>,
    pub grantee: Ident,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AttachDatabase {
    pub name: Ident,
    pub options: Vec<(Ident, Literal)>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DetachDatabase {
    pub name: Ident,
    pub span: Span,
}

/// `ALTER USER .. WITH PASSWORD`, which no session carries out. It leaves the password out, because a refusal prints the
/// statement.
#[derive(Clone, Debug, PartialEq)]
pub struct AlterUser {
    pub user: Ident,
    pub span: Span,
}

// ---------------------------------------------------------------------------
// Expressions & data types
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub enum Literal {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    TypedString { data_type: DataType, value: String, value_span: Span },
    Interval {
        value: String,
        value_span: Span,
        negative: bool,
        leading: Option<DateTimeField>,
        leading_precision: Option<u64>,
        trailing: Option<DateTimeField>,
        fractional_precision: Option<u64>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DateTimeField {
    Millennium,
    Century,
    Decade,
    Year,
    Quarter,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
    Dow,
    Isodow,
    Doy,
    Epoch,
    Timezone,
    TimezoneHour,
    TimezoneMinute,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataType {
    Bool,
    SmallInt,
    Int,
    BigInt,
    Real,
    Float(Option<u64>),
    Double,
    Decimal { precision: Option<u64>, scale: Option<i64> },
    Text,
    Varchar,
    Char,
    BpChar,
    Name,
    Bytea,
    Date,
    Time { precision: Option<u64>, with_time_zone: bool },
    Timestamp { precision: Option<u64>, with_time_zone: bool, is_timestamptz: bool },
    Interval {
        leading: Option<DateTimeField>,
        trailing: Option<DateTimeField>,
        precision: Option<u64>,
    },
    Duration(Option<u64>),
    Uuid,
    Uri,
    Keyword,
    Oid,
    RegClass,
    RegProc,
    TstzRange,
    Array(Box<DataType>),
    Custom(ObjectName),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UnaryOp {
    Plus,
    Minus,
    Not,
    BitNot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
    BitAnd,
    BitOr,
    BitXor,
    ShiftLeft,
    ShiftRight,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    And,
    Or,
    RegexMatch,
    RegexIMatch,
    RegexNotMatch,
    RegexNotIMatch,
    JsonArrow,
    JsonArrowText,
    JsonPath,
    JsonPathText,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IsTest {
    Null,
    NotNull,
    True,
    NotTrue,
    False,
    NotFalse,
    Unknown,
    NotUnknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TrimSide {
    Leading,
    Trailing,
    Both,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PeriodPredicateKind {
    Contains,
    Equals,
    Overlaps,
    StrictlyContains,
    StrictlyOverlaps,
    Precedes,
    StrictlyPrecedes,
    ImmediatelyPrecedes,
    Succeeds,
    StrictlySucceeds,
    ImmediatelySucceeds,
    Lags,
    StrictlyLags,
    ImmediatelyLags,
    Leads,
    StrictlyLeads,
    ImmediatelyLeads,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NullTreatment {
    Ignore,
    Respect,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Expr {
    pub kind: ExprKind,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ExprKind {
    Literal(Literal),
    BinaryString {
        prefix: String,
        hex: String,
    },
    Nested(Box<Expr>),
    Ident(Ident),
    CompoundIdent(Vec<Ident>),
    Parameter { index: Option<usize> },
    Niladic(NiladicFunction),
    Unary {
        op: UnaryOp,
        expr: Box<Expr>,
    },
    Binary {
        op: BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    Quantified {
        left: Box<Expr>,
        op: BinaryOp,
        all: bool,
        right: Box<Expr>,
    },
    IsTest {
        expr: Box<Expr>,
        test: IsTest,
    },
    IsDistinctFrom {
        left: Box<Expr>,
        right: Box<Expr>,
        negated: bool,
    },
    Between {
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
        negated: bool,
        symmetric: bool,
    },
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
    },
    InSubquery {
        expr: Box<Expr>,
        subquery: Box<Query>,
        negated: bool,
    },
    Like {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        escape: Option<Box<Expr>>,
        case_insensitive: bool,
        negated: bool,
    },
    LikeRegex {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        flag: Option<Box<Expr>>,
        negated: bool,
    },
    PeriodPredicate {
        left: Box<Expr>,
        kind: PeriodPredicateKind,
        right: Box<Expr>,
    },
    Cast {
        expr: Box<Expr>,
        data_type: DataType,
    },
    AtTimeZone {
        expr: Box<Expr>,
        zone: Box<Expr>,
    },
    Case {
        operand: Option<Box<Expr>>,
        branches: Vec<(Expr, Expr)>,
        otherwise: Option<Box<Expr>>,
    },
    Call {
        name: ObjectName,
        /// `Some(true)` = `DISTINCT`, `Some(false)` = `ALL`, `None` = omitted.
        distinct: Option<bool>,
        args: Vec<CallArg>,
        units: Option<Ident>,
        order_by: Vec<OrderByExpr>,
        within_group: Vec<OrderByExpr>,
        filter: Option<Box<Expr>>,
        null_treatment: Option<NullTreatment>,
        over: Option<WindowRef>,
    },
    Extract {
        field: DateTimeField,
        expr: Box<Expr>,
    },
    Position {
        needle: Box<Expr>,
        haystack: Box<Expr>,
        units: Option<Ident>,
    },
    Substring {
        expr: Box<Expr>,
        from: Option<Box<Expr>>,
        length: Option<Box<Expr>>,
        units: Option<Ident>,
    },
    Overlay {
        expr: Box<Expr>,
        placing: Box<Expr>,
        from: Box<Expr>,
        length: Option<Box<Expr>>,
        units: Option<Ident>,
    },
    Trim {
        side: TrimSide,
        chars: Option<Box<Expr>>,
        expr: Box<Expr>,
    },
    Subscript {
        expr: Box<Expr>,
        index: Box<Expr>,
    },
    FieldAccess {
        expr: Box<Expr>,
        field: Ident,
    },
    Array(Vec<Expr>),
    ArraySubquery(Box<Query>),
    Record(Vec<(Ident, Expr)>),
    Tuple(Vec<Expr>),
    Subquery(Box<Query>),
    Exists {
        subquery: Box<Query>,
        negated: bool,
    },
    NestOne(Box<Query>),
    NestMany(Box<Query>),
    Period {
        from: Box<Expr>,
        to: Box<Expr>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum CallArg {
    Expr(Expr),
    Wildcard,
}

#[derive(Clone, Debug, PartialEq)]
pub enum WindowRef {
    Named(Ident),
    Inline(WindowSpec),
}

//! Two-level query/evaluation environment (`SessionEnv`, `StatementEnv`), floored/pinned statement instant
//! (`StatementInstant`), and environment-free constant folding (`ImmutableExpr`) (Pass G item 5, X1f/X1f').

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use rtdb_budget::{allocation::AllocationScope, memory::MemoryBudget};
use rtdb_effects::{Entropy, Monotonic, WallTime};
use rtdb_java_date::{CaseLanguage, DateDisplay, DateEnvironment, DateEnvironmentInput, DatePattern, LegacyTimeZone};
use rtdb_plan::{BuiltinFunction, Expr, Schema};
use rtdb_value::{
    error::{Anomaly, Result},
    instant_text::Instant,
    timestamp::Timestamp,
    value::Value,
    zone::ZoneId,
};

const INSTANT_PATTERN: &str = "yyyy-MM-dd'T'HH:mm:ss.SSS-00:00";

/// The single instant a statement (read or resolved write) sees, fixed at statement start.
///
/// - An observed instant is `max(wall, cut_floor)`, where `cut_floor` is the latest system time of the cut the
///   statement reads at (`None` at genesis contributes no floor). An observed instant below its cut is unrepresentable.
/// - A pinned instant (`SET CLOCK_TIME`) is used as given and never floored (X1f'); its constructor takes no cut.
///
/// `StatementInstant` is a value, not a decision kind; nothing converts it into `Witnessed`, `SystemTime`, or `Tick`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StatementInstant {
    instant: Instant,
    pinned: bool,
}

impl StatementInstant {
    /// Builds an observed statement instant from one `WallTime` reading and the read cut's system time.
    /// Guarantees `out.as_instant() >= cut` whenever `cut_floor` is `Some(cut)`.
    pub fn observed(wall: WallTime, cut_floor: Option<Timestamp>) -> Self {
        Self::observed_instant(wall.to_query_instant(), cut_floor)
    }

    /// Builds an observed statement instant from a wall `Instant` and an optional cut floor `Instant`.
    /// Guarantees `out.as_instant() >= floor` whenever `cut_floor` is `Some(floor)`.
    pub fn observed_instant(wall: Instant, cut_floor: Option<Timestamp>) -> Self {
        let instant = match cut_floor {
            Some(cut) => wall.max(Instant::from(cut)),
            None => wall,
        };
        Self {
            instant,
            pinned: false,
        }
    }

    /// Builds a pinned statement instant (`SET CLOCK_TIME`), used as given and never floored by any cut.
    pub const fn pinned(instant: Instant) -> Self {
        Self {
            instant,
            pinned: true,
        }
    }

    pub const fn as_instant(self) -> Instant {
        self.instant
    }

    pub const fn is_pinned(self) -> bool {
        self.pinned
    }
}

/// Declared locale and case rules carried in [`SessionEnv`]; never read from the host OS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeclaredLocale {
    pub language: String,
    pub region: String,
    pub script: String,
    pub variant: String,
    pub case_language: CaseLanguage,
}

impl DeclaredLocale {
    pub fn root() -> Self {
        Self {
            language: "en".into(),
            region: "US".into(),
            script: String::new(),
            variant: String::new(),
            case_language: CaseLanguage::Root,
        }
    }

    pub fn new(language: impl Into<String>, region: impl Into<String>) -> Self {
        let language = language.into();
        let case_language = CaseLanguage::of(&language);
        Self {
            language,
            region: region.into(),
            script: String::new(),
            variant: String::new(),
            case_language,
        }
    }
}

impl Default for DeclaredLocale {
    fn default() -> Self {
        Self::root()
    }
}

/// Server identity strings supplied by the wire front end; keeps protocol/brand literals out of `rtdb-expr`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerIdentity {
    pub version: String,
    pub version_num: String,
    pub engine_version: String,
}

/// Legacy date display and printable pattern derived once per [`SessionEnv`] generation and charged to the
/// session's memory budget.
pub struct DerivedDateFormats {
    display: DateDisplay,
    printed: Mutex<DatePattern>,
}

impl DerivedDateFormats {
    pub fn build(timezone: &ZoneId, locale: &DeclaredLocale, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let tz_name = timezone.to_string();
        let legacy_zone = LegacyTimeZone::parse(&tz_name).unwrap_or_else(|_| LegacyTimeZone::gmt());
        let display = DateDisplay::from_zone(legacy_zone, 0, memory)?;
        let input = DateEnvironmentInput {
            language: locale.language.clone(),
            script: locale.script.clone(),
            region: locale.region.clone(),
            variant: locale.variant.clone(),
            unicode: BTreeMap::new(),
            timezone: tz_name,
            initialized_at: 0,
            observed_at: 0,
            constructed_at: 0,
        };
        let environment = DateEnvironment::from_inputs(input, memory)?;
        let printed = DatePattern::compile(INSTANT_PATTERN, environment, true)?;
        Ok(Self {
            display,
            printed: Mutex::new(printed),
        })
    }

    pub fn format_plain(&self, millis: i64, scope: &AllocationScope) -> Result<String> {
        scope.reserve(self.display.maximum_output_bytes())?;
        self.display.format(millis)
    }

    pub fn format_readable(&self, millis: i64, scope: &AllocationScope) -> Result<String> {
        let mut pattern = self.printed.lock().map_err(|_| {
            Anomaly::fault(
                "xtdb.expression/transit-date-text",
                "The session Date formatter lock was poisoned",
            )
        })?;
        let bound = pattern.maximum_output_bytes();
        scope.reserve(
            bound
                .checked_mul(2)
                .and_then(|bytes| bytes.checked_add(128))
                .ok_or_else(crate::numeric::overflow)?,
        )?;
        let value = pattern.format(millis)?;
        let mut text = String::with_capacity(8 + value.len());
        text.push_str("#inst \"");
        text.push_str(&value);
        text.push('"');
        Ok(text)
    }
}

/// Immutable per-session evaluation environment held behind an `Arc` and replaced whole on `SET`.
/// All fields are typed; there is no general settings map and no host OS lookup.
pub struct SessionEnv {
    timezone: ZoneId,
    locale: DeclaredLocale,
    principal: String,
    database: String,
    search_path: Vec<String>,
    server_identity: ServerIdentity,
    date_formats: DerivedDateFormats,
}

impl SessionEnv {
    pub fn new(
        timezone: ZoneId,
        locale: DeclaredLocale,
        principal: impl Into<String>,
        database: impl Into<String>,
        search_path: Vec<String>,
        server_identity: ServerIdentity,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let date_formats = DerivedDateFormats::build(&timezone, &locale, memory)?;
        Ok(Arc::new(Self {
            timezone,
            locale,
            principal: principal.into(),
            database: database.into(),
            search_path,
            server_identity,
            date_formats,
        }))
    }

    pub fn with_timezone(&self, timezone: ZoneId, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::new(
            timezone,
            self.locale.clone(),
            self.principal.clone(),
            self.database.clone(),
            self.search_path.clone(),
            self.server_identity.clone(),
            memory,
        )
    }

    pub fn timezone(&self) -> &ZoneId {
        &self.timezone
    }

    pub fn locale(&self) -> &DeclaredLocale {
        &self.locale
    }

    pub fn principal(&self) -> &str {
        &self.principal
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn search_path(&self) -> &[String] {
        &self.search_path
    }

    pub fn current_schema(&self) -> &str {
        self.search_path.first().map_or("public", String::as_str)
    }

    pub fn server_identity(&self) -> &ServerIdentity {
        &self.server_identity
    }

    pub fn date_formats(&self) -> &DerivedDateFormats {
        &self.date_formats
    }
}

/// Per-statement evaluation environment borrowing one immutable [`SessionEnv`] generation and adding the
/// statement's fixed [`StatementInstant`], required budget [`AllocationScope`], narrow expression effects, and span.
pub struct StatementEnv<'a> {
    session: &'a SessionEnv,
    instant: StatementInstant,
    scope: &'a AllocationScope,
    entropy: &'a dyn Entropy,
    monotonic: &'a dyn Monotonic,
    span: Option<&'a str>,
}

impl<'a> StatementEnv<'a> {
    pub fn new(
        session: &'a SessionEnv,
        instant: StatementInstant,
        scope: &'a AllocationScope,
        entropy: &'a dyn Entropy,
        monotonic: &'a dyn Monotonic,
    ) -> Self {
        Self {
            session,
            instant,
            scope,
            entropy,
            monotonic,
            span: None,
        }
    }

    pub fn with_span(mut self, span: &'a str) -> Self {
        self.span = Some(span);
        self
    }

    pub fn session(&self) -> &'a SessionEnv {
        self.session
    }

    pub fn instant(&self) -> StatementInstant {
        self.instant
    }

    pub fn scope(&self) -> &'a AllocationScope {
        self.scope
    }

    pub fn entropy(&self) -> &'a dyn Entropy {
        self.entropy
    }

    pub fn monotonic(&self) -> &'a dyn Monotonic {
        self.monotonic
    }

    pub fn span(&self) -> Option<&'a str> {
        self.span
    }
}

/// An expression proven bind-time `Immutable`, evaluable for constant folding against only a budget scope without
/// reading any session or statement environment.
#[derive(Clone, Debug)]
pub struct ImmutableExpr {
    expr: Expr,
}

impl ImmutableExpr {
    /// Wraps `expr` only if it contains no column references, parameters, or environment/time/volatile operations.
    pub fn try_new(expr: Expr) -> Option<Self> {
        is_immutable(&expr).then_some(Self { expr })
    }

    pub fn expr(&self) -> &Expr {
        &self.expr
    }

    pub fn evaluate(&self, scope: &AllocationScope) -> Result<Value> {
        let context = crate::EvalContext {
            parameters: crate::Parameters::Values(&[]),
            parameter_types: None,
            current_time: Instant::default(),
            timezone: "UTC",
            outer_rows: &[],
            snapshot_token: None,
            allocation: Some(scope),
            catalog: None,
        };
        let empty = Schema::new(Vec::new())?;
        crate::evaluate(&self.expr, &empty, &[], &context)
    }
}

fn is_immutable(expr: &Expr) -> bool {
    if expr.is_volatile() || expr.requires_current_time() {
        return false;
    }
    match expr {
        Expr::Literal(_) | Expr::DurationLiteral(_) => true,
        Expr::Column { .. } | Expr::Parameter { .. } | Expr::Correlated { .. } | Expr::RowCopy(_) => false,
        Expr::Unary { expr, .. } | Expr::Field { expr, .. } => is_immutable(expr),
        Expr::Binary { left, right, .. } => is_immutable(left) && is_immutable(right),
        Expr::Subscript { expr, index, .. } => is_immutable(expr) && is_immutable(index),
        Expr::Cast { expr, target } => !target.requires_current_time(&expr.data_type()) && is_immutable(expr),
        Expr::Call { name, args, .. } => {
            let env_dependent = matches!(
                name.builtin(),
                Some(
                    BuiltinFunction::CurrentTimestamp
                        | BuiltinFunction::CurrentDate
                        | BuiltinFunction::CurrentTime
                        | BuiltinFunction::CurrentTimezone
                        | BuiltinFunction::LocalDate
                        | BuiltinFunction::LocalTimestamp
                        | BuiltinFunction::LocalTime
                        | BuiltinFunction::CurrentUser
                        | BuiltinFunction::CurrentDatabase
                        | BuiltinFunction::CurrentSchema
                        | BuiltinFunction::CurrentSchemas
                        | BuiltinFunction::CurrentSetting
                        | BuiltinFunction::Version
                        | BuiltinFunction::XtVersion
                        | BuiltinFunction::Random
                        | BuiltinFunction::GenRandomUuid
                        | BuiltinFunction::Sleep
                        | BuiltinFunction::Lower
                        | BuiltinFunction::Upper
                        | BuiltinFunction::Ilike
                        | BuiltinFunction::SnapshotToken
                )
            );
            !env_dependent && args.iter().all(is_immutable)
        }
        Expr::RegexReplace { source, .. } => is_immutable(source),
        Expr::Case { branches, otherwise } => {
            branches.iter().all(|(w, t)| is_immutable(w) && is_immutable(t)) && is_immutable(otherwise)
        }
        Expr::SimpleCase {
            operand,
            branches,
            otherwise,
        } => {
            is_immutable(operand)
                && branches.iter().all(|(w, t)| is_immutable(w) && is_immutable(t))
                && is_immutable(otherwise)
        }
        Expr::Between {
            operand,
            low,
            high,
            ..
        } => is_immutable(operand) && is_immutable(low) && is_immutable(high),
        Expr::Coalesce(exprs) | Expr::List(exprs) => exprs.iter().all(is_immutable),
        Expr::Struct(fields) => fields.iter().all(|(_, value)| is_immutable(value)),
        Expr::In { expr, values, .. } => is_immutable(expr) && values.iter().all(is_immutable),
        Expr::Like {
            expr,
            pattern,
            case_insensitive,
            ..
        } => !case_insensitive && is_immutable(expr) && is_immutable(pattern),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_plan::FunctionId;

    #[test]
    fn observed_statement_instant_floors_to_cut_and_genesis_has_no_floor() {
        let wall = WallTime::from_micros(100);
        let at_genesis = StatementInstant::observed(wall, None);
        assert!(!at_genesis.is_pinned());
        assert_eq!(at_genesis.as_instant(), wall.to_query_instant());

        let floored = StatementInstant::observed(wall, Some(Timestamp(500)));
        assert!(!floored.is_pinned());
        assert_eq!(floored.as_instant(), Instant::from(Timestamp(500)));

        let ahead = StatementInstant::observed(WallTime::from_micros(900), Some(Timestamp(500)));
        assert_eq!(ahead.as_instant(), Instant::from(Timestamp(900)));
    }

    #[test]
    fn pinned_statement_instant_is_never_floored() {
        let chosen = Instant::from(Timestamp(10));
        let pinned = StatementInstant::pinned(chosen);
        assert!(pinned.is_pinned());
        assert_eq!(pinned.as_instant(), chosen);
    }

    #[test]
    fn session_env_builds_derived_date_formats_and_replaces_whole_on_timezone_change() {
        let memory = MemoryBudget::new(16 << 20);
        let scope = AllocationScope::new(&memory).unwrap();
        let identity = ServerIdentity {
            version: "RTDB 1".into(),
            version_num: "160000".into(),
            engine_version: "0.1.0".into(),
        };
        let env = SessionEnv::new(
            ZoneId::parse("UTC").unwrap(),
            DeclaredLocale::root(),
            "alice",
            "app",
            vec!["public".into()],
            identity,
            &memory,
        )
        .unwrap();
        assert_eq!(env.principal(), "alice");
        assert_eq!(env.database(), "app");
        assert_eq!(env.current_schema(), "public");
        assert_eq!(env.date_formats().format_plain(0, &scope).unwrap(), "Thu Jan 01 00:00:00 UTC 1970");
        assert!(env.date_formats().format_readable(0, &scope).unwrap().starts_with("#inst \"1970-01-01T00:00:00.000"));

        let paris = env.with_timezone(ZoneId::parse("Europe/Paris").unwrap(), &memory).unwrap();
        assert_eq!(paris.timezone().to_string(), "Europe/Paris");
        assert_eq!(env.timezone().to_string(), "UTC");

        let det = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let stmt = StatementEnv::new(
            &paris,
            StatementInstant::observed(effects.wall().now(), None),
            &scope,
            effects.entropy().as_ref(),
            effects.monotonic().as_ref(),
        )
        .with_span("select");
        assert_eq!(stmt.session().database(), "app");
        assert_eq!(stmt.span(), Some("select"));
    }

    #[test]
    fn immutable_expr_rejects_time_session_and_volatile_functions() {
        let lit = Expr::Literal(Value::I64(7));
        let imm = ImmutableExpr::try_new(lit).expect("literal is immutable");
        let memory = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&memory).unwrap();
        assert_eq!(imm.evaluate(&scope).unwrap(), Value::I64(7));

        let volatile = Expr::Call {
            name: FunctionId::from(BuiltinFunction::Random),
            args: Vec::new(),
            return_type: rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::F64),
        };
        assert!(ImmutableExpr::try_new(volatile).is_none());

        let current_ts = Expr::Call {
            name: FunctionId::from(BuiltinFunction::CurrentTimestamp),
            args: Vec::new(),
            return_type: rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::TimestampTz {
                unit: rtdb_value::logical::TimeUnit::Microsecond,
                timezone: "UTC".into(),
            }),
        };
        assert!(ImmutableExpr::try_new(current_ts).is_none());
    }
}

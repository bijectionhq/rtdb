//! A control statement that sets something from an expression: what it asks, what the expression gives, and what then changes.
//!
//! The evaluation only reads the session, so an expression that fails or is cancelled leaves it as it was.

use super::*;

/// Which statement declares the characteristics of a transaction.
#[derive(Clone, Copy)]
pub(super) enum Declared { Begin, SetTransaction }

/// What a statement sets, by the expression that says to what.
#[derive(Clone, Copy)]
pub(super) enum Asked<'s> {
    TimeZone(&'s Expr),
    Clock(&'s ControlValue),
    AwaitToken(&'s Expr),
    Parameter { name: &'s str, value: &'s Expr },
}

impl<'s> Asked<'s> {
    fn expression(self) -> Option<&'s Expr> {
        match self {
            Self::TimeZone(expression) | Self::AwaitToken(expression) | Self::Parameter { value: expression, .. } => Some(expression),
            Self::Clock(ControlValue::Expression(expression)) => Some(expression),
            Self::Clock(ControlValue::Default | ControlValue::TimestampLiteral(_)) => None,
        }
    }
}

/// What the expression of an [`Asked`] gave.
enum Given<'s> {
    TimeZone(Option<String>),
    Clock(Option<rtdb_value::instant_text::Instant>),
    AwaitToken(Option<String>),
    Parameter { name: &'s str, value: Option<String> },
}

impl Session {
    pub(super) async fn set_control(
        &mut self, asked: Asked<'_>, arguments: Parameters<'_>, allocation: Arc<EvaluationScope>, cancellation: &CancellationToken,
    ) -> Result<ControlResult> {
        let context = self.control_catalog(asked.expression().into_iter().collect(), arguments, cancellation).await?;
        let catalog = context.as_ref().map(|context| &context.catalog as &dyn PgCatalogLookup);
        let given = self.evaluate_control(asked, arguments, &allocation, catalog).await?;
        self.install_control(given, allocation)
    }

    pub(super) async fn declare_transaction(
        &mut self, options: &TransactionOptions, declared: Declared, arguments: Parameters<'_>, allocation: Arc<EvaluationScope>,
        cancellation: &CancellationToken,
    ) -> Result<ControlResult> {
        let context = self.control_catalog(options.expressions(), arguments, cancellation).await?;
        let catalog = context.as_ref().map(|context| &context.catalog as &dyn PgCatalogLookup);
        match declared {
            Declared::Begin => {
                self.state.check_begin()?;
                let settings = self.evaluate_options(options, arguments, &allocation, catalog).await?;
                self.state.begin_with(settings)?;
                Ok(command("BEGIN", allocation))
            }
            Declared::SetTransaction => {
                let settings = self.evaluate_options(options, arguments, &allocation, catalog).await?;
                self.state.set_transaction(settings)?;
                Ok(command("SET TRANSACTION", allocation))
            }
        }
    }

    /// The catalog that the expressions read. Most read none, and then no read is opened.
    async fn control_catalog(
        &self, expressions: Vec<&Expr>, arguments: Parameters<'_>, cancellation: &CancellationToken,
    ) -> Result<Option<Arc<QueryContext>>> {
        if !expressions.into_iter().any(|expression| control_requires_catalog(expression, arguments)) { return Ok(None); }
        let basis = self.state.inspection_basis()?;
        self.state.service.inspection_context(self.state.database(), &basis, self.state.application_name(), cancellation).await.map(Some)
    }

    async fn evaluate_control<'s>(
        &self, asked: Asked<'s>, arguments: Parameters<'_>, allocation: &EvaluationScope, catalog: Option<&dyn PgCatalogLookup>,
    ) -> Result<Given<'s>> {
        let entropy = self.state.service.entropy();
        let sets_zone = matches!(asked, Asked::TimeZone(_) | Asked::Parameter { name: "timezone", .. });
        let session_env = control_session_env(self.state.effective_timezone(), sets_zone, self.state.database(), self.state.asker())?;
        let eval = self.control_context(&session_env, arguments, allocation, entropy.as_deref(), catalog);
        Ok(match asked {
            Asked::TimeZone(expression) => Given::TimeZone(control_string(expression, &eval, "TIME ZONE").await?),
            Asked::Clock(value) => Given::Clock(clock_update(Some(value), &eval).await?.apply(&None)),
            Asked::AwaitToken(expression) => Given::AwaitToken(control_string(expression, &eval, "AWAIT_TOKEN").await?),
            Asked::Parameter { name, value } => Given::Parameter { name, value: session_parameter_text(value, &eval, allocation).await? },
        })
    }

    async fn evaluate_options(
        &self, options: &TransactionOptions, arguments: Parameters<'_>, allocation: &EvaluationScope, catalog: Option<&dyn PgCatalogLookup>,
    ) -> Result<TransactionSettings> {
        let entropy = self.state.service.entropy();
        evaluate_transaction_settings(
            options, arguments, self.state.effective_timezone(), self.state.session_timezone(), self.state.database(), self.state.asker(),
            self.state.service.query_instant(), entropy.as_deref(), self.state.service.memory(), allocation, catalog,
        ).await
    }

    fn install_control(&mut self, given: Given<'_>, allocation: Arc<EvaluationScope>) -> Result<ControlResult> {
        match given {
            Given::TimeZone(zone) => self.set_control_timezone(zone, "SET TIME ZONE", allocation),
            Given::Clock(instant) => { self.state.set_clock_time(instant)?; Ok(command("SET CLOCK_TIME", allocation)) }
            Given::AwaitToken(token) => { self.state.set_await_token(token)?; Ok(command("SET AWAIT_TOKEN", allocation)) }
            Given::Parameter { name: "timezone", value } => self.set_control_timezone(value, "SET", allocation),
            Given::Parameter { name, value } => {
                allocation.reserve(name.len().checked_mul(4).ok_or_else(|| invalid("SET name allocation overflow"))?)?;
                self.state.set_parameter(name, value.clone())?;
                let told = value.map(|value| (name.to_owned(), self.state.settings().told(name, value)));
                Ok(ControlResult::Command { tag: "SET".into(), transaction: None, parameter_status: told, allocation })
            }
        }
    }

    fn set_control_timezone(&mut self, timezone: Option<String>, tag: &str, allocation: Arc<EvaluationScope>) -> Result<ControlResult> {
        let timezone = timezone.ok_or_else(|| invalid("TIME ZONE requires a string"))?;
        let timezone = rtdb_lang::normalize_timezone(&timezone)?;
        allocation.reserve(timezone.len())?;
        self.state.set_timezone(timezone.clone())?;
        Ok(ControlResult::Command { tag: tag.into(), transaction: None, parameter_status: Some(("TimeZone".into(), timezone)), allocation })
    }
}

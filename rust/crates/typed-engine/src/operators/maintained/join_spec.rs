use rtdb_typed_model::{
    model::Value,
    query::{
        equijoin::{row_key, JoinKey, JoinedRow, KeyEquality, Mode}, join_chain::TupleColumn,
        tuple_expr::{ScalarError, ScalarExpr}, tuple_predicate::TuplePredicate,
    },
};

use rtdb_typed_model::maintained::{shown::Shown, Refusal};

pub(super) static NULL: Value = Value::Null;

/// Whether join keys use standard SQL null non-matching or null-safe equality.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JoinKeyMode {
    /// Any null or absent key component matches nothing.
    #[default]
    Standard,
    /// Null matches null across present rows (`IS NOT DISTINCT FROM`).
    /// When `JoinStepSpec::require_present` names an unmatched outer-joined
    /// relation slot, that tuple still produces `None` and never matches.
    NullSafe,
}

impl From<JoinKeyMode> for KeyEquality {
    fn from(mode: JoinKeyMode) -> Self {
        match mode {
            JoinKeyMode::Standard => Self::Standard,
            JoinKeyMode::NullSafe => Self::Exact,
        }
    }
}

/// One equality key pair connecting a left scalar expression over earlier
/// relations (`0..=step_idx`) to a right scalar expression over the newly
/// joined relation (`step_idx + 1`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinKeyPair {
    /// Expression evaluated over earlier relations (`0` is base; `n` is introduced by step `n - 1`).
    pub left: ScalarExpr<TupleColumn>,
    /// Expression evaluated over the newly joined right relation (`step_idx + 1`).
    pub right: ScalarExpr<String>,
}

impl JoinKeyPair {
    /// Shorthand for a plain column equality pair `left_relation.left_field = right.right_field`.
    pub fn column(
        left_relation: usize,
        left_field: impl Into<String>,
        right_field: impl Into<String>,
    ) -> Self {
        Self {
            left: ScalarExpr::Column(TupleColumn {
                relation: left_relation,
                field: left_field.into(),
            }),
            right: ScalarExpr::Column(right_field.into()),
        }
    }

    /// General equality key pair `left_expr = right_expr`.
    pub fn expr(left: ScalarExpr<TupleColumn>, right: ScalarExpr<String>) -> Self {
        Self { left, right }
    }

    /// Plain right column name when `right` is a direct column reference.
    pub fn right_column(&self) -> Option<&str> {
        match &self.right {
            ScalarExpr::Column(field) => Some(field.as_str()),
            _ => None,
        }
    }
}

/// One relationship step in a maintained join tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinStepSpec {
    pub mode: Mode,
    pub keys: Vec<JoinKeyPair>,
    pub key_mode: JoinKeyMode,
    /// Optional earlier relation ordinal that MUST be present (matched, not
    /// outer-padded `None`) for this step to probe a key. Required when
    /// flattening `a LEFT JOIN (b LEFT JOIN_exact c)` so an absent `b`
    /// produces `None` instead of fabricating a null-safe match.
    pub require_present: Option<usize>,
    /// Optional cross-side match predicate tested on `(left_tuple, candidate_right)`
    /// BEFORE deciding `Inner`/`Left`/`Semi`/`Anti` matching. May reference the
    /// candidate right relation (`step_idx + 1`) even for `Semi` and `Anti` joins.
    pub on_predicate: Option<TuplePredicate<TupleColumn>>,
    /// Bounded non-equi join (`keys` must be empty). Every present left tuple
    /// probes every right row under `on_predicate` (or cross product if `None`).
    pub non_equi: bool,
}

impl JoinStepSpec {
    /// The key of a row on the side that `eval` reads, by the rule of a fresh read ([`row_key`]). All rows of a join without
    /// an equality have one key.
    pub fn key_of_row(&self, eval: impl Fn(&JoinKeyPair) -> Result<Value, ScalarError>) -> Result<Option<JoinKey>, Refusal> {
        let parts = if self.non_equi { vec![Ok(Value::Bool(true))] } else { self.keys.iter().map(eval).collect() };
        row_key(parts, self.key_mode.into()).map_err(scalar_error_to_refusal)
    }
}

pub(super) fn scalar_error_to_refusal(error: ScalarError) -> Refusal {
    match error {
        ScalarError::OutOfRange(_) => Refusal::Overflow,
        ScalarError::TypeInexact(_) => Refusal::ScalarInexact,
        ScalarError::Invalid(_) => Refusal::InvalidPlan,
        ScalarError::ByZero(_) => Refusal::ByZero,
    }
}

const ABSENT: u8 = 0;
const PRESENT: u8 = 1;

/// Composed tuple across relations `0..=stage`. An unmatched partner of an
/// outer join (or a non-emitting semi/anti join) is `None`, keeping unmatched
/// partner absence distinct from a present row carrying an explicit `Value::Null`.
///
/// Its bytes are those of its relations one after another: [`ABSENT`], or [`PRESENT`] and the bytes of the row.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct ComposedTuple(Shown<Vec<Option<JoinedRow>>>);

impl ComposedTuple {
    pub(super) fn new(rows: Vec<Option<JoinedRow>>, bytes: Vec<u8>) -> Self { Self(Shown::new(rows, bytes)) }

    pub(super) fn held(&self) -> &[Option<JoinedRow>] { self.0.held() }

    pub(super) fn bytes(&self) -> &[u8] { self.0.bytes() }

    pub fn base(row: Shown<JoinedRow>) -> Self {
        let (row, mut bytes) = row.into_parts();
        bytes.insert(0, PRESENT);
        Self::new(vec![Some(row)], bytes)
    }

    /// This tuple and then `right`, or an absent partner where there is none or the join does not show it.
    pub fn extend(&self, right: Option<&Self>, emits_right: bool) -> Self {
        let right = right.filter(|_| emits_right);
        let mut relations = Vec::with_capacity(self.held().len() + 1);
        relations.extend(self.held().iter().cloned());
        let mut bytes = Vec::with_capacity(self.bytes().len() + right.map_or(1, |right| right.bytes().len()));
        bytes.extend_from_slice(self.bytes());
        match right {
            Some(right) => {
                relations.extend(right.held().iter().cloned());
                bytes.extend_from_slice(right.bytes());
            }
            None => {
                relations.push(None);
                bytes.push(ABSENT);
            }
        }
        Self::new(relations, bytes)
    }

    pub fn value(&self, col: &TupleColumn) -> &Value {
        self.held()
            .get(col.relation)
            .and_then(Option::as_ref)
            .and_then(|row| row.get(&col.field))
            .unwrap_or(&NULL)
    }

    pub fn left_key(&self, step: &JoinStepSpec) -> Result<Option<JoinKey>, Refusal> {
        if let Some(req) = step.require_present
            && self.held().get(req).and_then(Option::as_ref).is_none()
        {
            return Ok(None);
        }
        step.key_of_row(|pair| pair.left.eval(&|col: &TupleColumn| self.value(col)))
    }
}

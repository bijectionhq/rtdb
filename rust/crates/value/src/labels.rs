use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::error::{Anomaly, ForbiddenKind, Kind};
#[cfg(feature = "arrow")]
use crate::value::Value;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod clearance;
use clearance::{Basis, cleared};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sight;
use sight::{Narrowing, Reader, Sight};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod labels_step;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LabelScope {
    pub read: BTreeSet<Vec<u8>>,
    pub write: BTreeSet<Vec<u8>>,
}

impl LabelScope {
    pub fn main_read_database_id(&self, database_id: [u8; 16]) -> [u8; 16] {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(b"rtdb.v1/main-merged-visibility");
        hash.update(&database_id);
        for label in &self.read {
            hash.update(crate::big_endian::encode(label.len() as u64));
            hash.update(label);
        }
        labels_step::first_half(&hash.finalize().into())
    }
}

/// Effective row authority after the caller has been admitted to read a database.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReaderScope {
    #[default]
    PublicOnly,
    Unrestricted,
    Scoped { labels: LabelScope },
}

/// Effective visibility as used by a transaction decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecisionVisibility {
    rows: ReaderScope,
    writes: WriteLabels,
    bound_authority: BoundAuthority,
    answers: RowAnswers,
}

/// Whether the answer of a decision may tell its caller about stored rows, which the Read right grants on every table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowAnswers {
    Refused,
    Given,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BoundAuthority {
    None,
    Write,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteLabels {
    All,
    Only(BTreeSet<Vec<u8>>),
}

/// A commit's opaque scope, compared with a bound's declared set of cleared scopes.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct ReaderScopeToken(pub [u8; 32]);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProtectedRowUnreadable;

impl From<ProtectedRowUnreadable> for Anomaly {
    fn from(_: ProtectedRowUnreadable) -> Self {
        Self::from_code(
            Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable).code(),
            "A transaction decision encountered a protected row outside the caller's visibility",
        )
    }
}

/// What a transaction decision names about the rows of one table before it reads any of them (trust.allium
/// `DecisionClearance`).
///
/// A decision may inspect a restricted table's rows only where that inspection discloses nothing beyond what the
/// caller may already learn: rows it can read, or keys it writes. Elsewhere it refuses before reading, so its reply
/// depends on the request, the scope and the catalog alone, never on hidden content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecisionSupport<'a> {
    /// Every row the observation can match carries one of these labels, by construction of the request: the table is
    /// labelled by its place and the observation names a closed set of places.
    Labels(&'a BTreeSet<Vec<u8>>),
    /// Every row the observation can match is at a key the same request is authorized to write. A refusal there discloses
    /// only that an unreadable version exists at a key the caller names and may write, which the write authority policy
    /// permits (trust.allium DecisionClearance); it never discloses content.
    Written,
    /// Support that depends on stored content or that no closed set of labels or written keys bounds.
    Open,
}

/// How the reader sees a table under the visibility declaration at the read cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowAccess<'a> {
    All,
    Hidden,
    Labels(&'a BTreeSet<Vec<u8>>),
}

impl ReaderScope {
    pub fn scoped(labels: LabelScope) -> Self {
        Self::Scoped { labels }
    }

    /// Narrows this read scope to `requested`, refusing fail-closed with
    /// `ForbiddenKind::OutOfScope` if `requested` is empty, contains an empty label,
    /// or names any label not covered by `self`. Never widens authority.
    pub fn narrow_to_read_labels(&self, requested: &BTreeSet<Vec<u8>>) -> crate::error::Result<Self> {
        // The labels are in order, so an empty one is the first.
        let named = labels_step::named(requested.first().map(Vec::len));
        let held = self.read_labels().is_some_and(|read| requested.is_subset(read));
        let refused = match sight::narrowed(self.reader(), named, held) {
            Narrowing::Granted => {
                return Ok(Self::Scoped { labels: LabelScope { read: requested.clone(), write: BTreeSet::new() } });
            }
            Narrowing::Unnamed => "Member scope narrowing requires non-empty labels",
            Narrowing::Outside => "Requested member scope exceeds the caller's admitted reader scope",
            Narrowing::Public => "Public-only caller cannot narrow into governed member labels",
        };
        Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::OutOfScope).code(), refused))
    }

    pub fn for_decision(self) -> DecisionVisibility {
        let writes = match &self {
            Self::Unrestricted => WriteLabels::All,
            Self::Scoped { labels } => WriteLabels::Only(labels.write.clone()),
            Self::PublicOnly => WriteLabels::Only(BTreeSet::new()),
        };
        DecisionVisibility { rows: self, writes, bound_authority: BoundAuthority::Write, answers: RowAnswers::Given }
    }

    /// The effective read scope, including the distinction between public and
    /// unrestricted reads. A capability's write-only labels do not affect it.
    pub fn read_fingerprint(&self) -> [u8; 32] {
        use std::sync::OnceLock;
        static KEPT: [OnceLock<[u8; 32]>; 2] = [const { OnceLock::new() }; 2];
        let tag = labels_step::reader_tag(self.is_unrestricted(), self.read_labels().is_some());
        match labels_step::kept_slot(tag).and_then(|slot| KEPT.get(slot)) {
            Some(kept) => *kept.get_or_init(|| self.digest_as(tag)),
            None => self.digest_as(tag),
        }
    }

    fn digest_as(&self, tag: u8) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new_with_prefix(b"rtdb.read/visibility/v1\0");
        hash.update([tag]);
        for label in self.read_labels().into_iter().flatten() {
            hash.update(crate::big_endian::encode(label.len() as u64));
            hash.update(label);
        }
        hash.finalize().into()
    }

    fn is_unrestricted(&self) -> bool { matches!(self, Self::Unrestricted) }

    /// The labels that decide what this reader sees, where labels do.
    fn read_labels(&self) -> Option<&BTreeSet<Vec<u8>>> {
        match self {
            Self::Scoped { labels } => Some(&labels.read),
            Self::PublicOnly | Self::Unrestricted => None,
        }
    }

    fn restricts_table(&self, governed: bool) -> bool {
        labels_step::restricts(self.is_unrestricted(), governed)
    }

    fn reader(&self) -> Reader {
        match self {
            Self::PublicOnly => Reader::Public,
            Self::Unrestricted => Reader::Everything,
            Self::Scoped { .. } => Reader::ByLabel,
        }
    }

    /// How this reader sees a table ([`sight::sight`]).
    pub fn for_table(&self, governed: bool) -> RowAccess<'_> {
        match (sight::sight(self.reader(), governed), self) {
            (Sight::Whole, _) => RowAccess::All,
            (Sight::ByLabel, Self::Scoped { labels }) => RowAccess::Labels(&labels.read),
            (Sight::Hidden | Sight::ByLabel, _) => RowAccess::Hidden,
        }
    }
}

/// The visibility of a statement that may use either kind of read.
#[derive(Clone, Debug)]
pub enum ReadVisibility {
    Query(ReaderScope),
    Decision(DecisionVisibility),
}

impl From<ReaderScope> for ReadVisibility {
    fn from(scope: ReaderScope) -> Self { Self::Query(scope) }
}

impl From<DecisionVisibility> for ReadVisibility {
    fn from(visibility: DecisionVisibility) -> Self { Self::Decision(visibility) }
}

impl ReadVisibility {
    /// The scope that a row of this statement is seen under.
    fn scope(&self) -> &ReaderScope {
        match self {
            Self::Query(scope) => scope,
            Self::Decision(visibility) => &visibility.rows,
        }
    }

    pub fn row_access(&self, governed: bool) -> RowAccess<'_> { self.scope().for_table(governed) }

    pub fn filters_table(&self, governed: bool) -> bool {
        match self {
            Self::Query(scope) => labels_step::hides(scope.is_unrestricted(), scope.read_labels().is_some(), governed),
            Self::Decision(_) => false,
        }
    }

    pub fn restricts_table(&self, governed: bool) -> bool { self.scope().restricts_table(governed) }

    pub fn needs_label(&self, governed: bool) -> bool {
        labels_step::wants_label(self.scope().read_labels().is_some(), governed)
    }

    /// Clears a read of a whole table before any of its rows is read (trust.allium `DecisionClearance`). A query
    /// filters what it cannot see. A decision read at this layer names no closed support, so over a table its scope
    /// restricts it refuses here, whatever the table holds; it never filters an unreadable version away.
    pub fn clear_table(&self, governed: bool) -> Result<(), ProtectedRowUnreadable> {
        match self {
            Self::Query(_) => Ok(()),
            Self::Decision(visibility) => visibility.clear(governed, DecisionSupport::Open),
        }
    }

    pub fn admits_winner(&self, governed: bool, label: Option<&[u8]>) -> Result<bool, ProtectedRowUnreadable> {
        match self {
            Self::Query(scope) => Ok(scope.for_table(governed).admits(label)),
            Self::Decision(visibility) => visibility.require(governed, label).map(|()| true),
        }
    }
}

impl DecisionVisibility {
    pub fn unrestricted() -> Self {
        ReaderScope::Unrestricted.for_decision()
    }

    pub fn read_scope(&self) -> &ReaderScope { &self.rows }

    pub fn bound_authority(&self) -> BoundAuthority { self.bound_authority }

    pub fn with_bound_authority(mut self, admitted: BoundAuthority) -> Self {
        self.bound_authority = admitted;
        self
    }

    pub fn row_answers(&self) -> RowAnswers { self.answers }

    pub fn with_row_answers(mut self, admitted: RowAnswers) -> Self {
        self.answers = admitted;
        self
    }

    pub fn with_write_labels(mut self, admitted: WriteLabels) -> Self {
        self.writes = admitted;
        self
    }

    pub fn writes_every_label(&self) -> bool { self.writes == WriteLabels::All }

    pub fn admits_write_label(&self, label: &[u8]) -> bool {
        let listed = matches!(&self.writes, WriteLabels::Only(labels) if labels.contains(label));
        labels_step::admits_write(self.writes_every_label(), listed)
    }

    pub fn require(&self, governed: bool, label: Option<&[u8]>) -> Result<(), ProtectedRowUnreadable> {
        self.rows.for_table(governed).admits(label).then_some(()).ok_or(ProtectedRowUnreadable)
    }

    /// Clears a decision observation over a table before any of its rows is read (trust.allium `DecisionClearance`).
    /// A table this scope admits wholesale is always cleared. A restricted one is cleared only for support the caller
    /// can read by construction or that it writes; any other support refuses here, whatever the table holds.
    /// A cleared observation still requires each version it inspects.
    pub fn clear(&self, governed: bool, support: DecisionSupport<'_>) -> Result<(), ProtectedRowUnreadable> {
        let access = self.rows.for_table(governed);
        let (basis, readable) = match support {
            DecisionSupport::Labels(labels) => (Basis::Labels, labels.iter().all(|label| access.admits(Some(label.as_slice())))),
            DecisionSupport::Written => (Basis::Written, false),
            DecisionSupport::Open => (Basis::Open, false),
        };
        cleared(basis, access == RowAccess::All, readable).then_some(()).ok_or(ProtectedRowUnreadable)
    }

    pub fn is_unrestricted(&self) -> bool {
        self.rows.is_unrestricted()
    }

    pub fn restricts_table(&self, governed: bool) -> bool {
        self.rows.restricts_table(governed)
    }
}

#[cfg(feature = "arrow")]
fn binary_label(value: Option<&Value>) -> Option<&[u8]> {
    match value {
        Some(Value::Binary(label) | Value::FixedSizeBinary(label)) => Some(label),
        _ => None,
    }
}

impl RowAccess<'_> {
    pub fn admits(self, label: Option<&[u8]>) -> bool {
        let (sight, held) = match self {
            Self::All => (Sight::Whole, false),
            Self::Hidden => (Sight::Hidden, false),
            Self::Labels(allowed) => (Sight::ByLabel, label.is_some_and(|label| allowed.contains(label))),
        };
        sight::admits(sight, labels_step::named(label.map(<[u8]>::len)), held)
    }

    #[cfg(feature = "arrow")]
    pub fn admits_cell(self, value: Option<&Value>) -> bool {
        self.admits(binary_label(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_legal_hold_table_has_a_builtin_hold_label() {
        use crate::id::TableRef;

        assert_eq!(Visibility::builtin(&TableRef::new("sys", "held")).unwrap().column, "hold");
        for (schema, table) in [("app", "held"), ("sys", "held_index"), ("sys", "HELD")] {
            assert!(Visibility::builtin(&TableRef::new(schema, table)).is_none());
        }
    }

    #[test]
    fn write_labels_do_not_grant_protected_reads() {
        let label = b"singleton";
        let decision = ReaderScope::PublicOnly.for_decision()
            .with_write_labels(WriteLabels::Only([label.to_vec()].into()));
        assert!(decision.admits_write_label(label));
        assert!(!decision.admits_write_label(b"another"));
        assert!(decision.require(true, Some(label)).is_err());
    }

    #[test]
    fn a_restricted_decision_clears_only_readable_or_written_support() {
        let team = BTreeSet::from([b"team".to_vec()]);
        let other = BTreeSet::from([b"team".to_vec(), b"other".to_vec()]);
        let scoped = ReaderScope::scoped(LabelScope { read: team.clone(), write: BTreeSet::new() }).for_decision();
        assert_eq!(scoped.clear(true, DecisionSupport::Labels(&team)), Ok(()));
        assert_eq!(scoped.clear(true, DecisionSupport::Labels(&other)), Err(ProtectedRowUnreadable));
        assert_eq!(scoped.clear(true, DecisionSupport::Written), Ok(()));
        assert_eq!(scoped.clear(true, DecisionSupport::Open), Err(ProtectedRowUnreadable));
        assert_eq!(scoped.clear(false, DecisionSupport::Open), Ok(()));
        let public = ReaderScope::PublicOnly.for_decision();
        assert_eq!(public.clear(true, DecisionSupport::Labels(&team)), Err(ProtectedRowUnreadable));
        assert_eq!(public.clear(true, DecisionSupport::Labels(&BTreeSet::new())), Ok(()));
        assert_eq!(DecisionVisibility::unrestricted().clear(true, DecisionSupport::Open), Ok(()));
    }

    #[test]
    fn main_read_namespace_preserves_sorted_read_labels_and_ignores_write_labels() {
        let scope = LabelScope {
            read: BTreeSet::from([b"bc".to_vec(), b"a".to_vec()]),
            write: BTreeSet::from([b"write-only".to_vec()]),
        };
        let expected = [
            0xab, 0x61, 0x7c, 0x3a, 0x71, 0x77, 0x3f, 0x58,
            0xb8, 0x41, 0xbf, 0x21, 0x13, 0x62, 0xf4, 0x94,
        ];
        assert_eq!(scope.main_read_database_id([3; 16]), expected);
        assert_eq!(LabelScope { write: BTreeSet::new(), ..scope }.main_read_database_id([3; 16]), expected);
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn only_a_nonempty_label_in_the_read_scope_is_visible() {
        let scope = ReaderScope::scoped(LabelScope {
            read: BTreeSet::from([vec![1]]),
            write: BTreeSet::new(),
        });
        let access = scope.for_table(true);
        assert!(access.admits_cell(Some(&Value::Binary(vec![1]))));
        assert!(access.admits_cell(Some(&Value::FixedSizeBinary(vec![1]))));
        assert!(!access.admits_cell(Some(&Value::Binary(vec![2]))));
        assert!(!access.admits_cell(Some(&Value::Binary(vec![]))));
        assert!(!access.admits_cell(Some(&Value::Null)));
        assert!(ReaderScope::Unrestricted.for_table(true).admits(None));
    }

    #[test]
    fn public_reads_admit_only_ungoverned_tables() {
        let scope = ReaderScope::PublicOnly;
        assert!(scope.for_table(false).admits(None));
        assert!(!scope.for_table(true).admits(None));
        assert!(!scope.for_table(true).admits(Some(b"label")));
    }

    #[test]
    fn narrow_to_read_labels_only_narrows_and_refuses_widening_or_empty() {
        let a = b"tenant:a".to_vec();
        let b = b"tenant:b".to_vec();
        let c = b"tenant:c".to_vec();
        let req_a = BTreeSet::from([a.clone()]);
        let req_ab = BTreeSet::from([a.clone(), b.clone()]);
        let req_ac = BTreeSet::from([a.clone(), c.clone()]);

        let narrowed_unrestricted = ReaderScope::Unrestricted.narrow_to_read_labels(&req_ab).unwrap();
        assert_eq!(
            narrowed_unrestricted,
            ReaderScope::scoped(LabelScope { read: req_ab.clone(), write: BTreeSet::new() }),
        );

        let broader = ReaderScope::scoped(LabelScope {
            read: BTreeSet::from([a.clone(), b.clone()]),
            write: BTreeSet::from([a.clone()]),
        });
        let narrowed_scoped = broader.narrow_to_read_labels(&req_a).unwrap();
        assert_eq!(
            narrowed_scoped,
            ReaderScope::scoped(LabelScope { read: req_a.clone(), write: BTreeSet::new() }),
        );

        for err in [
            broader.narrow_to_read_labels(&req_ac).unwrap_err(),
            ReaderScope::PublicOnly.narrow_to_read_labels(&req_a).unwrap_err(),
            ReaderScope::Unrestricted.narrow_to_read_labels(&BTreeSet::new()).unwrap_err(),
            ReaderScope::Unrestricted.narrow_to_read_labels(&BTreeSet::from([Vec::new()])).unwrap_err(),
        ] {
            assert_eq!(err.code.kind, Kind::Forbidden(ForbiddenKind::OutOfScope));
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Visibility {
    pub column: String,
}

impl Visibility {
    /// The kernel's held copies are governed by their hold ID at every cut.
    pub fn builtin(table: &crate::id::TableRef) -> Option<&'static Self> {
        static HELD: std::sync::LazyLock<Visibility> = std::sync::LazyLock::new(|| Visibility { column: "hold".into() });
        table.is_legal_hold().then(|| &*HELD)
    }

    #[cfg(feature = "arrow")]
    pub fn label<'a>(&self, cells: &'a crate::ordered::StructFields<crate::value::Value>) -> Option<&'a [u8]> {
        Self::label_in(&self.column, cells)
    }

    /// The label a stored row carries in `column`.
    #[cfg(feature = "arrow")]
    pub fn label_in<'a>(column: &str, cells: &'a crate::ordered::StructFields<Value>) -> Option<&'a [u8]> {
        binary_label(cells.get(column)).filter(|label| labels_step::named(Some(label.len())))
    }
}

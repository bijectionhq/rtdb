/// Cases that require a hosted fixture alongside the portable vector corpus.
#[derive(Clone, Copy, Debug)]
pub enum HostedCase {
    ReadRequestBytes,
    ByteBudgetedSelectors,
    /// Owner, lineage and placement scope of hosted dues; the embedded engine has no placement to address.
    DueScope,
    /// An erased put on a page with event positions; the embedded engine names the row there.
    ErasedAddress,
    /// Work reports of reads and their refusals, requested per call at the transport.
    RefusalQueryWork,
    /// Decision work reported on a refused Submit, requested per call at the transport.
    RefusalSubmitWork,
    /// The Submit append envelope funds answer recipes from the shared read envelope.
    AnswerRecipeBudget,
    OrderedUnitBindingProposals,
    UnitBindingLineage,
    UnitBindingAdoption,
    FamilySubjectHits,
    /// Cross-pool family reads and descendant binding probes relayed through cell ingress.
    FamilyMemberRelay,
    /// A read whose caller presents no witness; the embedded engine takes it as a read option.
    UnwitnessedRead,
    /// One join as a cell answers it; the embedded engine answers it through `Database::query_join`.
    Join,
}

impl HostedCase {
    pub const ALL: [Self; 14] = [
        Self::ReadRequestBytes, Self::ByteBudgetedSelectors, Self::DueScope, Self::ErasedAddress,
        Self::RefusalQueryWork, Self::RefusalSubmitWork, Self::AnswerRecipeBudget,
        Self::OrderedUnitBindingProposals, Self::UnitBindingLineage, Self::UnitBindingAdoption,
        Self::FamilySubjectHits, Self::FamilyMemberRelay,
        Self::UnwitnessedRead, Self::Join,
    ];

    pub const fn requires_family(&self) -> bool {
        matches!(self, Self::OrderedUnitBindingProposals | Self::UnitBindingLineage | Self::UnitBindingAdoption
            | Self::FamilySubjectHits | Self::FamilyMemberRelay)
    }

    pub const fn features(self) -> &'static [&'static str] {
        match self {
            Self::ReadRequestBytes => &["typed.read-request-bytes"],
            Self::ByteBudgetedSelectors => &["typed.byte-budgeted-selectors"],
            Self::DueScope => &["typed.pending-dues-scope", "typed.row-due-owner-lineage"],
            Self::ErasedAddress => &["typed.change-erased-address"],
            Self::RefusalQueryWork => &["typed.refusal-query-work", "typed.query-work-plan"],
            Self::RefusalSubmitWork => &["typed.refusal-submit-work"],
            Self::AnswerRecipeBudget => &["typed.shared-answer-recipe-budget"],
            Self::OrderedUnitBindingProposals => &["typed.ordered-unit-binding-proposals"],
            Self::UnitBindingLineage => &["typed.unit-binding-lineage"],
            Self::UnitBindingAdoption => &["typed.unit-binding-adoption"],
            Self::FamilySubjectHits => &["typed.family-subject-hits"],
            Self::FamilyMemberRelay => &["typed.family-member-relay"],
            Self::UnwitnessedRead => &[rtdb_typed::read::UNWITNESSED_READ_FEATURE],
            Self::Join => &[rtdb_typed::query::join_read::JOIN_FEATURE],
        }
    }
}

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Cases that require a hosted fixture alongside the portable vector corpus.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
// lean-link: hosted_case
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

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == requires_family_spec(*self),
    ))]
    pub const fn requires_family(&self) -> bool {
        matches!(self, Self::OrderedUnitBindingProposals | Self::UnitBindingLineage | Self::UnitBindingAdoption
            | Self::FamilySubjectHits | Self::FamilyMemberRelay)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@ == features_spec(self).map_values(|feature| feature_name(feature)),
    ))]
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
            Self::UnwitnessedRead => &["typed.unwitnessed-read"],
            Self::Join => &["typed.join"],
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: hosted_case
pub enum Feature {
    ReadRequestBytes,
    ByteBudgetedSelectors,
    PendingDuesScope,
    RowDueOwnerLineage,
    ChangeErasedAddress,
    RefusalQueryWork,
    QueryWorkPlan,
    RefusalSubmitWork,
    SharedAnswerRecipeBudget,
    OrderedUnitBindingProposals,
    UnitBindingLineage,
    UnitBindingAdoption,
    FamilySubjectHits,
    FamilyMemberRelay,
    UnwitnessedRead,
    Join,
}

// lean-link: hosted_case = RTDB.Serve.HostedCase.requiresFamily
pub open spec fn requires_family_spec(case: HostedCase) -> bool {
    match case {
        HostedCase::OrderedUnitBindingProposals => true,
        HostedCase::UnitBindingLineage => true,
        HostedCase::UnitBindingAdoption => true,
        HostedCase::FamilySubjectHits => true,
        HostedCase::FamilyMemberRelay => true,
        _ => false,
    }
}

// lean-link: hosted_case = RTDB.Serve.HostedCase.features
pub open spec fn features_spec(case: HostedCase) -> Seq<Feature> {
    match case {
        HostedCase::ReadRequestBytes => seq![Feature::ReadRequestBytes],
        HostedCase::ByteBudgetedSelectors => seq![Feature::ByteBudgetedSelectors],
        HostedCase::DueScope => seq![Feature::PendingDuesScope, Feature::RowDueOwnerLineage],
        HostedCase::ErasedAddress => seq![Feature::ChangeErasedAddress],
        HostedCase::RefusalQueryWork => seq![Feature::RefusalQueryWork, Feature::QueryWorkPlan],
        HostedCase::RefusalSubmitWork => seq![Feature::RefusalSubmitWork],
        HostedCase::AnswerRecipeBudget => seq![Feature::SharedAnswerRecipeBudget],
        HostedCase::OrderedUnitBindingProposals => seq![Feature::OrderedUnitBindingProposals],
        HostedCase::UnitBindingLineage => seq![Feature::UnitBindingLineage],
        HostedCase::UnitBindingAdoption => seq![Feature::UnitBindingAdoption],
        HostedCase::FamilySubjectHits => seq![Feature::FamilySubjectHits],
        HostedCase::FamilyMemberRelay => seq![Feature::FamilyMemberRelay],
        HostedCase::UnwitnessedRead => seq![Feature::UnwitnessedRead],
        HostedCase::Join => seq![Feature::Join],
    }
}

pub open spec fn feature_name(feature: Feature) -> &'static str {
    match feature {
        Feature::ReadRequestBytes => "typed.read-request-bytes",
        Feature::ByteBudgetedSelectors => "typed.byte-budgeted-selectors",
        Feature::PendingDuesScope => "typed.pending-dues-scope",
        Feature::RowDueOwnerLineage => "typed.row-due-owner-lineage",
        Feature::ChangeErasedAddress => "typed.change-erased-address",
        Feature::RefusalQueryWork => "typed.refusal-query-work",
        Feature::QueryWorkPlan => "typed.query-work-plan",
        Feature::RefusalSubmitWork => "typed.refusal-submit-work",
        Feature::SharedAnswerRecipeBudget => "typed.shared-answer-recipe-budget",
        Feature::OrderedUnitBindingProposals => "typed.ordered-unit-binding-proposals",
        Feature::UnitBindingLineage => "typed.unit-binding-lineage",
        Feature::UnitBindingAdoption => "typed.unit-binding-adoption",
        Feature::FamilySubjectHits => "typed.family-subject-hits",
        Feature::FamilyMemberRelay => "typed.family-member-relay",
        Feature::UnwitnessedRead => "typed.unwitnessed-read",
        Feature::Join => "typed.join",
    }
}

pub proof fn roster_complete(case: HostedCase)
    ensures HostedCase::ALL@.contains(case),
{
    match case {
        HostedCase::ReadRequestBytes => assert(HostedCase::ALL@[0] == case),
        HostedCase::ByteBudgetedSelectors => assert(HostedCase::ALL@[1] == case),
        HostedCase::DueScope => assert(HostedCase::ALL@[2] == case),
        HostedCase::ErasedAddress => assert(HostedCase::ALL@[3] == case),
        HostedCase::RefusalQueryWork => assert(HostedCase::ALL@[4] == case),
        HostedCase::RefusalSubmitWork => assert(HostedCase::ALL@[5] == case),
        HostedCase::AnswerRecipeBudget => assert(HostedCase::ALL@[6] == case),
        HostedCase::OrderedUnitBindingProposals => assert(HostedCase::ALL@[7] == case),
        HostedCase::UnitBindingLineage => assert(HostedCase::ALL@[8] == case),
        HostedCase::UnitBindingAdoption => assert(HostedCase::ALL@[9] == case),
        HostedCase::FamilySubjectHits => assert(HostedCase::ALL@[10] == case),
        HostedCase::FamilyMemberRelay => assert(HostedCase::ALL@[11] == case),
        HostedCase::UnwitnessedRead => assert(HostedCase::ALL@[12] == case),
        HostedCase::Join => assert(HostedCase::ALL@[13] == case),
    }
}

}

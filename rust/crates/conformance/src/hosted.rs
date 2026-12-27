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
    /// An erased put on a page with event positions; the embedded engine names the row there.
    ErasedAddress,
    /// Work reports of reads and their refusals, requested per call at the transport.
    RefusalQueryWork,
    /// Decision work reported on a refused Submit, requested per call at the transport.
    RefusalSubmitWork,
    /// The Submit append envelope funds answer recipes from the shared read envelope.
    AnswerRecipeBudget,
    FamilyScopeKeys,
    /// A read whose caller presents no witness; the embedded engine takes it as a read option.
    UnwitnessedRead,
    /// One join as a cell answers it; the embedded engine answers it through `Database::query_join`.
    Join,
}

/// The port a hosted case exercises, with only the probes that port can perform.
pub(crate) enum Probe {
    Read(ReadProbe),
    Submit(SubmitProbe),
    ErasedAddress,
    FamilyScopeKeys,
}

pub(crate) enum ReadProbe { RequestBytes, Selectors, RefusalWork, Unwitnessed, Join }
pub(crate) enum SubmitProbe { RefusalWork, RecipeBudget }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HostedCase {
    pub const ALL: [Self; 9] = [
        Self::ReadRequestBytes, Self::ByteBudgetedSelectors, Self::ErasedAddress,
        Self::RefusalQueryWork, Self::RefusalSubmitWork, Self::AnswerRecipeBudget,
        Self::FamilyScopeKeys,
        Self::UnwitnessedRead, Self::Join,
    ];

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is FamilyScopeKeys) <==> requires_family_spec(self),
            features_spec(self).len() > 0,
            features_spec(self)[0] == match out {
                Probe::Read(ReadProbe::RequestBytes) => Feature::ReadRequestBytes,
                Probe::Read(ReadProbe::Selectors) => Feature::ByteBudgetedSelectors,
                Probe::Read(ReadProbe::RefusalWork) => Feature::RefusalQueryWork,
                Probe::Read(ReadProbe::Unwitnessed) => Feature::UnwitnessedRead,
                Probe::Read(ReadProbe::Join) => Feature::Join,
                Probe::Submit(SubmitProbe::RefusalWork) => Feature::RefusalSubmitWork,
                Probe::Submit(SubmitProbe::RecipeBudget) => Feature::SharedAnswerRecipeBudget,
                Probe::ErasedAddress => Feature::ChangeErasedAddress,
                Probe::FamilyScopeKeys => Feature::FamilyScopeKeys,
            },
    ))]
    pub(crate) const fn probe(self) -> Probe {
        match self {
            Self::ReadRequestBytes => Probe::Read(ReadProbe::RequestBytes),
            Self::ByteBudgetedSelectors => Probe::Read(ReadProbe::Selectors),
            Self::RefusalQueryWork => Probe::Read(ReadProbe::RefusalWork),
            Self::UnwitnessedRead => Probe::Read(ReadProbe::Unwitnessed),
            Self::Join => Probe::Read(ReadProbe::Join),
            Self::RefusalSubmitWork => Probe::Submit(SubmitProbe::RefusalWork),
            Self::AnswerRecipeBudget => Probe::Submit(SubmitProbe::RecipeBudget),
            Self::ErasedAddress => Probe::ErasedAddress,
            Self::FamilyScopeKeys => Probe::FamilyScopeKeys,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == requires_family_spec(*self),
    ))]
    pub const fn requires_family(&self) -> bool {
        matches!(self.probe(), Probe::FamilyScopeKeys)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@ == features_spec(self).map_values(|feature| feature_name(feature)),
    ))]
    pub const fn features(self) -> &'static [&'static str] {
        match self {
            Self::ReadRequestBytes => &["typed.read-request-bytes"],
            Self::ByteBudgetedSelectors => &["typed.byte-budgeted-selectors"],
            Self::ErasedAddress => &["typed.change-erased-address"],
            Self::RefusalQueryWork => &["typed.refusal-query-work", "typed.query-work-plan"],
            Self::RefusalSubmitWork => &["typed.refusal-submit-work"],
            Self::AnswerRecipeBudget => &["typed.shared-answer-recipe-budget"],
            Self::FamilyScopeKeys => &["typed.scope-keys"],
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
    ChangeErasedAddress,
    RefusalQueryWork,
    QueryWorkPlan,
    RefusalSubmitWork,
    SharedAnswerRecipeBudget,
    FamilyScopeKeys,
    UnwitnessedRead,
    Join,
}

// lean-link: hosted_case = RTDB.Serve.HostedCase.requiresFamily
pub open spec fn requires_family_spec(case: HostedCase) -> bool {
    match case {
        HostedCase::FamilyScopeKeys => true,
        _ => false,
    }
}

// lean-link: hosted_case = RTDB.Serve.HostedCase.features
pub open spec fn features_spec(case: HostedCase) -> Seq<Feature> {
    match case {
        HostedCase::ReadRequestBytes => seq![Feature::ReadRequestBytes],
        HostedCase::ByteBudgetedSelectors => seq![Feature::ByteBudgetedSelectors],
        HostedCase::ErasedAddress => seq![Feature::ChangeErasedAddress],
        HostedCase::RefusalQueryWork => seq![Feature::RefusalQueryWork, Feature::QueryWorkPlan],
        HostedCase::RefusalSubmitWork => seq![Feature::RefusalSubmitWork],
        HostedCase::AnswerRecipeBudget => seq![Feature::SharedAnswerRecipeBudget],
        HostedCase::FamilyScopeKeys => seq![Feature::FamilyScopeKeys],
        HostedCase::UnwitnessedRead => seq![Feature::UnwitnessedRead],
        HostedCase::Join => seq![Feature::Join],
    }
}

pub open spec fn feature_name(feature: Feature) -> &'static str {
    match feature {
        Feature::ReadRequestBytes => "typed.read-request-bytes",
        Feature::ByteBudgetedSelectors => "typed.byte-budgeted-selectors",
        Feature::ChangeErasedAddress => "typed.change-erased-address",
        Feature::RefusalQueryWork => "typed.refusal-query-work",
        Feature::QueryWorkPlan => "typed.query-work-plan",
        Feature::RefusalSubmitWork => "typed.refusal-submit-work",
        Feature::SharedAnswerRecipeBudget => "typed.shared-answer-recipe-budget",
        Feature::FamilyScopeKeys => "typed.scope-keys",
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
        HostedCase::ErasedAddress => assert(HostedCase::ALL@[2] == case),
        HostedCase::RefusalQueryWork => assert(HostedCase::ALL@[3] == case),
        HostedCase::RefusalSubmitWork => assert(HostedCase::ALL@[4] == case),
        HostedCase::AnswerRecipeBudget => assert(HostedCase::ALL@[5] == case),
        HostedCase::FamilyScopeKeys => assert(HostedCase::ALL@[6] == case),
        HostedCase::UnwitnessedRead => assert(HostedCase::ALL@[7] == case),
        HostedCase::Join => assert(HostedCase::ALL@[8] == case),
    }
}

}

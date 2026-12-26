//! Scalar identities chosen by SQL syntax and by resolution of a shared builtin name.

use rtdb_lang::ScalarId as B;
use rtdb_sql_syntax::ast::{NiladicFunction as N, PeriodPredicateKind as P};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is CurrentDatabase <==> (n is CurrentCatalog || n is CurrentDatabase),
    out is CurrentDate <==> n is CurrentDate,
    out is CurrentSchema <==> n is CurrentSchema,
    out is CurrentTime <==> n is CurrentTime,
    out is CurrentTimestamp <==> n is CurrentTimestamp,
    out is CurrentUser <==> (n is CurrentUser || n is SessionUser || n is User),
    out is LocalDate <==> n is LocalDate,
    out is LocalTime <==> n is LocalTime,
    out is LocalTimestamp <==> n is LocalTimestamp,
))]
pub(super) fn niladic_function(n: N) -> B {
    match n {
        N::CurrentCatalog | N::CurrentDatabase => B::CurrentDatabase,
        N::CurrentDate => B::CurrentDate,
        N::CurrentSchema => B::CurrentSchema,
        N::CurrentTime => B::CurrentTime,
        N::CurrentTimestamp => B::CurrentTimestamp,
        N::CurrentUser | N::SessionUser | N::User => B::CurrentUser,
        N::LocalDate => B::LocalDate,
        N::LocalTime => B::LocalTime,
        N::LocalTimestamp => B::LocalTimestamp,
    }
}

/// The function that decides a predicate, which XTQL calls too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is PeriodContains <==> kind is Contains,
    out is PeriodEquals <==> kind is Equals,
    out is PeriodOverlaps <==> kind is Overlaps,
    out is PeriodStrictlyContains <==> kind is StrictlyContains,
    out is PeriodStrictlyOverlaps <==> kind is StrictlyOverlaps,
    out is PeriodPrecedes <==> kind is Precedes,
    out is PeriodStrictlyPrecedes <==> kind is StrictlyPrecedes,
    out is PeriodImmediatelyPrecedes <==> kind is ImmediatelyPrecedes,
    out is PeriodSucceeds <==> kind is Succeeds,
    out is PeriodStrictlySucceeds <==> kind is StrictlySucceeds,
    out is PeriodImmediatelySucceeds <==> kind is ImmediatelySucceeds,
    out is PeriodLags <==> kind is Lags,
    out is PeriodStrictlyLags <==> kind is StrictlyLags,
    out is PeriodImmediatelyLags <==> kind is ImmediatelyLags,
    out is PeriodLeads <==> kind is Leads,
    out is PeriodStrictlyLeads <==> kind is StrictlyLeads,
    out is PeriodImmediatelyLeads <==> kind is ImmediatelyLeads,
))]
pub(super) fn period_predicate(kind: P) -> B {
    match kind {
        P::Contains => B::PeriodContains,
        P::Equals => B::PeriodEquals,
        P::Overlaps => B::PeriodOverlaps,
        P::StrictlyContains => B::PeriodStrictlyContains,
        P::StrictlyOverlaps => B::PeriodStrictlyOverlaps,
        P::Precedes => B::PeriodPrecedes,
        P::StrictlyPrecedes => B::PeriodStrictlyPrecedes,
        P::ImmediatelyPrecedes => B::PeriodImmediatelyPrecedes,
        P::Succeeds => B::PeriodSucceeds,
        P::StrictlySucceeds => B::PeriodStrictlySucceeds,
        P::ImmediatelySucceeds => B::PeriodImmediatelySucceeds,
        P::Lags => B::PeriodLags,
        P::StrictlyLags => B::PeriodStrictlyLags,
        P::ImmediatelyLags => B::PeriodImmediatelyLags,
        P::Leads => B::PeriodLeads,
        P::StrictlyLeads => B::PeriodStrictlyLeads,
        P::ImmediatelyLeads => B::PeriodImmediatelyLeads,
    }
}

/// Only these shared builtins change identity. An extension retains its exact host identifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out != id) <==> (id is Sqrt || id is Exp || id is Ln || id is Log10 || id is Log || id is Power
        || id is Sin || id is Cos || id is Tan || id is Asin || id is Acos || id is Round
        || id is ArrayLength || id is ArrayLower || id is ArrayUpper || id is TrimArray
        || id is Replace || id is Format || id is Str),
    id is Sqrt ==> out is SqlSqrt,
    id is Exp ==> out is SqlExp,
    id is Ln ==> out is SqlLn,
    id is Log10 ==> out is SqlLog10,
    id is Log ==> out is SqlLog,
    id is Power ==> out is SqlPower,
    id is Sin ==> out is SqlSin,
    id is Cos ==> out is SqlCos,
    id is Tan ==> out is SqlTan,
    id is Asin ==> out is SqlAsin,
    id is Acos ==> out is SqlAcos,
    id is Round ==> out is SqlRound,
    id is ArrayLength ==> out is SqlArrayLength,
    id is ArrayLower ==> out is SqlArrayLower,
    id is ArrayUpper ==> out is SqlArrayUpper,
    id is TrimArray ==> out is SqlTrimArray,
    id is Replace ==> out is SqlReplace,
    id is Format ==> out is SqlFormat,
    id is Str ==> out is SqlStr,
))]
pub(super) fn sql_rule(id: B) -> B {
    match id {
        B::Sqrt => B::SqlSqrt,
        B::Exp => B::SqlExp,
        B::Ln => B::SqlLn,
        B::Log10 => B::SqlLog10,
        B::Log => B::SqlLog,
        B::Power => B::SqlPower,
        B::Sin => B::SqlSin,
        B::Cos => B::SqlCos,
        B::Tan => B::SqlTan,
        B::Asin => B::SqlAsin,
        B::Acos => B::SqlAcos,
        B::Round => B::SqlRound,
        B::ArrayLength => B::SqlArrayLength,
        B::ArrayLower => B::SqlArrayLower,
        B::ArrayUpper => B::SqlArrayUpper,
        B::TrimArray => B::SqlTrimArray,
        B::Replace => B::SqlReplace,
        B::Format => B::SqlFormat,
        B::Str => B::SqlStr,
        id => id,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn session_aliases_converge_and_local_timestamps_stay_local() {
        assert_eq!(niladic_function(N::SessionUser), niladic_function(N::User));
        assert_eq!(niladic_function(N::CurrentCatalog), B::CurrentDatabase);
        assert_eq!(niladic_function(N::LocalTimestamp), B::LocalTimestamp);
        assert_eq!(niladic_function(N::CurrentTimestamp), B::CurrentTimestamp);
    }

    #[test]
    fn period_direction_and_modifier_survive_binding() {
        assert_eq!(period_predicate(P::Precedes), B::PeriodPrecedes);
        assert_eq!(period_predicate(P::ImmediatelyPrecedes), B::PeriodImmediatelyPrecedes);
        assert_eq!(period_predicate(P::StrictlySucceeds), B::PeriodStrictlySucceeds);
        assert_eq!(period_predicate(P::ImmediatelyLags), B::PeriodImmediatelyLags);
    }

    #[test]
    fn sql_overrides_only_shared_names_and_keeps_extension_payloads() {
        let extension = B::Extension(rtdb_lang::ExtensionFnId(u64::MAX));
        assert_eq!(sql_rule(extension), extension);
        assert_eq!(sql_rule(B::Log10), B::SqlLog10);
        assert_eq!(sql_rule(B::Log), B::SqlLog);
        assert_eq!(sql_rule(B::ArrayLower), B::SqlArrayLower);
        assert_eq!(sql_rule(B::SqlArrayLower), B::SqlArrayLower);
    }
}

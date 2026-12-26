//! Judges the names that a call requires in its `x-rtdb-require` metadata (spec/transaction.allium).

use rtdb_adapter_api::{requirement::{REQUIRE_HEADER, Requirement, SERVED_REVISION_FEATURE}, status::invalid_request_status};
use tonic::Status;

use super::requirement_step::{Asked, Verdict, judge, known_feature};
use super::status::unmet_requirement_status;

pub(crate) use super::requirement_step::Callee;

/// Hands every required name to `judge`, in the order of the metadata, and ends at the first refusal.
fn judge_requirements(
    headers: &http::HeaderMap, mut judge: impl FnMut(Requirement<'_>) -> Result<(), Status>,
) -> Result<(), Status> {
    for value in headers.get_all(REQUIRE_HEADER) {
        let names = value.to_str().map_err(|_| invalid_request_status("invalid x-rtdb-require metadata"))?;
        for name in names.split(',').map(str::trim).filter(|name| !name.is_empty()) {
            judge(Requirement::parse(name)
                .ok_or_else(|| invalid_request_status("invalid served revisions in x-rtdb-require metadata"))?)?;
        }
    }
    Ok(())
}

/// Whether this release has the feature `name`.
pub(crate) fn has_feature(name: &str) -> bool {
    known_feature(crate::verbs::data_features(), name)
}

/// Judges one requirement of a call to `callee`. `served` is the commit compiled into this process, so no reconnect or pool
/// change can come between this check and the work that the process then does.
pub(crate) fn require(
    callee: Callee, requirement: &Requirement<'_>, served: &str, offered: impl Fn(&str) -> Option<bool>,
) -> Result<(), Status> {
    let asked = match requirement {
        Requirement::Feature(name) => Asked::Feature { known: has_feature(name), offered: offered(name) },
        Requirement::ServedRevision(accepted) => Asked::Revision { accepted: accepted.accepts(served) },
    };
    Err(match (judge(callee, asked), requirement) {
        (Verdict::Met, _) => return Ok(()),
        (Verdict::NotHeld, _) => {
            unmet_requirement_status(SERVED_REVISION_FEATURE, "Only a Data call can be held to a served revision".into())
        }
        (Verdict::Unmet, Requirement::Feature(name)) => unmet_requirement_status(name, match callee {
            Callee::Data => "A required Data feature is unavailable",
            Callee::Other => "A required feature is unavailable",
        }.into()),
        (Verdict::Unmet, Requirement::ServedRevision(accepted)) => {
            let served = if served.is_empty() { "no stated revision" } else { served };
            unmet_requirement_status(
                SERVED_REVISION_FEATURE, format!("This process serves {served}, and the call requires {accepted}"),
            )
        }
    })
}

/// Judges the names of a Data call at a listener that serves the features that `offered` admits.
pub(crate) fn require_data_features(headers: &http::HeaderMap, offered: impl Fn(&str) -> bool) -> Result<(), Status> {
    judge_requirements(headers, |requirement| require(Callee::Data, &requirement, crate::verbs::served_revision(), |name| Some(offered(name))))
}

/// Judges the names of a call outside the Data service, whose listeners have no features of their own.
pub(crate) fn require_known_features(headers: &http::HeaderMap) -> Result<(), Status> {
    judge_requirements(headers, |requirement| require(Callee::Other, &requirement, crate::verbs::served_revision(), |_| None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{proto::refusal::{Effect, Reason}, status::decode_status_refusal};

    fn judged(values: &[&'static str]) -> Result<(), Status> {
        let mut headers = http::HeaderMap::new();
        for value in values { headers.append(REQUIRE_HEADER, http::HeaderValue::from_static(value)); }
        require_known_features(&headers)
    }

    #[test]
    fn a_listener_cannot_offer_a_near_match_or_skip_an_earlier_refusal() {
        let manifest = ["typed.describe".to_owned(), "changes.owner-relay".to_owned()];
        assert!(known_feature(&manifest, "changes.owner-relay"));
        assert!(!known_feature(&[], "typed.describe"));
        for absent in ["typed", "typed.describe.v2", "Typed.describe", "changes.owner-rela"] {
            assert!(!known_feature(&manifest, absent));
        }
        let mut headers = http::HeaderMap::new();
        headers.append(REQUIRE_HEADER, http::HeaderValue::from_static(" , typed.describe , typed.future"));
        headers.append(REQUIRE_HEADER, http::HeaderValue::from_static("admission.served-revision=abc"));
        let error = require_data_features(&headers, |_| true).unwrap_err();
        let refusal = decode_status_refusal(&error).unwrap();
        assert!(matches!(refusal.reason, Some(Reason::Unsupported(feature)) if feature.feature == "typed.future"));
    }

    #[test]
    fn a_call_outside_the_data_service_passes_with_known_names_only() {
        for known in [&[][..], &[""], &["typed.describe, changes.owner-relay,"], &["typed.describe", "admission.served-revision"]] {
            judged(known).unwrap();
        }
        for unknown in [&["typed.future"][..], &["typed.describe, typed.future"], &["typed.describe", "typed.future"]] {
            let error = judged(unknown).unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            let refusal = decode_status_refusal(&error).unwrap();
            assert!(matches!(&refusal.reason, Some(Reason::Unsupported(feature)) if feature.feature == "typed.future"));
            assert_eq!(refusal.effect(), Effect::NotApplied);
        }
        assert_eq!(judged(&["admission.served-revision=abc"]).unwrap_err().code(), tonic::Code::InvalidArgument);
    }
}

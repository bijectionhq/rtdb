//! Judges the names that a call requires in its `x-rtdb-require` metadata (spec/transaction.allium).

use rtdb_adapter_api::{requirement::{REQUIRE_HEADER, Requirement, SERVED_REVISION_FEATURE}, status::invalid_request_status};
use tonic::Status;

use super::status::unmet_requirement_status;

/// Hands every required name to `judge`, in the order of the metadata, and ends at the first refusal.
pub(crate) fn judge_requirements(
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
    crate::verbs::data_features().iter().any(|feature| feature == name)
}

/// Judges the names of a call outside the Data service. Control or another node can apply such a call, so the commit of
/// the process that admits it does not say which build applies it, and every set of served revisions is refused.
pub(crate) fn require_known_features(headers: &http::HeaderMap) -> Result<(), Status> {
    judge_requirements(headers, |requirement| match requirement {
        Requirement::Feature(name) if has_feature(name) => Ok(()),
        Requirement::Feature(name) => Err(unmet_requirement_status(name, "A required feature is unavailable".into())),
        Requirement::ServedRevision(_) => Err(unmet_requirement_status(
            SERVED_REVISION_FEATURE, "Only a Data call can be held to a served revision".into(),
        )),
    })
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

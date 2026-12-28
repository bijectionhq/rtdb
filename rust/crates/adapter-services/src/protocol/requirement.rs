//! Judges the names that a call requires in its `x-rtdb-require` metadata (spec/transaction.allium).

use rtdb_adapter_api::{requirement::REQUIRE_HEADER, status::invalid_request_status};
use tonic::Status;

use super::requirement_step::{Callee, judge, known_feature};
use super::status::unmet_requirement_status;

/// Hands every required name to `judge`, in the order of the metadata, and ends at the first refusal.
fn judge_requirements(
    headers: &http::HeaderMap, mut judge: impl FnMut(&str) -> Result<(), Status>,
) -> Result<(), Status> {
    for value in headers.get_all(REQUIRE_HEADER) {
        let names = value.to_str().map_err(|_| invalid_request_status("invalid x-rtdb-require metadata"))?;
        for name in names.split(',').map(str::trim).filter(|name| !name.is_empty()) { judge(name)?; }
    }
    Ok(())
}

/// The contracts advertised by the release and negotiated by each Data RPC.
#[allow(clippy::expect_used, clippy::indexing_slicing, reason = "The release manifest is compiled in, and a bad one must stop the server.")]
pub(crate) fn data_features() -> &'static [String] {
    static FEATURES: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    FEATURES.get_or_init(|| {
        let manifest: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"), "/../../release/capabilities.json"
        ))).expect("valid release capabilities");
        serde_json::from_value(manifest["features"].clone()).expect("release capability names")
    })
}

/// Whether this release has the feature `name`.
pub(crate) fn has_feature(name: &str) -> bool {
    known_feature(data_features(), name)
}

/// Judges one required name of a call to `callee` in this process, so no reconnect or pool change can come between this
/// check and the work that the process then does.
fn require(callee: Callee, name: &str, offered: Option<bool>) -> Result<(), Status> {
    if judge(callee, has_feature(name), offered) { return Ok(()); }
    Err(unmet_requirement_status(name, match callee {
        Callee::Data => "A required Data feature is unavailable",
        Callee::Other => "A required feature is unavailable",
    }.into()))
}

/// Judges the names of a Data call at a listener that serves the features that `offered` admits.
pub(crate) fn require_data_features(headers: &http::HeaderMap, offered: impl Fn(&str) -> bool) -> Result<(), Status> {
    judge_requirements(headers, |name| require(Callee::Data, name, Some(offered(name))))
}

/// Judges the names of a call outside the Data service, whose listeners have no features of their own.
pub(crate) fn require_known_features(headers: &http::HeaderMap) -> Result<(), Status> {
    judge_requirements(headers, |name| require(Callee::Other, name, None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{proto::{Reason, refusal::{Effect}}, status::decode_status_refusal};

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
        headers.append(REQUIRE_HEADER, http::HeaderValue::from_static("typed.other"));
        let error = require_data_features(&headers, |_| true).unwrap_err();
        let refusal = decode_status_refusal(&error).unwrap();
        assert!(matches!(refusal.reason(), Some(Reason::Unsupported(feature)) if feature.feature == "typed.future"));
    }

    #[test]
    fn a_call_outside_the_data_service_passes_with_known_names_only() {
        for known in [&[][..], &[""], &["typed.describe, changes.owner-relay,"], &["typed.describe", "admission.current-revision"]] {
            judged(known).unwrap();
        }
        // A build is no feature, so a name that carries one is unknown like every other.
        for unknown in [&["typed.future"][..], &["typed.describe, typed.future"], &["typed.describe", "typed.future"]] {
            let error = judged(unknown).unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            let refusal = decode_status_refusal(&error).unwrap();
            assert!(matches!(&refusal.reason(), Some(Reason::Unsupported(feature)) if feature.feature == "typed.future"));
            assert_eq!(refusal.effect(), Effect::NotApplied);
        }
    }
}

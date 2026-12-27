//! Which uploads fit a portal and which Flight pages still need ingest conversion.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: session_admission = RTDB.Query.ExplicitSession.portalRow
pub(super) open spec fn portal_row(single_page_rows: Option<usize>) -> bool {
    single_page_rows == Some(1usize)
}

// lean-link: session_admission = RTDB.Query.ExplicitSession.needsIngest
pub(super) open spec fn needs_ingest(decoded: Option<bool>) -> bool {
    decoded == Some(false)
}
}

/// A count is available only for one Arrow page. Bind that page's arguments without coalescing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if portal_row(single_page_rows) { Some(arguments) } else { None },
    out is Some <==> single_page_rows == Some(1usize),
))]
pub(super) fn bind_one<T>(single_page_rows: Option<usize>, arguments: T) -> Option<T> {
    match single_page_rows {
        Some(1) => Some(arguments),
        Some(_) | None => None,
    }
}

/// Only a successful decode without a document layout needs ingest conversion.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match decoded {
        Ok(Some(documents)) => Some(Ok(documents)),
        Ok(None) => None,
        Err(error) => Some(Err(error)),
    },
    out is None <==> needs_ingest(match decoded {
        Ok(documents) => Some(documents is Some),
        Err(_) => None,
    }),
))]
pub(super) fn flight_page<T, E>(decoded: Result<Option<T>, E>) -> Option<Result<T, E>> {
    match decoded {
        Ok(Some(documents)) => Some(Ok(documents)),
        Ok(None) => None,
        Err(error) => Some(Err(error)),
    }
}

/// Both the canonical row constructor and single-row binding supply one Arrow page.
#[allow(clippy::expect_used, reason = "The bound portal constructors establish the single-page invariant.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires page is Some,
    ensures page == Some(out),
))]
pub(super) fn bound_page<T>(page: Option<T>) -> T {
    page.expect("a bound portal owns one argument page")
}

#[cfg(test)]
#[test]
fn decoding_failure_cannot_select_another_layout() {
    assert_eq!(flight_page::<u8, _>(Err(23)), Some(Err(23)));
    assert_eq!(flight_page::<u8, u8>(Ok(None)), None);
    assert_eq!(flight_page::<_, u8>(Ok(Some(17))), Some(Ok(17)));
}

use rtdb_adapter_api::typed::DecodedQuery;
use rtdb_database::read_tokens::ReadTokens;
use rtdb_typed::query::Query;
use rtdb_value::error::{IncorrectKind, Kind};

use crate::protocol::{Outcome, proto::{Empty, refusal::Reason}};

pub async fn open_section_cursors(decoded: Vec<DecodedQuery>, tokens: &ReadTokens) -> Outcome<Vec<Query>> {
    let mut queries = Vec::with_capacity(decoded.len());
    for DecodedQuery { mut query, section_after } in decoded {
        if let Some(after) = section_after {
            query.section_after = Some(tokens.open_section_cursor(after.cut(), after.token()).await
                .map_err(|error| if error.is(&Kind::Incorrect(IncorrectKind::InvalidPredicate)) {
                    // The token's key is gone, or it was never this database's.
                    Reason::RankedContinuationStale(Empty {})
                } else {
                    crate::protocol::lifecycle::refusal(&error)
                })?);
        }
        queries.push(query);
    }
    Ok(queries)
}

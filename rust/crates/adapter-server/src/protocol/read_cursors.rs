use rtdb_adapter_api::typed::DecodedQuery;
use rtdb_adapter_feeds::read_tokens::ReadTokens;
use rtdb_typed_model::query::Query;

use crate::protocol::{Outcome, status::{RefusalSite, routed_refusal}};

pub async fn open_section_cursors(decoded: Vec<DecodedQuery>, tokens: &ReadTokens) -> Outcome<Vec<Query>> {
    let mut queries = Vec::with_capacity(decoded.len());
    for DecodedQuery { mut query, section_after } in decoded {
        if let Some(after) = section_after {
            query.section_after = Some(tokens.open_section_cursor(after.cut(), after.token()).await
                .map_err(|error| routed_refusal(RefusalSite::SectionCursor, &error))?);
        }
        queries.push(query);
    }
    Ok(queries)
}

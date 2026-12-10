use rtdb_adapter_api::typed::section_cursor_cut;
use rtdb_typed::query::Query;

use crate::protocol::proto;

pub(crate) async fn open_section_cursors(
    requested: &[proto::Query], queries: &mut [Query], tokens: &rtdb_database::read_tokens::ReadTokens,
) -> crate::protocol::Outcome<()> {
    for (wire, query) in requested.iter().zip(queries) {
        if let Some(after) = &wire.section_after {
            let cut = section_cursor_cut(after).map_err(|_| proto::refusal::Reason::InvalidPredicate(proto::Empty {}))?;
            query.section_after = Some(tokens.open_section_cursor(cut, &after.token).await
                .map_err(|error| crate::cell::lifecycle::refusal(&error))?);
        }
    }
    Ok(())
}


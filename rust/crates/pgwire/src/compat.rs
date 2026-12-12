//! Raw-text simple-query normalization and empty/semicolon marker detection before SQL parsing.
//!
//! Replaces the SQL parser's frontend-response callback hook (`I08-06`).

#[derive(Debug, PartialEq, Eq)]
pub enum SimpleQueryMarker {
    Empty,
    Semicolon,
}

pub fn simple_query_marker((body, suffix): (&str, &str)) -> Option<SimpleQueryMarker> {
    if body.starts_with(';') {
        return Some(SimpleQueryMarker::Semicolon);
    }
    let mut chars = body.chars().chain(suffix.chars());
    while let Some(character) = chars.next() {
        if java_whitespace(character) {
            continue;
        }
        if character != '-' || chars.next() != Some('-') {
            return None;
        }
        let _ = chars.by_ref().find(|&character| matches!(character, '\r' | '\n'));
    }
    Some(SimpleQueryMarker::Empty)
}

pub fn normalized_simple_text(source: &str) -> (&str, &str) {
    let source = source.trim_start_matches(java_whitespace);
    if let Some(body) = source.trim_end_matches(java_regex_whitespace).strip_suffix(';') {
        return (body, "");
    }
    if let Some(last @ ('\u{85}' | '\u{2028}' | '\u{2029}')) = source.chars().next_back() {
        let (head, suffix) = source.split_at(source.len() - last.len_utf8());
        if let Some(body) = head.trim_end_matches(java_regex_whitespace).strip_suffix(';') {
            return (body, suffix);
        }
    }
    (source, "")
}

fn java_whitespace(character: char) -> bool {
    matches!(
        character,
        '\u{9}'..='\u{d}'
            | '\u{1c}'..=' '
            | '\u{1680}'
            | '\u{2000}'..='\u{2006}'
            | '\u{2008}'..='\u{200a}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{205f}'
            | '\u{3000}'
    )
}

fn java_regex_whitespace(character: char) -> bool {
    matches!(character, '\u{9}'..='\u{d}' | ' ')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_empty_comment_and_semicolon_queries_before_sql_parsing() {
        assert_eq!(
            simple_query_marker(normalized_simple_text("  -- comment\n  ")),
            Some(SimpleQueryMarker::Empty)
        );
        assert_eq!(simple_query_marker(normalized_simple_text(";")), Some(SimpleQueryMarker::Empty));
        assert_eq!(simple_query_marker(normalized_simple_text(";;")), Some(SimpleQueryMarker::Semicolon));
        assert_eq!(simple_query_marker(normalized_simple_text("SELECT 1;")), None);
    }
}

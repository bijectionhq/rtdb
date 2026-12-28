//! The members of a one-dimensional PostgreSQL array text.

use std::borrow::Cow;

use rtdb_value::error::{Anomaly, Result};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod array_text_step;
use array_text_step::ArrayMove;

/// Visits the decoded members of a one-dimensional PostgreSQL text array.
pub fn visit_array<'a>(text: &'a str, visit: impl FnMut(Option<Cow<'a, str>>) -> Result<()>) -> Result<()> {
    visit_array_elements(text, false, visit)
}

/// Visits the decoded members. With `strict_quotes`, only a member that is quoted as a whole may hold a quote.
pub fn visit_array_elements<'a>(text: &'a str, strict_quotes: bool, mut visit: impl FnMut(Option<Cow<'a, str>>) -> Result<()>) -> Result<()> {
    let text = text.trim();
    if text.is_empty() || text == "{}" { return Ok(()); }
    let inner = text.strip_prefix('{').and_then(|text| text.strip_suffix('}'))
        .ok_or_else(|| invalid("PostgreSQL array must be one-dimensional"))?;
    let mut member = ArrayMember::new(inner, strict_quotes);
    for (index, character) in inner.char_indices() {
        if let Some(ended) = member.read(index, character)? { visit(ended)?; }
    }
    if array_text_step::unterminated(member.quoted, member.escaped) { return Err(invalid("Unterminated PostgreSQL array element")); }
    visit(member.finish(inner.len())?)
}

/// A decoded member of an array, or `None` for `NULL`.
type Element<'a> = Option<Cow<'a, str>>;

/// The member of an array text that is being read.
struct ArrayMember<'a> {
    inner: &'a str,
    strict: bool,
    start: usize,
    /// Up to where `decoded` holds the member.
    copied: usize,
    /// The member without its quotes and escapes, once it has one.
    decoded: Option<String>,
    quoted: bool,
    escaped: bool,
    after_quote: bool,
}

impl<'a> ArrayMember<'a> {
    fn new(inner: &'a str, strict: bool) -> Self {
        Self { inner, strict, start: 0, copied: 0, decoded: None, quoted: false, escaped: false, after_quote: false }
    }

    /// Reads one character, and gives back the member that it ends.
    fn read(&mut self, index: usize, character: char) -> Result<Option<Element<'a>>> {
        if std::mem::take(&mut self.escaped) { return Ok(None); }
        match array_text_step::array_move(character, character.is_whitespace(), self.quoted, self.strict, self.after_quote) {
            ArrayMove::Trailing => return Err(invalid("Invalid PostgreSQL array element after closing quote")),
            ArrayMove::Nested => return Err(invalid("Nested PostgreSQL arrays are unsupported by the pinned type reader")),
            ArrayMove::Separator => return self.separate(index).map(Some),
            ArrayMove::Opening => self.open(index)?,
            ArrayMove::Quote => self.quote(index)?,
            ArrayMove::Escape => self.escape(index)?,
            ArrayMove::Text => {}
        }
        Ok(None)
    }

    fn part(&self, from: usize, end: usize) -> Result<&'a str> {
        self.inner.get(from..end).ok_or_else(|| invalid("Invalid PostgreSQL array element"))
    }

    /// Copies the text before the quote or the escape at `index`, which is one byte itself.
    fn copy(&mut self, index: usize) -> Result<()> {
        let part = self.part(self.copied, index)?;
        self.decoded.get_or_insert_with(String::new).push_str(part);
        self.copied = index + 1;
        Ok(())
    }

    fn open(&mut self, index: usize) -> Result<()> {
        if self.decoded.is_some() || !self.part(self.start, index)?.trim().is_empty() {
            return Err(invalid("Invalid quote in PostgreSQL array element"));
        }
        self.quote(index)
    }

    fn quote(&mut self, index: usize) -> Result<()> {
        self.copy(index)?;
        self.after_quote = self.quoted;
        self.quoted = !self.quoted;
        Ok(())
    }

    fn escape(&mut self, index: usize) -> Result<()> {
        self.copy(index)?;
        self.escaped = true;
        Ok(())
    }

    fn separate(&mut self, index: usize) -> Result<Element<'a>> {
        let ended = self.finish(index)?;
        self.start = index + 1;
        self.copied = index + 1;
        self.after_quote = false;
        Ok(ended)
    }

    fn finish(&mut self, end: usize) -> Result<Element<'a>> {
        if let Some(mut decoded) = self.decoded.take() {
            decoded.push_str(self.part(self.copied, end)?);
            return Ok(Some(Cow::Owned(decoded)));
        }
        let raw = self.part(self.start, end)?.trim();
        Ok((!array_text_step::null_member(raw.as_bytes())).then_some(Cow::Borrowed(raw)))
    }
}

fn invalid(message: &'static str) -> Anomaly { Anomaly::from_code(rtdb_value::errors::INVALID_COLUMN_VALUE, message) }

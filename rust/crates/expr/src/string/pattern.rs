use crate::{
    EvalContext,
    numeric::overflow,
    regex::{CompiledReplacement, PATTERN_BYTES, RegexProgram, pattern_limit},
};
use rtdb_value::{error::{Anomaly, Result}, value::Value};

use super::text;

/// A LIKE pattern matched as its reference translation `^...\z` matches under Java's Pattern, without compiling a regex:
/// `_` and `%` match one or any number of characters other than line terminators.
#[derive(Debug)]
pub(crate) struct LikePattern { tokens: Vec<LikeToken>, insensitive: bool, binary: bool }
#[derive(Clone, Copy, Debug)]
enum LikeToken { Literal(char), One, Any }

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8;16] = b"0123456789abcdef";
    let mut text = String::new();
    for byte in bytes { text.push(HEX[(byte >> 4) as usize] as char);text.push(HEX[(byte & 15) as usize] as char); }
    text
}

pub(crate) fn compile_like(needle: &Value,escape: Option<char>,insensitive: bool,context: &EvalContext<'_>) -> Result<LikePattern> {
    context.reserve(needle.retained_bytes()?.checked_mul(16).ok_or_else(overflow)?)?;
    let binary = matches!(needle,Value::Binary(_) | Value::FixedSizeBinary(_));
    let needle_hex;
    let needle = match needle {
        Value::Utf8(needle) => needle.as_str(),
        Value::Binary(needle) | Value::FixedSizeBinary(needle) if !insensitive => {
            needle_hex = hex(needle).replace("25","%").replace("5f","__");
            needle_hex.as_str()
        }
        _ => return Err(crate::numeric::inapplicable(if insensitive { "ilike" } else { "like" },&[needle])),
    };
    LikePattern::compile(needle, escape, insensitive, binary)
}

impl LikePattern {
    pub(crate) fn compilation_bytes(needle: &str) -> usize {
        if needle.len() > PATTERN_BYTES { 0 } else { needle.len() * size_of::<LikeToken>() }
    }

    pub(crate) fn compile(needle: &str, escape: Option<char>, insensitive: bool, binary: bool) -> Result<Self> {
        if needle.len() > PATTERN_BYTES { return Err(pattern_limit("Pattern exceeds 64 KiB")); }
        let mut tokens = Vec::with_capacity(needle.len());
        let mut chars = needle.chars();
        while let Some(character) = chars.next() {
            if Some(character) == escape {
                let escaped = chars.next().ok_or_else(|| Anomaly::incorrect("rtdb/invalid-like-pattern", "LIKE pattern ends with its escape character"))?;
                tokens.push(LikeToken::Literal(escaped));
            } else {
                tokens.push(match character { '%' => LikeToken::Any, '_' => LikeToken::One, _ => LikeToken::Literal(character) });
            }
        }
        Ok(Self { tokens, insensitive, binary })
    }

    pub(crate) fn token_storage_bytes(&self) -> usize { self.tokens.capacity() * size_of::<LikeToken>() }

    pub(crate) fn matcher_scratch_bytes(&self) -> usize { 2 * (self.tokens.len() + 1).max(8) }

    pub(crate) fn search(&self,value: &Value,negated: bool,context: &EvalContext<'_>) -> Result<Value> {
        context.reserve(value.retained_bytes()?.checked_mul(16).ok_or_else(overflow)?)?;
        let source_hex;
        let source = match value {
            Value::Utf8(source) if !self.binary => source.as_str(),
            Value::Binary(source) | Value::FixedSizeBinary(source) if self.binary => { source_hex = hex(source);source_hex.as_str() }
            _ => return Err(crate::numeric::inapplicable("like",&[value])),
        };
        context.reserve(self.tokens.len().checked_add(1).and_then(|positions| positions.checked_mul(2)).ok_or_else(overflow)?)?;
        Ok(Value::Bool(self.matches(source) != negated))
    }

    fn matches(&self,source: &str) -> bool { self.matches_in(source,&mut Vec::new(),&mut Vec::new()) }

    /// Simulates the pattern's automaton: `active[i]` holds when the input read so far can leave the first `i` tokens matched.
    /// The two state vectors are scratch that a caller matching many inputs reuses.
    pub(crate) fn matches_in(&self,source: &str,active: &mut Vec<bool>,next: &mut Vec<bool>) -> bool {
        let terminator = |c: char| matches!(c,'\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}');
        let width = self.tokens.len() + 1;
        active.clear();
        active.resize(width,false);
        next.clear();
        next.resize(width,false);
        let close = |states: &mut [bool]| for index in 0..self.tokens.len() { if states[index] && matches!(self.tokens[index],LikeToken::Any) { states[index + 1] = true; } };
        active[0] = true;
        close(&mut active[..]);
        for character in source.chars() {
            next.iter_mut().for_each(|state| *state = false);
            for (index,token) in self.tokens.iter().enumerate() {
                if !active[index] { continue; }
                match *token {
                    LikeToken::Any => if !terminator(character) { next[index] = true; },
                    LikeToken::One => if !terminator(character) { next[index + 1] = true; },
                    LikeToken::Literal(literal) => if literal == character || (self.insensitive && literal.to_lowercase().eq(character.to_lowercase())) { next[index + 1] = true; },
                }
            }
            close(&mut next[..]);
            std::mem::swap(active,next);
            if !active.iter().any(|state| *state) { return false; }
        }
        active[self.tokens.len()]
    }
}

pub(crate) fn like(value: &Value,needle: &Value,escape: Option<char>,insensitive: bool,negated: bool,context: &EvalContext<'_>) -> Result<Value> {
    if crate::compare::nullish(value) || crate::compare::nullish(needle) { return Ok(Value::Null); }
    with_scratch(context, |context| compile_like(needle,escape,insensitive,context)?.search(value,negated,context))
}

pub(crate) fn matches(args: &[Value], context: &EvalContext<'_>) -> Result<Value> {
    with_scratch(context, |context| {
        let pattern = RegexProgram::compile(text(&args[1])?, text(&args[2])?, context.allocation)?;
        pattern.search(text(&args[0])?, context.allocation).map(Value::Bool)
    })
}

/// Charges a boolean match's compilation and search to a child scope released with the pattern,
/// so a row-by-row evaluation retains none of them.
fn with_scratch(context: &EvalContext<'_>, evaluate: impl FnOnce(&EvalContext<'_>) -> Result<Value>) -> Result<Value> {
    let Some(allocation) = context.allocation else { return evaluate(context); };
    let scratch = allocation.scratch();
    evaluate(&EvalContext { allocation: Some(&scratch), ..*context })
}

pub(crate) fn replace(args: &[Value], context: &EvalContext<'_>) -> Result<Value> {
    let source = text(&args[0])?;
    CompiledReplacement::compile(
        text(&args[1])?,
        text(&args[2])?,
        args.get(3).map(text).transpose()?.unwrap_or(""),
        context.allocation,
    )?
    .replace(source, context.allocation)
    .map(Value::Utf8)
}

//! Single RTDB SQL lexer producing spanned tokens over [`Lexicon`](rtdb_sql_ident::Lexicon)
//! and [`ParseBudget`](crate::budget::ParseBudget) (Pass I §3.1).

use crate::budget::ParseBudget;
use crate::diagnostic::{Found, ParseError, Span, SyntaxError};
use rtdb_sql_ident::{Keyword, Lexicon};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lexer_step;

use lexer_step::{Lead, Quoted};

/// One punctuation or operator symbol.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Punct {
    Comma,
    Dot,
    Semi,
    Colon,
    Question,
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Concat,
    Tilde,
    Ampersand,
    Plus,
    Minus,
    Asterisk,
    Solidus,
    Percent,
    BitwiseOr,
    BitwiseXor,
    ShiftLeft,
    ShiftRight,
    Equal,
    NotEqual,
    LtGt,
    Lt,
    Gt,
    Le,
    Ge,
    PgCast,
    PgRegexI,
    PgNotRegex,
    PgNotRegexI,
    JsonArrow,
    JsonArrowText,
    JsonPath,
    JsonPathText,
}

impl Punct {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Comma => ",",
            Self::Dot => ".",
            Self::Semi => ";",
            Self::Colon => ":",
            Self::Question => "?",
            Self::LParen => "(",
            Self::RParen => ")",
            Self::LBracket => "[",
            Self::RBracket => "]",
            Self::LBrace => "{",
            Self::RBrace => "}",
            Self::Concat => "||",
            Self::Tilde => "~",
            Self::Ampersand => "&",
            Self::Plus => "+",
            Self::Minus => "-",
            Self::Asterisk => "*",
            Self::Solidus => "/",
            Self::Percent => "%",
            Self::BitwiseOr => "|",
            Self::BitwiseXor => "#",
            Self::ShiftLeft => "<<",
            Self::ShiftRight => ">>",
            Self::Equal => "=",
            Self::NotEqual => "!=",
            Self::LtGt => "<>",
            Self::Lt => "<",
            Self::Gt => ">",
            Self::Le => "<=",
            Self::Ge => ">=",
            Self::PgCast => "::",
            Self::PgRegexI => "~*",
            Self::PgNotRegex => "!~",
            Self::PgNotRegexI => "!~*",
            Self::JsonArrow => "->",
            Self::JsonArrowText => "->>",
            Self::JsonPath => "#>",
            Self::JsonPathText => "#>>",
        }
    }
}

/// Token payload without whitespace/comments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TokenKind {
    Word {
        raw: String,
        keyword: Option<Keyword>,
    },
    QuotedIdent(String),
    Number(String),
    SingleQuotedString(String),
    EscapedString(String),
    DollarQuotedString {
        tag: Option<String>,
        value: String,
    },
    /// One-based positional parameter, with zero representing an invalid or overflowing ordinal.
    PositionalParam(usize),
    Punct(Punct),
    Eof,
}

impl TokenKind {
    pub fn describe(&self) -> String {
        match self {
            Self::Word { raw, .. } | Self::Number(raw) => raw.clone(),
            Self::QuotedIdent(s) => format!("\"{s}\""),
            Self::SingleQuotedString(_) => "string literal".into(),
            Self::EscapedString(_) => "escaped string literal".into(),
            Self::DollarQuotedString { .. } => "dollar-quoted string".into(),
            Self::PositionalParam(n) => format!("${n}"),
            Self::Punct(p) => p.as_str().into(),
            Self::Eof => "end of input".into(),
        }
    }
}

/// A spanned SQL token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Token {
    pub kind: TokenKind,
    pub span: Span,
}

/// Passive lexer turning one SQL source string into spanned tokens under a [`ParseBudget`].
pub struct Lexer<'a> {
    source: &'a str,
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Lexer<'a> {
    pub fn new(source: &'a str) -> Self {
        Self {
            source,
            bytes: source.as_bytes(),
            pos: 0,
        }
    }

    /// Tokenizes the entire source string, skipping whitespace and comments, and appending `Eof`.
    pub fn tokenize(mut self, budget: &mut ParseBudget) -> Result<Vec<Token>, ParseError> {
        let mut tokens = Vec::new();
        loop {
            self.skip_trivia()?;
            let start = self.pos;
            if start >= self.bytes.len() {
                tokens.push(Token {
                    kind: TokenKind::Eof,
                    span: Span::empty(start),
                });
                break;
            }
            budget.charge_work(1)?;
            let kind = self.next_token_kind()?;
            let end = self.pos;
            budget.charge_bytes(std::mem::size_of::<Token>() + (end - start))?;
            tokens.push(Token {
                kind,
                span: Span::new(start, end),
            });
        }
        Ok(tokens)
    }

    /// The span of each token, without `Eof`. The caller passes a text that `tokenize` admitted before, so no budget is charged.
    pub fn token_spans(mut self) -> Result<Vec<Span>, ParseError> {
        let mut spans = Vec::new();
        loop {
            self.skip_trivia()?;
            let start = self.pos;
            if start >= self.bytes.len() {
                return Ok(spans);
            }
            self.next_token_kind()?;
            spans.push(Span::new(start, self.pos));
        }
    }

    #[allow(clippy::indexing_slicing, reason = "Outside a comment, `pos` moves only past whole characters of the source.")]
    fn rest(&self) -> &'a str {
        &self.source[self.pos..]
    }

    #[allow(clippy::indexing_slicing, reason = "`start` is an earlier `pos`, and both are character boundaries of the source.")]
    fn since(&self, start: usize) -> &'a str {
        &self.source[start..self.pos]
    }

    fn next_char(&mut self) -> Option<char> {
        let ch = self.rest().chars().next()?;
        self.pos += ch.len_utf8();
        Some(ch)
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn peek_at(&self, offset: usize) -> Option<u8> {
        self.bytes.get(self.pos + offset).copied()
    }

    fn skip_trivia(&mut self) -> Result<(), ParseError> {
        loop {
            self.pos = lexer_step::space_end(self.bytes, self.pos);
            if !self.skip_comment()? {
                return Ok(());
            }
        }
    }

    /// Skips the comment at `pos`. False where none begins there.
    fn skip_comment(&mut self) -> Result<bool, ParseError> {
        let start = self.pos;
        if lexer_step::pair_at(self.bytes, start, b'-', b'-') {
            self.pos = lexer_step::line_end(self.bytes, start + 2);
            return Ok(true);
        }
        if !lexer_step::pair_at(self.bytes, start, b'/', b'*') {
            return Ok(false);
        }
        self.pos = lexer_step::comment_end(self.bytes, start + 2)
            .ok_or_else(|| unterminated(start, self.bytes.len(), "Unterminated block comment"))?;
        Ok(true)
    }

    fn next_token_kind(&mut self) -> Result<TokenKind, ParseError> {
        let start = self.pos;
        let Some(first) = self.peek() else { return Ok(TokenKind::Eof) };
        let lead = lexer_step::lead(first, self.peek_at(1), self.peek_at(2));
        self.lex_led(lead, first, start)
    }

    fn lex_led(&mut self, lead: Lead, first: u8, start: usize) -> Result<TokenKind, ParseError> {
        match lead {
            Lead::Escaped => self.lex_escaped_string(start).map(TokenKind::EscapedString),
            Lead::Unicode => Err(unicode_string(start)),
            Lead::Text => self.lex_single_quoted_string(start).map(TokenKind::SingleQuotedString),
            Lead::Name => self.lex_quoted_ident(start, first).map(TokenKind::QuotedIdent),
            Lead::Parameter | Lead::Dollar => self.lex_dollar(lead, start),
            // It begins with an ASCII digit; a leading '.' is rejected as syntax error.
            Lead::Number => Ok(TokenKind::Number(self.lex_number(start))),
            Lead::Word => Ok(self.lex_word(start)),
            Lead::Symbol => self.lex_symbol(start),
        }
    }

    fn lex_dollar(&mut self, lead: Lead, start: usize) -> Result<TokenKind, ParseError> {
        if let Lead::Parameter = lead { return Ok(self.lex_positional_param()); }
        self.try_lex_dollar_quoted_string(start)?.ok_or_else(|| lone_dollar(start))
    }

    /// Punctuation and operators.
    fn lex_symbol(&mut self, start: usize) -> Result<TokenKind, ParseError> {
        if let Some(punct) = self.try_lex_punct() {
            return Ok(TokenKind::Punct(punct));
        }
        let Some(ch) = self.next_char() else { return Ok(TokenKind::Eof) };
        Err(SyntaxError::with_detail(
            Span::new(start, self.pos),
            Found::InvalidLexeme(format!("unexpected character '{ch}'")),
            "Invalid character in SQL source",
        )
        .into())
    }

    /// What `ch`, which was just read, does in a lexeme between two `quote`s. The second of two quotes is read with the first.
    fn quoted(&mut self, ch: char, quote: u8) -> Quoted {
        let step = lexer_step::quoted(ch == quote as char, self.peek() == Some(quote));
        if let Quoted::Doubled = step { self.pos += 1; }
        step
    }

    fn lex_single_quoted_string(&mut self, start: usize) -> Result<String, ParseError> {
        self.pos += 1;
        let mut out = String::new();
        while let Some(ch) = self.next_char() {
            if ch == '\n' {
                return Err(line_feed(start, self.pos));
            }
            if let Quoted::Closes = self.quoted(ch, b'\'') {
                return Ok(out);
            }
            out.push(ch);
        }
        Err(unterminated(start, self.pos, "Unterminated string literal"))
    }

    /// `start` is the `E` before the quote.
    fn lex_escaped_string(&mut self, start: usize) -> Result<String, ParseError> {
        self.pos += 2;
        let mut out = String::new();
        while let Some(ch) = self.next_char() {
            if ch == '\\' {
                out.push(self.lex_escape(start)?);
                continue;
            }
            if let Quoted::Closes = self.quoted(ch, b'\'') {
                return Ok(out);
            }
            out.push(ch);
        }
        Err(unterminated(start, self.pos, "Unterminated escaped string literal"))
    }

    /// The character that the one behind a backslash stands for.
    fn lex_escape(&mut self, start: usize) -> Result<char, ParseError> {
        self.next_char()
            .map(lexer_step::unescaped)
            .ok_or_else(|| unterminated(start, self.pos, "Unterminated escape sequence in string literal"))
    }

    fn lex_quoted_ident(&mut self, start: usize, delim: u8) -> Result<String, ParseError> {
        self.pos += 1;
        let mut out = String::new();
        let mut segment_start = start;
        while let Some(ch) = self.next_char() {
            if ch == '/' {
                return Err(slash_in_name(segment_start, self.pos, self.since(segment_start)));
            }
            match self.quoted(ch, delim) {
                Quoted::Closes => return Ok(out),
                Quoted::Doubled => {
                    segment_start = self.pos - 1;
                    out.push(ch);
                }
                Quoted::Plain => {}
            }
            out.push(ch);
        }
        Err(unterminated(start, self.pos, "Unterminated quoted identifier"))
    }

    fn lex_positional_param(&mut self) -> TokenKind {
        let start = self.pos + 1;
        self.pos = lexer_step::digit_end(self.bytes, start);
        TokenKind::PositionalParam(self.since(start).parse().unwrap_or(0))
    }

    /// The tag of the dollar-quoted string at `pos`, and the text behind its opening delimiter.
    fn dollar_opened(&self) -> Option<(&'a str, &'a str)> {
        self.rest()
            .strip_prefix('$')
            .and_then(|rest| rest.split_once('$'))
            .filter(|(tag, _)| lexer_step::is_tag(tag.as_bytes()))
    }

    /// Match `$[tag]$...$[tag]$`
    fn try_lex_dollar_quoted_string(&mut self, start: usize) -> Result<Option<TokenKind>, ParseError> {
        let Some((tag, body)) = self.dollar_opened() else { return Ok(None) };
        let delim = format!("${tag}$");
        let (value, _) = body.split_once(delim.as_str())
            .ok_or_else(|| unterminated(start, self.bytes.len(), "Unterminated dollar-quoted string literal"))?;
        self.pos += delim.len() * 2 + value.len();
        Ok(Some(TokenKind::DollarQuotedString {
            tag: (!tag.is_empty()).then(|| tag.to_owned()),
            value: value.to_owned(),
        }))
    }

    fn lex_number(&mut self, start: usize) -> String {
        let whole = lexer_step::digit_end(self.bytes, start);
        let fraction = lexer_step::fraction_end(self.bytes, whole);
        self.pos = lexer_step::exponent_end(self.bytes, fraction);
        self.since(start).to_owned()
    }

    fn lex_word(&mut self, start: usize) -> TokenKind {
        self.pos = lexer_step::word_end(self.bytes, start);
        let raw = self.since(start).to_owned();
        let keyword = Lexicon::lookup(&raw);
        TokenKind::Word { raw, keyword }
    }

    fn try_lex_punct(&mut self) -> Option<Punct> {
        let rest = self.rest();
        let &(spelling, punct) = PUNCTS.iter().find(|(spelling, _)| rest.starts_with(*spelling))?;
        self.pos += spelling.len();
        Some(punct)
    }
}

/// The spelling of each symbol. A longer one stands before each of its beginnings.
const PUNCTS: &[(&str, Punct)] = &[
    ("->>", Punct::JsonArrowText),
    ("#>>", Punct::JsonPathText),
    ("!~*", Punct::PgNotRegexI),
    ("||", Punct::Concat),
    ("->", Punct::JsonArrow),
    ("#>", Punct::JsonPath),
    ("<<", Punct::ShiftLeft),
    (">>", Punct::ShiftRight),
    ("!=", Punct::NotEqual),
    ("<>", Punct::LtGt),
    ("<=", Punct::Le),
    (">=", Punct::Ge),
    ("::", Punct::PgCast),
    ("~*", Punct::PgRegexI),
    ("!~", Punct::PgNotRegex),
    (",", Punct::Comma),
    (".", Punct::Dot),
    (";", Punct::Semi),
    (":", Punct::Colon),
    ("?", Punct::Question),
    ("(", Punct::LParen),
    (")", Punct::RParen),
    ("[", Punct::LBracket),
    ("]", Punct::RBracket),
    ("{", Punct::LBrace),
    ("}", Punct::RBrace),
    ("~", Punct::Tilde),
    ("&", Punct::Ampersand),
    ("+", Punct::Plus),
    ("-", Punct::Minus),
    ("*", Punct::Asterisk),
    ("/", Punct::Solidus),
    ("%", Punct::Percent),
    ("|", Punct::BitwiseOr),
    ("#", Punct::BitwiseXor),
    ("=", Punct::Equal),
    ("<", Punct::Lt),
    (">", Punct::Gt),
];

/// The refusal of a lexeme that the end of the text cuts off.
fn unterminated(start: usize, end: usize, detail: &'static str) -> ParseError {
    SyntaxError::with_detail(Span::new(start, end), Found::EndOfInput, detail).into()
}

fn unicode_string(start: usize) -> ParseError {
    SyntaxError::with_detail(
        Span { start, end: start + 3 },
        Found::InvalidLexeme("Unicode string prefix".into()),
        "Unicode escape string literals are unsupported",
    )
    .into()
}

fn lone_dollar(start: usize) -> ParseError {
    SyntaxError::with_detail(
        Span::new(start, start + 1),
        Found::Token("$".into()),
        "Unexpected '$' outside positional parameter or dollar-quoted string",
    )
    .into()
}

fn line_feed(start: usize, end: usize) -> ParseError {
    SyntaxError::with_detail(
        Span::new(start, end),
        Found::InvalidLexeme("line feed in string literal".into()),
        "A regular SQL string literal cannot contain a line feed",
    )
    .into()
}

fn slash_in_name(start: usize, end: usize, segment: &str) -> ParseError {
    SyntaxError::with_detail(
        Span::new(start, end),
        Found::InvalidLexeme(segment.to_owned()),
        format!("Invalid delimited identifier: '{segment}'"),
    )
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;

    fn lex(sql: &str) -> Result<Vec<Token>, ParseError> {
        let mut budget = ParseBudget::new(MemoryBudget::new(4 << 20));
        Lexer::new(sql).tokenize(&mut budget)
    }

    #[test]
    fn lexer_handles_keywords_quotes_numbers_comments_and_operators() {
        let tokens = lex("SELECT \"a\"\"b\", 'hi''there', E'x\\ny', $1, a::int -- line\n /* nested /* ok */ */ + 1.5e-2")
            .unwrap();
        assert!(matches!(&tokens[0].kind, TokenKind::Word { keyword: Some(kw), .. } if kw.canonical == "SELECT"));
        assert_eq!(tokens[1].kind, TokenKind::QuotedIdent("a\"\"b".into()));
        assert_eq!(tokens[3].kind, TokenKind::SingleQuotedString("hi'there".into()));
        assert_eq!(tokens[5].kind, TokenKind::EscapedString("x\ny".into()));
        assert_eq!(tokens[7].kind, TokenKind::PositionalParam(1));
        assert_eq!(tokens[10].kind, TokenKind::Punct(Punct::PgCast));
        assert_eq!(tokens[12].kind, TokenKind::Punct(Punct::Plus));
        assert_eq!(tokens[13].kind, TokenKind::Number("1.5e-2".into()));
        assert_eq!(tokens.last().unwrap().kind, TokenKind::Eof);
    }

    #[test]
    fn lexer_handles_dollar_quoted_strings_and_backtick_idents() {
        let tokens = lex("SELECT $$raw 'text'$$, $tag$body$tag$, `a``b`").unwrap();
        assert_eq!(
            tokens[1].kind,
            TokenKind::DollarQuotedString { tag: None, value: "raw 'text'".into() }
        );
        assert_eq!(
            tokens[3].kind,
            TokenKind::DollarQuotedString { tag: Some("tag".into()), value: "body".into() }
        );
        assert_eq!(tokens[5].kind, TokenKind::QuotedIdent("a``b".into()));
    }

    #[test]
    fn lexer_charges_parse_budget() {
        let mut budget = ParseBudget::with_limits(MemoryBudget::new(1 << 20), 64, 3);
        let err = Lexer::new("SELECT 1, 2, 3, 4").tokenize(&mut budget).unwrap_err();
        assert!(matches!(err, ParseError::Budget(_)));
    }
}

//! Single RTDB SQL lexer producing spanned tokens over [`Lexicon`](crate::lexicon::Lexicon)
//! and [`ParseBudget`](crate::budget::ParseBudget) (Pass I §3.1).

use crate::budget::ParseBudget;
use crate::diagnostic::{Found, ParseError, Span, SyntaxError};
use crate::lexicon::{Keyword, Lexicon};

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
    /// Positional parameter `$1`, `$2`, ... (1-based index as written).
    PositionalParam(usize),
    Punct(Punct),
    Eof,
}

impl TokenKind {
    pub fn describe(&self) -> String {
        match self {
            Self::Word { raw, .. } => raw.clone(),
            Self::QuotedIdent(s) => format!("\"{s}\""),
            Self::Number(n) => n.clone(),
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

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn peek_at(&self, offset: usize) -> Option<u8> {
        self.bytes.get(self.pos + offset).copied()
    }

    fn skip_trivia(&mut self) -> Result<(), ParseError> {
        loop {
            while let Some(b) = self.peek() {
                if b.is_ascii_whitespace() {
                    self.pos += 1;
                } else {
                    break;
                }
            }
            if self.peek() == Some(b'-') && self.peek_at(1) == Some(b'-') {
                self.pos += 2;
                while let Some(b) = self.peek() {
                    self.pos += 1;
                    if b == b'\n' {
                        break;
                    }
                }
                continue;
            }
            if self.peek() == Some(b'/') && self.peek_at(1) == Some(b'*') {
                let comment_start = self.pos;
                self.pos += 2;
                let mut depth = 1usize;
                while depth > 0 {
                    if self.pos + 1 < self.bytes.len()
                        && self.bytes[self.pos] == b'/'
                        && self.bytes[self.pos + 1] == b'*'
                    {
                        depth += 1;
                        self.pos += 2;
                    } else if self.pos + 1 < self.bytes.len()
                        && self.bytes[self.pos] == b'*'
                        && self.bytes[self.pos + 1] == b'/'
                    {
                        depth -= 1;
                        self.pos += 2;
                    } else if self.pos < self.bytes.len() {
                        self.pos += 1;
                    } else {
                        return Err(SyntaxError::with_detail(
                            Span::new(comment_start, self.pos),
                            Found::EndOfInput,
                            "Unterminated block comment",
                        )
                        .into());
                    }
                }
                continue;
            }
            break;
        }
        Ok(())
    }

    fn next_token_kind(&mut self) -> Result<TokenKind, ParseError> {
        let start = self.pos;
        let b = self.bytes[start];

        // Prefixed string literals: E'...' (case-insensitive)
        if matches!(b, b'e' | b'E') && self.peek_at(1) == Some(b'\'') {
            self.pos += 1;
            return Ok(TokenKind::EscapedString(self.lex_escaped_string(start)?));
        }

        if matches!(b, b'u' | b'U') && self.bytes.get(start + 1..start + 3) == Some(b"&'") {
            return Err(SyntaxError::with_detail(
                Span { start, end: start + 3 },
                Found::InvalidLexeme("Unicode string prefix".into()),
                "Unicode escape string literals are unsupported",
            ).into());
        }

        // Single-quoted string
        if b == b'\'' {
            return Ok(TokenKind::SingleQuotedString(self.lex_single_quoted_string(start)?));
        }

        // Delimited identifier ("..." or `...`)
        if b == b'"' || b == b'`' {
            return Ok(TokenKind::QuotedIdent(self.lex_quoted_ident(start, b)?));
        }

        // Dollar-quoted string or positional parameter ($1, $2, ...)
        if b == b'$' {
            if self.peek_at(1).is_some_and(|c| c.is_ascii_digit()) {
                return self.lex_positional_param(start);
            }
            if let Some(tok) = self.try_lex_dollar_quoted_string(start)? {
                return Ok(tok);
            }
            return Err(SyntaxError::with_detail(
                Span::new(start, start + 1),
                Found::Token("$".into()),
                "Unexpected '$' outside positional parameter or dollar-quoted string",
            )
            .into());
        }

        // Number literal (must begin with ASCII digit; leading '.' is rejected as syntax error)
        if b.is_ascii_digit() {
            return Ok(TokenKind::Number(self.lex_number(start)));
        }

        // Identifier / keyword (ASCII letter or '_')
        if is_ident_start(&self.source[start..]) {
            return Ok(self.lex_word(start));
        }

        // Punctuation and operators (longest match first)
        if let Some(punct) = self.try_lex_punct() {
            return Ok(TokenKind::Punct(punct));
        }

        let ch = self.source[start..].chars().next().unwrap();
        self.pos += ch.len_utf8();
        Err(SyntaxError::with_detail(
            Span::new(start, self.pos),
            Found::InvalidLexeme(format!("unexpected character '{ch}'")),
            "Invalid character in SQL source",
        )
        .into())
    }

    fn lex_single_quoted_string(&mut self, start: usize) -> Result<String, ParseError> {
        debug_assert_eq!(self.bytes[self.pos], b'\'');
        self.pos += 1;
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            let ch = self.source[self.pos..].chars().next().unwrap();
            self.pos += ch.len_utf8();
            if ch == '\n' {
                return Err(SyntaxError::with_detail(
                    Span::new(start, self.pos),
                    Found::InvalidLexeme("line feed in string literal".into()),
                    "A regular SQL string literal cannot contain a line feed",
                )
                .into());
            }
            if ch == '\'' {
                if self.peek() == Some(b'\'') {
                    self.pos += 1;
                    out.push('\'');
                } else {
                    return Ok(out);
                }
            } else {
                out.push(ch);
            }
        }
        Err(SyntaxError::with_detail(
            Span::new(start, self.pos),
            Found::EndOfInput,
            "Unterminated string literal",
        )
        .into())
    }

    fn lex_escaped_string(&mut self, start: usize) -> Result<String, ParseError> {
        debug_assert_eq!(self.bytes[self.pos], b'\'');
        self.pos += 1;
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            let ch = self.source[self.pos..].chars().next().unwrap();
            self.pos += ch.len_utf8();
            if ch == '\'' {
                if self.peek() == Some(b'\'') {
                    self.pos += 1;
                    out.push('\'');
                } else {
                    return Ok(out);
                }
            } else if ch == '\\' {
                if self.pos >= self.bytes.len() {
                    return Err(SyntaxError::with_detail(
                        Span::new(start, self.pos),
                        Found::EndOfInput,
                        "Unterminated escape sequence in string literal",
                    )
                    .into());
                }
                let esc = self.source[self.pos..].chars().next().unwrap();
                self.pos += esc.len_utf8();
                match esc {
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    'b' => out.push('\u{0008}'),
                    'f' => out.push('\u{000C}'),
                    '\\' => out.push('\\'),
                    '\'' => out.push('\''),
                    other => out.push(other),
                }
            } else {
                out.push(ch);
            }
        }
        Err(SyntaxError::with_detail(
            Span::new(start, self.pos),
            Found::EndOfInput,
            "Unterminated escaped string literal",
        )
        .into())
    }

    fn lex_quoted_ident(&mut self, start: usize, delim: u8) -> Result<String, ParseError> {
        debug_assert_eq!(self.bytes[self.pos], delim);
        let delim_char = delim as char;
        self.pos += 1;
        let mut out = String::new();
        let mut segment_start = start;
        while self.pos < self.bytes.len() {
            let ch = self.source[self.pos..].chars().next().unwrap();
            self.pos += ch.len_utf8();
            if ch == '/' {
                return Err(SyntaxError::with_detail(
                    Span::new(segment_start, self.pos),
                    Found::InvalidLexeme(self.source[segment_start..self.pos].to_owned()),
                    format!("Invalid delimited identifier: '{}'", &self.source[segment_start..self.pos]),
                )
                .into());
            }
            if ch == delim_char {
                if self.peek() == Some(delim) {
                    segment_start = self.pos;
                    self.pos += 1;
                    out.push(delim_char);
                    out.push(delim_char);
                } else {
                    return Ok(out);
                }
            } else {
                out.push(ch);
            }
        }
        Err(SyntaxError::with_detail(
            Span::new(start, self.pos),
            Found::EndOfInput,
            "Unterminated quoted identifier",
        )
        .into())
    }

    fn lex_positional_param(&mut self, start: usize) -> Result<TokenKind, ParseError> {
        self.pos += 1;
        let num_start = self.pos;
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.pos += 1;
        }
        let num_str = &self.source[num_start..self.pos];
        let index: usize = num_str.parse().map_err(|_| {
            SyntaxError::with_detail(
                Span::new(start, self.pos),
                Found::Token(format!("${num_str}")),
                "Positional parameter index overflow",
            )
        })?;
        if index == 0 {
            return Err(SyntaxError::with_detail(
                Span::new(start, self.pos),
                Found::Token("$0".into()),
                "Positional parameters are 1-based",
            )
            .into());
        }
        Ok(TokenKind::PositionalParam(index))
    }

    fn try_lex_dollar_quoted_string(&mut self, start: usize) -> Result<Option<TokenKind>, ParseError> {
        // Match `$[tag]$...$[tag]$`
        let mut scan = start + 1;
        while scan < self.bytes.len() {
            let c = self.bytes[scan];
            if c == b'$' {
                let tag_str = &self.source[start + 1..scan];
                let delim = &self.source[start..=scan];
                let content_start = scan + 1;
                if let Some(rel_end) = self.source[content_start..].find(delim) {
                    let value = self.source[content_start..content_start + rel_end].to_owned();
                    self.pos = content_start + rel_end + delim.len();
                    let tag = if tag_str.is_empty() {
                        None
                    } else {
                        Some(tag_str.to_owned())
                    };
                    return Ok(Some(TokenKind::DollarQuotedString { tag, value }));
                }
                return Err(SyntaxError::with_detail(
                    Span::new(start, self.bytes.len()),
                    Found::EndOfInput,
                    "Unterminated dollar-quoted string literal",
                )
                .into());
            }
            if !(c.is_ascii_alphanumeric() || c == b'_') {
                return Ok(None);
            }
            scan += 1;
        }
        Ok(None)
    }

    fn lex_number(&mut self, start: usize) -> String {
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.pos += 1;
        }
        if self.peek() == Some(b'.') && self.peek_at(1).is_some_and(|c| c.is_ascii_digit()) {
            self.pos += 1;
            while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        if self.peek().is_some_and(|c| matches!(c, b'e' | b'E')) {
            let save = self.pos;
            self.pos += 1;
            if self.peek().is_some_and(|c| matches!(c, b'+' | b'-')) {
                self.pos += 1;
            }
            let exp_start = self.pos;
            while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                self.pos += 1;
            }
            if self.pos == exp_start {
                self.pos = save;
            }
        }
        self.source[start..self.pos].to_owned()
    }

    fn lex_word(&mut self, start: usize) -> TokenKind {
        while self.pos < self.bytes.len() {
            let ch = self.source[self.pos..].chars().next().unwrap();
            if is_ident_continue(ch) {
                self.pos += ch.len_utf8();
            } else {
                break;
            }
        }
        let raw = self.source[start..self.pos].to_owned();
        let keyword = Lexicon::lookup(&raw);
        TokenKind::Word { raw, keyword }
    }

    fn try_lex_punct(&mut self) -> Option<Punct> {
        let rest = &self.source[self.pos..];
        const TABLE: &[(&str, Punct)] = &[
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
        for &(spelling, punct) in TABLE {
            if rest.starts_with(spelling) {
                self.pos += spelling.len();
                return Some(punct);
            }
        }
        None
    }
}

fn is_ident_start(rest: &str) -> bool {
    rest.as_bytes()
        .first()
        .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
}

fn is_ident_continue(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_' || ch == '$'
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

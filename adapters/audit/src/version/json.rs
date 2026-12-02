//! Strict JSON and RFC 8785 (JCS) under note 27 section 5's profile.
//!
//! One encoder for every byte a version is made of: the producer writes its
//! payload and attestation through [`canonicalize`], and the verifier parses a
//! file with [`parse_strict`] and refuses it unless [`canonicalize`] gives the
//! same bytes back.
//!
//! Strings are held as UTF-16 code units, as JavaScript holds them, for two
//! reasons. RFC 8785 sorts object members by UTF-16 code units, which is then
//! the plain order of the stored keys. And a lone surrogate escape (`"\ud800"`)
//! is valid JSON text that no Rust `String` can hold: it is kept here and
//! refused by the encoder with `bad-string`, the code the reference script
//! gives it, rather than by the parser with another.
//!
//! The parser does not recurse, refuses a level of nesting past
//! [`MAX_DEPTH`] as soon as it opens, and refuses an integer literal of more
//! than [`MAX_INTEGER_DIGITS`] digits before converting it, so no input decides
//! its result through a recursion or a conversion limit. Each refusal carries
//! the code of note 27 section 10, step 1.

use std::fmt::{self, Display, Formatter};

/// Levels of arrays and objects a file may nest (a payload uses 2, an
/// attestation 3).
pub const MAX_DEPTH: usize = 8;

/// The most digits an integer literal may have before it is converted.
pub const MAX_INTEGER_DIGITS: usize = 16;

/// The largest integer the profile encodes, 2^53 - 1.
pub const MAX_INTEGER: i64 = (1 << 53) - 1;

/// A string as UTF-16 code units.
pub type Utf16 = Vec<u16>;

/// A JSON value as the strict parser reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Json {
    /// `null`.
    Null,
    /// `true` or `false`.
    Bool(bool),
    /// An integer of at most [`MAX_INTEGER_DIGITS`] digits.
    Int(i64),
    /// A string, as UTF-16 code units.
    Str(Utf16),
    /// An array.
    Array(Vec<Json>),
    /// An object's members in the order they were written.
    Object(Vec<(Utf16, Json)>),
}

impl Json {
    /// A string value from Rust text.
    pub fn str(text: &str) -> Self {
        Self::Str(text.encode_utf16().collect())
    }

    /// An object from members named by Rust text.
    pub fn object(members: Vec<(&str, Json)>) -> Self {
        Self::Object(
            members
                .into_iter()
                .map(|(key, value)| (key.encode_utf16().collect(), value))
                .collect(),
        )
    }

    /// The member `key` of an object, `None` otherwise.
    pub fn get(&self, key: &str) -> Option<&Json> {
        let Self::Object(members) = self else {
            return None;
        };
        members
            .iter()
            .find(|(name, _)| name.iter().copied().eq(key.encode_utf16()))
            .map(|(_, value)| value)
    }

    /// The text of a string value with no lone surrogate, `None` otherwise.
    pub fn as_text(&self) -> Option<String> {
        match self {
            Self::Str(units) => String::from_utf16(units).ok(),
            _ => None,
        }
    }

    /// Whether this is a string equal to `text`.
    pub fn is_text(&self, text: &str) -> bool {
        matches!(self, Self::Str(units) if units.iter().copied().eq(text.encode_utf16()))
    }

    /// The member names of an object, as text where they have one.
    pub fn keys(&self) -> Option<Vec<String>> {
        match self {
            Self::Object(members) => Some(
                members
                    .iter()
                    .map(|(name, _)| String::from_utf16_lossy(name))
                    .collect(),
            ),
            _ => None,
        }
    }
}

/// Why bytes are not a strict JSON text, or a value has no encoding under the
/// profile: a code of note 27 section 10, step 1, and a reason for people.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// The result code.
    pub code: &'static str,
    /// What was wrong, in words.
    pub reason: String,
}

impl Refusal {
    pub(crate) fn new(code: &'static str, reason: impl Into<String>) -> Self {
        Self {
            code,
            reason: reason.into(),
        }
    }
}

impl Display for Refusal {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.reason)
    }
}

impl std::error::Error for Refusal {}

// -----------------------------------------------------------------------------
// The encoder
// -----------------------------------------------------------------------------

fn encode_string(units: &[u16], out: &mut String) -> Result<(), Refusal> {
    out.push('"');
    for unit in char::decode_utf16(units.iter().copied()) {
        let ch = unit.map_err(|_| {
            Refusal::new(
                "bad-string",
                "a string holds a lone surrogate, which has no UTF-8 encoding",
            )
        })?;
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if u32::from(c) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
    Ok(())
}

fn encode(value: &Json, out: &mut String) -> Result<(), Refusal> {
    match value {
        Json::Null => out.push_str("null"),
        Json::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Json::Int(n) => {
            if n.unsigned_abs() > MAX_INTEGER.unsigned_abs() {
                return Err(Refusal::new(
                    "integer-out-of-range",
                    format!("{n} is outside the integers the profile encodes (at most 2^53 - 1)"),
                ));
            }
            out.push_str(&n.to_string());
        }
        Json::Str(units) => encode_string(units, out)?,
        Json::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                encode(item, out)?;
            }
            out.push(']');
        }
        Json::Object(members) => {
            // RFC 8785 section 3.2.3: members sorted by their names' UTF-16
            // code units, which is the order of the stored keys.
            let mut sorted: Vec<&(Utf16, Json)> = members.iter().collect();
            sorted.sort_by(|a, b| a.0.cmp(&b.0));
            out.push('{');
            for (i, (key, member)) in sorted.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                encode_string(key, out)?;
                out.push(':');
                encode(member, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

/// The RFC 8785 bytes of `value` under note 27's profile: no whitespace,
/// members sorted by UTF-16 code units, integers within 2^53 - 1, strings
/// escaped as RFC 8785 section 3.2.2.2 has it. Refuses an integer out of
/// range (`integer-out-of-range`) and a lone surrogate (`bad-string`).
///
/// The parser holds its nesting to [`MAX_DEPTH`], and the producer writes two
/// or three levels, so the recursion here is bounded.
pub fn canonicalize(value: &Json) -> Result<Vec<u8>, Refusal> {
    let mut out = String::new();
    encode(value, &mut out)?;
    Ok(out.into_bytes())
}

// -----------------------------------------------------------------------------
// The parser
// -----------------------------------------------------------------------------

enum Frame {
    Array(Vec<Json>),
    Object {
        members: Vec<(Utf16, Json)>,
        key: Option<Utf16>,
        duplicate: Option<Utf16>,
    },
}

enum Start {
    Scalar(Json),
    Opened(Frame),
}

struct Parser {
    text: Vec<char>,
    pos: usize,
}

impl Parser {
    fn fail<T>(&self, code: &'static str, what: &str) -> Result<T, Refusal> {
        Err(Refusal::new(code, format!("{what} at offset {}", self.pos)))
    }

    fn peek(&self) -> Option<char> {
        self.text.get(self.pos).copied()
    }

    fn skip_whitespace(&mut self) {
        while matches!(self.peek(), Some(' ' | '\t' | '\n' | '\r')) {
            self.pos += 1;
        }
    }

    fn expect(&mut self, ch: char) -> Result<(), Refusal> {
        self.skip_whitespace();
        if self.peek() != Some(ch) {
            return self.fail("not-json", &format!("expected {ch:?}"));
        }
        self.pos += 1;
        Ok(())
    }

    fn starts_with(&self, word: &str) -> bool {
        word.chars()
            .enumerate()
            .all(|(i, c)| self.text.get(self.pos + i) == Some(&c))
    }

    fn parse_string(&mut self) -> Result<Utf16, Refusal> {
        // The caller has seen the opening quote.
        self.pos += 1;
        let mut out = Vec::new();
        loop {
            let Some(ch) = self.peek() else {
                return self.fail("not-json", "unterminated string");
            };
            if ch == '"' {
                self.pos += 1;
                return Ok(out);
            }
            if u32::from(ch) < 0x20 {
                return self.fail("not-json", "unescaped control character in a string");
            }
            if ch != '\\' {
                let mut buf = [0u16; 2];
                out.extend_from_slice(ch.encode_utf16(&mut buf));
                self.pos += 1;
                continue;
            }
            let simple = match self.text.get(self.pos + 1) {
                Some('u') => {
                    let hex: String = self
                        .text
                        .iter()
                        .skip(self.pos + 2)
                        .take(4)
                        .collect::<String>();
                    if hex.len() != 4 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
                        return self.fail("not-json", "bad \\u escape");
                    }
                    let Ok(unit) = u16::from_str_radix(&hex, 16) else {
                        return self.fail("not-json", "bad \\u escape");
                    };
                    out.push(unit);
                    self.pos += 6;
                    continue;
                }
                Some('"') => '"',
                Some('\\') => '\\',
                Some('/') => '/',
                Some('b') => '\u{8}',
                Some('f') => '\u{c}',
                Some('n') => '\n',
                Some('r') => '\r',
                Some('t') => '\t',
                _ => return self.fail("not-json", "bad escape"),
            };
            out.push(simple as u16);
            self.pos += 2;
        }
    }

    fn digit_at(&self, i: usize) -> bool {
        self.text.get(i).is_some_and(char::is_ascii_digit)
    }

    fn parse_number(&mut self) -> Result<Json, Refusal> {
        if self.starts_with("NaN") || self.starts_with("Infinity") || self.starts_with("-Infinity")
        {
            return self.fail("float-unsupported", "a non-finite number");
        }
        // -?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][-+]?[0-9]+)?
        let start = self.pos;
        let mut i = start;
        if self.text.get(i) == Some(&'-') {
            i += 1;
        }
        match self.text.get(i) {
            Some('0') => i += 1,
            Some('1'..='9') => {
                while self.digit_at(i) {
                    i += 1;
                }
            }
            _ => return self.fail("not-json", "unexpected character"),
        }
        let integer_end = i;
        let mut fraction = false;
        if self.text.get(i) == Some(&'.') && self.digit_at(i + 1) {
            fraction = true;
            i += 1;
            while self.digit_at(i) {
                i += 1;
            }
        }
        let mut exponent = false;
        if matches!(self.text.get(i), Some('e' | 'E')) {
            let mut j = i + 1;
            if matches!(self.text.get(j), Some('+' | '-')) {
                j += 1;
            }
            if self.digit_at(j) {
                exponent = true;
                while self.digit_at(j) {
                    j += 1;
                }
                i = j;
            }
        }
        if fraction || exponent {
            return self.fail(
                "float-unsupported",
                "a number with a fraction or an exponent",
            );
        }
        let literal: String = self.text[start..integer_end].iter().collect();
        if literal.trim_start_matches('-').len() > MAX_INTEGER_DIGITS {
            return self.fail(
                "integer-out-of-range",
                &format!("an integer of more than {MAX_INTEGER_DIGITS} digits"),
            );
        }
        let Ok(value) = literal.parse::<i64>() else {
            return self.fail("not-json", "unreadable integer");
        };
        self.pos = i;
        Ok(Json::Int(value))
    }

    /// A scalar at the current position, or the opening of a container.
    fn value_start(&mut self, depth: usize) -> Result<Start, Refusal> {
        self.skip_whitespace();
        match self.peek() {
            Some(open @ ('{' | '[')) => {
                if depth >= MAX_DEPTH {
                    return self.fail(
                        "too-deep",
                        &format!("more than {MAX_DEPTH} levels of nesting"),
                    );
                }
                self.pos += 1;
                Ok(Start::Opened(if open == '[' {
                    Frame::Array(Vec::new())
                } else {
                    Frame::Object {
                        members: Vec::new(),
                        key: None,
                        duplicate: None,
                    }
                }))
            }
            Some('"') => Ok(Start::Scalar(Json::Str(self.parse_string()?))),
            _ => {
                for (word, value) in [
                    ("true", Json::Bool(true)),
                    ("false", Json::Bool(false)),
                    ("null", Json::Null),
                ] {
                    if self.starts_with(word) {
                        self.pos += word.len();
                        return Ok(Start::Scalar(value));
                    }
                }
                Ok(Start::Scalar(self.parse_number()?))
            }
        }
    }

    /// Reads the next member name of the object on top of `stack` and its
    /// colon; `false` when the object closes instead (only before its first
    /// member).
    fn parse_key(&mut self, frame: &mut Frame, first: bool) -> Result<bool, Refusal> {
        self.skip_whitespace();
        if first && self.peek() == Some('}') {
            self.pos += 1;
            return Ok(false);
        }
        if self.peek() != Some('"') {
            return self.fail("not-json", "expected a member name");
        }
        let name = self.parse_string()?;
        if let Frame::Object {
            members,
            key,
            duplicate,
        } = frame
        {
            if duplicate.is_none() && members.iter().any(|(k, _)| *k == name) {
                *duplicate = Some(name.clone());
            }
            *key = Some(name);
        }
        self.expect(':')?;
        Ok(true)
    }

    fn parse(&mut self) -> Result<Json, Refusal> {
        let mut stack: Vec<Frame> = Vec::new();
        let mut start = self.value_start(0)?;
        loop {
            let mut value = match start {
                Start::Opened(mut frame) => {
                    self.skip_whitespace();
                    let closed = match &mut frame {
                        Frame::Array(items) => {
                            if self.peek() == Some(']') {
                                self.pos += 1;
                                Some(Json::Array(std::mem::take(items)))
                            } else {
                                None
                            }
                        }
                        Frame::Object { .. } => {
                            if self.parse_key(&mut frame, true)? {
                                None
                            } else {
                                Some(Json::Object(Vec::new()))
                            }
                        }
                    };
                    match closed {
                        Some(empty) => empty,
                        None => {
                            stack.push(frame);
                            start = self.value_start(stack.len())?;
                            continue;
                        }
                    }
                }
                Start::Scalar(value) => value,
            };
            // A complete value: store it in its parent, then read on until
            // another value starts.
            loop {
                let Some(parent) = stack.last_mut() else {
                    self.skip_whitespace();
                    if self.pos != self.text.len() {
                        return self.fail("not-json", "data after the JSON value");
                    }
                    return Ok(value);
                };
                match parent {
                    Frame::Array(items) => items.push(value),
                    Frame::Object { members, key, .. } => {
                        if let Some(name) = key.take() {
                            members.push((name, value));
                        }
                    }
                }
                self.skip_whitespace();
                let is_array = matches!(parent, Frame::Array(_));
                let close = if is_array { ']' } else { '}' };
                match self.peek() {
                    Some(',') => {
                        self.pos += 1;
                        if !is_array {
                            self.parse_key(parent, false)?;
                        }
                        break;
                    }
                    Some(ch) if ch == close => {
                        self.pos += 1;
                    }
                    _ => return self.fail("not-json", &format!("expected \",\" or \"{close}\"")),
                }
                let Some(done) = stack.pop() else {
                    return self.fail("not-json", "unbalanced");
                };
                value = match done {
                    Frame::Array(items) => Json::Array(items),
                    Frame::Object {
                        members, duplicate, ..
                    } => {
                        if let Some(name) = duplicate {
                            return self.fail(
                                "duplicate-key",
                                &format!(
                                    "member {:?} appears twice",
                                    String::from_utf16_lossy(&name)
                                ),
                            );
                        }
                        Json::Object(members)
                    }
                };
            }
            start = self.value_start(stack.len())?;
        }
    }
}

/// Decodes `bytes` as UTF-8 (a byte order mark is not stripped, so it is
/// refused) and parses one strict JSON text: no duplicate member
/// (`duplicate-key`), no fraction, exponent or non-finite token
/// (`float-unsupported`), no integer literal of more than 16 digits
/// (`integer-out-of-range`), at most [`MAX_DEPTH`] levels (`too-deep`), and
/// anything else that is not one JSON text is `not-json`.
pub fn parse_strict(bytes: &[u8]) -> Result<Json, Refusal> {
    let Ok(text) = std::str::from_utf8(bytes) else {
        return Err(Refusal::new("not-json", "the bytes are not UTF-8"));
    };
    Parser {
        text: text.chars().collect(),
        pos: 0,
    }
    .parse()
}

/// Step 1 of note 27 section 10: [`parse_strict`], then the bytes must be
/// their own canonical encoding (`not-canonical`).
pub fn parse_canonical(bytes: &[u8]) -> Result<Json, Refusal> {
    let value = parse_strict(bytes)?;
    if canonicalize(&value)? != bytes {
        return Err(Refusal::new(
            "not-canonical",
            "the file is not its own RFC 8785 encoding (whitespace, member order, or a number or string spelling)",
        ));
    }
    Ok(value)
}

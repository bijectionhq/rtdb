//! What a JSON log template admits, and which form each of its fields takes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the text of a template comes from.
#[derive(Clone, Copy)]
pub(crate) enum Source {
    Bundled,
    /// An `rtdb:` name that no bundled template has.
    Unknown,
    File,
    Refused,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EpochUnit {
    Nanos,
    Millis,
    Secs,
    MillisNanos,
    SecsNanos,
}

/// How an epoch is written: its whole units, those with their fraction, or the nanoseconds past the last whole one.
#[derive(Clone, Copy)]
pub(crate) enum EpochForm {
    Whole,
    Fraction,
    Rest,
}

/// How an offset from UTC is written.
#[derive(Clone, Copy)]
pub(crate) enum ZoneForm {
    Utc,
    Hours,
    Colon,
    Compact,
}

/// What the digits of a fixed offset name.
#[derive(Clone, Copy)]
pub(crate) enum OffsetShape {
    Hours,
    HoursMinutes,
    Refused,
}

/// What a character inside quotes does.
#[derive(Clone, Copy)]
pub(crate) enum Quoted {
    /// It stands for itself.
    Literal,
    /// The first of two quotes, which together stand for one.
    Doubled,
    End,
}

/// What a character of a `PatternLayout` pattern does.
#[derive(Clone, Copy)]
pub(crate) enum PatternChar {
    Close,
    Literal,
    /// The first of two `%`, which together stand for one.
    Percent,
    Converter,
}

/// What a character of a whole-value expression does.
#[derive(Clone, Copy)]
pub(crate) enum RegexChar {
    Escape,
    Refused,
    Literal,
}

/// How one field of a timestamp format is written.
#[derive(Clone, Copy)]
pub(crate) enum DateForm {
    CenturyYear,
    Year,
    ShortMonth,
    LongMonth,
    Month,
    ShortDay,
    LongDay,
    Day,
    Hour,
    HalfDayHour,
    HalfDay,
    Minute,
    Second,
    Fraction,
    Offset,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn seconds_east(east: bool, hours: i32, minutes: i32) -> int {
    let seconds = hours * 3600 + minutes * 60;
    if east { seconds } else { -seconds }
}

pub(crate) open spec fn distance(offset: i32) -> int { if offset < 0 { -offset } else { offset as int } }

pub(crate) open spec fn most_letters(letter: char) -> int {
    if letter == 'S' { 9 }
    else if letter == 'Z' || letter == 'X' || letter == 'x' { 3 }
    else if letter == 'y' || letter == 'u' || letter == 'd' || letter == 'H' || letter == 'h' || letter == 'm'
        || letter == 's' || letter == 'a' || letter == 'M' || letter == 'E' { 4 }
    else { -1 }
}

/// The characters that mean more than themselves in a regular expression, without the escape.
pub(crate) open spec fn special(character: char) -> bool {
    character == '.' || character == '*' || character == '+' || character == '?' || character == '('
        || character == ')' || character == '[' || character == ']' || character == '{' || character == '}'
        || character == '|' || character == '^' || character == '$'
}
}

/// The seconds east of UTC of a fixed offset. None lies beyond the hours that `java.time` admits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= hours && hours <= 18 && 0 <= minutes && minutes < 60,
    out matches Some(seconds) ==> seconds == seconds_east(east, hours, minutes),
))]
pub(crate) fn offset_seconds(east: bool, hours: i32, minutes: i32) -> Option<i32> {
    if hours < 0 || hours > 18 || minutes < 0 || minutes >= 60 { return None; }
    let seconds = hours * 3600 + minutes * 60;
    Some(if east { seconds } else { -seconds })
}

/// Whether an offset lies west of UTC, and its whole hours and minutes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> offset < 0,
    out.1 == distance(offset) / 3600,
    out.2 == distance(offset) % 3600 / 60,
    out.2 < 60,
))]
pub(crate) fn offset_clock(offset: i32) -> (bool, u32, u32) {
    let seconds = if offset < 0 { (0 - offset as i64) as u32 } else { offset as u32 };
    (offset < 0, seconds / 3600, seconds % 3600 / 60)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Utc <==> letter == 'X' && offset == 0,
    out is Hours <==> !(out is Utc) && (letter == 'X' || letter == 'x') && count == 1 && minutes == 0,
    out is Colon <==> !(out is Utc) && (letter == 'X' || letter == 'x') && count == 3,
))]
pub(crate) fn zone_form(letter: char, count: usize, offset: i32, minutes: u32) -> ZoneForm {
    if letter == 'X' && offset == 0 {
        ZoneForm::Utc
    } else if letter != 'X' && letter != 'x' {
        ZoneForm::Compact
    } else if count == 1 && minutes == 0 {
        ZoneForm::Hours
    } else if count == 3 {
        ZoneForm::Colon
    } else {
        ZoneForm::Compact
    }
}

/// Whether a timestamp format may repeat `letter` so many times.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count <= most_letters(letter)))]
pub(crate) fn field_supported(letter: char, count: usize) -> bool {
    match letter {
        'y' | 'u' | 'd' | 'H' | 'h' | 'm' | 's' | 'a' | 'M' | 'E' => count <= 4,
        'S' => count <= 9,
        'Z' | 'X' | 'x' => count <= 3,
        _ => false,
    }
}

/// How a field is written. None is written for a letter that no format holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    most_letters(letter) >= 0 <==> out is Some,
    letter == 'y' || letter == 'u' ==> out == Some(if count == 2 { DateForm::CenturyYear } else { DateForm::Year }),
    letter == 'M' ==> out == Some(if count == 3 { DateForm::ShortMonth }
        else if count == 4 { DateForm::LongMonth } else { DateForm::Month }),
    letter == 'E' ==> out == Some(if count == 4 { DateForm::LongDay } else { DateForm::ShortDay }),
    letter == 'd' ==> out == Some(DateForm::Day),
    letter == 'H' ==> out == Some(DateForm::Hour),
    letter == 'h' ==> out == Some(DateForm::HalfDayHour),
    letter == 'a' ==> out == Some(DateForm::HalfDay),
    letter == 'm' ==> out == Some(DateForm::Minute),
    letter == 's' ==> out == Some(DateForm::Second),
    letter == 'S' ==> out == Some(DateForm::Fraction),
    letter == 'Z' || letter == 'X' || letter == 'x' ==> out == Some(DateForm::Offset),
))]
pub(crate) fn date_form(letter: char, count: usize) -> Option<DateForm> {
    match letter {
        'y' | 'u' => Some(if count == 2 { DateForm::CenturyYear } else { DateForm::Year }),
        'M' => Some(if count == 3 { DateForm::ShortMonth } else if count == 4 { DateForm::LongMonth } else { DateForm::Month }),
        'E' => Some(if count == 4 { DateForm::LongDay } else { DateForm::ShortDay }),
        'd' => Some(DateForm::Day),
        'H' => Some(DateForm::Hour),
        'h' => Some(DateForm::HalfDayHour),
        'a' => Some(DateForm::HalfDay),
        'm' => Some(DateForm::Minute),
        's' => Some(DateForm::Second),
        'S' => Some(DateForm::Fraction),
        'Z' | 'X' | 'x' => Some(DateForm::Offset),
        _ => None,
    }
}

/// The syslog severity of a level, as log4j's `Severity.getSeverity` has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    error ==> out == 3,
    !error && warn ==> out == 4,
    !error && !warn && info ==> out == 6,
    !error && !warn && !info ==> out == 7,
))]
pub(crate) fn severity_code(error: bool, warn: bool, info: bool) -> u8 {
    if error { 3 } else if warn { 4 } else if info { 6 } else { 7 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Bundled <==> bundled,
    out is Unknown <==> !bundled && own_scheme,
    out is File <==> !bundled && !own_scheme && file_scheme,
))]
pub(crate) fn template_source(bundled: bool, own_scheme: bool, file_scheme: bool) -> Source {
    if bundled { Source::Bundled }
    else if own_scheme { Source::Unknown }
    else if file_scheme { Source::File }
    else { Source::Refused }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (length <= most)))]
pub(crate) fn template_fits(length: u64, most: u64) -> bool {
    length <= most
}

/// The nanoseconds of the unit that an epoch counts, or that its rest lies past.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out > 0,
    unit is Nanos <==> out == 1,
    unit is Millis || unit is MillisNanos <==> out == 1_000_000,
    unit is Secs || unit is SecsNanos <==> out == 1_000_000_000,
))]
pub(crate) fn epoch_divisor(unit: EpochUnit) -> i64 {
    match unit {
        EpochUnit::Nanos => 1,
        EpochUnit::Millis | EpochUnit::MillisNanos => 1_000_000,
        EpochUnit::Secs | EpochUnit::SecsNanos => 1_000_000_000,
    }
}

/// Only whole milliseconds and seconds differ from their unrounded value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Rest <==> unit is MillisNanos || unit is SecsNanos,
    out is Fraction <==> !rounded && (unit is Millis || unit is Secs),
))]
pub(crate) fn epoch_form(unit: EpochUnit, rounded: bool) -> EpochForm {
    match unit {
        EpochUnit::Nanos => EpochForm::Whole,
        EpochUnit::Millis | EpochUnit::Secs => if rounded { EpochForm::Whole } else { EpochForm::Fraction },
        EpochUnit::MillisNanos | EpochUnit::SecsNanos => EpochForm::Rest,
    }
}

/// The value of a counter that started at `start`, which every count keeps without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == start + counter))]
pub(crate) fn counted(start: i64, counter: u64) -> i128 {
    start as i128 + counter as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Hours <==> length == 1 || length == 2,
    out is HoursMinutes <==> length == 4,
))]
pub(crate) fn offset_shape(length: usize) -> OffsetShape {
    match length {
        1 | 2 => OffsetShape::Hours,
        4 => OffsetShape::HoursMinutes,
        _ => OffsetShape::Refused,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Doubled <==> quote && another,
    out is End <==> quote && !another,
))]
pub(crate) fn quoted(quote: bool, another: bool) -> Quoted {
    match (quote, another) {
        (true, true) => Quoted::Doubled,
        (true, false) => Quoted::End,
        (false, _) => Quoted::Literal,
    }
}

/// `another` says that a `%` follows. Only a nested pattern ends at its brace.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Close <==> nested && character == '}',
    out is Percent <==> character == '%' && another,
    out is Converter <==> character == '%' && !another,
))]
pub(crate) fn pattern_char(nested: bool, character: char, another: bool) -> PatternChar {
    if nested && character == '}' { PatternChar::Close }
    else if character != '%' { PatternChar::Literal }
    else if another { PatternChar::Percent }
    else { PatternChar::Converter }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Escape <==> character == '\\',
    out is Refused <==> special(character),
))]
pub(crate) fn regex_char(character: char) -> RegexChar {
    match character {
        '\\' => RegexChar::Escape,
        '.' | '*' | '+' | '?' | '(' | ')' | '[' | ']' | '{' | '}' | '|' | '^' | '$' => RegexChar::Refused,
        _ => RegexChar::Literal,
    }
}

/// What an event says of itself in one value.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EventField { Logger, Message, Thread, File, Line, Class }

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LevelField { Name, SeverityKeyword, SeverityCode }

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Basic { Level(LevelField), Event(EventField), Absent, EndOfBatch }

pub(super) enum Plain { Source, Counter, Named(EventField), Basic(Basic), Unknown }
pub(super) enum Reader { Timestamp, Level, Mdc, Pattern, Plain(Plain) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "timestamp"@ { Reader::Timestamp }
        else if name@ == "level"@ { Reader::Level }
        else if name@ == "mdc"@ { Reader::Mdc }
        else if name@ == "pattern"@ { Reader::Pattern }
        else if name@ == "source"@ { Reader::Plain(Plain::Source) }
        else if name@ == "counter"@ { Reader::Plain(Plain::Counter) }
        else if name@ == "logger"@ { Reader::Plain(Plain::Named(EventField::Logger)) }
        else if name@ == "thread"@ { Reader::Plain(Plain::Named(EventField::Thread)) }
        else if name@ == "message"@ { Reader::Plain(Plain::Basic(Basic::Event(EventField::Message))) }
        else if name@ == "exception"@ || name@ == "exceptionRootCause"@ || name@ == "marker"@ { Reader::Plain(Plain::Basic(Basic::Absent)) }
        else if name@ == "endOfBatch"@ { Reader::Plain(Plain::Basic(Basic::EndOfBatch)) }
        else { Reader::Plain(Plain::Unknown) },
))]
pub(super) fn reader_for(name: &str) -> Reader {
    if name == "timestamp" { return Reader::Timestamp; }
    if name == "level" { return Reader::Level; }
    if name == "mdc" { return Reader::Mdc; }
    if name == "pattern" { return Reader::Pattern; }
    if name == "source" { return Reader::Plain(Plain::Source); }
    if name == "counter" { return Reader::Plain(Plain::Counter); }
    if name == "logger" { return Reader::Plain(Plain::Named(EventField::Logger)); }
    if name == "thread" { return Reader::Plain(Plain::Named(EventField::Thread)); }
    if name == "message" { return Reader::Plain(Plain::Basic(Basic::Event(EventField::Message))); }
    if name == "exception" || name == "exceptionRootCause" || name == "marker" { return Reader::Plain(Plain::Basic(Basic::Absent)); }
    if name == "endOfBatch" { return Reader::Plain(Plain::Basic(Basic::EndOfBatch)); }
    Reader::Plain(Plain::Unknown)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "nanos"@ { Some(EpochUnit::Nanos) }
        else if name@ == "millis"@ { Some(EpochUnit::Millis) }
        else if name@ == "secs"@ { Some(EpochUnit::Secs) }
        else if name@ == "millis.nanos"@ { Some(EpochUnit::MillisNanos) }
        else if name@ == "secs.nanos"@ { Some(EpochUnit::SecsNanos) }
        else { None },
))]
pub(super) fn epoch_unit(name: &str) -> Option<EpochUnit> {
    if name == "nanos" { return Some(EpochUnit::Nanos); }
    if name == "millis" { return Some(EpochUnit::Millis); }
    if name == "secs" { return Some(EpochUnit::Secs); }
    if name == "millis.nanos" { return Some(EpochUnit::MillisNanos); }
    if name == "secs.nanos" { return Some(EpochUnit::SecsNanos); }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !pattern && !replacement))]
pub(super) fn accepts_mdc(pattern: bool, replacement: bool) -> bool {
    !pattern && !replacement
}

pub(super) enum TimestampOptions<T> { Epoch(T), Pattern(Option<T>) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    epoch matches Some(value) ==> out == TimestampOptions::Epoch(value),
    epoch is None ==> out == TimestampOptions::Pattern(pattern),
))]
pub(super) fn timestamp_options<T>(epoch: Option<T>, pattern: Option<T>) -> TimestampOptions<T> {
    match epoch { Some(value) => TimestampOptions::Epoch(value), None => TimestampOptions::Pattern(pattern) }
}

/// A specified value, including an empty string, wins over its default.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    supplied matches Some(value) ==> out == value,
    supplied is None ==> out == default_value,
))]
pub(super) fn with_default<T>(supplied: Option<T>, default_value: T) -> T {
    match supplied { Some(value) => value, None => default_value }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Conversion { Event(EventField), Newline, Method }

pub(super) enum Token { Close, Emit(char, usize), Converter }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= width <= 4,
    ensures
        out is Close <==> nested && character == '}',
        out is Converter <==> character == '%' && !doubled,
        out matches Token::Emit(c, n) ==> 1 <= n <= 4
            && (if character == '%' { c == '%' && n == 2 } else { c == character && n == width }),
))]
pub(super) fn token(nested: bool, character: char, doubled: bool, width: usize) -> Token {
    match pattern_char(nested, character, doubled) {
        PatternChar::Close => Token::Close,
        PatternChar::Converter => Token::Converter,
        PatternChar::Percent => Token::Emit('%', 2),
        PatternChar::Literal => Token::Emit(character, width),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if alphanumeric { None } else { Some(character) },
))]
pub(super) fn escaped(character: char, alphanumeric: bool) -> Option<char> {
    if alphanumeric { None } else { Some(character) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match field {
        EventField::Logger => out == Some(logger),
        EventField::Message => out == Some(message),
        EventField::Thread => out == Some(thread),
        EventField::File => out == file,
        EventField::Class => out == module,
        EventField::Line => out == None,
    },
))]
pub(super) fn borrowed_field<T>(field: EventField, logger: T, message: T, thread: T, file: Option<T>, module: Option<T>) -> Option<T> {
    match field {
        EventField::Logger => Some(logger),
        EventField::Message => Some(message),
        EventField::Thread => Some(thread),
        EventField::File => file,
        EventField::Class => module,
        EventField::Line => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "m"@ || name@ == "msg"@ || name@ == "message"@ { Some(Conversion::Event(EventField::Message)) }
        else if name@ == "n"@ { Some(Conversion::Newline) }
        else if name@ == "t"@ || name@ == "thread"@ || name@ == "tn"@ || name@ == "threadName"@ { Some(Conversion::Event(EventField::Thread)) }
        else if name@ == "M"@ || name@ == "method"@ { Some(Conversion::Method) }
        else if name@ == "F"@ || name@ == "file"@ { Some(Conversion::Event(EventField::File)) }
        else if name@ == "L"@ || name@ == "line"@ { Some(Conversion::Event(EventField::Line)) }
        else { None },
))]
pub(super) fn conversion(name: &str) -> Option<Conversion> {
    if name == "m" || name == "msg" || name == "message" { return Some(Conversion::Event(EventField::Message)); }
    if name == "n" { return Some(Conversion::Newline); }
    if name == "t" || name == "thread" || name == "tn" || name == "threadName" { return Some(Conversion::Event(EventField::Thread)); }
    if name == "M" || name == "method" { return Some(Conversion::Method); }
    if name == "F" || name == "file" { return Some(Conversion::Event(EventField::File)); }
    if name == "L" || name == "line" { return Some(Conversion::Event(EventField::Line)); }
    None
}

pub(super) enum Clock { Hour, HalfDayHour, Minute, Second }
pub(super) enum DateNumber { CenturyYear, Year, Month, Day, Clock(Clock) }
pub(super) enum DateOutput { Named(&'static str), Offset, Fraction, Number(DateNumber), Empty }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match form {
        Some(DateForm::ShortMonth) => DateOutput::Named("%b"),
        Some(DateForm::LongMonth) => DateOutput::Named("%B"),
        Some(DateForm::ShortDay) => DateOutput::Named("%a"),
        Some(DateForm::LongDay) => DateOutput::Named("%A"),
        Some(DateForm::HalfDay) => DateOutput::Named("%p"),
        Some(DateForm::Offset) => DateOutput::Offset,
        Some(DateForm::Fraction) => DateOutput::Fraction,
        Some(DateForm::CenturyYear) => DateOutput::Number(DateNumber::CenturyYear),
        Some(DateForm::Year) => DateOutput::Number(DateNumber::Year),
        Some(DateForm::Month) => DateOutput::Number(DateNumber::Month),
        Some(DateForm::Day) => DateOutput::Number(DateNumber::Day),
        Some(DateForm::Hour) => DateOutput::Number(DateNumber::Clock(Clock::Hour)),
        Some(DateForm::HalfDayHour) => DateOutput::Number(DateNumber::Clock(Clock::HalfDayHour)),
        Some(DateForm::Minute) => DateOutput::Number(DateNumber::Clock(Clock::Minute)),
        Some(DateForm::Second) => DateOutput::Number(DateNumber::Clock(Clock::Second)),
        None => DateOutput::Empty,
    },
))]
pub(super) fn date_output(form: Option<DateForm>) -> DateOutput {
    match form {
        Some(DateForm::ShortMonth) => DateOutput::Named("%b"),
        Some(DateForm::LongMonth) => DateOutput::Named("%B"),
        Some(DateForm::ShortDay) => DateOutput::Named("%a"),
        Some(DateForm::LongDay) => DateOutput::Named("%A"),
        Some(DateForm::HalfDay) => DateOutput::Named("%p"),
        Some(DateForm::Offset) => DateOutput::Offset,
        Some(DateForm::Fraction) => DateOutput::Fraction,
        Some(DateForm::CenturyYear) => DateOutput::Number(DateNumber::CenturyYear),
        Some(DateForm::Year) => DateOutput::Number(DateNumber::Year),
        Some(DateForm::Month) => DateOutput::Number(DateNumber::Month),
        Some(DateForm::Day) => DateOutput::Number(DateNumber::Day),
        Some(DateForm::Hour) => DateOutput::Number(DateNumber::Clock(Clock::Hour)),
        Some(DateForm::HalfDayHour) => DateOutput::Number(DateNumber::Clock(Clock::HalfDayHour)),
        Some(DateForm::Minute) => DateOutput::Number(DateNumber::Clock(Clock::Minute)),
        Some(DateForm::Second) => DateOutput::Number(DateNumber::Clock(Clock::Second)),
        None => DateOutput::Empty,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires code == 3 || code == 4 || code == 6 || code == 7,
    ensures
        code == 3 ==> out@ == "ERROR"@,
        code == 4 ==> out@ == "WARNING"@,
        code == 6 ==> out@ == "INFO"@,
        code == 7 ==> out@ == "DEBUG"@,
))]
pub(super) fn severity_keyword(code: u8) -> &'static str {
    if code == 3 { "ERROR" }
    else if code == 4 { "WARNING" }
    else if code == 6 { "INFO" }
    else { "DEBUG" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 > 0,
    unit is Nanos ==> out.1 == 1,
    unit is Millis || unit is MillisNanos ==> out.1 == 1_000_000,
    unit is Secs || unit is SecsNanos ==> out.1 == 1_000_000_000,
    out.0 is Rest <==> unit is MillisNanos || unit is SecsNanos,
    out.0 is Fraction <==> !rounded && (unit is Millis || unit is Secs),
))]
pub(super) fn epoch_plan(unit: EpochUnit, rounded: bool) -> (EpochForm, i64) {
    (epoch_form(unit, rounded), epoch_divisor(unit))
}

/// The parsed resolver, parameterized over the shell's time, text and pattern representations.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Compiled<T, S, P> {
    Timestamp(T),
    Basic(Basic),
    Mdc { key: Option<S>, flatten: Option<S> },
    Counter { start: i64, stringified: bool },
    Pattern(P),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> resolver is Counter))]
pub(super) fn counts<T, S, P>(resolver: &Compiled<T, S, P>) -> bool {
    match resolver {
        Compiled::Counter { .. } => true,
        Compiled::Timestamp(_) | Compiled::Basic(_) | Compiled::Mdc { .. } | Compiled::Pattern(_) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if uri@ == name@ { Some(text) } else { None },
))]
pub(super) fn bundle_entry<T>(uri: &str, name: &str, text: T) -> Option<T> {
    if uri == name { Some(text) } else { None }
}

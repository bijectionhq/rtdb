//! Which lines a process writes, and how the names of loggers, targets and variables are read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a variable of the environment sets.
#[derive(Clone, Copy)]
pub(super) enum Setting {
    Template,
    Format,
    Level,
    Nothing,
}

/// The form of a log line.
#[derive(Clone, Copy)]
pub(super) enum LineForm {
    Text,
    Json,
}

/// What a target is, by what follows `rtdb` in it.
#[derive(Clone, Copy)]
pub(super) enum TargetForm {
    /// The binary itself.
    Root,
    /// A module of the binary: `::` follows.
    Module,
    /// Another crate of RTDB: `_` follows.
    Crate,
    Foreign,
}

/// What a level variable is for, by what follows its common part.
#[derive(Clone, Copy)]
pub(super) enum LevelScope {
    /// All of RTDB.
    All,
    /// The logger that is named after `_`.
    Named,
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn letter(byte: u8) -> bool { (b'a' <= byte && byte <= b'z') || byte == b'-' }

/// `name` is `logger` or one of the loggers above it.
pub(super) open spec fn above(name: Seq<u8>, logger: Seq<u8>) -> bool {
    &&& name.len() <= logger.len()
    &&& forall|i: int| 0 <= i < name.len() ==> #[trigger] name[i] == logger[i]
    &&& name.len() == logger.len() || logger[name.len() as int] == b'.'
}

pub(super) open spec fn spells_text(value: Seq<u8>) -> bool {
    value.len() == 4 && value[0] == b't' && value[1] == b'e' && value[2] == b'x' && value[3] == b't'
}

pub(super) open spec fn spells_json(value: Seq<u8>) -> bool {
    value.len() == 4 && value[0] == b'j' && value[1] == b's' && value[2] == b'o' && value[3] == b'n'
}

pub(super) open spec fn incident(event: bool, target: bool, error: bool) -> bool { event && target && error }

pub(super) open spec fn written(incident: bool, event: bool, admitted: bool) -> bool { incident || (event && admitted) }
}

/// Whether a line is one that a person has to read. A line of the same target below `ERROR` is only a note.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> incident(event, target, error)))]
pub(super) fn is_incident(event: bool, target: bool, error: bool) -> bool {
    event && target && error
}

/// Whether a line is written: an incident under every configuration, and any other event at a level that is on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> written(incident, event, admitted)))]
pub(super) fn is_written(incident: bool, event: bool, admitted: bool) -> bool {
    incident || (event && admitted)
}

/// What a variable sets, by which name it has. A template without a value leaves the bundled one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Template <==> (template && !empty),
    out is Format <==> (!template && format),
    out is Level <==> (!template && !format && level),
))]
pub(super) fn setting(template: bool, empty: bool, format: bool, level: bool) -> Setting {
    if template {
        if empty { Setting::Nothing } else { Setting::Template }
    } else if format {
        Setting::Format
    } else if level {
        Setting::Level
    } else {
        Setting::Nothing
    }
}

/// The form that a value names, spelled exactly.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(LineForm::Text) <==> spells_text(value@),
    out == Some(LineForm::Json) <==> spells_json(value@),
    out is None <==> !spells_text(value@) && !spells_json(value@),
))]
pub(super) fn line_form(value: &[u8]) -> Option<LineForm> {
    if value.len() != 4 {
        None
    } else if value[0] == b't' && value[1] == b'e' && value[2] == b'x' && value[3] == b't' {
        Some(LineForm::Text)
    } else if value[0] == b'j' && value[1] == b's' && value[2] == b'o' && value[3] == b'n' {
        Some(LineForm::Json)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> letter(byte)))]
pub(super) fn names_logger(byte: u8) -> bool {
    (b'a' <= byte && byte <= b'z') || byte == b'-'
}

/// Whether a part of a variable's name can be a part of a logger's name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (part@.len() > 0 && forall|i: int| 0 <= i < part@.len() ==> letter(#[trigger] part@[i])),
))]
pub(super) fn is_component(part: &[u8]) -> bool {
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= part@.len(),
            forall|i: int| 0 <= i < next ==> letter(#[trigger] part@[i]),
        decreases part@.len() - next,
    ))]
    while next < part.len() {
        if !names_logger(part[next]) {
            return false;
        }
        next += 1;
    }
    part.len() > 0
}

/// Whether the level of the logger `name` holds for `logger`. A name matches only whole components.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> above(name@, logger@)))]
pub(super) fn holds_for(name: &[u8], logger: &[u8]) -> bool {
    if name.len() > logger.len() {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= name@.len(),
            name@.len() <= logger@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] name@[i] == logger@[i],
        decreases name@.len() - next,
    ))]
    while next < name.len() {
        if name[next] != logger[next] {
            return false;
        }
        next += 1;
    }
    name.len() == logger.len() || logger[name.len()] == b'.'
}

/// What a level variable is for. `rest` follows `rtdb_logging_level` in its name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is All <==> rest@.len() == 0,
    out is Named <==> (rest@.len() > 0 && rest@[0] == b'_'),
))]
pub(super) fn level_scope(rest: &[u8]) -> LevelScope {
    if rest.len() == 0 {
        LevelScope::All
    } else if rest[0] == b'_' {
        LevelScope::Named
    } else {
        LevelScope::Unknown
    }
}

/// What a target is. `rest` follows `rtdb` in it, and is `None` for a target that begins otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Root <==> (rest matches Some(rest) && rest@.len() == 0),
    out is Module <==> (rest matches Some(rest) && rest@.len() >= 2 && rest@[0] == b':' && rest@[1] == b':'),
    out is Crate <==> (rest matches Some(rest) && rest@.len() > 0 && rest@[0] == b'_'),
))]
pub(super) fn target_form(rest: Option<&[u8]>) -> TargetForm {
    let rest = match rest {
        Some(rest) => rest,
        None => return TargetForm::Foreign,
    };
    if rest.len() == 0 {
        TargetForm::Root
    } else if rest[0] == b'_' {
        TargetForm::Crate
    } else if rest.len() >= 2 && rest[0] == b':' && rest[1] == b':' {
        TargetForm::Module
    } else {
        TargetForm::Foreign
    }
}

/// How a character of a crate or module name is written in the name of its logger.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if letter == '_' { '-' } else { letter }, out != '_'))]
pub(super) fn logger_char(letter: char) -> char {
    if letter == '_' { '-' } else { letter }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "OFF"@ { Some(levels.0) }
        else if name@ == "FATAL"@ || name@ == "ERROR"@ { Some(levels.1) }
        else if name@ == "WARN"@ { Some(levels.2) }
        else if name@ == "INFO"@ { Some(levels.3) }
        else if name@ == "DEBUG"@ { Some(levels.4) }
        else if name@ == "TRACE"@ || name@ == "ALL"@ { Some(levels.5) }
        else { None },
))]
pub(super) fn level_filter<T>(name: &str, levels: (T, T, T, T, T, T)) -> Option<T> {
    if name == "OFF" { return Some(levels.0); }
    if name == "FATAL" || name == "ERROR" { return Some(levels.1); }
    if name == "WARN" { return Some(levels.2); }
    if name == "INFO" { return Some(levels.3); }
    if name == "DEBUG" { return Some(levels.4); }
    if name == "TRACE" || name == "ALL" { return Some(levels.5); }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    configured matches Some(uri) ==> out == uri,
    configured is None ==> out == bundled,
))]
pub(super) fn template_uri<T>(configured: Option<T>, bundled: T) -> T {
    match configured { Some(uri) => uri, None => bundled }
}

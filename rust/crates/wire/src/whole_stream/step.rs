//! When the end of a gRPC stream is the end of what its sender had to say.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far a reader is with an answer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AnswerRead {
    /// Its status is still to come.
    Open,
    /// Its status has come.
    Told,
    /// Nothing more of it is given.
    Over,
}

/// What comes next of an answer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AnswerPart {
    Data,
    Trailers { status: bool },
    Failed,
    Ended,
}

/// What comes next of a request.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RequestPart {
    Frame,
    /// Its sender cancelled it.
    Cancelled,
    Failed,
    /// `said`: the sender ended it, and the transport did not only stop.
    Ended { said: bool },
}

/// What the next reader is given.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Given {
    Part,
    /// The end of a whole stream.
    End,
    /// The error of a stream that was cut off.
    Cut,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if status_in_head { AnswerRead::Told } else { AnswerRead::Open }),
))]
pub fn answer_opens(status_in_head: bool) -> AnswerRead {
    if status_in_head { AnswerRead::Told } else { AnswerRead::Open }
}

/// Only after status may the transport answer the end-of-stream query.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(false) <==> read is Open,
    out is None <==> read is Told,
    out == Some(true) <==> read is Over,
))]
pub fn answer_end_hint(read: AnswerRead) -> Option<bool> {
    match read {
        AnswerRead::Open => Some(false),
        AnswerRead::Told => None,
        AnswerRead::Over => Some(true),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 is End <==> read is Over || (read is Told && part is Ended),
    out.1 is Cut <==> read is Open && (part is Ended || part == (AnswerPart::Trailers { status: false })),
    out.0 is Told <==> (read is Told && (part is Data || part is Trailers))
        || (read is Open && part == (AnswerPart::Trailers { status: true })),
    out.0 is Open <==> read is Open && part is Data,
))]
pub fn answer_step(read: AnswerRead, part: AnswerPart) -> (AnswerRead, Given) {
    match (read, part) {
        (AnswerRead::Over, _) => (AnswerRead::Over, Given::End),
        (_, AnswerPart::Failed) => (AnswerRead::Over, Given::Part),
        (AnswerRead::Told, AnswerPart::Ended) => (AnswerRead::Over, Given::End),
        (AnswerRead::Open, AnswerPart::Ended) => (AnswerRead::Over, Given::Cut),
        (AnswerRead::Open, AnswerPart::Trailers { status: true }) => (AnswerRead::Told, Given::Part),
        // tonic ends a stream at its trailers, whatever they say.
        (AnswerRead::Open, AnswerPart::Trailers { status: false }) => (AnswerRead::Over, Given::Cut),
        (AnswerRead::Open, AnswerPart::Data) => (AnswerRead::Open, Given::Part),
        (AnswerRead::Told, AnswerPart::Data | AnswerPart::Trailers { .. }) => (AnswerRead::Told, Given::Part),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is End <==> part == (RequestPart::Ended { said: true }),
    out is Cut <==> part is Cancelled || part == (RequestPart::Ended { said: false }),
))]
pub fn request_step(part: RequestPart) -> Given {
    match part {
        RequestPart::Frame | RequestPart::Failed => Given::Part,
        RequestPart::Ended { said: true } => Given::End,
        RequestPart::Cancelled | RequestPart::Ended { said: false } => Given::Cut,
    }
}

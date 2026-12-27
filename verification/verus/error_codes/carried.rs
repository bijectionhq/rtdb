use vstd::prelude::*;

// Context entries cross this boundary without any inspection of JSON.
pub struct Value(Vec<u8>);

// The model names each family. Code equality must still distinguish the leaves within it.
verus! {
impl crate::kind::Kind {
    pub fn name(&self) -> (out: &'static str)
        ensures out@ == match *self {
            Self::Incorrect(_) => "incorrect"@,
            Self::Unsupported(_) => "unsupported"@,
            Self::NotFound(_) => "not-found"@,
            Self::Forbidden(_) => "forbidden"@,
            Self::Conflict(_) => "conflict"@,
            Self::Busy(_) => "busy"@,
            Self::Unavailable(_) => "unavailable"@,
            Self::Interrupted(_) => "interrupted"@,
            Self::Fault(_) => "fault"@,
            Self::Route(_) => "route"@,
        },
    {
        match self {
            Self::Incorrect(_) => "incorrect",
            Self::Unsupported(_) => "unsupported",
            Self::NotFound(_) => "not-found",
            Self::Forbidden(_) => "forbidden",
            Self::Conflict(_) => "conflict",
            Self::Busy(_) => "busy",
            Self::Unavailable(_) => "unavailable",
            Self::Interrupted(_) => "interrupted",
            Self::Fault(_) => "fault",
            Self::Route(_) => "route",
        }
    }
}
}

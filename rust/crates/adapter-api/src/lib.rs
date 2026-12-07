#![forbid(unsafe_code)]

//! Wire messages (`rtdb.data.v1` and `rtdb.cell.v1`, compiled once in `rtdb-wire` and
//! published here per DEVIATIONS Amendment 10) and passive Flight framing codec.

pub use rtdb_wire::{cell, data};

pub mod codec;

pub use codec::{
    FrameError, Row, Rows, Verb, check_schema, decode_control, decode_frame, encode_frame,
    encode_request_frames, schema_frame,
};

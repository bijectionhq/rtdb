//! Fixed durable prefixes. Integer fields retain their little-endian wire bytes.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct CheckpointHeader {
    pub format: [u8; 8],
    pub database: [u8; 16],
    pub host_key: [u8; 32],
    pub metadata_size: [u8; 8],
}

#[derive(CanonicalCodec)]
pub struct FrameHeader {
    pub size: [u8; 8],
    pub position: [u8; 8],
    pub digest: [u8; 32],
    pub payload_crc: [u8; 4],
}

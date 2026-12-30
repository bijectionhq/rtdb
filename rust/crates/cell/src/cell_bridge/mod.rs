//! What the control plane reads through the write path and answers to it.
//!
//! `rtdb-cell-records` stores the registers and links no writer, unit store or database root. This module stands above both. It
//! answers the read ports of the writer from the registers, and judges a call by the standing of its database.

pub(crate) mod standing_admission;
pub mod writer_ports;

//! The N = 1 differential of SHARD-v1 §10 (F11): N = 1 workloads run through today's writer on a placed cell, their
//! frames, keyring unit names and root units compared against golden fixtures captured from a build before the SHARD
//! changes. The N-shard model it sits beside lives in the writer's tests (`rtdb_writer::shard::model`, Pass O §3.2).

pub mod differential;

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: &[u8]| rtdb_logkeeper::simulation::check_journal_decoders(input));

#[path = "../../crates/alpha/src/pathref.rs"] mod pathref;
mod p { include!("../../crates/alpha/src/proofonly.rs"); }
const P: u32 = alpha::items::PROOF_USED;

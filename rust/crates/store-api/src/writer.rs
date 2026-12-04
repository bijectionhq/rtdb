use rtdb_types::store::writer::{StoreWriterClaim, StoreWriterFence};
use rtdb_native_api::error;
use tonic::Status;

pub fn fence(epoch: u64, writer: Option<Vec<u8>>) -> Result<StoreWriterFence, Status> {
    if epoch == 0 {
        return Err(error::incorrect("A store writer epoch must be positive"));
    }
    let writer = writer.map(|writer| writer.try_into()
        .map_err(|_| error::incorrect("A store writer identity has 16 bytes"))).transpose()?;
    Ok(StoreWriterFence { epoch, writer })
}

pub fn ordered_claim(fence: StoreWriterFence, generation: u64, claim: &[u8]) -> Result<StoreWriterClaim, Status> {
    let claim: [u8; 16] = claim.try_into()
        .map_err(|_| error::incorrect("A store writer claim has 16 bytes"))?;
    if generation == 0 || claim == [0; 16] || fence.writer.is_none_or(|writer| writer == [0; 16]) {
        return Err(error::incorrect("A store writer claim requires its ordered generation and claim identity"));
    }
    Ok(StoreWriterClaim { fence, generation, claim })
}


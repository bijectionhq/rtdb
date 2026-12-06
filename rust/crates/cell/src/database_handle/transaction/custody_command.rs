use rtdb_tx::transact::{Guard, Op, Transact, Version, Window};
use {rtdb_value::error::Result, rtdb_fold_persisted::custody_release::{CustodyReleasePhase, CustodyWriterFence, TrustedCustodyCommand, TrustedCustodyRelease}};
use sha2::{Digest, Sha256};

use super::OrderedTransaction;

pub fn custody_command(command: TrustedCustodyCommand) -> Result<OrderedTransaction> {
    Ok(match command {
        TrustedCustodyCommand::Phase(command) => phase_request(command),
        TrustedCustodyCommand::Admit(command) => {
            let key = command.admission.part_key()?.to_vec();
            request(key, Op::AdmitCustodyResponse(command.admission), command.writer)
        }
    }.into())
}

fn phase_request(command: TrustedCustodyRelease) -> Transact {
    let discriminator = match command.release.phase {
        CustodyReleasePhase::Private => 0,
        CustodyReleasePhase::Promoted => 1,
        CustodyReleasePhase::Cancelled => 2,
        CustodyReleasePhase::Disposed { .. } => 3,
    };
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/custody-response-phase\0");
    hash.update(command.release.registration.attempt());
    hash.update([discriminator]);
    request(hash.finalize().to_vec(), Op::CustodyRelease(command.release), command.writer)
}

fn request(key: Vec<u8>, op: Op, writer: CustodyWriterFence) -> Transact {
    let requirement = Guard::Version {
        table: writer.table,
        id: writer.id,
        valid_at: Some(writer.valid_at),
        expect: Version::Written(writer.written),
    };
    Transact {
        key,
        require: Vec::new(),
        window: Window::default(),
        guards: Vec::new(),
        ops: vec![op],
        otherwise: Vec::new(),
        requires: vec![requirement],
        custody_request_digest: None,
        request_memory: None, anchor: Default::default(),
    }
}

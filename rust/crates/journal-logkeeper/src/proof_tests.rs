use journal_contract::{CellId, ForkBasis, PoolId, Scope, Tenure};
use journal_history::{
    KeeperId, LinkIndex, Signer,
    attest::{
        Certificate, CertifiedCut, CertifiedLink, Committed, JournalProof, Leaf, Link, RosterEntry,
        merkle::{Hasher, Sha256Tree},
        sign_round,
    },
    kernel::{self, LinkKind, Member, Params, Prev, Q_CELL_MS},
};

use super::*;

fn signer_set(start: u8) -> [(KeeperId, Signer); 3] {
    [start, start + 1, start + 2].map(|id| (KeeperId(u128::from(id)), Signer::from_seed(&[id; 32])))
}

fn journal_anchor_for(
    journal: JournalId,
    pool: &str,
    signers: &[(KeeperId, Signer); 3],
) -> JournalTrustAnchor {
    let roster = signers
        .iter()
        .enumerate()
        .map(|(slot, (keeper, signer))| RosterEntry {
            member: Member {
                keeper: *keeper,
                key: signer.public_key(),
            },
            zone: format!("zone-{slot}"),
            attestation: None,
        })
        .collect();
    JournalTrustAnchor::new(
        journal,
        Params {
            n: 3,
            quiet_ms: Q_CELL_MS,
            quota_bytes: 4096,
            max_record_bytes: 512,
            max_batch_bytes: 2048,
        },
        Scope {
            cell: CellId::new("cell").unwrap(),
            pool: PoolId::new(pool).unwrap(),
        },
        roster,
    )
    .unwrap()
}

fn terminal_cut(
    genesis: kernel::Genesis,
    signers: &[(KeeperId, Signer); 3],
    epoch: u64,
    leaf: Leaf,
    terminal: LinkKind,
) -> Cut {
    let stream = genesis.stream_id().unwrap();
    let sign = |statement: Committed| Certificate {
        statement,
        shares: signers[..2]
            .iter()
            .flat_map(|(keeper, signer)| sign_round(signer, *keeper, &[statement]))
            .collect(),
    };
    let certify = |index, previous, at, kind, root| {
        let mut certified = CertifiedLink {
            link: Link {
                stream,
                index: LinkIndex(index),
                previous,
                entry: kernel::Link { epoch, at, kind },
            },
            root,
            shares: vec![],
        };
        certified.shares = sign(certified.statement().unwrap()).shares;
        certified
    };
    let seal = certify(
        1,
        genesis.digest().unwrap(),
        genesis.base,
        LinkKind::Seal {
            proposal: u128::from(epoch),
            tenure: Tenure::Writer,
        },
        Sha256Tree::empty(),
    );
    let root = Sha256Tree::leaf(&leaf.bytes());
    let end = Lsn(genesis.base.0 + 1);
    let terminal = certify(2, seal.link.digest().unwrap(), end, terminal, root);
    let head = sign(terminal.statement().unwrap());
    Cut {
        authority: Authority {
            journal: JournalProof::default(),
            genesis,
            links: vec![seal, terminal],
        },
        proof: CertifiedCut {
            head,
            end,
            root,
            path: vec![],
        },
    }
}

#[test]
fn a_cross_journal_extend_preserves_root_identity_and_requires_the_predecessor() {
    let first_signers = signer_set(1);
    let next_signers = signer_set(4);
    let first_anchor = journal_anchor_for(JournalId(1), "first", &first_signers);
    let next_anchor = journal_anchor_for(JournalId(2), "next", &next_signers);
    let anchors = AnchorSet::new([first_anchor.clone(), next_anchor.clone()]).unwrap();
    let fork = Some(ForkBasis {
        parent: StreamId(17),
        at: Lsn(41),
        image: [32; 32],
        cap: Some(-7),
    });
    let first = kernel::Genesis {
        nonce: 31,
        fork,
        ..first_anchor.genesis().clone()
    };
    let log = first.log_id();
    let expected_root = first.root().unwrap();
    let expected_digest: [u8; 32] = Sha256::digest(expected_root.bytes()).into();
    let next = kernel::Genesis {
        nonce: 32,
        base: Lsn(1),
        fork,
        prev: Some(Prev {
            log,
            stream: first.stream_id().unwrap(),
            base: Lsn(1),
            epoch_floor: 1,
            masking_base: Lsn(0),
            ensemble: first.members.clone(),
            writer_scope: first.writer_scope.clone(),
        }),
        ..next_anchor.genesis().clone()
    };
    let extended = terminal_cut(
        first,
        &first_signers,
        1,
        Leaf::new(b"first segment", false),
        LinkKind::Extend {
            next: Box::new(next.clone()),
        },
    );
    assert_eq!(
        verify_end(&anchors, log, Lsn(1), &[], &extended),
        Err(JournalError::Corrupted)
    );
    let (_, first_digest) = verify_cut_with_genesis(&anchors, log, Lsn(1), &[], &extended).unwrap();
    assert_eq!(first_digest, expected_digest);

    let payload = b"successor record";
    let leaf = Leaf::new(payload, true);
    let ended = terminal_cut(
        next,
        &next_signers,
        2,
        leaf,
        LinkKind::End { dispose: false },
    );
    assert_eq!(
        verify_cut(&anchors, log, Lsn(2), &[], &ended),
        Err(JournalError::Corrupted)
    );
    let path = [extended.authority];
    let (cut, successor_digest) =
        verify_cut_with_genesis(&anchors, log, Lsn(2), &path, &ended).unwrap();
    assert_eq!(successor_digest, first_digest);
    let (_, root) = verify_cut_with_root(&anchors, log, Lsn(2), &path, &ended).unwrap();
    assert_eq!(root, expected_root);
    assert_eq!(root.spec().fork, fork);
    assert_eq!(
        verify_end(&anchors, log, Lsn(2), &path, &ended),
        Ok(cut.clone())
    );
    let inclusion = Inclusion {
        cut: ended,
        at: Lsn(2),
        leaf,
        path: vec![],
    };
    assert_eq!(
        verify_inclusion(&anchors, &cut, Lsn(2), payload, true, &inclusion)
            .unwrap()
            .at(),
        Lsn(2)
    );
    assert_eq!(
        verify_inclusion(
            &anchors,
            &cut,
            Lsn(2),
            b"wrong successor record",
            true,
            &inclusion
        ),
        Err(JournalError::Corrupted)
    );
    assert_eq!(
        verify_inclusion(&anchors, &cut, Lsn(2), payload, false, &inclusion),
        Err(JournalError::Corrupted),
        "a record presented with the opposite masking bit is not the one the leaf commits to"
    );
}

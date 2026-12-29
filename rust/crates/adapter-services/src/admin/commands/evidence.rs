use rtdb_cell::{admin::{DisposedUnread, NamedErase, OwedErase, QuarantineIncident, Reply, UnreadableProof, UnreadableRange}, lifecycle::desk::LostErases};
use uuid::Uuid;

use super::{Answer, db, id, optional, p, uuid};

fn incident(v: QuarantineIncident) -> p::Incident {
    p::Incident { writer_epoch: v.writer_epoch, fault: v.fault, verified_through: v.verified_through }
}

fn quarantine(v: p::Incident) -> QuarantineIncident {
    QuarantineIncident { writer_epoch: v.writer_epoch, fault: v.fault, verified_through: v.verified_through }
}

impl Answer for p::QuarantineResult {
    fn encode_reply(reply: Reply) -> Option<Self> {
        use p::quarantine_result::Outcome;
        Some(Self { outcome: Some(match reply {
            Reply::Quarantine { db, head_version, writer_epoch, digest, incident: record } => Outcome::Quarantine(p::Quarantine {
                database_id: id(db), head_version, writer_epoch, digest: digest.map(|v| v.to_vec()), incident: record.map(incident),
            }),
            Reply::Gone => Outcome::Gone(p::Empty {}),
            _ => return None,
        }) })
    }
    fn decode_reply(self) -> Option<Reply> {
        use p::quarantine_result::Outcome;
        Some(match self.outcome? {
            Outcome::Gone(_) => Reply::Gone,
            Outcome::Quarantine(v) => Reply::Quarantine {
                db: db(v.database_id)?, head_version: v.head_version, writer_epoch: v.writer_epoch,
                digest: optional(v.digest, |b| b.try_into().ok())?, incident: v.incident.map(quarantine),
            },
        })
    }
}

fn bytes(id: Uuid) -> Vec<u8> { id.as_bytes().to_vec() }

fn range(v: UnreadableRange) -> p::Unreadable {
    use p::unreadable::Proof;
    p::Unreadable { start: v.from, through: v.through, proof: Some(match v.proof {
        UnreadableProof::Attested { at_ms } => Proof::AtMs(at_ms),
        UnreadableProof::DeclaredLost { successor } => Proof::Successor(bytes(successor)),
    }) }
}

fn unreadable(v: p::Unreadable) -> Option<UnreadableRange> {
    use p::unreadable::Proof;
    Some(UnreadableRange { from: v.start, through: v.through, proof: match v.proof? {
        Proof::AtMs(at_ms) => UnreadableProof::Attested { at_ms },
        Proof::Successor(v) => UnreadableProof::DeclaredLost { successor: uuid(v)? },
    } })
}

fn owed(v: OwedErase) -> p::OwedErase {
    p::OwedErase {
        database_id: bytes(v.database), end: v.end, erased_through: v.erased_through, last_masking: v.last_masking,
        unreadable: v.unreadable.into_iter().map(range).collect(), refusal: v.refusal, relatives: v.relatives.into_iter().map(bytes).collect(),
        named: v.named.into_iter().map(|n| p::NamedErase {
            position: n.position, erase_ids: n.erase_ids, units: n.units, unread: n.unread,
            rows: n.rows.into_iter().map(|(table, keys)| p::Rows { table, keys: keys.into_iter().collect() }).collect(),
        }).collect(),
    }
}

fn owed_erase(v: p::OwedErase) -> Option<OwedErase> {
    Some(OwedErase {
        database: uuid(v.database_id)?, end: v.end, erased_through: v.erased_through, last_masking: v.last_masking,
        unreadable: v.unreadable.into_iter().map(unreadable).collect::<Option<_>>()?,
        refusal: v.refusal, relatives: v.relatives.into_iter().map(uuid).collect::<Option<_>>()?,
        named: v.named.into_iter().map(|n| NamedErase {
            position: n.position, erase_ids: n.erase_ids, units: n.units, unread: n.unread,
            rows: n.rows.into_iter().map(|r| (r.table, r.keys.into_iter().collect())).collect(),
        }).collect(),
    })
}

fn unread(v: DisposedUnread) -> p::DisposedUnread {
    let interval = |(start, through)| p::Interval { start, through };
    p::DisposedUnread {
        database_id: bytes(v.database), end: v.end, erased_through: v.erased_through, last_masking: v.last_masking,
        expected_version: v.expected_version, uncertified: v.uncertified.into_iter().map(interval).collect(),
        not_asked: v.not_asked.into_iter().map(interval).collect(), unreadable: v.unreadable.into_iter().map(range).collect(),
        relatives: v.relatives.into_iter().map(bytes).collect(),
    }
}

fn disposed(v: p::DisposedUnread) -> Option<DisposedUnread> {
    let interval = |v: p::Interval| (v.start, v.through);
    Some(DisposedUnread {
        database: uuid(v.database_id)?, end: v.end, erased_through: v.erased_through, last_masking: v.last_masking,
        expected_version: v.expected_version, uncertified: v.uncertified.into_iter().map(interval).collect(),
        not_asked: v.not_asked.into_iter().map(interval).collect(),
        unreadable: v.unreadable.into_iter().map(unreadable).collect::<Option<_>>()?,
        relatives: v.relatives.into_iter().map(uuid).collect::<Option<_>>()?,
    })
}

impl Answer for p::LostErasesResult {
    fn encode_reply(reply: Reply) -> Option<Self> {
        use p::lost_erases_result::Outcome;
        Some(Self { outcome: Some(match reply {
            Reply::LostErases { db, lost } => Outcome::Lost(p::LostErases {
                database_id: id(db), owed: lost.owed.into_iter().map(owed).collect(), unread: lost.unread.into_iter().map(unread).collect(),
            }),
            Reply::Gone => Outcome::Gone(p::Empty {}),
            _ => return None,
        }) })
    }
    fn decode_reply(self) -> Option<Reply> {
        use p::lost_erases_result::Outcome;
        Some(match self.outcome? {
            Outcome::Gone(_) => Reply::Gone,
            Outcome::Lost(v) => Reply::LostErases { db: db(v.database_id)?, lost: LostErases {
                owed: v.owed.into_iter().map(owed_erase).collect::<Option<_>>()?,
                unread: v.unread.into_iter().map(disposed).collect::<Option<_>>()?,
            } },
        })
    }
}

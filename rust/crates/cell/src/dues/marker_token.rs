//! The grammar of a due marker's token: the one rule that says which ids the due queue writes for erase follow-ups and
//! hold-close invitations, and which it reads back.
//!
//! An erase follow-up's token is its 16-digit hex position and then `-a` (review archive), `-r-u-` and sixteen zeros
//! (router retirement), or `-c-` / `-l-` and a 32-digit hex database (rewrite condemned, destroy frames). A hold-close
//! invitation's id is its 32-digit hex issuer, `.h`, sixteen zeros, `-s`, eight zeros, `-` and the issuer again.
//! `token_dot` is where every id splits into its subject and its token.
//! `erase_token` and `scope_job_id` accept exactly these bytes, and each accepted token is the encoding of what it is
//! read as (the round trip, both ways). `verification/verus/due_marker` mounts this file; there is no Lean rule (a
//! wire grammar).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an erase follow-up's token names after its position.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EraseToken {
    /// `-a`: the review archive.
    Archive,
    /// `-r-u-0000000000000000`: the router retirement.
    Retire,
    /// `-c-` and the issuer database: rewriting the condemned rows.
    Condemn,
    /// `-l-` and the member database: destroying its frames.
    Destroy,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// An ASCII hex digit, either case.
    pub open spec fn hex_byte(byte: u8) -> bool {
        (48 <= byte && byte <= 57) || (97 <= byte && byte <= 102) || (65 <= byte && byte <= 70)
    }

    /// `len` hex digits.
    pub open spec fn hex_run(bytes: Seq<u8>, len: nat) -> bool {
        bytes.len() == len && forall|i: int| 0 <= i < len ==> hex_byte(#[trigger] bytes[i])
    }

    /// `len` ASCII zeros.
    pub open spec fn zeros(len: nat) -> Seq<u8> {
        Seq::new(len, |_i: int| 48u8)
    }

    /// The bytes an erase follow-up's token carries between its position and its database.
    pub open spec fn erase_marker(kind: EraseToken) -> Seq<u8> {
        match kind {
            EraseToken::Archive => seq![45u8, 97u8],
            EraseToken::Retire => seq![45u8, 114u8, 45u8, 117u8, 45u8] + zeros(16),
            EraseToken::Condemn => seq![45u8, 99u8, 45u8],
            EraseToken::Destroy => seq![45u8, 108u8, 45u8],
        }
    }

    /// Whether the kind's token ends with a database.
    pub open spec fn names_database(kind: EraseToken) -> bool {
        match kind {
            EraseToken::Condemn | EraseToken::Destroy => true,
            _ => false,
        }
    }

    /// The token `DueMarker::after_erase` writes for `kind` at `position`, with `database` where the kind names one.
    pub open spec fn erase_token_bytes(kind: EraseToken, position: Seq<u8>, database: Seq<u8>) -> Seq<u8> {
        position + erase_marker(kind) + if names_database(kind) { database } else { Seq::empty() }
    }

    /// A position of 16 hex digits, and a database of 32 exactly when the kind names one.
    pub open spec fn well_formed(kind: EraseToken, position: Seq<u8>, database: Seq<u8>) -> bool {
        hex_run(position, 16) && if names_database(kind) { hex_run(database, 32) } else { database.len() == 0 }
    }

    /// The database part of a token read as `kind`.
    pub open spec fn database_of(kind: EraseToken, token: Seq<u8>) -> Seq<u8> {
        if names_database(kind) { token.subrange(19, 51) } else { Seq::empty() }
    }

    /// What a hold-close id carries between its two copies of the issuer.
    pub open spec fn scope_middle() -> Seq<u8> {
        seq![46u8, 104u8] + zeros(16) + seq![45u8, 115u8] + zeros(8) + seq![45u8]
    }

    /// The id `DueMarker::scope_job` writes for `issuer`.
    pub open spec fn scope_id_bytes(issuer: Seq<u8>) -> Seq<u8> {
        issuer + scope_middle() + issuer
    }

    /// Every byte a well-formed erase token of `kind` holds where `erase_token` looks.
    pub proof fn erase_shape(token: Seq<u8>, kind: EraseToken, position: Seq<u8>, database: Seq<u8>)
        requires well_formed(kind, position, database), token == erase_token_bytes(kind, position, database),
        ensures
            token.len() >= 18,
            token.subrange(0, 16) == position,
            token[16] == 45u8,
            database_of(kind, token) == database,
            match kind {
                EraseToken::Archive => token.len() == 18 && token[17] == 97u8,
                EraseToken::Retire => token.len() == 37 && token[17] == 114u8 && token[18] == 45u8
                    && token[19] == 117u8 && token[20] == 45u8 && token.subrange(21, 37) == zeros(16),
                EraseToken::Condemn => token.len() == 51 && token[17] == 99u8 && token[18] == 45u8
                    && hex_run(token.subrange(19, 51), 32),
                EraseToken::Destroy => token.len() == 51 && token[17] == 108u8 && token[18] == 45u8
                    && hex_run(token.subrange(19, 51), 32),
            },
    {
        assert(token.subrange(0, 16) =~= position);
        match kind {
            EraseToken::Archive => {
                assert(database =~= Seq::<u8>::empty());
            }
            EraseToken::Retire => {
                assert(database =~= Seq::<u8>::empty());
                assert(token.subrange(21, 37) =~= zeros(16));
            }
            EraseToken::Condemn | EraseToken::Destroy => {
                assert(token.subrange(19, 51) =~= database);
            }
        }
    }

    /// Every byte a well-formed hold-close id holds where `scope_job_id` looks.
    pub proof fn scope_shape(id: Seq<u8>, issuer: Seq<u8>)
        requires hex_run(issuer, 32), id == scope_id_bytes(issuer),
        ensures
            id.len() == 93,
            id.subrange(0, 32) == issuer,
            id.subrange(61, 93) == issuer,
            id[32] == 46u8 && id[33] == 104u8 && id[50] == 45u8 && id[51] == 115u8 && id[60] == 45u8,
            id.subrange(34, 50) == zeros(16),
            id.subrange(52, 60) == zeros(8),
    {
        assert(id.subrange(0, 32) =~= issuer);
        assert(id.subrange(61, 93) =~= issuer);
        assert(id.subrange(34, 50) =~= zeros(16));
        assert(id.subrange(52, 60) =~= zeros(8));
    }
}

/// Whether `byte` is an ASCII hex digit, either case.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == hex_byte(byte)))]
fn is_hex(byte: u8) -> bool {
    (48 <= byte && byte <= 57) || (97 <= byte && byte <= 102) || (65 <= byte && byte <= 70)
}

/// Whether the `len` bytes from `start` are hex digits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start + len <= bytes@.len(),
    ensures out == hex_run(bytes@.subrange(start as int, start + len), len as nat),
))]
fn hex_from(bytes: &[u8], start: usize, len: usize) -> bool {
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes.len() == bytes@.len());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start + len <= bytes@.len(),
            start + len <= usize::MAX,
            i <= len,
            forall|j: int| 0 <= j < i ==> hex_byte(#[trigger] bytes@[start + j]),
        decreases len - i,
    ))]
    while i < len {
        if !is_hex(bytes[start + i]) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(bytes@.subrange(start as int, start + len)[i as int] == bytes@[start + i]);
            }
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|j: int| 0 <= j < len implies hex_byte(#[trigger] bytes@.subrange(start as int, start + len)[j]) by {
            assert(bytes@.subrange(start as int, start + len)[j] == bytes@[start + j]);
        }
    }
    true
}

/// Whether the `len` bytes from `start` are ASCII zeros.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start + len <= bytes@.len(),
    ensures out == (bytes@.subrange(start as int, start + len) == zeros(len as nat)),
))]
fn zeros_from(bytes: &[u8], start: usize, len: usize) -> bool {
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes.len() == bytes@.len());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start + len <= bytes@.len(),
            start + len <= usize::MAX,
            i <= len,
            forall|j: int| 0 <= j < i ==> #[trigger] bytes@[start + j] == 48u8,
        decreases len - i,
    ))]
    while i < len {
        if bytes[start + i] != 48 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(bytes@.subrange(start as int, start + len)[i as int] != zeros(len as nat)[i as int]);
            }
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let part = bytes@.subrange(start as int, start + len);
        assert forall|j: int| 0 <= j < len implies #[trigger] part[j] == 48u8 by {
            assert(part[j] == bytes@[start + j]);
        }
        assert(part =~= zeros(len as nat));
    }
    true
}

/// Whether the `len` bytes from `first` are the `len` bytes from `second`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first + len <= bytes@.len(), second + len <= bytes@.len(),
    ensures out == (bytes@.subrange(first as int, first + len) == bytes@.subrange(second as int, second + len)),
))]
fn same_from(bytes: &[u8], first: usize, second: usize, len: usize) -> bool {
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes.len() == bytes@.len());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first + len <= bytes@.len(),
            second + len <= bytes@.len(),
            first + len <= usize::MAX,
            second + len <= usize::MAX,
            i <= len,
            forall|j: int| 0 <= j < i ==> #[trigger] bytes@[first + j] == bytes@[second + j],
        decreases len - i,
    ))]
    while i < len {
        if bytes[first + i] != bytes[second + i] {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(bytes@.subrange(first as int, first + len)[i as int]
                    != bytes@.subrange(second as int, second + len)[i as int]);
            }
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let (one, other) = (bytes@.subrange(first as int, first + len), bytes@.subrange(second as int, second + len));
        assert forall|j: int| 0 <= j < len implies #[trigger] one[j] == other[j] by {
            assert(one[j] == bytes@[first + j]);
            assert(other[j] == bytes@[second + j]);
        }
        assert(one =~= other);
    }
    true
}

/// Whether `part` is exactly `len` hex digits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == hex_run(part@, len as nat)))]
pub fn hex_token(part: &[u8], len: usize) -> bool {
    if part.len() != len {
        return false;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(part@.subrange(0, len as int) =~= part@);
    }
    hex_from(part, 0, len)
}

/// What an erase follow-up's token is read as: the kind whose encoding it is, or nothing for any other bytes. A token
/// read as a kind is that kind's encoding of its own position and database, and every well-formed encoding is read as
/// its kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some(kind) => well_formed(kind, token@.subrange(0, 16), database_of(kind, token@))
                && token@ == erase_token_bytes(kind, token@.subrange(0, 16), database_of(kind, token@)),
            None => true,
        },
        forall|kind: EraseToken, position: Seq<u8>, database: Seq<u8>|
            well_formed(kind, position, database) && token@ == #[trigger] erase_token_bytes(kind, position, database)
                ==> out == Some(kind),
))]
pub fn erase_token(token: &[u8]) -> Option<EraseToken> {
    let n = token.len();
    let read = if !(n >= 18 && hex_from(token, 0, 16) && token[16] == 45) {
        None
    } else if n == 18 && token[17] == 97 {
        Some(EraseToken::Archive)
    } else if n == 37 && token[17] == 114 && token[18] == 45 && token[19] == 117 && token[20] == 45
        && zeros_from(token, 21, 16)
    {
        Some(EraseToken::Retire)
    } else if n == 51 && token[18] == 45 && hex_from(token, 19, 32) && token[17] == 99 {
        Some(EraseToken::Condemn)
    } else if n == 51 && token[18] == 45 && hex_from(token, 19, 32) && token[17] == 108 {
        Some(EraseToken::Destroy)
    } else {
        None
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|kind: EraseToken, position: Seq<u8>, database: Seq<u8>|
            well_formed(kind, position, database) && token@ == #[trigger] erase_token_bytes(kind, position, database)
            implies read == Some(kind) by {
            erase_shape(token@, kind, position, database);
        }
        match read {
            Some(kind) => {
                assert(token@ =~= erase_token_bytes(kind, token@.subrange(0, 16), database_of(kind, token@)));
            }
            None => {}
        }
    }
    read
}

/// Whether `id` is a hold-close invitation's id: a 32-digit hex issuer, `.h`, sixteen zeros, `-s`, eight zeros, `-`
/// and the same issuer. An accepted id is the encoding of its own issuer, and every encoding of a hex issuer is
/// accepted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> hex_run(id@.subrange(0, 32), 32) && id@ == scope_id_bytes(id@.subrange(0, 32)),
        forall|issuer: Seq<u8>| hex_run(issuer, 32) && id@ == #[trigger] scope_id_bytes(issuer) ==> out,
))]
pub fn scope_job_id(id: &[u8]) -> bool {
    let read = id.len() == 93 && hex_from(id, 0, 32) && id[32] == 46 && id[33] == 104 && zeros_from(id, 34, 16)
        && id[50] == 45 && id[51] == 115 && zeros_from(id, 52, 8) && id[60] == 45 && same_from(id, 0, 61, 32);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|issuer: Seq<u8>| hex_run(issuer, 32) && id@ == #[trigger] scope_id_bytes(issuer) implies read by {
            scope_shape(id@, issuer);
        }
        if read {
            assert(id@ =~= scope_id_bytes(id@.subrange(0, 32)));
        }
    }
    read
}

/// Where a marker id's token starts: the index of its first `.`. The subject is every byte before it, and the token
/// every byte after it; an id with no `.` is all subject. Every reading and key of a marker splits its id here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some(dot) => dot < id@.len() && id@[dot as int] == 46u8
                && forall|i: int| 0 <= i < dot ==> #[trigger] id@[i] != 46u8,
            None => forall|i: int| 0 <= i < id@.len() ==> #[trigger] id@[i] != 46u8,
        },
))]
pub fn token_dot(id: &[u8]) -> Option<usize> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= id@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] id@[i] != 46u8,
        decreases id@.len() - at,
    ))]
    while at < id.len() {
        if id[at] == 46 {
            return Some(at);
        }
        at += 1;
    }
    None
}

#[test]
fn the_tokens_the_queue_writes_are_the_tokens_it_reads() {
    let position = "00000000000000ff";
    let database = "0123456789abcdef0123456789abcdef";
    assert_eq!(erase_token(format!("{position}-a").as_bytes()), Some(EraseToken::Archive));
    assert_eq!(erase_token(format!("{position}-r-u-0000000000000000").as_bytes()), Some(EraseToken::Retire));
    assert_eq!(erase_token(format!("{position}-c-{database}").as_bytes()), Some(EraseToken::Condemn));
    assert_eq!(erase_token(format!("{position}-l-{database}").as_bytes()), Some(EraseToken::Destroy));
    for refused in [format!("{position}-b"), format!("{position}-c-{database}0"), format!("0{position}-a"), format!("{position}-r-u-0000000000000001")] {
        assert_eq!(erase_token(refused.as_bytes()), None);
    }
    assert!(scope_job_id(format!("{database}.h0000000000000000-s00000000-{database}").as_bytes()));
    assert!(!scope_job_id(format!("{database}.h0000000000000000-s00000000-{}", "f".repeat(32)).as_bytes()));
    assert!(hex_token(database.as_bytes(), 32) && !hex_token(b"0g", 2) && !hex_token(b"00", 3));
}

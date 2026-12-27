//! The closed registry of the statements that RTDB signs.
//!
//! A [`Signable`](crate::signed::Signable) type names one `cose` domain, and the domain is the content type in the protected header that the signature covers.
//! A statement signed as raw bytes begins with the bytes of its `raw` domain, which end in a NUL. No envelope takes one of those: it does not compile.
//! The build compares the names, so two domains with one name do not compile.
//! Every name begins with `rtdb`, the family that no signing context of Logkeeper or Bijection begins with.
//! `contracts/signing-domains.json` publishes them.
//! `tools/crate-graph/domain_tags.py` compares them with the tags of every digest, code and derived key.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod signing_domain_w41_step;
use signing_domain_w41_step as step;

macro_rules! signing_domains {
    (
        cose { $($(#[$cfg:meta])* $domain:ident = $name:literal,)+ }
        raw { $($raw:ident = $context:literal,)+ }
    ) => {
        /// What a signature of RTDB says.
        /// A change of a statement's bytes is a new version of its name.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum SigningDomain {
            $($(#[$cfg])* $domain,)+
            $($raw,)+
        }

        impl SigningDomain {
            const ALL: &'static [Self] = &[$($(#[$cfg])* Self::$domain,)+ $(Self::$raw,)+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $($(#[$cfg])* Self::$domain => $name,)+
                    $(Self::$raw => $context,)+
                }
            }

            /// What a statement signed as raw bytes begins with.
            pub const fn as_bytes(self) -> &'static [u8] { self.as_str().as_bytes() }

            /// Whether the statement is signed as raw bytes, and so never in an envelope.
            pub const fn is_raw(self) -> bool { matches!(self, $(Self::$raw)|+) }
        }
    };
}

signing_domains! {
    cose {
        Answer = "rtdb.data.v1/answer/v1",
        ClockBounds = "rtdb.data.v1/clock-bounds/v1",
        RestorableFloors = "rtdb.data.v1/restorable-floors/v1",
        RaisedFloor = "rtdb.data.v1/raised-floor/v1",
        RetainedFloor = "rtdb.data.v1/retained-floor/v1",
        MemberRead = "rtdb.data.v1/member-read/v2",
        PurgeReceipt = "rtdb.data.v1/purge-receipt/v1",
        ReadSelection = "rtdb.data.v1/read-selection/v1",
        RecoveryCertificateRead = "rtdb.data.v1/recovery-certificate-read/v2",
        RegionalHead = "rtdb.cell.v1/regional-head/v1",
        DatabaseEnd = "rtdb.cell.v1/database-end/v1",
        CopyPublication = "rtdb.cell.v1/copy-publication/v1",
        RowDue = "rtdb.adapter.v1/row-due/v1",
        CapabilityDelegation = "rtdb.trust/capability-delegation/v3",
        CapabilityLeaf = "rtdb.trust/capability-leaf/v3",
        RootRotation = "rtdb.trust/root-rotation/v4",
        DatabaseCertificate = "rtdb/recovery/database-certificate/v7",
        DeclaredLossBirth = "rtdb/recovery/declared-loss-birth/v3",
        DestroyedRegion = "rtdb/recovery/destroyed-region/v4",
        RegionFailover = "rtdb/recovery/region-failover/v1",
        #[cfg(test)]
        TestStatement = "rtdb.identity/test-statement/v1",
        #[cfg(test)]
        OtherTestStatement = "rtdb.identity/other-test-statement/v1",
    }
    raw {
        OperatorRequest = "rtdb.authz/operator-request/v1\0",
        FounderAuthority = "rtdb.control/founder-authority/v2\0",
        LocalFrame = "rtdb/local-frame/v2\0",
        LocalPurge = "rtdb/local-purge/v2\0",
    }
}

#[allow(clippy::indexing_slicing, reason = "`at` stays below the length of `prefix`, which is not longer than `bytes`.")]
const fn begins(bytes: &[u8], prefix: &[u8]) -> bool {
    if !step::can_begin(prefix.len(), bytes.len()) {
        return false;
    }
    let mut at = 0;
    while at < prefix.len() {
        if bytes[at] != prefix[at] {
            return false;
        }
        at += 1;
    }
    true
}

#[allow(clippy::indexing_slicing, reason = "It runs at compile time, where an index out of bounds fails the build.")]
const _: () = {
    let domains = SigningDomain::ALL;
    let mut one = 0;
    while one < domains.len() {
        let name = domains[one].as_str().as_bytes();
        assert!(begins(name, b"rtdb"), "a signing domain belongs to RTDB's family");
        assert!(step::ends_as_signed(domains[one].is_raw(), name[name.len() - 1]), "a raw signing domain ends in a NUL, and no other one does");
        let mut other = 0;
        while other < domains.len() {
            assert!(one == other || !begins(name, domains[other].as_str().as_bytes()), "a signing domain begins another one");
            other += 1;
        }
        one += 1;
    }
};

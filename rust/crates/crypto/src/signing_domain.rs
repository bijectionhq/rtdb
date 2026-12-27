//! The closed registry of the statements that RTDB signs in a COSE envelope.
//!
//! A [`Signable`](crate::signed::Signable) type names one domain, and the domain is the content type in the protected header that the signature covers.
//! The build compares the names, so two domains with one name do not compile.
//! Every name begins with `rtdb`, the family that no signing context of Logkeeper or Bijection begins with.
//! `contracts/signing-domains.json` publishes them with the contexts of the statements that RTDB signs as raw bytes.

macro_rules! signing_domains {
    ($($(#[$cfg:meta])* $domain:ident = $name:literal,)+) => {
        /// What a COSE signature of RTDB says.
        /// A change of a statement's bytes is a new version of its name.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum SigningDomain {
            $($(#[$cfg])* $domain,)+
        }

        impl SigningDomain {
            const ALL: &'static [Self] = &[$($(#[$cfg])* Self::$domain,)+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $($(#[$cfg])* Self::$domain => $name,)+
                }
            }
        }
    };
}

signing_domains! {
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

#[allow(clippy::indexing_slicing, reason = "`at` stays below the length of `prefix`, which is not longer than `bytes`.")]
const fn begins(bytes: &[u8], prefix: &[u8]) -> bool {
    if prefix.len() > bytes.len() {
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
        let mut other = 0;
        while other < domains.len() {
            assert!(one == other || !begins(name, domains[other].as_str().as_bytes()), "a signing domain begins another one");
            other += 1;
        }
        one += 1;
    }
};

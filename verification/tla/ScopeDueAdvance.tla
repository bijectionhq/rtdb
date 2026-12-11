------------------------------ MODULE ScopeDueAdvance ------------------------------
EXTENDS Integers

CONSTANTS DropRearm, FailPending, IgnoreRoot
VARIABLES purge, claim, sawPurge, rearmed, advancedDuringClaim,
          at, failures, headDone, rootDone, settled, raced
vars == <<purge, claim, sawPurge, rearmed, advancedDuringClaim,
          at, failures, headDone, rootDone, settled, raced>>

Now == 0
Ceiling == 2

Init ==
    /\ ~purge /\ ~claim /\ ~sawPurge /\ ~rearmed /\ ~advancedDuringClaim
    /\ at = Now /\ failures = 0 /\ ~headDone /\ ~rootDone /\ ~settled /\ ~raced

Claim ==
    /\ ~claim /\ ~settled /\ at = Now
    /\ claim' /\ sawPurge' = purge /\ ~rearmed' /\ ~advancedDuringClaim'
    /\ UNCHANGED <<purge, at, failures, headDone, rootDone, settled, raced>>

LandAndAdvance ==
    /\ ~purge
    /\ purge'
    /\ at' = IF claim THEN at ELSE Now
    /\ rearmed' = claim
    /\ advancedDuringClaim' = claim
    /\ UNCHANGED <<claim, sawPurge, failures, headDone, rootDone, settled, raced>>

WaitPending ==
    /\ claim /\ ~sawPurge
    /\ at' = IF rearmed /\ ~DropRearm THEN Now ELSE Ceiling
    /\ failures' = IF FailPending THEN failures + 1 ELSE failures
    /\ ~claim' /\ ~rearmed'
    /\ raced' = advancedDuringClaim
    /\ UNCHANGED <<purge, sawPurge, advancedDuringClaim, headDone, rootDone, settled>>

Compact ==
    /\ claim /\ sawPurge /\ ~headDone
    /\ headDone'
    /\ UNCHANGED <<purge, claim, sawPurge, rearmed, advancedDuringClaim,
                   at, failures, rootDone, settled, raced>>

PublishOwnerRoot ==
    /\ claim /\ headDone /\ ~rootDone
    /\ rootDone'
    /\ UNCHANGED <<purge, claim, sawPurge, rearmed, advancedDuringClaim,
                   at, failures, headDone, settled, raced>>

Settle ==
    /\ claim /\ headDone /\ (IgnoreRoot \/ rootDone)
    /\ settled' /\ ~claim'
    /\ UNCHANGED <<purge, sawPurge, rearmed, advancedDuringClaim,
                   at, failures, headDone, rootDone, raced>>

Spec == Init /\ [][Claim \/ LandAndAdvance \/ WaitPending \/ Compact \/ PublishOwnerRoot \/ Settle]_vars
RearmedWaitIsImmediate == raced /\ ~sawPurge => at = Now
PendingIsNotFailure == failures = 0
SettleRequiresOwnerRoot == settled => purge /\ rootDone
==================================================================================

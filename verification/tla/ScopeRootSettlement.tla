---------------------------- MODULE ScopeRootSettlement ----------------------------
CONSTANTS SettleOnHead, SettleOnUnlisted, RerootClean
VARIABLES headClean, localClean, listedClean, rerootedClean, settled
vars == <<headClean, localClean, listedClean, rerootedClean, settled>>

Init ==
    /\ ~headClean /\ ~localClean /\ ~listedClean /\ ~rerootedClean /\ ~settled

Compact ==
    /\ ~headClean /\ headClean'
    /\ UNCHANGED <<localClean, listedClean, rerootedClean, settled>>
Reroot ==
    /\ headClean /\ (~listedClean \/ RerootClean)
    /\ localClean' /\ rerootedClean' = (rerootedClean \/ listedClean)
    /\ UNCHANGED <<headClean, listedClean, settled>>
List ==
    /\ localClean /\ ~listedClean /\ listedClean'
    /\ UNCHANGED <<headClean, localClean, rerootedClean, settled>>
Settle ==
    /\ headClean /\ ~settled
    /\ listedClean \/ SettleOnHead \/ (SettleOnUnlisted /\ localClean)
    /\ settled'
    /\ UNCHANGED <<headClean, localClean, listedClean, rerootedClean>>

Spec == Init /\ [][Compact \/ Reroot \/ List \/ Settle]_vars
CleanHeadAndListedRoot == settled => headClean /\ listedClean
RerootOnlyForListedDebt == ~rerootedClean

=============================================================================

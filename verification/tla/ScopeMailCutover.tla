------------------------------ MODULE ScopeMailCutover ------------------------------
CONSTANTS StartWithLegacy, SkipBadKey, AllowStaleStream, WakeOwner

VARIABLES legacyItem, legacyPublication, legacyTime, started, corrupt, owner,
          fired, settled, wake
vars == <<legacyItem, legacyPublication, legacyTime, started, corrupt, owner,
          fired, settled, wake>>

Init ==
    /\ legacyItem = TRUE
    /\ legacyPublication = TRUE
    /\ legacyTime = TRUE
    /\ started = FALSE
    /\ corrupt \in BOOLEAN
    /\ owner \in {"here", "there", "absent", "moved"}
    /\ fired = FALSE
    /\ settled = FALSE
    /\ wake = "none"

Purge ==
    /\ ~started
    /\ \/ /\ legacyItem
          /\ legacyItem' = FALSE
          /\ UNCHANGED <<legacyPublication, legacyTime>>
       \/ /\ ~legacyItem /\ legacyPublication
          /\ legacyPublication' = FALSE
          /\ UNCHANGED <<legacyItem, legacyTime>>
       \/ /\ ~legacyItem /\ ~legacyPublication /\ legacyTime
          /\ legacyTime' = FALSE
          /\ UNCHANGED <<legacyItem, legacyPublication>>
    /\ UNCHANGED <<started, corrupt, owner, fired, settled, wake>>

Start ==
    /\ ~started
    /\ ((~legacyItem /\ ~legacyPublication /\ ~legacyTime) \/ StartWithLegacy)
    /\ started' = TRUE
    /\ UNCHANGED <<legacyItem, legacyPublication, legacyTime, corrupt, owner, fired, settled, wake>>

Fire ==
    /\ started /\ ~fired
    /\ (~corrupt \/ SkipBadKey)
    /\ fired' = TRUE
    /\ settled' = (owner = "here" \/ (owner = "moved" /\ AllowStaleStream))
    /\ wake' = IF owner = "absent" THEN (IF WakeOwner THEN "owner" ELSE "home") ELSE "none"
    /\ UNCHANGED <<legacyItem, legacyPublication, legacyTime, started, corrupt, owner>>

Spec == Init /\ [][Purge \/ Start \/ Fire]_vars

RunningExcludesLegacy == started => ~legacyItem /\ ~legacyPublication /\ ~legacyTime
MalformedFailsClosed == corrupt => ~fired
SettlementUsesCurrentOwner == settled => owner = "here"
WakeUsesHome == wake # "none" => owner = "absent" /\ wake = "home"

=============================================================================

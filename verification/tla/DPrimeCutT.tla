---- MODULE DPrimeCutT ----
EXTENDS Naturals

CONSTANT Mutation
VARIABLES cut, committed, copyAt, participantRooted, extraCopy, noShareAt, laterAt, reordered, foreignCopy,
          appended, published, refused, shares, birthCut, through

vars == <<cut, committed, copyAt, participantRooted, extraCopy, noShareAt, laterAt, reordered, foreignCopy,
          appended, published, refused, shares, birthCut, through>>
V == 3
Owners == {"coordinator", "participant"}
Max(S) == CHOOSE m \in S : \A n \in S : n <= m
Min(S) == CHOOSE m \in S : \A n \in S : m <= n

Init ==
    /\ cut \in 2..6
    /\ committed \in BOOLEAN
    /\ copyAt \in {0, V, 6}
    /\ participantRooted \in BOOLEAN
    /\ (~committed => (copyAt = 0 /\ ~participantRooted))
    /\ ~(participantRooted /\ copyAt = 6)
    /\ extraCopy \in BOOLEAN
    /\ (extraCopy => copyAt = 6)
    /\ noShareAt \in 5..7
    /\ laterAt \in {0, V, 8}
    /\ (laterAt = V => copyAt = 0)
    /\ reordered \in BOOLEAN
    /\ (reordered => copyAt = 6)
    /\ foreignCopy \in BOOLEAN
    /\ (foreignCopy => committed)
    /\ appended = FALSE
    /\ published = FALSE
    /\ refused = FALSE
    /\ shares = {}
    /\ birthCut = cut
    /\ through = [owner \in Owners |-> 0]

\* Each pair is <<frame version, fold version>>. A zero copyAt means no retained copy.
RetainedFrames(owner) ==
    IF owner = "coordinator"
    THEN {<<noShareAt, IF Mutation = "FoldNonShare" THEN V ELSE noShareAt>>}
         \cup (IF committed THEN {<<V + 1, V>>} ELSE {})
    ELSE (IF laterAt = 0 THEN {} ELSE {<<laterAt, laterAt>>})
         \cup (IF copyAt = 0 THEN {} ELSE {<<copyAt, V>>})
         \cup (IF extraCopy THEN {<<5, V - 1>>} ELSE {})
         \cup (IF reordered THEN {<<4, 4>>} ELSE {})

Rooted(owner) == IF owner = "participant" /\ participantRooted THEN V ELSE 1

NeedsCopy == committed /\ V <= cut /\ V > Rooted("participant")

Owed ==
    /\ NeedsCopy
    /\ IF Mutation = "SkipByEnd"
       THEN \A frame \in RetainedFrames("participant") : frame[1] < V
       ELSE copyAt = 0 /\ ~(Mutation = "UseForeignCopy" /\ foreignCopy)

LastFrame == Max({frame[1] : frame \in RetainedFrames("participant")} \cup {0})
CanAppend == ~Owed \/ Mutation = "AppendOutOfOrder" \/ V > LastFrame

BirthCopyFrame == IF Mutation = "UseTerminalSlot" THEN <<6, V>> ELSE <<V, V>>
ReportsTerminal == appended /\ Mutation = "ReportBirthCopy"

Frames(owner, addCopy) ==
    RetainedFrames(owner) \cup
        (IF owner = "participant" /\ addCopy THEN {BirthCopyFrame} ELSE {})

CutOrdered(owner, addCopy) ==
    \A earlier, later \in Frames(owner, addCopy) :
        (earlier[1] < later[1] /\ earlier[2] > cut) => later[2] > cut

CanReplay == Mutation = "FilterBeforeOrder" \/ (\A owner \in Owners : CutOrdered(owner, Owed))

Replay(owner, addCopy, byPosition) ==
    {frame \in Frames(owner, addCopy) :
        /\ frame[1] > Rooted(owner)
        /\ (IF byPosition THEN frame[1] ELSE frame[2]) <= cut}

ReusesBase(owner, addCopy) ==
    Replay(owner, addCopy, Mutation = "CoverPastFold") = {}

KeepsShare(owner, addCopy) ==
    /\ committed
    /\ V <= cut
    /\ \/ V <= Rooted(owner)
       \/ /\ ~ReusesBase(owner, addCopy)
          /\ \E frame \in Replay(owner, addCopy, Mutation = "PositionalCut") :
                 /\ frame[2] = V
                 /\ IF owner = "participant"
                    THEN (copyAt # 0 /\ frame[1] = copyAt) \/ (addCopy /\ frame[1] = V)
                    ELSE frame[1] = V + 1

\* The fixture's frame versions also order its physical LSNs; they are used as LSN labels here.
ReplayedPositions(owner, addCopy) == {frame[1] : frame \in Replay(owner, addCopy, FALSE)}

NotedThrough(owner, addCopy) ==
    LET positions == ReplayedPositions(owner, addCopy)
        above == {w \in positions : w > cut}
    IN IF Mutation = "FirstLsn" /\ above # {} THEN Min(above) ELSE Max(positions \cup {0})

\* In this fixture an above-cut head from noting a folded frame at w ties at its fold time.
Snap(addCopy) ==
    IF Mutation = "NoteAtFrame" /\ (\E owner \in Owners : \E w \in ReplayedPositions(owner, addCopy) : w > cut)
    THEN cut - 1
    ELSE cut

Finish ==
    /\ ~(published \/ refused)
    /\ LET publish == CanAppend /\ CanReplay IN
          /\ appended' = (Owed /\ CanAppend)
          /\ published' = publish
          /\ refused' = ~publish
          /\ shares' = IF publish THEN {owner \in Owners : KeepsShare(owner, Owed)} ELSE shares
          /\ through' = IF publish THEN [owner \in Owners |-> NotedThrough(owner, Owed)] ELSE through
          /\ birthCut' = IF publish THEN Snap(Owed) ELSE birthCut
    /\ UNCHANGED <<cut, committed, copyAt, participantRooted, extraCopy, noShareAt, laterAt, reordered, foreignCopy>>

Spec == Init /\ [][Finish]_vars

CutAtomic == published => (shares = Owners \/ shares = {})
CommittedIncluded == published /\ committed /\ V <= cut => shares = Owners
ExcludedShareAbsent == published /\ (~committed \/ V > cut) => shares = {}
CopyOnce == appended => copyAt = 0 /\ ~participantRooted
BirthCutPreserved == published => birthCut = cut
ReplayThrough == published => \A owner \in Owners : through[owner] = Max(ReplayedPositions(owner, appended) \cup {0})
NonShareByFrameVersion == published => ((noShareAt \in ReplayedPositions("coordinator", appended)) <=> (noShareAt <= cut))
OwnCopyEvidence == published /\ foreignCopy /\ NeedsCopy /\ copyAt = 0 => appended
ReplayOrder == published => \A owner \in Owners : CutOrdered(owner, appended)
AppendStrictlyIncreases == appended => V > LastFrame
BirthCopyUsesFoldSlot == appended => BirthCopyFrame = <<V, V>>
BirthCopySettlesNoHolder == ~ReportsTerminal
====

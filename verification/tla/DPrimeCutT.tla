---- MODULE DPrimeCutT ----
EXTENDS Naturals

CONSTANT Mutation
VARIABLES cut, committed, copyAt, participantRooted, extraCopy, noShareAt, appended, published, shares, birthCut, through

vars == <<cut, committed, copyAt, participantRooted, extraCopy, noShareAt, appended, published, shares, birthCut, through>>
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
    /\ appended = FALSE
    /\ published = FALSE
    /\ shares = {}
    /\ birthCut = cut
    /\ through = [owner \in Owners |-> 0]

\* Each pair is <<frame version, fold version>>. A zero copyAt means no retained copy.
RetainedFrames(owner) ==
    IF owner = "coordinator"
    THEN {<<noShareAt, IF Mutation = "FoldNonShare" THEN V ELSE noShareAt>>}
         \cup (IF committed THEN {<<V + 1, V>>} ELSE {})
    ELSE {<<8, 8>>} \cup (IF copyAt = 0 THEN {} ELSE {<<copyAt, V>>})
                    \cup (IF extraCopy THEN {<<5, V - 1>>} ELSE {})

Rooted(owner) == IF owner = "participant" /\ participantRooted THEN V ELSE 1

Owed ==
    /\ committed
    /\ V <= cut
    /\ V > Rooted("participant")
    /\ IF Mutation = "SkipByEnd"
       THEN \A frame \in RetainedFrames("participant") : frame[1] < V
       ELSE copyAt = 0

Frames(owner, addCopy) ==
    RetainedFrames(owner) \cup
        (IF owner = "participant" /\ addCopy THEN {<<V, V>>} ELSE {})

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
                 frame[2] = V /\ (owner = "participant" \/ frame[1] = V + 1)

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

Publish ==
    /\ ~published
    /\ appended' = Owed
    /\ shares' = {owner \in Owners : KeepsShare(owner, Owed)}
    /\ through' = [owner \in Owners |-> NotedThrough(owner, Owed)]
    /\ birthCut' = Snap(Owed)
    /\ published' = TRUE
    /\ UNCHANGED <<cut, committed, copyAt, participantRooted, extraCopy, noShareAt>>

Spec == Init /\ [][Publish]_vars

CutAtomic == published => (shares = Owners \/ shares = {})
CommittedIncluded == published /\ committed /\ V <= cut => shares = Owners
ExcludedShareAbsent == published /\ (~committed \/ V > cut) => shares = {}
CopyOnce == appended => copyAt = 0 /\ ~participantRooted
BirthCutPreserved == published => birthCut = cut
ReplayThrough == published => \A owner \in Owners : through[owner] = Max(ReplayedPositions(owner, appended) \cup {0})
NonShareByFrameVersion == published => ((noShareAt \in ReplayedPositions("coordinator", appended)) <=> (noShareAt <= cut))
====

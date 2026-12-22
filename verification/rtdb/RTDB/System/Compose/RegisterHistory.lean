import RTDB.System.Compose.ClaimRefinement

set_option autoImplicit false

namespace RTDB.System.Compose.SuccessorClaim.RegisterHistory

open _root_.Logkeeper.HeadAnnex

/-- One open register, without restore or rollback. Tags advance by the
version difference from an arbitrary initial tag in this schedule. -/
def sample (r : Record Nat) (tag : Nat) : Observation Nat := ⟨r, tag⟩

/-- Only annex writes with space for both version and bytes may intervene.
The enclosing trace is for hot heads, hence the open predicate below. -/
inductive Writes : Record Nat → Record Nat → Prop
  | refl (r : Record Nat) : Writes r r
  | put {a b : Record Nat} (run : Writes a b) (bytes : Bytes)
      (room : b.version < lastVersion) (fits : bytes.length ≤ maxAnnex) :
      Writes a (annexCandidate b bytes)

variable {a b : Record Nat}

theorem Writes.admitted (r : Record Nat) (tag : Nat) (bytes : Bytes)
    (room : r.version < lastVersion) (fits : bytes.length ≤ maxAnnex) :
    ∃ p, setAnnex (fun _ => true) (sample r tag) r.version bytes = some p ∧
      comparePut (sample r tag) p = some (annexCandidate r bytes) := by
  refine ⟨⟨annexCandidate r bytes, tag, [], []⟩, ?_, ?_⟩
  · exact proposal_exact.mpr ⟨rfl, rfl, fits, room, rfl⟩
  · simp [comparePut, sample]

theorem Writes.transport (h : Writes a b) :
    AnnexWrites a b ∧ b.head = a.head ∧ b.feedKey = a.feedKey ∧
    a.version ≤ b.version ∧ (b.version = a.version → b = a) := by
  induction h with
  | refl => exact ⟨.refl _, rfl, rfl, Nat.le_refl _, fun _ => rfl⟩
  | @put current _ bytes _ _ ih =>
    have inc : a.version < (annexCandidate current bytes).version :=
      Nat.lt_succ_of_le ih.2.2.2.1
    exact ⟨.step ih.1 bytes, ih.2.1, ih.2.2.1, Nat.le_of_lt inc, fun eq => (Nat.ne_of_lt inc eq.symm).elim⟩

theorem Writes.installation (h : Writes a b) :
    b.nonce = a.nonce ∧ b.writerEpoch = a.writerEpoch :=
  ⟨h.transport.1.fields.2.2.1, h.transport.1.fields.2.2.2.1⟩

/-- Earlier seal nonces in reverse order, excluding the current one.
The initial prefix is supplied once for the register in scope. -/
structure Cursor where
  seen : Record Nat
  used : List Nat
  tag : Nat

def Cursor.advance (c : Cursor) (t : Turn) : Cursor :=
  ⟨t.seen, c.seen.nonce :: c.used, c.tag + (t.seen.version - c.seen.version)⟩

/-- The prior comes from the previous readback. The live observation is on
the same line and still has the original conditional tag. -/
structure Step (c : Cursor) (t : Turn) (S T epoch : Nat) : Prop where
  gap : Writes c.seen t.prior.record
  tag : t.prior.tag = c.tag + (t.prior.record.version - c.seen.version)
  during : Writes t.prior.record t.live.record
  liveTag : t.live.tag = c.tag + (t.live.record.version - c.seen.version)
  matched : t.live.tag = t.prior.tag
  source : c.seen.head = S
  room : t.prior.record.version < lastVersion
  next : t.prior.record.version + 1 = epoch
  fresh : t.nonce ∉ c.seen.nonce :: c.used
  settle : Writes (t.candidate T).replacement t.read
  lease : Writes t.read t.seen

variable {c : Cursor} {t u : Turn} {S T U epoch later : Nat}

theorem Step.binds (h : Step c t S T epoch) :
    t.live.tag = t.prior.tag → t.live.record = t.prior.record :=
  by
    intro same
    apply h.during.transport.2.2.2.2
    have low := h.gap.transport.2.2.2.1
    have high := h.during.transport.2.2.2.1
    rw [h.liveTag, h.tag] at same
    omega

theorem Step.observed (h : Step c t S T epoch) : Observed t S T epoch := by
  have eq := h.binds h.matched
  exact ⟨(congrArg Record.head eq).trans (h.gap.transport.2.1.trans h.source),
    by rw [eq]; exact h.next, h.binds, h.matched, h.settle.transport.1, h.lease.transport.1⟩

theorem Step.put (h : Step c t S T epoch) :
    comparePut t.live (t.candidate T) = some (t.candidate T).replacement := by
  simp [comparePut, Turn.candidate, sealCandidate, h.matched]

theorem Step.result (h : Step c t S T epoch) :
    t.seen.head = T ∧ t.seen.nonce = t.nonce ∧ t.seen.writerEpoch = some epoch ∧
    t.seen.feedKey = c.seen.feedKey ∧ epoch ≤ t.seen.version := by
  refine ⟨h.lease.transport.2.1.trans h.settle.transport.2.1,
    h.lease.installation.1.trans h.settle.installation.1, ?_,
    h.lease.transport.2.2.1.trans (h.settle.transport.2.2.1.trans h.gap.transport.2.2.1),
    ?_⟩
  · exact h.lease.installation.2.trans (h.settle.installation.2.trans (congrArg some h.next))
  · rw [← h.next]
    exact Nat.le_trans h.settle.transport.2.2.2.1 h.lease.transport.2.2.2.1

theorem Step.nodup (h : Step c t S T epoch) (initial : (c.seen.nonce :: c.used).Nodup) :
    ((c.advance t).seen.nonce :: (c.advance t).used).Nodup := by
  change (t.seen.nonce :: c.seen.nonce :: c.used).Nodup
  rw [h.result.2.1]
  exact List.nodup_cons.mpr ⟨h.fresh, initial⟩

theorem Step.followed (h : Step c t S T epoch) (k : Step (c.advance t) u T U later) :
    u.prior.record.nonce = t.nonce ∧ u.prior.record.writerEpoch = some epoch ∧
    u.nonce ≠ t.nonce ∧ epoch < later ∧ t.prior.tag < u.prior.tag ∧
    (later = epoch + 1 → u.prior.record = t.seen) := by
  have lo : epoch ≤ t.seen.version := h.result.2.2.2.2
  have hi : t.seen.version ≤ u.prior.record.version := k.gap.transport.2.2.2.1
  have e := h.next
  have f := k.next
  refine ⟨k.gap.installation.1.trans h.result.2.1,
    k.gap.installation.2.trans h.result.2.2.1, ?_, by omega, ?_, ?_⟩
  · intro same
    exact k.fresh (List.mem_cons.mpr (.inl (same.trans h.result.2.1.symm)))
  · have bottom := h.gap.transport.2.2.2.1
    rw [h.tag, k.tag]
    simp only [Cursor.advance]
    omega
  · intro consecutive
    apply k.gap.transport.2.2.2.2
    change u.prior.record.version = t.seen.version
    omega

def quiet (c : Cursor) (T nonce : Nat) : Turn :=
  let prior := sample c.seen c.tag
  let sent := (sealCandidate prior T nonce true).replacement
  ⟨prior, prior, nonce, sent, sent⟩

theorem quiet_step (c : Cursor) (T nonce : Nat) (room : c.seen.version < lastVersion)
    (fresh : nonce ∉ c.seen.nonce :: c.used) :
    Step c (quiet c T nonce) c.seen.head T (c.seen.version + 1) :=
  ⟨.refl _, by simp [quiet, sample], .refl _, by simp [quiet, sample], rfl,
    rfl, room, rfl, fresh, .refl _, .refl _⟩

/-- The selected third seal has no intervening annex write.
The tag here names its successor observation. -/
def afterD (d : Turn) (older : List Nat := []) : Cursor :=
  ⟨d.seen, d.prior.record.nonce :: older, d.prior.tag + 1⟩

def eTurn (d : Turn) : Turn :=
  quiet (afterD d) 4 (max d.seen.nonce d.prior.record.nonce + 1)

def fTurn (d : Turn) : Turn :=
  quiet ((afterD d).advance (eTurn d)) 5 (max d.seen.nonce d.prior.record.nonce + 2)

theorem pairWith (d : Turn) (older : List Nat) (head : d.seen.head = 3)
    (version : d.seen.version = 3) (below : ∀ n ∈ older, n ≤ d.seen.nonce) :
    Step (afterD d older) (eTurn d) 3 4 4 ∧
    Step ((afterD d older).advance (eTurn d)) (fTurn d) 4 5 5 := by
  let c := afterD d older
  let m := max d.seen.nonce d.prior.record.nonce
  have fresh (i : Nat) (pos : 0 < i) : m + i ∉ c.seen.nonce :: c.used := by
    intro mem
    change m + i ∈ d.seen.nonce :: d.prior.record.nonce :: older at mem
    have left : d.seen.nonce ≤ m := Nat.le_max_left _ _
    have right : d.prior.record.nonce ≤ m := Nat.le_max_right _ _
    simp only [List.mem_cons] at mem
    rcases mem with eq | eq | old
    · omega
    · omega
    · have bounded := below _ old
      omega
  have cv : c.seen.version = 3 := version
  have ch : c.seen.head = 3 := head
  have first := quiet_step c 4 (m + 1) (by rw [cv]; decide) (fresh 1 (by decide))
  rw [cv, ch] at first
  let next := c.advance (eTurn d)
  have nv : next.seen.version = 4 := congrArg Nat.succ version
  have nh : next.seen.head = 4 := rfl
  have second := quiet_step next 5 (m + 2) (by rw [nv]; decide) (by
    change m + 2 ∉ (m + 1) :: c.seen.nonce :: c.used
    intro mem
    rcases List.mem_cons.mp mem with eq | old
    · omega
    · exact fresh 2 (by decide) old)
  rw [nv, nh] at second
  exact ⟨first, second⟩

theorem pair (d : Turn) (head : d.seen.head = 3) (version : d.seen.version = 3) :
    Step (afterD d) (eTurn d) 3 4 4 ∧
    Step ((afterD d).advance (eTurn d)) (fTurn d) 4 5 5 :=
  pairWith d [] head version (by simp)

def initial (before : Observation Nat) : Cursor := ⟨before.record, [], before.tag⟩

def secondTurn (before : Observation Nat) : Turn :=
  quiet (initial before) 2 (before.record.nonce + 1)

def thirdTurn (before : Observation Nat) : Turn :=
  quiet ⟨(secondTurn before).seen, [before.record.nonce], before.tag + 1⟩ 3
    (before.record.nonce + 2)

/-- The four transitions use the original opaque tag and all five nonces.
Only the starting observation is supplied. -/
theorem lineage (before : Observation Nat) (head : before.record.head = 1)
    (version : before.record.version = 1) :
    let b := secondTurn before
    let d := thirdTurn before
    let start := initial before
    let prior := start.advance b
    let c := prior.advance d
    Step start b 1 2 2 ∧ Step prior d 2 3 3 ∧ c = afterD d [before.record.nonce] ∧
      Step c (eTurn d) 3 4 4 ∧ Step (c.advance (eTurn d)) (fTurn d) 4 5 5 := by
  intro b d start prior c
  have sh : start.seen.head = 1 := head
  have sv : start.seen.version = 1 := version
  have first := quiet_step start 2 (before.record.nonce + 1) (by rw [sv]; decide)
    (by simp [start, initial])
  rw [sh, sv] at first
  have tag : prior.tag = before.tag + 1 := by
    change before.tag + (before.record.version + 1 - before.record.version) = _
    omega
  have turn : d = quiet prior 3 (before.record.nonce + 2) := by
    unfold quiet
    rw [tag] <;> rfl
  have pv : prior.seen.version = 2 := congrArg Nat.succ version
  have ph : prior.seen.head = 2 := rfl
  have second := quiet_step prior 3 (before.record.nonce + 2) (by rw [pv]; decide) (by
    change before.record.nonce + 2 ∉ (before.record.nonce + 1) :: [before.record.nonce]
    intro mem
    rcases List.mem_cons.mp mem with eq | old
    · omega
    · have eq := List.mem_singleton.mp old
      omega)
  rw [ph, pv, ← turn] at second
  have same : c = afterD d [before.record.nonce] := by
    have diff : d.seen.version - prior.seen.version = 1 := by
      change prior.seen.version + 1 - prior.seen.version = 1
      omega
    change Cursor.mk d.seen (prior.seen.nonce :: prior.used)
      (prior.tag + (d.seen.version - prior.seen.version)) = _
    rw [diff, tag] <;> rfl
  refine ⟨first, second, same, ?_⟩
  rw [same]
  apply pairWith d [before.record.nonce] rfl (congrArg Nat.succ pv)
  intro n mem
  have eq : n = before.record.nonce := List.mem_singleton.mp mem
  change n ≤ before.record.nonce + 2
  omega

/-- One successful bounded annex CAS between turns changes the next
version, even for an identical byte string. -/
theorem between (c : Cursor) (T nonce : Nat) (bytes : Bytes)
    (room : c.seen.version + 1 < lastVersion) (fits : bytes.length ≤ maxAnnex)
    (fresh : nonce ∉ c.seen.nonce :: c.used) :
    let updated : Cursor := ⟨annexCandidate c.seen bytes, c.used, c.tag + 1⟩
    Step c (quiet updated T nonce) c.seen.head T (c.seen.version + 2) := by
  intro updated
  have tag : c.tag + 1 = c.tag + (c.seen.version + 1 - c.seen.version) := by omega
  exact ⟨.put (.refl _) bytes (Nat.lt_trans (Nat.lt_succ_self _) room) fits,
    tag, .refl _, tag, rfl, rfl, room, rfl, fresh, .refl _, .refl _⟩

private theorem localQuiet (c : Cursor) (T nonce : Nat) :
    Observed (quiet c T nonce) c.seen.head T (c.seen.version + 1) :=
  ⟨rfl, rfl, fun _ => rfl, rfl, .refl _, .refl _⟩

/-- Both candidate histories present exactly the same head, version, tag
and attempted nonce. The second swaps the preceding seal under that tag. -/
theorem splice (c : Cursor) (T nonce : Nat) (room : c.seen.version < lastVersion)
    (fresh : nonce ∉ c.seen.nonce :: c.used) :
    let other := { c with seen := { c.seen with nonce := c.seen.nonce + 1 } }
    let x := quiet c T nonce
    let y := quiet other T nonce
    x.prior.record.head = y.prior.record.head ∧ x.prior.record.version = y.prior.record.version ∧
    x.prior.tag = y.prior.tag ∧ Observed x c.seen.head T (c.seen.version + 1) ∧
    Observed y c.seen.head T (c.seen.version + 1) ∧ Step c x c.seen.head T (c.seen.version + 1) ∧
    ¬ Step c y c.seen.head T (c.seen.version + 1) := by
  intro other x y
  refine ⟨rfl, rfl, rfl, localQuiet c T nonce, localQuiet other T nonce,
    quiet_step c T nonce room fresh, ?_⟩
  intro bad
  exact Nat.succ_ne_self _ bad.gap.installation.1

/-- Different from the current nonce is insufficient after two seals. -/
theorem replay (c : Cursor) (T nonce : Nat) (old : nonce ∈ c.used)
    (different : nonce ≠ c.seen.nonce) :
    (quiet c T nonce).nonce ≠ (quiet c T nonce).prior.record.nonce ∧
    Observed (quiet c T nonce) c.seen.head T (c.seen.version + 1) ∧
    ¬ Step c (quiet c T nonce) c.seen.head T (c.seen.version + 1) :=
  ⟨different, localQuiet c T nonce, fun h => h.fresh (List.mem_cons.mpr (.inr old))⟩

end RTDB.System.Compose.SuccessorClaim.RegisterHistory

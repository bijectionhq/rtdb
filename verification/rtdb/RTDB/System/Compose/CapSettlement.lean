set_option autoImplicit false

/-!
See spec/writer.allium.

When a head may drop the caps of the forks and restores behind it, as
`rust/crates/fold-persisted/src/history/settlement/decision.rs` decides it. A cap hides, from each run at or below its
marker, the versions above its position. A run is a file of the catalog or a run of the cold archive.

* `settled_run`: a run above the highest cap reads the same without the caps.
* `settled_manifest`: the archive is judged by one number per manifest, the highest coordinate of its runs. That is enough
  when each cap found the manifest already in the archive, so that it covers all of its runs, or found it not there yet, so
  that no run offloaded into it had anything the cap hides.
* `archive_left_out`: judging the files alone brings an undone row back. The archive holds a run that a restore caps, no
  file needs the cap, and the row the cap hid reads once it is dropped.
* `unnamed_cap`: judging by the caps of an older image, which names none, does the same with one file.
-/

namespace RTDB.System.Compose.CapSettlement

structure Cap where
  marker : Nat
  position : Nat

structure Run where
  coord : Nat
  versions : List Nat

def reachedBy (cappedAt : Nat) (cap : Option Nat) : Bool :=
  match cap with
  | some marker => decide (cappedAt ≤ marker)
  | none => false

def needsCap (cappedAt : Nat) (inherited : Bool) (cap : Option Nat) (edged : Bool) : Bool :=
  reachedBy cappedAt cap || (edged && inherited)

/-- A new archive entry inherits through the parent's selected cut.
The birth edge may stand at a later root. -/
def archiveWaits (through : Nat) (birth cap : Option Nat) (edged : Bool) : Bool :=
  needsCap through (reachedBy through birth) cap edged

theorem inherited_archive_waits {through birth : Nat} (parent : through ≤ birth) (cap : Option Nat) :
    archiveWaits through (some birth) cap true = true := by
  simp [archiveWaits, needsCap, reachedBy, parent]

/-- The first version of a child whose log starts at `first`.
The inherited bound includes restore markers and the birth root even after files have been rewritten. -/
def lineStart (first : Nat) (highest : Option Nat) (limit : Nat) : Option Nat :=
  match highest with
  | none => some first
  | some marker => if marker < limit then some (max first (marker + 1)) else none

/-- Neither a child frame nor any subsequent write can occupy a
version undone by an inherited restore, even at a birth below the marker. -/
theorem inherited_gap_unavailable {first highest limit opening marker version write : Nat}
    (line : lineStart first (some highest) limit = some opening)
    (covered : marker ≤ highest) (undone : version < marker) (later : opening ≤ write) :
    version < write := by
  by_cases room : highest < limit
  · have eq : max first (highest + 1) = opening := by simpa [lineStart, room] using line
    have above : highest + 1 ≤ opening := eq ▸ Nat.le_max_right first (highest + 1)
    omega
  · simp [lineStart, room] at line

/-- A marker at the version limit leaves no successor, including when the log starts lower. -/
theorem line_exhausted (first marker limit : Nat) :
    lineStart first (some marker) limit = none ↔ limit ≤ marker := by
  by_cases room : marker < limit
  · simp [lineStart, room, Nat.not_le.mpr room]
  · simp [lineStart, room, Nat.le_of_not_gt room]

/-- `highest` is at or above every cap, and is present once there is one. -/
def Highest (highest : Option Nat) (caps : List Cap) : Prop :=
  ∀ c ∈ caps, ∃ marker, highest = some marker ∧ c.marker ≤ marker

def Hides (c : Cap) (r : Run) (v : Nat) : Prop := r.coord ≤ c.marker ∧ c.position < v

def Reads (caps : List Cap) (r : Run) (v : Nat) : Prop := v ∈ r.versions ∧ ∀ c ∈ caps, ¬ Hides c r v

theorem above_every_cap {highest : Option Nat} {caps : List Cap} {coord : Nat} {inherited edged : Bool}
    (bound : Highest highest caps) (free : needsCap coord inherited highest edged = false) :
    ∀ c ∈ caps, ¬ coord ≤ c.marker := by
  intro c member low
  obtain ⟨marker, same, below⟩ := bound c member
  subst same
  unfold needsCap at free
  have clear : reachedBy coord (some marker) = false := (Bool.or_eq_false_iff.mp free).1
  exact of_decide_eq_false clear (Nat.le_trans low below)

theorem settled_run {highest : Option Nat} {caps : List Cap} {r : Run} {inherited edged : Bool}
    (bound : Highest highest caps) (free : needsCap r.coord inherited highest edged = false) (v : Nat) :
    Reads caps r v ↔ Reads [] r v := by
  constructor
  · intro read
    exact ⟨read.1, fun _ member => nomatch member⟩
  · intro read
    exact ⟨read.1, fun c member hidden => above_every_cap bound free c member hidden.1⟩

/-- A run written at the first child version is beyond all inherited caps.
The cap check and its removal therefore agree on every version of that run. -/
theorem first_child_run {highest : Option Nat} {caps : List Cap} {first limit : Nat} {r : Run}
    (bound : Highest highest caps) (opening : lineStart first highest limit = some r.coord) (v : Nat) :
    Reads caps r v ↔ Reads [] r v := by
  have free : needsCap r.coord false highest false = false := by
    cases highest with
    | none => rfl
    | some marker =>
      by_cases room : marker < limit
      · have atStart : max first (marker + 1) = r.coord := by simpa [lineStart, room] using opening
        have beyond : marker < r.coord := by
          rw [← atStart]
          exact Nat.le_max_right first (marker + 1)
        simp [needsCap, reachedBy, Nat.not_le.mpr beyond]
      · simp [lineStart, room] at opening
  exact settled_run bound free v

/-- A run that offload judges free has the same reads after dropping all caps. -/
theorem offload_preserves_reads {highest birth : Option Nat} {edged : Bool} {caps : List Cap} {r : Run}
    (bound : Highest highest caps) (free : archiveWaits r.coord birth highest edged = false) (v : Nat) :
    Reads caps r v ↔ Reads [] r v :=
  settled_run (r := r) (inherited := reachedBy r.coord birth) (edged := edged) bound free v

theorem settled_manifest {highest : Option Nat} {caps : List Cap} {runs : List Run} {through : Nat}
    {inherited edged : Bool} (bound : Highest highest caps) (reached : ∃ r ∈ runs, r.coord = through)
    (placed : ∀ c ∈ caps, (∀ r ∈ runs, r.coord ≤ c.marker) ∨ ∀ r ∈ runs, ∀ v ∈ r.versions, ¬ Hides c r v)
    (free : needsCap through inherited highest edged = false) {r : Run} (held : r ∈ runs) (v : Nat) :
    Reads caps r v ↔ Reads [] r v := by
  constructor
  · intro read
    exact ⟨read.1, fun _ member => nomatch member⟩
  · intro read
    refine ⟨read.1, fun c member hidden => ?_⟩
    cases placed c member with
    | inl covered =>
      obtain ⟨last, inside, same⟩ := reached
      subst same
      exact above_every_cap bound free c member (covered last inside)
    | inr clipped => exact clipped r held v read.1 hidden

/-- A restore at 9 back to 2 undid version 3. Its run is archived, and the one file of the catalog lies at 12. -/
theorem archive_left_out :
    needsCap 12 false (some 9) false = false ∧ needsCap 5 false (some 9) false = true ∧
      ¬ Reads [⟨9, 2⟩] ⟨5, [3]⟩ 3 ∧ Reads [] ⟨5, [3]⟩ 3 := by
  refine ⟨by decide, by decide, fun read => ?_, List.mem_singleton.mpr rfl, fun _ member => nomatch member⟩
  exact read.2 ⟨9, 2⟩ (List.mem_singleton.mpr rfl) ⟨by decide, by decide⟩

/-- The image written before the restore names no cap, so `Highest none` holds of its caps and not of the head's. -/
theorem unnamed_cap :
    needsCap 5 false none false = false ∧ ¬ Highest none [⟨9, 2⟩] := by
  refine ⟨by decide, fun bound => ?_⟩
  obtain ⟨_, same, _⟩ := bound ⟨9, 2⟩ (List.mem_singleton.mpr rfl)
  exact nomatch same

end RTDB.System.Compose.CapSettlement

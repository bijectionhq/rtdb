import RTDB.Reclaim.Step

namespace RTDB.Reclaim.Concurrency

structure Install where
  epoch : Epoch
  deriving DecidableEq, Repr

structure Snapshot where
  version : Nat
  durableHead : Position
  state : State

def Install.Acknowledged (request : Install) (snapshot : Snapshot) : Prop :=
  Installed snapshot.state request.epoch

def GrantCAS (read committing : Snapshot) (epoch : Epoch) : Prop :=
  committing.version = read.version ∧ committing.durableHead = read.durableHead ∧
    Installed committing.state epoch

theorem cas_snapshot_valid {read committing : Snapshot} {epoch : Epoch}
    (cas : GrantCAS read committing epoch)
    (linearizable : committing.version = read.version →
      committing.durableHead = read.durableHead → committing.state = read.state)
    (candidates : List Name) :
    apply committing.state (some epoch) (.grant candidates) =
      apply read.state (some epoch) (.grant candidates) := by
  rw [linearizable cas.1 cas.2.1]

theorem epoch_fences_grants {read committing : Snapshot} {old newer : Epoch}
    (installed : Installed committing.state newer) (advanced : old < newer) :
    ¬ GrantCAS read committing old := by
  intro cas
  have oldInstalled : Installed committing.state old := cas.2.2
  unfold Installed at installed oldInstalled
  rw [installed] at oldInstalled
  have same := Option.some.inj oldInstalled
  exact (Nat.ne_of_lt advanced) same.symm

theorem append_after_install {request : Install} {s : Snapshot}
    (ack : request.Acknowledged s) : s.state.epoch = some request.epoch := ack

end RTDB.Reclaim.Concurrency

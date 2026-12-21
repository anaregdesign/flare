-- One fresh identifier, one writer and no expiration or competing changes.
-- "present" means a stored document or a publication decision. The model
-- counts logical submissions, independently of retries inside Hitch.
namespace ClientParity

inductive Route where
  | direct | remote
  deriving DecidableEq

inductive Call where
  | read
  | invalid       -- authorized but malformed write
  | denied        -- well-formed write outside the caller's grant
  | write         -- successful, with a reply
  | lost (committed : Bool)  -- accepted for submission, reply unavailable
  deriving DecidableEq

inductive Status where
  | ok | notFound | invalidArgument | denied | unknown
  deriving DecidableEq

structure State where
  present : Bool
  submissions : Nat
  deriving DecidableEq

def fresh : State := ⟨false, 0⟩

def invoke (s : State) : Call → State × Status
  | .read => (s, if s.present then .ok else .notFound)
  | .invalid => (s, .invalidArgument)
  | .denied => (s, .denied)
  | .write => (⟨true, s.submissions + 1⟩, .ok)
  | .lost committed => (⟨s.present || committed, s.submissions + 1⟩, .unknown)

-- The RPC boundary is abstract. A missing response conveys no decision.
inductive Reply where
  | success | missing | malformed | forbidden

def send : Status → Option Reply
  | .ok => some .success
  | .notFound => some .missing
  | .invalidArgument => some .malformed
  | .denied => some .forbidden
  | .unknown => none

def receive : Option Reply → Status
  | some .success => .ok
  | some .missing => .notFound
  | some .malformed => .invalidArgument
  | some .forbidden => .denied
  | none => .unknown

def step (s : State) (r : Route) (c : Call) : State × Status :=
  match r with
  | .direct => invoke s c
  | .remote =>
    let (after, status) := invoke s c
    (after, receive (send status))

def run (s : State) : List (Route × Call) → State × List Status
  | [] => (s, [])
  | (r, c) :: xs =>
    let (s', status) := step s r c
    let (last, rest) := run s' xs
    (last, status :: rest)

theorem boundary (s : State) (r : Route) (c : Call) :
    step s r c = invoke s c := by
  have preserves (x : Status) : receive (send x) = x := by cases x <;> rfl
  cases r <;> simp [step, preserves]

-- All interleavings of Direct and Remote callers produce the same ordered
-- observations as Direct alone for the same underlying sequence of calls.
theorem parity (s : State) (xs : List (Route × Call)) :
    run s xs = run s (xs.map fun x => (.direct, x.2)) := by
  induction xs generalizing s with
  | nil => rfl
  | cons x xs ih =>
    rcases x with ⟨r, c⟩
    simp only [run, List.map_cons, boundary, ih (invoke s c).1]

theorem rejection (s : State) (r : Route) :
    step s r .invalid = (s, .invalidArgument) ∧
    step s r .denied = (s, .denied) := by
  simp [boundary, invoke]

theorem accepted (s : State) (a b : Route) :
    run s [(a, .write), (b, .read)] =
      (⟨true, s.submissions + 1⟩, [.ok, .ok]) := by
  simp [run, boundary, invoke]

-- Both histories have the same first observation. A separate read of a
-- fresh identifier distinguishes them under the isolation assumption.
theorem reconcile (a b : Route) (committed : Bool) :
    run fresh [(a, .lost committed), (b, .read)] =
      (⟨committed, 1⟩, [.unknown, if committed then .ok else .notFound]) := by
  cases committed <;> simp [run, fresh, boundary, invoke]

def isSubmission : Call → Bool
  | .write | .lost _ => true
  | _ => false

-- No fallback after a lost response, even across repeated timeouts.
theorem submissions (s : State) (xs : List (Route × Call)) :
    (run s xs).1.submissions =
      s.submissions + xs.countP (fun x => isSubmission x.2) := by
  induction xs generalizing s with
  | nil => simp [run]
  | cons x xs ih =>
    rcases x with ⟨r, c⟩
    cases c <;> simp [run, boundary, invoke, isSubmission, ih] <;> omega

-- A caller can safely track presence from replies, forgetting it whenever
-- there is no confirmed outcome. None means either state is possible.
def observe (known : Option Bool) : Status → Option Bool
  | .ok => some true
  | .notFound => some false
  | .unknown => none
  | .invalidArgument | .denied => known

def sound (s : State) (known : Option Bool) : Prop :=
  ∀ p, known = some p → s.present = p

theorem knowledge (s : State) (known : Option Bool) (h : sound s known)
    (xs : List (Route × Call)) :
    sound (run s xs).1 ((run s xs).2.foldl observe known) := by
  induction xs generalizing s known with
  | nil => exact h
  | cons x xs ih =>
    rcases x with ⟨r, c⟩
    simp only [run, List.foldl_cons, boundary]
    apply ih
    cases c with
    | invalid | denied => exact h
    | read => cases e : s.present <;> simp [invoke, observe, sound, e]
    | write | lost => simp [invoke, observe, sound]

end ClientParity

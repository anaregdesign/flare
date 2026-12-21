/- Decisions for one setting and the Hitch route, after classifying the raw
   input. Parsing, mounted files, credentials and network I/O are outside this
   model. A host chooses a product and a command before reading its snapshot. -/
namespace ServerConfig

inductive Slot where
  | missing | empty | invalid | valid
  deriving DecidableEq

inductive Rule where
  | required | optional | defaulted | forbidden
  deriving DecidableEq

inductive Result where
  | reject | skip | fallback | explicit
  deriving DecidableEq

def resolve : Rule → Slot → Result
  | .forbidden, .missing | .optional, .missing => .skip
  | .forbidden, _ => .reject
  | .defaulted, .missing => .fallback
  | _, .valid => .explicit
  | _, _ => .reject

-- CFG-01, CFG-03 and CFG-04. These are equivalences so blanket rejection fails.
theorem required_iff (s : Slot) : resolve .required s = .explicit ↔ s = .valid := by
  cases s <;> decide

theorem missing_required : resolve .required .missing = .reject := by decide

theorem forbidden_iff (s : Slot) : resolve .forbidden s = .skip ↔ s = .missing := by
  cases s <;> decide

theorem invalid_rejected (r : Rule) :
    resolve r .empty = .reject ∧ resolve r .invalid = .reject := by
  cases r <;> decide

theorem default_iff (r : Rule) (s : Slot) :
    resolve r s = .fallback ↔ r = .defaulted ∧ s = .missing := by
  cases r <;> cases s <;> decide

inductive Profile where
  | both | directOnly
  deriving DecidableEq

inductive Mode where
  | missing | empty | invalid | direct | gateway
  deriving DecidableEq

inductive Route where
  | reject | direct | gateway
  deriving DecidableEq

def select (p : Profile) (m : Mode) (seeds endpoint : Slot) : Route :=
  match p, m with
  | _, .direct | .directOnly, .missing =>
    if resolve .required seeds = .explicit ∧ resolve .forbidden endpoint = .skip
    then .direct else .reject
  | .both, .gateway =>
    if resolve .required endpoint = .explicit ∧ resolve .forbidden seeds = .skip
    then .gateway else .reject
  | _, _ => .reject

-- CFG-02. Neither an explicit empty key nor a second route is acceptable.
theorem direct_iff (p : Profile) (m : Mode) (s e : Slot) :
    select p m s e = .direct ↔
      (m = .direct ∨ (p = .directOnly ∧ m = .missing)) ∧ s = .valid ∧ e = .missing := by
  cases p <;> cases m <;> simp [select, required_iff, forbidden_iff] <;> split <;> simp

theorem gateway_iff (p : Profile) (m : Mode) (s e : Slot) :
    select p m s e = .gateway ↔
      p = .both ∧ m = .gateway ∧ e = .valid ∧ s = .missing := by
  cases p <;> cases m <;> simp [select, required_iff, forbidden_iff] <;> split <;> simp

-- CFG-05
theorem unsupported (s e : Slot) :
    select .directOnly .gateway s e = .reject ∧
    select .both .missing s e = .reject ∧
    ∀ p, select p .invalid s e = .reject ∧ select p .empty s e = .reject := by
  refine ⟨rfl, rfl, ?_⟩
  intro p
  cases p <;> exact ⟨rfl, rfl⟩

structure Snapshot where
  mode : Mode
  seeds : Slot
  endpoint : Slot

-- A command without a Hitch client does not inspect these three settings.
def load (command : Option Profile) (product : String)
    (env : String → Snapshot) : Option Route :=
  command.map fun p =>
    let x := env product
    select p x.mode x.seeds x.endpoint

-- CFG-06. Pointwise equality on the selected inputs suffices.
theorem deterministic (cmd : Option Profile) (k : String) (a b : String → Snapshot)
    (h : a k = b k) : load cmd k a = load cmd k b := by
  simp only [load, h]

-- CFG-07. Replacing another product's entire configuration is unobservable.
theorem isolated (cmd : Option Profile) (k other : String) (env : String → Snapshot)
    (x : Snapshot) (h : k ≠ other) :
    load cmd k (fun j => if j = other then x else env j) = load cmd k env := by
  apply deterministic
  simp [h]

example : select .both .direct .valid .missing = .direct := by decide
example : select .both .gateway .missing .valid = .gateway := by decide
example : select .directOnly .missing .valid .missing = .direct := by decide
example : select .both .direct .valid .empty = .reject := by decide

end ServerConfig

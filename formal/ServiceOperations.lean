/- Shared application metric families and private HTTP probe responses. -/
namespace ServiceOperations

inductive Product where
  | flashlight | searchlight | whistle
  deriving DecidableEq

def namespaceOf : Product → String
  | .flashlight => "flashlight_"
  | .searchlight => "searchlight_"
  | .whistle => "whistle_"

inductive Family where
  | requests | duration | active | rejections | occupied | capacity
  deriving DecidableEq

def suffix : Family → String
  | .requests => "rpc_requests_total"
  | .duration => "rpc_duration_seconds"
  | .active => "rpc_in_flight"
  | .rejections => "rpc_admission_rejections_total"
  | .occupied => "rpc_admission_in_flight"
  | .capacity => "rpc_admission_capacity"

def kind : Family → String
  | .requests | .rejections => "COUNTER"
  | .duration => "HISTOGRAM"
  | _ => "GAUGE"

-- Label keys in lexical order. Scrape target labels belong to Prometheus.
def labels : Family → String
  | .requests => "code,method"
  | .duration | .active => "method"
  | .rejections => "pool,reason"
  | .occupied | .capacity => "pool"

def families := [Family.requests, .duration, .active, .rejections, .occupied, .capacity]

def name (p : Product) (f : Family) := namespaceOf p ++ suffix f

-- MET-01. Check the full names as well as the generated inventory.
theorem distinct :
    ([Product.flashlight, .searchlight, .whistle].flatMap
      (fun p => families.map (name p))).Nodup := by decide

theorem complete (f : Family) : f ∈ families := by cases f <;> decide

-- MET-02 and MET-03
theorem counters (f : Family) :
    kind f = "COUNTER" ↔ f = .requests ∨ f = .rejections := by
  cases f <;> decide

theorem histogram (f : Family) :
    kind f = "HISTOGRAM" ↔ f = .duration := by
  cases f <;> decide

theorem handler_labels (f : Family) :
    labels f = "method" ∨ labels f = "code,method" ↔
      f = .requests ∨ f = .duration ∨ f = .active := by
  cases f <;> decide

theorem admission_labels (f : Family) :
    labels f = "pool" ∨ labels f = "pool,reason" ↔
      f = .rejections ∨ f = .occupied ∨ f = .capacity := by
  cases f <;> decide

-- OPS-01. A failed readiness check affects traffic, never liveness.
inductive Probe where
  | live | ready
  deriving DecidableEq

def status (probe : Probe) (draining healthy : Bool) : Nat :=
  match probe with
  | .live => 204
  | .ready => if draining || !healthy then 503 else 204

theorem live (d h : Bool) : status .live d h = 204 := rfl

theorem ready (d h : Bool) :
    status .ready d h = (if d = false ∧ h = true then 204 else 503) := by
  cases d <;> cases h <;> decide

-- HP-01, HP-02. The private HTTP listener responds independently of identity.
-- Processes report local liveness while they can serve HTTP.
def response (path method : String) (draining healthy : Bool) : Nat :=
  if path != "/livez" && path != "/readyz" then 404
  else if method != "GET" && method != "HEAD" then 405
  else status (if path == "/livez" then .live else .ready) draining healthy

theorem isolated (method : String) (d h : Bool) :
    response "/metrics" method d h = 404 := by simp [response]

theorem draining (d : Bool) :
    response "/readyz" "HEAD" true d = 503 ∧ response "/livez" "GET" true d = 204 := by
  cases d <;> decide

-- HP-03. Ages are monotonic milliseconds. A running check remains the
-- only one until completion, including after the waiter deadline.
inductive Action where
  | reject | share | reuse | start
  deriving DecidableEq

def nextCheck (active running : Bool) (age : Option Nat) : Action :=
  if !active then .reject
  else if running then .share
  else if age.any (· < 1000) then .reuse
  else .start

def timely (elapsed : Nat) (ok : Bool) : Bool := ok && elapsed < 2000

theorem noOverlap (a : Bool) (age : Option Nat) :
    nextCheck a true age ≠ .start := by cases a <;> simp [nextCheck]

theorem expired (age : Nat) (h : 1000 ≤ age) :
    nextCheck true false (some age) = .start := by simp [nextCheck, Nat.not_lt.mpr h]

theorem late (ms : Nat) (h : 2000 ≤ ms) : timely ms true = false := by
  simp [timely, Nat.not_lt.mpr h]

end ServiceOperations

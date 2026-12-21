/- Shared application metric families and authorized probe responses. -/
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

end ServiceOperations

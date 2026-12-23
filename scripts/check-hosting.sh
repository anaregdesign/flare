#!/usr/bin/env bash
# Run after lake build. Compare every generated decision to the public
# lifecycle, real trust check, typed loader, Direct admission pools and maintenance timer.
set -euo pipefail
cd "$(dirname "$0")/.."
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
(
    cd formal
    lake env leanchecker Scale
    lake env lean -DwarningAsError=true --run ../scripts/verify-scale.lean > "$out/scale"
    lake env lean -DwarningAsError=true --run ../scripts/verify-scale.lean partition > "$out/partition"
    lake env lean -DwarningAsError=true --run ../scripts/verify-scale.lean deadline > "$out/deadline"
    lake env leanchecker Receiver
    lake env lean -DwarningAsError=true --run ../scripts/verify-receiver.lean > "$out/receiver"
    lake env leanchecker Handoff
    lake env lean -DwarningAsError=true --run ../scripts/verify-handoff.lean > "$out/handoff"
    lake env leanchecker Hosting
    lake env leanchecker Namespace
    lake env lean -DwarningAsError=true --run ../scripts/verify-namespace.lean > "$out/namespaces"
    lake env lean -DwarningAsError=true --run ../scripts/verify-namespace.lean history > "$out/history"
    lake env lean -DwarningAsError=true --run ../scripts/verify-hosting.lean > "$out/hosting" || {
        cat "$out/hosting" >&2
        exit 1
    }
    lake env lean -DwarningAsError=true --run ../scripts/verify-hosting.lean workers > "$out/workers"
)
cat server/internal/config/testdata/hosting.tsv \
    sdks/go/direct/internal/connectapi/testdata/hosting.tsv \
    sdks/go/direct/internal/broker/testdata/maintenance.tsv \
    server/hosting/testdata/hosting.tsv > "$out/expected"
diff -u "$out/expected" "$out/hosting"
diff -u sdks/go/direct/internal/broker/testdata/workers.tsv "$out/workers"
diff -u sdks/go/direct/testdata/deadline.tsv "$out/deadline"
diff -u sdks/go/testdata/partition.tsv "$out/partition"
diff -u sdks/node/test/partition.tsv "$out/partition"
diff -u sdks/go/direct/internal/broker/testdata/scale.tsv "$out/scale"
diff -u sdks/go/direct/internal/broker/testdata/receiver.tsv "$out/receiver"
diff -u sdks/go/direct/internal/broker/testdata/handoff.tsv "$out/handoff"
diff -u sdks/go/direct/testdata/namespaces.tsv "$out/namespaces"
diff -u sdks/go/direct/internal/broker/testdata/history.tsv "$out/history"
tests=(
    ScaleDeadline ScaleBatchSpread ScaleBatchRetry ScalePressure ScaleWireOrder ScaleConfiguration ScaleFlowContention ScalePartition ScaleVectors ScaleRegistration ScaleCutover ScaleAllocation
    HandoffVectors HandoffRetry FencedTransport HandoffUnconfirmed AcquisitionTick HandoffLifecycle DedicatedTimeout AssignmentConfiguration
    NamespaceVectors NamespaceHistory NamespaceRestart NamespaceReceiver ReceiverVectors ReceiverReplay ReceiverBlockedBind ReceiverInvalidPlan BorrowedReady
    MaintenanceVectors MaintenanceDeadlines MaintenanceRecovery MaintenanceRollback MaintenancePrefixReadBudget
    WorkerSchedulingVectors PushSharedWorkerProgress PushOneWorkerTimeoutProgress PushRemoteReadBudget PushPermitRefusalChecksSettlement PushPermitFailureRecovery PushCursorConflictDiscardsObservation SharedConcurrentBytes SharedRegistrationFit
    SamplerRequiresMountedMetrics WorkerCountForwarded AutonomousEntryPointInventory
    StorageReady HostingLifecycle HostingTrust HostingScope HostingPools
    ReadyAcrossWorkerChanges DrainAndConcurrentClose SharedAdmission
    PullPressurePreservesSettlementAndOperatorAdmission
)
pattern=$(IFS='|'; echo "${tests[*]}")
go test -count=1 -race -v -run "^Test($pattern)$" \
    ./sdks/go ./sdks/go/direct ./server/hosting ./server/internal/config \
    ./sdks/go/direct/internal/broker ./sdks/go/direct/internal/connectapi | tee "$out/tests"
for name in "${tests[@]}"; do
    grep -q "^--- PASS: Test$name " "$out/tests"
done

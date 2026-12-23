package broker

import (
	_ "embed"
	"fmt"
	"strings"
	"testing"
)

//go:embed testdata/workers.tsv
var workerVectors string

func TestWorkerSchedulingVectors(t *testing.T) {
	rows := strings.Split(strings.TrimSpace(workerVectors), "\n")
	if len(rows) != 280 {
		t.Fatal("incomplete worker comparison", len(rows))
	}
	for _, row := range rows {
		switch strings.Fields(row)[0] {
		case "permit":
			var workers, used, restored int
			var allowed bool
			if _, err := fmt.Sscanf(row, "permit %d %d %t %d", &workers, &used, &allowed, &restored); err != nil {
				t.Fatal(row, err)
			}
			p := NewPushPermits(workers)
			p.used = used
			if got := p.try(&assignment{}); got != allowed {
				t.Fatal(row, got)
			}
			if allowed {
				p.release()
			}
			if p.used != restored {
				t.Fatal(row, p.used)
			}
		case "prefix":
			var index, other int
			var hint, want int64
			if _, err := fmt.Sscanf(row, "prefix %d %d %d %d", &index, &other, &hint, &want); err != nil {
				t.Fatal(row, err)
			}
			a := maintenanceAlarm{}
			for _, prefix := range maintenanceIndexes {
				a.hint(prefix, 10000)
			}
			a.hint(maintenanceIndexes[index], hint)
			if got := a.next[other]; got != want {
				t.Fatal(row, got)
			}
		case "reuse":
			var checks, writes int
			var failed, want bool
			if _, err := fmt.Sscanf(row, "reuse %d %d %t %t", &checks, &writes, &failed, &want); err != nil {
				t.Fatal(row, err)
			}
			if got := reusableObservation(checks, writes, failed); got != want {
				t.Fatal(row, got)
			}
		default:
			t.Fatal("unknown comparison", row)
		}
	}
}

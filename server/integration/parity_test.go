package integration

import (
	_ "embed"
	"strings"
	"testing"

	"connectrpc.com/connect"
)

//go:embed testdata/client-parity.tsv
var routeParityCases string

// checkRouteParity submits each step to the selected public client. The caller
// also checks the actual payload or receipt on successful reads.
func checkRouteParity(t *testing.T, invoke func(id, route, op string) error) {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(routeParityCases), "\n")
	if len(lines) != 12 {
		t.Fatalf("expected two six-step traces, got %d rows", len(lines))
	}
	for i, line := range lines {
		fields := strings.Split(line, "\t")
		if len(fields) != 4 {
			t.Fatalf("bad parity vector %q", line)
		}
		id, route, op, want := fields[0], fields[1], fields[2], fields[3]
		if (route != "direct" && route != "remote") || (op != "invalid" && op != "read" && op != "write") {
			t.Fatalf("unknown route or operation in %q", line)
		}
		got := "ok"
		err := invoke(id, route, op)
		if err != nil {
			got = connect.CodeOf(err).String()
		}
		if got != want {
			t.Fatalf("parity step %d, %q got %s (%v)", i+1, line, got, err)
		}
	}
}

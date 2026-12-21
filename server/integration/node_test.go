package integration

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	sdk "github.com/anaregdesign/whistle/sdks/go"
)

func TestNode(t *testing.T) {
	if os.Getenv("WHISTLE_INTEGRATION") != "1" || os.Getenv("WHISTLE_TEST_NODE") != "1" {
		t.Skip("requires WHISTLE_TEST_NODE=1 scripts/check-hitch.sh")
	}
	f := newFixture(t)
	// Reach both DLQ cycles without wall-clock retry sleeps.
	for i, env := range f.env {
		if strings.HasPrefix(env, "WHISTLE_NAMESPACES=") {
			f.env[i] = strings.Replace(env, `"name":"pull"`, `"name":"pull","retry":{"max_attempts":1}`, 1)
		}
	}
	f.start()
	cmd := exec.CommandContext(t.Context(), "node", "/sdks/node/test/hitch.mjs")
	cmd.Env = append(f.env, "WHISTLE_TEST_URL="+address)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}

	// Check Node's settlement and the independent Go Push receiver via the Go SDK.
	f.waitSettled("pull", sdk.LaneNormal, 2)
	f.waitSettled("pull", sdk.LaneRedrive, 1)
	f.waitSettled("push", sdk.LaneNormal, 2)
	pushed := f.pushes("node")
	if len(pushed) != 1 || len(f.pushes("fail")) != 1 || len(f.pushes("later")) != 0 {
		t.Fatal("unexpected Push fan-out after cancellation or redrive")
	}
	history := f.history(pushed[0].PublicationId, "pull")
	if len(history) != 3 || !history[1].LeaseExtended || history[2].Outcome != sdk.StateAcknowledged {
		t.Fatal("expected reservation, extension and a single ACK")
	}
}

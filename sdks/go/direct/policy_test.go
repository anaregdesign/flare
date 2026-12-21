package direct

import (
	"crypto/sha256"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/broker"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/hitchstore"
)

func fixtureManifest(t *testing.T) []policyTopic {
	t.Helper()
	raw, err := os.ReadFile(policyPath)
	if err != nil {
		t.Fatal(err)
	}
	policy, err := array[policyTopic](raw)
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func match(t *testing.T, list []topic, manifestTopics []policyTopic) error {
	t.Helper()
	policy, err := manifest([]byte(encode(t, manifestTopics)), "whistle.flint", coordinatorName)
	if err != nil {
		return err
	}
	_, err = routes(encode(t, list), policy.topics, coordinatorName, testCredentials())
	return err
}

func TestManifestDigestMatchesHitch(t *testing.T) {
	const raw = `[
		{"id":"jobs","keyspace":"whistle.flint","partitions":1,"publishers":["broker"],
		 "groups":{"pull":["broker"]},"retention_bytes":524288,"retain_until_ack":true,"protected_groups":[]},
		{"keyspace":"application","id":"events","partitions":2,"groups":{"b":["b"],"a":["z","a"]},
		 "retention_bytes":1024,"retention_millis":500,"retain_until_ack":false,
		 "protected_groups":["b","a"],"cdc":{"end":"Yg==","start":"YQ=="}}
	]`
	// Hitch Store marshals the complete array after sorting protection
	// sets. Missing publishers remain null and retention_millis defaults to 0.
	const canonical = `[{"keyspace":"whistle.flint","id":"jobs","partitions":1,"publishers":["broker"],` +
		`"groups":{"pull":["broker"]},"retention_bytes":524288,"retention_millis":0,"retain_until_ack":true},` +
		`{"keyspace":"application","id":"events","partitions":2,"publishers":null,"groups":{"a":["z","a"],"b":["b"]},` +
		`"retention_bytes":1024,"retention_millis":500,"protected_groups":["a","b"],"cdc":{"start":"YQ==","end":"Yg=="}}]`
	policy, err := manifest([]byte(raw), "whistle.flint", "broker")
	if err != nil {
		t.Fatal(err)
	}
	if want := sha256.Sum256([]byte(canonical)); policy.digest != want {
		t.Fatalf("policy digest = %x, want %x", policy.digest, want)
	}
}

func TestManifest(t *testing.T) {
	list := settings(t)
	for name, mutate := range map[string]func([]policyTopic){
		"missing Topic":             func(p []policyTopic) { p[2].Keyspace = "other" },
		"aliased Topic":             func(p []policyTopic) { p[2].ID = p[0].ID },
		"group missing":             func(p []policyTopic) { delete(p[0].Groups, "push") },
		"group renamed":             func(p []policyTopic) { delete(p[0].Groups, "push"); p[0].Groups["other"] = []string{coordinatorName} },
		"unrelated consumer":        func(p []policyTopic) { p[1].Groups["pull"] = []string{"somebody-else"} },
		"extra member":              func(p []policyTopic) { p[0].Groups["pull"] = []string{coordinatorName, "other"} },
		"extra publisher":           func(p []policyTopic) { p[2].Publishers = append(p[2].Publishers, "other") },
		"shared redrive":            func(p []policyTopic) { p[1].Groups["push"] = []string{coordinatorName} },
		"mismatched partition":      func(p []policyTopic) { p[2].Partitions = 2 },
		"zero partitions":           func(p []policyTopic) { p[0].Partitions = 0 },
		"oversized partition count": func(p []policyTopic) { p[0].Partitions = 257 },
		"too little retention":      func(p []policyTopic) { p[1].RetentionBytes = hitchstore.MinimumRetentionBytes - 1 },
		"too much retention":        func(p []policyTopic) { p[1].RetentionBytes = (1536 << 10) + 1 },
		"unprotected":               func(p []policyTopic) { p[0].RetainUntilAck = false },
		"time expiry":               func(p []policyTopic) { p[0].RetentionMillis = 100 },
		"selective protection":      func(p []policyTopic) { p[0].ProtectedGroups = []string{"pull"} },
		"CDC":                       func(p []policyTopic) { p[2].CDC = &sdk.KeyRange{} },
	} {
		t.Run(name, func(t *testing.T) {
			p := fixtureManifest(t)
			mutate(p)
			if err := match(t, list, p); err == nil {
				t.Fatal("accepted mismatched policy")
			}
		})
	}

	p := fixtureManifest(t)
	other := p[0]
	other.ID = "unexpected"
	if err := match(t, list, append(p, other)); err == nil {
		t.Fatal("accepted unmanaged Topic in dedicated Keyspace")
	}
	other.Keyspace = "application"
	other.Publishers = []string{"external"}
	other.CDC = &sdk.KeyRange{}
	if err := match(t, list, append(p, other)); err != nil {
		t.Fatal("unrelated Keyspace was rejected", err)
	}
	for len(p) < 65 {
		p = append(p, other)
	}
	if _, err := manifest([]byte(encode(t, p)), "whistle.flint", coordinatorName); err == nil {
		t.Fatal("ignored cluster-wide Topic limit")
	}
}

func TestTickInterval(t *testing.T) {
	list := settings(t)
	for _, invalid := range []string{`null`, `1`, `true`, `""`, `"bad"`, `"0s"`, `"-1s"`, `"1.5s"`, `"24h1s"`} {
		list[0].TickInterval = json.RawMessage(invalid)
		if err := match(t, list, fixtureManifest(t)); err == nil {
			t.Errorf("accepted tick_interval %s", invalid)
		}
	}
	for raw, want := range map[string]time.Duration{"": 0, `"1s"`: time.Second, `"60s"`: time.Minute, `"24h"`: 24 * time.Hour} {
		list[0].TickInterval = json.RawMessage(raw)
		policy, err := manifest([]byte(encode(t, fixtureManifest(t))), "whistle.flint", coordinatorName)
		if err != nil {
			t.Fatal(err)
		}
		got, err := routes(encode(t, list), policy.topics, coordinatorName, testCredentials())
		if err != nil || len(got) != 1 || got[0].TickInterval != want {
			t.Fatalf("tick_interval %q failed: %v", raw, err)
		}
	}
}

func TestSubscriptionPolicy(t *testing.T) {
	manifestJSON := []byte(encode(t, fixtureManifest(t)))
	list := settings(t)
	load := func(raw string) ([]broker.Topic, error) {
		t.Helper()
		policy, err := manifest(manifestJSON, "whistle.flint", coordinatorName)
		if err != nil {
			t.Fatal(err)
		}
		return routes(raw, policy.topics, coordinatorName, testCredentials())
	}
	defaults, err := load(encode(t, list))
	if err != nil {
		t.Fatal(err)
	}
	for _, sub := range defaults[0].Subscriptions {
		if sub.Retry != broker.DefaultRetryPolicy() || sub.MinInterval != 0 || sub.MaxInFlight != 0 ||
			sub.Push != nil && sub.PushTimeout != 10*time.Second || sub.Push == nil && sub.PushTimeout != 0 {
			t.Fatal("incorrect delivery defaults")
		}
	}
	pull, push := &list[0].Subscriptions[0], &list[0].Subscriptions[1]
	pull.Retry = retryConfig{MaxAttempts: new(uint32(1))}
	pull.MinInterval = new("1ms")
	push.MaxInFlight, push.MinInterval, push.Push.Timeout = 512, new("24h"), new("1.001s")
	push.Retry = retryConfig{MaxAttempts: new(uint32(32)), InitialBackoff: new("1ms"), MaxBackoff: new("24h"), Multiplier: new(uint32(16)), Jitter: true}
	topics, err := load(encode(t, list))
	if err != nil {
		t.Fatal(err)
	}
	got := topics[0].Subscriptions
	want := broker.DefaultRetryPolicy()
	want.MaxAttempts = 1
	if got[0].Retry != want || got[0].MinInterval != time.Millisecond {
		t.Fatal("partial policy lost defaults")
	}
	want = broker.RetryPolicy{MaxAttempts: 32, InitialBackoff: time.Millisecond, MaxBackoff: 24 * time.Hour, Multiplier: 16, Jitter: true}
	if got[1].Retry != want || got[1].MinInterval != 24*time.Hour || got[1].MaxInFlight != 512 || got[1].PushTimeout != 1001*time.Millisecond {
		t.Fatal("custom policy changed")
	}
	raw := encode(t, settings(t))
	for _, field := range []string{
		`"max_in_flight":513`, `"max_in_flight":-1`, `"max_in_flight":null`,
		`"min_interval":"0s"`, `"min_interval":""`, `"min_interval":"1.1ms"`, `"min_interval":"25h"`, `"min_interval":null`,
		`"retry":null`, `"retry":{"max_attempts":null}`, `"retry":{"max_attempts":0}`, `"retry":{"max_attempts":33}`,
		`"retry":{"initial_backoff":"9s"}`, `"retry":{"initial_backoff":"0s"}`, `"retry":{"initial_backoff":"1.5ms"}`,
		`"retry":{"max_backoff":"0s"}`, `"retry":{"max_backoff":"25h"}`, `"retry":{"initial_backoff":null}`,
		`"retry":{"multiplier":0}`, `"retry":{"multiplier":17}`, `"retry":{"multiplier":1.2}`,
		`"retry":{"jitter":0}`, `"retry":{"jitter":null}`, `"retry":{"jitter":true,"jitter":false}`, `"retry":{"extra":true}`,
	} {
		route := strings.Replace(raw, `"name":"pull"`, `"name":"pull",`+field, 1)
		if _, err := load(route); err == nil {
			t.Errorf("accepted %s", field)
		}
	}
	for _, value := range []string{`null`, `""`, `"999ms"`, `"1.0001s"`, `"20.001s"`} {
		route := strings.Replace(raw, `"push":{`, `"push":{"timeout":`+value+",", 1)
		if _, err := load(route); err == nil {
			t.Errorf("accepted timeout %s", value)
		}
	}
}

func TestRoutes(t *testing.T) {
	p := fixtureManifest(t)
	for name, mutate := range map[string]func([]subscription){
		"duplicate name":       func(s []subscription) { s[1].Name = s[0].Name },
		"source as redrive":    func(s []subscription) { s[0].RedriveTopic = "jobs" },
		"redrive reused":       func(s []subscription) { s[1].RedriveTopic = s[0].RedriveTopic },
		"redrive missing":      func(s []subscription) { s[1].RedriveTopic = "" },
		"ambiguous mode":       func(s []subscription) { s[0].Push = s[1].Push },
		"missing mode":         func(s []subscription) { s[1].Push = nil },
		"missing operator":     func(s []subscription) { s[1].Operators = nil },
		"duplicate operator":   func(s []subscription) { s[0].Operators = append(s[0].Operators, s[0].Operators[0]) },
		"invalid operator":     func(s []subscription) { s[0].Operators[0].Name = "bad name" },
		"invalid pull URI":     func(s []subscription) { s[0].PullClientURI = "relative" },
		"invalid history URI":  func(s []subscription) { s[0].HistoryClientURI = "spiffe://test/*" },
		"missing operator URI": func(s []subscription) { s[0].Operators[0].ClientURI = "" },
		"ambiguous operator URI": func(s []subscription) {
			s[0].Operators = append(s[0].Operators, operator{Name: "other", ClientURI: s[0].Operators[0].ClientURI})
		},
		"unknown Push timeout":   func(s []subscription) { s[1].Push.Timeout = new("bad") },
		"excessive Push timeout": func(s []subscription) { s[1].Push.Timeout = new("21s") },
		"insecure Push":          func(s []subscription) { s[1].Push.Endpoint = "http://example.org" },
	} {
		t.Run(name, func(t *testing.T) {
			list := settings(t)
			mutate(list[0].Subscriptions)
			if err := match(t, list, p); err == nil {
				t.Fatal("invalid route accepted")
			}
		})
	}
}

func TestRepeatedURIGrants(t *testing.T) {
	list := settings(t)
	sub := &list[0].Subscriptions[0]
	sub.HistoryClientURI = list[0].PublishClientURI
	sub.PullClientURI = sub.HistoryClientURI
	sub.Operators[0].ClientURI = sub.PullClientURI
	list[0].Subscriptions[1].Operators[0].ClientURI = sub.PullClientURI
	if err := match(t, list, fixtureManifest(t)); err != nil {
		t.Fatal(err)
	}
}

func TestAssignmentConfiguration(t *testing.T) {
	list := settings(t)
	all := fixtureManifest(t)
	list[0].TickInterval = json.RawMessage(`"30s"`)
	list[0].TickOnAssignment = json.RawMessage("true")
	if match(t, list, all) == nil {
		t.Fatal("ambiguous Group")
	}
	subs := list[0].Subscriptions
	delete(all[0].Groups, "push")
	list[0].Subscriptions = subs[:1]
	if match(t, list, all[:2]) == nil {
		t.Fatal("Pull-only trigger")
	}
	all = fixtureManifest(t)
	delete(all[0].Groups, "pull")
	list[0].Subscriptions = subs[1:]
	policy := []policyTopic{all[0], all[2]}
	if err := match(t, list, policy); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{`"true"`, "null", "0", "[]"} {
		list[0].TickOnAssignment = json.RawMessage(bad)
		if match(t, list, policy) == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
	list[0].TickOnAssignment = json.RawMessage("true")
	list[0].TickInterval = nil
	if match(t, list, policy) == nil {
		t.Fatal("no periodic fallback")
	}
	list[0].TickInterval = json.RawMessage(`"30s"`)
	policy[0].Partitions, policy[1].Partitions = 2, 2
	if match(t, list, policy) == nil {
		t.Fatal("ambiguous partition")
	}
}

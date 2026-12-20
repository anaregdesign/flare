package config

import (
	"crypto/sha256"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/server/internal/hitchstore"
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
	policy, err := manifest([]byte(encode(t, manifestTopics)), "whistle", coordinatorName)
	if err != nil {
		return err
	}
	_, err = routes(encode(t, list), policy.topics, coordinatorName, make(credentials))
	return err
}

func TestManifestDigestMatchesHitch(t *testing.T) {
	const raw = `[
		{"id":"jobs","keyspace":"whistle","partitions":1,"publishers":["broker"],
		 "groups":{"pull":["broker"]},"retention_bytes":524288,"retain_until_ack":true,"protected_groups":[]},
		{"keyspace":"application","id":"events","partitions":2,"groups":{"b":["b"],"a":["z","a"]},
		 "retention_bytes":1024,"retention_millis":500,"retain_until_ack":false,
		 "protected_groups":["b","a"],"cdc":{"end":"Yg==","start":"YQ=="}}
	]`
	// Hitch Store marshals the complete array after sorting protection
	// sets. Missing publishers remain null and retention_millis defaults to 0.
	const canonical = `[{"keyspace":"whistle","id":"jobs","partitions":1,"publishers":["broker"],` +
		`"groups":{"pull":["broker"]},"retention_bytes":524288,"retention_millis":0,"retain_until_ack":true},` +
		`{"keyspace":"application","id":"events","partitions":2,"publishers":null,"groups":{"a":["z","a"],"b":["b"]},` +
		`"retention_bytes":1024,"retention_millis":500,"protected_groups":["a","b"],"cdc":{"start":"YQ==","end":"Yg=="}}]`
	policy, err := manifest([]byte(raw), "whistle", "broker")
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
	if _, err := manifest([]byte(encode(t, p)), "whistle", coordinatorName); err == nil {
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
		policy, err := manifest([]byte(encode(t, fixtureManifest(t))), "whistle", coordinatorName)
		if err != nil {
			t.Fatal(err)
		}
		got, err := routes(encode(t, list), policy.topics, coordinatorName, make(credentials))
		if err != nil || len(got) != 1 || got[0].TickInterval != want {
			t.Fatalf("tick_interval %q failed: %v", raw, err)
		}
	}
}

func TestRoutes(t *testing.T) {
	p := fixtureManifest(t)
	for name, mutate := range map[string]func([]subscription){
		"duplicate name":         func(s []subscription) { s[1].Name = s[0].Name },
		"source as redrive":      func(s []subscription) { s[0].RedriveTopic = "jobs" },
		"redrive reused":         func(s []subscription) { s[1].RedriveTopic = s[0].RedriveTopic },
		"redrive missing":        func(s []subscription) { s[1].RedriveTopic = "" },
		"ambiguous mode":         func(s []subscription) { s[0].Push = s[1].Push },
		"missing mode":           func(s []subscription) { s[1].Push = nil },
		"missing operator":       func(s []subscription) { s[1].Operators = nil },
		"duplicate operator":     func(s []subscription) { s[0].Operators = append(s[0].Operators, s[0].Operators[0]) },
		"invalid operator":       func(s []subscription) { s[0].Operators[0].Name = "bad name" },
		"reused credential":      func(s []subscription) { s[1].Push.TokenFile = s[0].PullTokenFile },
		"history alias":          func(s []subscription) { s[0].HistoryTokenFile = s[0].Operators[0].TokenFile },
		"unknown Push timeout":   func(s []subscription) { s[1].Push.Timeout = "bad" },
		"excessive Push timeout": func(s []subscription) { s[1].Push.Timeout = "21s" },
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

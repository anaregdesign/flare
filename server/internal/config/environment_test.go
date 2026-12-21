package config

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
)

func vectorSnapshot(settings map[string]string) *environment {
	return &environment{lookup: func(key string) (string, bool) {
		value, ok := settings[key]
		return value, ok
	}}
}

func putSlot(t *testing.T, values map[string]string, suffix, state, good string) {
	t.Helper()
	key := productPrefix + suffix
	switch state {
	case "missing":
	case "empty":
		values[key] = ""
	case "invalid":
		values[key] = "!invalid"
	case "valid":
		values[key] = good
	default:
		t.Fatalf("invalid slot %q", state)
	}
}

func fieldResult(t *testing.T, rule, slot string) string {
	values := map[string]string{}
	putSlot(t, values, "TEST", slot, "explicit")
	v := variable[string]{name: productPrefix + "TEST", rule: requirement(rule), parse: func(raw string) (string, error) {
		if raw == "!invalid" {
			return "", errors.New("invalid")
		}
		return raw, nil
	}}
	if rule == "defaulted" {
		v.rule = optional
		v.fallback = ptr("fallback")
	}
	env := vectorSnapshot(values)
	got := read(env, v)
	if env.err != nil {
		return "reject"
	}
	if got == "" {
		return "skip"
	}
	return got
}

func checkRoute(t *testing.T, mode, seeds, endpoint, want string) {
	t.Helper()
	const origins = "3=https://c:8443,1=https://a:8443,2=https://b:8443"
	const gateway = "https://gateway:8443"
	values := map[string]string{}
	if mode == "direct" || mode == "gateway" {
		values[productPrefix+"HITCH_MODE"] = mode
	} else {
		putSlot(t, values, "HITCH_MODE", mode, "")
	}
	putSlot(t, values, "HITCH_SEEDS", seeds, origins)
	putSlot(t, values, "HITCH_ENDPOINT", endpoint, gateway)
	env := vectorSnapshot(values)
	route := readRoute(env)
	got := string(route.Mode)
	if env.err != nil {
		got = "reject"
	}
	if got != want {
		t.Fatalf("mode=%s seeds=%s endpoint=%s: got %s (%v), want %s", mode, seeds, endpoint, got, env.err, want)
	}
	if got == "direct" {
		if len(route.Seeds) != 3 || route.Endpoint != "" {
			t.Fatal("invalid Direct result")
		}
		for i, id := range []uint64{3, 1, 2} {
			if route.Seeds[i].StoreID != id || route.Seeds[i].Origin != fmt.Sprintf("https://%c:8443", 'a'+id-1) {
				t.Fatal("seed ID or origin lost")
			}
		}
	}
	if got == "gateway" && (route.Endpoint != gateway || len(route.Seeds) != 0) {
		t.Fatal("invalid Gateway result")
	}
	for _, prefix := range []string{"FLASHLIGHT_", "SEARCHLIGHT_", "WHISTLE_"} {
		if prefix == productPrefix {
			continue
		}
		for _, suffix := range []string{"HITCH_MODE", "HITCH_SEEDS", "HITCH_ENDPOINT"} {
			values[prefix+suffix] = "!invalid"
		}
	}
	again := vectorSnapshot(values)
	if !reflect.DeepEqual(readRoute(again), route) || fmt.Sprint(again.err) != fmt.Sprint(env.err) {
		t.Fatal("non-deterministic result or foreign prefix observed")
	}
}

// The oracle is regenerated and checked by scripts/check-environment.sh.
func TestConfigurationVectors(t *testing.T) {
	data, err := os.ReadFile("testdata/configuration.tsv")
	if err != nil {
		t.Fatal(err)
	}
	profile := "both"
	if productPrefix == "WHISTLE_" {
		profile = "directOnly"
	}
	seen := map[string]bool{}
	var fields, routes int
	for _, line := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		cols := strings.Split(line, "\t")
		key := strings.Join(cols[:len(cols)-1], "\t")
		if seen[key] {
			t.Fatalf("duplicate case %s", key)
		}
		seen[key] = true
		switch cols[0] {
		case "field":
			if len(cols) != 4 || fieldResult(t, cols[1], cols[2]) != cols[3] {
				t.Fatalf("field mismatch %s", line)
			}
			fields++
		case "both", "directOnly":
			if len(cols) != 5 {
				t.Fatal(line)
			}
			if cols[0] == profile {
				checkRoute(t, cols[1], cols[2], cols[3], cols[4])
				routes++
			}
		default:
			t.Fatal(line)
		}
	}
	if len(seen) != 176 || fields != 16 || routes != 80 {
		t.Fatalf("incomplete cases %d/%d/%d", len(seen), fields, routes)
	}
	t.Logf("%d field cases, %d %s routes repeated with foreign keys", fields, routes, profile)
}

func TestSeedGrammar(t *testing.T) {
	const rest = ",2=https://b:8443,3=https://c:8443"
	for _, first := range []string{"1=https://a", "01=https://a:443", "0=https://a:443", "2=https://a:8443", "1=https://B:8443", "1=https://b:08443", "1=http://a:443", "1=https://a:65536", "1=https://a:0", "1=https://a:443/path", "1=https://user@a:443", "1=https://a:443#fragment", "18446744073709551616=https://a:443"} {
		if _, err := seedStores(first + rest); err == nil {
			t.Errorf("accepted %s", first)
		}
	}
	if _, err := seedStores("18446744073709551615=https://[::1]:65535" + rest); err != nil {
		t.Fatal(err)
	}
}

func TestSensitiveSetting(t *testing.T) {
	v := variable[string]{name: productPrefix + "SECRET", sensitive: true, rule: required, format: "test value",
		parse: func(raw string) (string, error) { return "", errors.New(raw) }}
	env := vectorSnapshot(map[string]string{v.name: "private-data"})
	read(env, v)
	if env.err == nil || !strings.Contains(env.err.Error(), v.name) || strings.Contains(env.err.Error(), "private-data") {
		t.Fatal("sensitive error not redacted")
	}
}

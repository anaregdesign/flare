package config

import (
	"maps"
	"os"
	"strings"
	"testing"
)

func TestHostingScope(t *testing.T) {
	data, err := os.ReadFile("testdata/hosting.tsv")
	if err != nil {
		t.Fatal(err)
	}
	base := serverFixture(t)
	base["WHISTLE_TOPICS"] = `[ {"name":"x", "name":"y"} ]`
	base["WHISTLE_TLS_METRICS_CLIENT_URIS"] = `["spiffe://test/scraper"]`
	base["FLASHLIGHT_HITCH_MODE"] = "invalid"
	base["SEARCHLIGHT_TLS_CLIENT_CA_FILE"] = "/absent"
	set := func(env serverSettings, name, classification string) {
		switch classification {
		case "missing":
			delete(env, name)
		case "empty":
			env[name] = " "
		case "invalid":
			env[name] = "/absent"
		case "valid":
		default:
			t.Fatal(classification)
		}
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 32 {
		t.Fatalf("scope cases: %d", len(lines))
	}
	for _, line := range lines {
		v := strings.Fields(line)
		if len(v) != 5 || v[0] != "config" {
			t.Fatal(line)
		}
		env := maps.Clone(base)
		set(env, "WHISTLE_TLS_CLIENT_CA_FILE", v[2])
		set(env, "WHISTLE_TLS_CERT_FILE", v[3])
		var p Product
		if v[1] == "true" {
			var c *Config
			c, err = Load(env.lookup)
			if err == nil {
				p = c.Product
			}
		} else {
			p, err = LoadProduct(func(k string) (string, bool) {
				if k == "WHISTLE_TLS_CERT_FILE" || k == "WHISTLE_TLS_KEY_FILE" || k == "WHISTLE_LISTEN_ADDR" || !strings.HasPrefix(k, "WHISTLE_") {
					t.Fatalf("queried out-of-scope %s", k)
				}
				return env.lookup(k)
			})
		}
		if (err == nil) != (v[4] == "true") {
			t.Fatalf("%s: %v", line, err)
		}
		if err == nil && (p.ClientCAFile != base["WHISTLE_TLS_CLIENT_CA_FILE"] || p.ClientCAs == nil || p.Topics != base["WHISTLE_TOPICS"] ||
			len(p.MetricsClientURIs) != 1 || p.MetricsClientURIs[0] != "spiffe://test/scraper" || p.Keyspace != "whistle") {
			t.Fatalf("product settings lost: %s", line)
		}
	}
	for _, key := range []string{"WHISTLE_LISTEN_ADDR", "WHISTLE_TLS_CERT_FILE", "WHISTLE_TLS_KEY_FILE"} {
		delete(base, key)
	}
	if _, err := LoadProduct(base.lookup); err != nil {
		t.Fatal(err)
	}
	for key, bad := range map[string]string{
		"WHISTLE_HITCH_MODE": "gateway", "WHISTLE_HITCH_ENDPOINT": "", "WHISTLE_HITCH_SEEDS": "1=https://a:80,2=https://a:80,3=https://c:80",
		"WHISTLE_TOPICS": "[]", "WHISTLE_TLS_METRICS_CLIENT_URIS": `["spiffe://test/r","spiffe://test/r"]`,
	} {
		env := maps.Clone(base)
		env[key] = bad
		if _, err := LoadProduct(env.lookup); err == nil || !strings.Contains(err.Error(), key) {
			t.Fatalf("%s: %v", key, err)
		}
	}
}

package config

import (
	"fmt"
	"strings"
	"testing"
)

func TestScaleConfiguration(t *testing.T) {
	values := serverFixture(t)
	var defs []string
	for i := range 33 {
		defs = append(defs, fmt.Sprintf(`{"name":"space-%d","topics":[{"name":"jobs"}]}`, i))
	}
	data := "[" + strings.Join(defs, ",") + "]"
	values["WHISTLE_NAMESPACES_FILE"] = write(t, []byte(data))
	if _, err := LoadProduct(values.lookup); err == nil {
		t.Fatal("ambiguous Namespace source")
	}
	delete(values, "WHISTLE_NAMESPACES")
	values["WHISTLE_CONSUMER_ID"] = "replica-1"
	values["WHISTLE_NAMESPACE_BUDGET"] = "33"
	values["WHISTLE_SCOPE_BUDGET"] = "8194"
	values["WHISTLE_METADATA_BYTES"] = "33554432"
	standalone, err := Load(values.lookup)
	if err != nil {
		t.Fatal(err)
	}
	hosted, err := LoadProduct(values.lookup)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []Product{standalone.Product, hosted} {
		keys := p.Keyspaces()
		if len(keys) != 33 || keys[32] != "whistle.space-32" || p.ConsumerID != "replica-1" || p.NamespaceBudget != 33 || p.ScopeBudget != 8194 || p.MetadataBytes != 33554432 {
			t.Fatalf("truncated product configuration %v", keys)
		}
	}
	for key, value := range map[string]string{"WHISTLE_NAMESPACE_BUDGET": "0", "WHISTLE_SCOPE_BUDGET": "18446744073709551616", "WHISTLE_METADATA_BYTES": "8"} {
		prev := values[key]
		values[key] = value
		if _, err := LoadProduct(values.lookup); err == nil {
			t.Fatal("accepted", key)
		}
		values[key] = prev
	}
}

package direct

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/anaregdesign/hitch/sdk"
)

func TestScaleRegistration(t *testing.T) {
	cert, key := testKeyPairPaths(t, "hitch://coordinator/"+coordinatorName)
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ count, n int }{{33, 1}, {1, 129}, {1, 257}, {1, 4096}} {
		c := Config{Hitch: sdk.DirectConfig{Credentials: sdk.Credentials{Certificate: pair}}, NamespaceBudget: uint64(test.count), ScopeBudget: uint64(test.count * test.n * 2)}
		topics := settings(t)
		topics[0].Subscriptions = topics[0].Subscriptions[:1]
		var policy []policyTopic
		for i := range test.count {
			name := fmt.Sprintf("space-%d", i)
			c.Namespaces = append(c.Namespaces, Namespace{Name: name, Topics: json.RawMessage(encode(t, topics))})
			part := fixtureManifest(t)[:2]
			delete(part[0].Groups, "push")
			for j := range part {
				part[j].Keyspace = "whistle." + name
				part[j].Partitions = uint32(test.n)
				part[j].RetentionBytes = 8 << 20
			}
			policy = append(policy, part...)
		}
		c.Policy = []byte(encode(t, policy))
		c.MetadataBytes = uint64(len(c.Policy)) + c.NamespaceBudget*65536 + c.ScopeBudget*2048
		for _, ns := range c.Namespaces {
			c.MetadataBytes += uint64(len(ns.Name) + len(ns.Topics))
		}
		runs, err := c.prepare()
		if err != nil || len(runs) != test.count || runs[test.count-1].topics[0].Subscriptions[0].Partitions != uint32(test.n) {
			t.Fatal("exact registration", test, err)
		}
		c.MetadataBytes--
		if _, err := c.prepare(); err == nil {
			t.Fatal("accepted metadata excess")
		}
		c.MetadataBytes++
		c.ScopeBudget--
		if _, err := c.prepare(); err == nil {
			t.Fatal("accepted scope excess")
		}
	}
}

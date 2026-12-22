package direct

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"github.com/anaregdesign/hitch/sdk"
)

func matchDefinition(expected policyTopic, d *sdk.TopicMetadata) bool {
	if d == nil || d.TopicID != expected.ID || d.Keyspace != expected.Keyspace || d.Revision == 0 || len(d.Incarnation) == 0 || len(d.Digest) == 0 ||
		d.Partitions != expected.Partitions || d.RetentionBytes != expected.RetentionBytes || d.RetentionMillis != 0 || !d.RetainUntilAck || d.ChangeRange != nil || len(d.ProtectedGroups) != 0 || !slices.Equal(d.Publishers, expected.Publishers) || len(d.Groups) != len(expected.Groups) {
		return false
	}
	for g, ps := range expected.Groups {
		if !slices.Equal(d.Groups[g], ps) {
			return false
		}
	}
	return true
}

func (ns setup) bindings(ctx context.Context, space *sdk.Keyspace) (map[string]*sdk.TopicMetadata, error) {
	out := map[string]*sdk.TopicMetadata{}
	var inc []byte
	for id, def := range ns.policy {
		m, err := space.TopicMetadata(ctx, id)
		if err != nil {
			return nil, err
		}
		if !matchDefinition(def, m) || inc != nil && !bytes.Equal(inc, m.Incarnation) {
			return nil, errors.New("configured Hitch binding differs from the authorized Topic")
		}
		inc = m.Incarnation
		out[id] = m
	}
	for _, t := range ns.topics {
		for _, s := range t.Subscriptions {
			if out[t.Name].Revision != out[s.RedriveTopic].Revision {
				return nil, errors.New("mixed source and redrive Topic revisions")
			}
		}
	}
	return out, nil
}

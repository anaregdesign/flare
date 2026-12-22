package direct

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/hitchstore"
)

// The policy describes only the bindings required by this host.
type policyTopic struct {
	Keyspace        string              `json:"keyspace"`
	ID              string              `json:"id"`
	Partitions      uint32              `json:"partitions"`
	Publishers      []string            `json:"publishers"`
	Groups          map[string][]string `json:"groups"`
	RetentionBytes  uint64              `json:"retention_bytes"`
	RetentionMillis int64               `json:"retention_millis"`
	RetainUntilAck  bool                `json:"retain_until_ack,omitempty"`
	ProtectedGroups []string            `json:"protected_groups,omitempty"`
	CDC             *sdk.KeyRange       `json:"cdc,omitempty"`
}

func array[T any](raw []byte) ([]T, error) {
	var values []T
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if !utf8.Valid(raw) || d.Decode(&values) != nil || len(values) == 0 || d.Decode(new(any)) != io.EOF {
		return nil, errors.New("expected one nonempty JSON array with valid fields")
	}
	// The Hitch manifest can contain nulls, including absent grants on
	// unrelated Keyspaces. Route options use omission for defaults.
	_, manifest := any(values).([]policyTopic)
	if err := checkFields(json.NewDecoder(bytes.NewReader(raw)), false, manifest); err != nil {
		return nil, err
	}
	return values, nil
}

// encoding/json merges repeated keys and folds field names. Neither is
// appropriate for grants. Group names are user identifiers and keep case.
func checkFields(d *json.Decoder, groups, allowNull bool) error {
	token, err := d.Token()
	if err != nil {
		return err
	}
	if token == nil && !allowNull {
		return errors.New("null route field")
	}
	if token != json.Delim('{') && token != json.Delim('[') {
		return nil
	}
	seen := map[string]bool{}
	for d.More() {
		var field string
		if token == json.Delim('{') {
			key, err := d.Token()
			if err != nil {
				return err
			}
			field = key.(string)
			if seen[field] || !groups && strings.ToLower(field) != field {
				return errors.New("duplicate or noncanonical configuration field")
			}
			seen[field] = true
		}
		if err := checkFields(d, field == "groups", allowNull); err != nil {
			return err
		}
	}
	_, err = d.Token()
	return err
}

func policies(raw []byte, selected map[string]bool, principal string) (map[string]map[string]policyTopic, error) {
	out := make(map[string]map[string]policyTopic, len(selected))
	d := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := d.Token(); err != nil || tok != json.Delim('[') {
		return nil, errors.New("expected policy array")
	}
	for d.More() {
		var part json.RawMessage
		if err := d.Decode(&part); err != nil {
			return nil, err
		}
		var key struct{ Keyspace string }
		if json.Unmarshal(part, &key) != nil || !sdk.ValidKeyspace(key.Keyspace) {
			return nil, errors.New("invalid Keyspace")
		}
		if !selected[key.Keyspace] {
			continue
		}
		list, err := array[policyTopic](append(append([]byte{'['}, part...), ']'))
		if err != nil {
			return nil, err
		}
		t := list[0]
		topics := out[t.Keyspace]
		if topics == nil {
			topics = map[string]policyTopic{}
			out[t.Keyspace] = topics
		}
		if !sdk.ValidKeyspace(t.ID) || t.Partitions == 0 || len(t.Groups) == 0 {
			return nil, errors.New("invalid Topic, partition count or Group count")
		}
		if _, ok := topics[t.ID]; ok {
			return nil, fmt.Errorf("duplicate Topic %q", t.ID)
		}
		if !t.RetainUntilAck || t.RetentionMillis != 0 || len(t.ProtectedGroups) != 0 || t.CDC != nil ||
			t.RetentionBytes < hitchstore.MinimumRetentionBytes {
			return nil, fmt.Errorf("Topic %q requires retain_until_ack, no CDC and at least %d retained bytes", t.ID, hitchstore.MinimumRetentionBytes)
		}
		if !slices.Equal(t.Publishers, []string{principal}) {
			return nil, fmt.Errorf("Topic %q must grant publishing only to this coordinator", t.ID)
		}
		for name, members := range t.Groups {
			if !sdk.ValidKeyspace(name) || !slices.Equal(members, []string{principal}) {
				return nil, fmt.Errorf("Topic %q requires valid Groups granting only this coordinator", t.ID)
			}
		}
		topics[t.ID] = t
	}
	if tok, err := d.Token(); err != nil || tok != json.Delim(']') || d.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid policy array")
	}
	return out, nil
}

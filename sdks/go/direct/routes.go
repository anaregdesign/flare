package direct

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/broker"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/identity"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/push"
)

type topic struct {
	Name             string          `json:"name"`
	PublishClientURI string          `json:"publish_client_uri"`
	TickOnAssignment json.RawMessage `json:"tick_on_assignment,omitempty"`
	TickInterval     json.RawMessage `json:"tick_interval,omitempty"`
	Subscriptions    []subscription  `json:"subscriptions"`
}

type subscription struct {
	Name             string       `json:"name"`
	RedriveTopic     string       `json:"redrive_topic"`
	PullClientURI    string       `json:"pull_client_uri"`
	HistoryClientURI string       `json:"history_client_uri"`
	Operators        []operator   `json:"operators"`
	Push             *destination `json:"push,omitempty"`
	MaxContinuations uint32       `json:"max_continuations,omitempty"`
	MaxInFlight      uint32       `json:"max_in_flight,omitempty"`
	MinInterval      *string      `json:"min_interval,omitempty"`
	Retry            retryConfig  `json:"retry,omitzero"`
}

type retryConfig struct {
	MaxAttempts    *uint32 `json:"max_attempts,omitempty"`
	InitialBackoff *string `json:"initial_backoff,omitempty"`
	MaxBackoff     *string `json:"max_backoff,omitempty"`
	Multiplier     *uint32 `json:"multiplier,omitempty"`
	Jitter         bool    `json:"jitter,omitempty"`
}

type operator struct {
	Name        string `json:"name"`
	ClientURI   string `json:"client_uri"`
	ReadPayload bool   `json:"read_payload"`
	Discard     bool   `json:"discard"`
}

type destination struct {
	Endpoint  string  `json:"endpoint"`
	Audience  string  `json:"audience"`
	TokenFile string  `json:"token_file"`
	Timeout   *string `json:"timeout,omitempty"`
}

var bearer = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`)

type credentials struct {
	readValue func(string) ([]byte, error)
	seen      map[string]bool
}

func (used credentials) read(path string) (string, error) {
	if path == "" || used.readValue == nil {
		return "", errors.New("missing credential reference or resolver")
	}
	b, err := used.readValue(path)
	if err != nil || len(b) > 4098 {
		return "", errors.New("cannot resolve credential")
	}
	token := strings.TrimSpace(string(b))
	if len(token) < 32 || len(token) > 4096 || !bearer.MatchString(token) {
		return "", errors.New("expected a 32-4096 byte bearer token")
	}
	if used.seen[token] {
		return "", errors.New("use a distinct credential for each Push destination")
	}
	used.seen[token] = true
	return token, nil
}

// Consume each source and redrive Topic exactly once. The remaining map
// must be empty, otherwise an unmanaged transport shares the Keyspace.
func routes(raw string, policy map[string]policyTopic, principal string, used credentials) ([]broker.Topic, error) {
	list, err := array[topic]([]byte(raw))
	if err != nil {
		return nil, err
	}
	var topics []broker.Topic
	seen := map[string]bool{}
	for _, t := range list {
		source, ok := policy[t.Name]
		if !ok || len(source.Groups) != len(t.Subscriptions) {
			return nil, errors.New("source Topic or Group count differs from the bootstrap manifest")
		}
		delete(policy, t.Name)
		if !identity.Valid(t.PublishClientURI) {
			return nil, fmt.Errorf("Topic %s requires a valid publish_client_uri", t.Name)
		}
		item := broker.Topic{Name: t.Name, PublishClientURI: t.PublishClientURI}
		if t.TickInterval != nil {
			var interval string
			if json.Unmarshal(t.TickInterval, &interval) != nil {
				return nil, errors.New("tick_interval must be a duration string")
			}
			item.TickInterval, err = time.ParseDuration(interval)
			if err != nil || !broker.ValidTickInterval(item.TickInterval) {
				return nil, errors.New("tick_interval must be whole seconds from 1s through 24h")
			}
		}
		if t.TickOnAssignment != nil {
			if string(t.TickOnAssignment) == "null" || json.Unmarshal(t.TickOnAssignment, &item.TickOnAssignment) != nil {
				return nil, errors.New("tick_on_assignment must be a boolean")
			}
		}
		for _, s := range t.Subscriptions {
			if seen[s.Name] || source.Groups[s.Name] == nil {
				return nil, errors.New("duplicate Subscription or missing source Group")
			}
			seen[s.Name] = true
			private, ok := policy[s.RedriveTopic]
			if !ok || private.Partitions != source.Partitions || len(private.Groups) != 1 || private.Groups[s.Name] == nil {
				return nil, fmt.Errorf("Subscription %s requires a dedicated matching redrive Topic", s.Name)
			}
			delete(policy, s.RedriveTopic)
			sub := broker.Subscription{Name: s.Name, RedriveTopic: s.RedriveTopic, Principal: principal, Partitions: source.Partitions}
			if err := s.configure(&sub, used); err != nil {
				return nil, fmt.Errorf("Subscription %s: %w", s.Name, err)
			}
			item.Subscriptions = append(item.Subscriptions, sub)
		}
		if err := item.ValidateAcquisition(); err != nil {
			return nil, err
		}
		topics = append(topics, item)
	}
	if len(policy) != 0 {
		return nil, errors.New("unexpected Topic in the dedicated Hitch Keyspace")
	}
	return topics, nil
}

func (s subscription) deliveryPolicy(sub *broker.Subscription) error {
	if s.MaxInFlight > 512 {
		return errors.New("max_in_flight must be between 0 and 512")
	}
	if s.MaxContinuations > 65535 || s.Push == nil && s.MaxContinuations != 0 {
		return errors.New("max_continuations must be zero for Pull or from 0 through 65535 for Push")
	}
	sub.MaxContinuations = s.MaxContinuations
	sub.MaxInFlight = s.MaxInFlight
	if s.MinInterval != nil {
		d, err := time.ParseDuration(*s.MinInterval)
		if err != nil || d < time.Millisecond || d > 24*time.Hour || d%time.Millisecond != 0 {
			return errors.New("min_interval must be whole milliseconds from 1ms through 24h")
		}
		sub.MinInterval = d
	}
	var err error
	p := broker.DefaultRetryPolicy()
	if s.Retry.MaxAttempts != nil {
		p.MaxAttempts = *s.Retry.MaxAttempts
	}
	if s.Retry.InitialBackoff != nil {
		p.InitialBackoff, err = time.ParseDuration(*s.Retry.InitialBackoff)
		if err != nil {
			return errors.New("invalid initial_backoff")
		}
	}
	if s.Retry.MaxBackoff != nil {
		p.MaxBackoff, err = time.ParseDuration(*s.Retry.MaxBackoff)
		if err != nil {
			return errors.New("invalid max_backoff")
		}
	}
	if s.Retry.Multiplier != nil {
		p.Multiplier = *s.Retry.Multiplier
	}
	p.Jitter = s.Retry.Jitter
	if !broker.ValidRetryPolicy(p) {
		return errors.New("invalid retry policy")
	}
	sub.Retry = p
	return nil
}

func (s subscription) configure(sub *broker.Subscription, used credentials) error {
	if (s.PullClientURI == "") == (s.Push == nil) {
		return errors.New("choose exactly one of pull_client_uri or push")
	}
	if len(s.Operators) == 0 {
		return errors.New("at least one DLQ operator is required")
	}
	if err := s.deliveryPolicy(sub); err != nil {
		return err
	}
	names := make(map[string]bool)
	clients := make(map[string]bool)
	for _, op := range s.Operators {
		if !sdk.ValidKeyspace(op.Name) || names[op.Name] {
			return errors.New("invalid or duplicate operator identity")
		}
		names[op.Name] = true
		if !identity.Valid(op.ClientURI) || clients[op.ClientURI] {
			return fmt.Errorf("operator %s has invalid or ambiguous client_uri", op.Name)
		}
		clients[op.ClientURI] = true
		sub.Operators = append(sub.Operators, broker.Operator{Name: op.Name, ClientURI: op.ClientURI, ReadPayload: op.ReadPayload, Discard: op.Discard})
	}
	if s.HistoryClientURI != "" && !identity.Valid(s.HistoryClientURI) {
		return errors.New("invalid history_client_uri")
	}
	sub.HistoryClientURI = s.HistoryClientURI
	if s.Push == nil {
		if !identity.Valid(s.PullClientURI) {
			return errors.New("invalid pull_client_uri")
		}
		sub.PullClientURI = s.PullClientURI
		return nil
	}
	var err error
	p := s.Push
	timeout := broker.DefaultPushTimeout
	if p.Timeout != nil {
		timeout, err = time.ParseDuration(*p.Timeout)
		if err != nil || !broker.ValidPushTimeout(timeout) {
			return errors.New("Push timeout must be whole milliseconds from 1s through 20s")
		}
	}
	var secret string
	if p.TokenFile != "" {
		secret, err = used.read(p.TokenFile)
		if err != nil {
			return err
		}
	}
	sub.PushTimeout = timeout
	sub.Push, err = push.New(p.Endpoint, p.Audience, secret)
	return err
}

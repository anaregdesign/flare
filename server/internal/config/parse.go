package config

import (
	"encoding/json"
	"errors"
	"net"
	"strconv"
	"strings"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct"
)

func nonempty(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", errors.New("expected a nonempty file path")
	}
	return raw, nil
}

func parseListenAddr(raw string) (string, error) {
	_, port, err := net.SplitHostPort(raw)
	n, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || portErr != nil || n == 0 || strings.ContainsAny(raw, " \t\r\n") {
		return "", errors.New("expected host and numeric port between 1 and 65535")
	}
	return raw, nil
}

func parseKeyspace(raw string) (string, error) {
	if !sdk.ValidKeyspace(raw) {
		return "", errors.New("invalid Hitch Keyspace")
	}
	return raw, nil
}

// Check the container here. Direct owns route fields, grants and credential
// validation and must receive the original JSON (including duplicate keys).
func parseTopics(raw string) (string, error) {
	var routes []json.RawMessage
	if err := json.Unmarshal([]byte(raw), &routes); err != nil || len(routes) == 0 {
		return "", errors.New("expected a nonempty JSON array")
	}
	return raw, nil
}

func parseMetricsClientURIs(raw string) ([]string, error) {
	var uris []string
	if err := json.Unmarshal([]byte(raw), &uris); err != nil || uris == nil {
		return nil, errors.New("expected a JSON array of client URIs")
	}
	return uris, direct.ValidateMetricsClientURIs(uris)
}

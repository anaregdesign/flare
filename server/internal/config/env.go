// Package config reads typed process settings before the host opens resources.
package config

//go:generate go test -count=1 -run=^TestConfigurationReference -args -write-config-reference

import (
	"fmt"
	"strings"
)

// Lookup has os.LookupEnv semantics. Tests can supply an isolated snapshot.
type Lookup func(string) (string, bool)

type environment struct {
	lookup Lookup
	err    error
	mode   HitchMode
}

type requirement string

const (
	required  requirement = "required"
	optional  requirement = "optional"
	forbidden requirement = "forbidden"
	inDirect  requirement = "required in Direct, forbidden in Gateway"
	inGateway requirement = "required in Gateway, forbidden in Direct"
)

type variable[T any] struct {
	name, meaning, format, example, scope string
	rule                                  requirement
	parse                                 func(string) (T, error)
	fallback                              *T
	sensitive                             bool
}

func ptr[T any](value T) *T { return &value }

// Register a description when the typed declaration is constructed. There is
// no separate list of keys to keep in sync with the documentation.
type description struct {
	name, meaning, format, example, scope string
	rule                                  requirement
	fallback                              string
	sensitive                             bool
}

var catalog []description

func declare[T any](v variable[T]) variable[T] {
	d := description{v.name, v.meaning, v.format, v.example, v.scope, v.rule, "", v.sensitive}
	if v.fallback != nil {
		d.fallback = fmt.Sprint(*v.fallback)
	}
	catalog = append(catalog, d)
	return v
}

func (r requirement) forMode(mode HitchMode) requirement {
	switch r {
	case inDirect, inGateway:
		if (r == inDirect && mode == Direct) || (r == inGateway && mode == Gateway) {
			return required
		}
		return forbidden
	}
	return r
}

func read[T any](env *environment, setting variable[T]) T {
	var zero T
	if env.err != nil {
		return zero
	}
	raw, exists := env.lookup(setting.name)
	rule := setting.rule.forMode(env.mode)
	if rule == forbidden {
		if exists {
			env.err = fmt.Errorf("%s must be unset (%s)", setting.name, setting.meaning)
		}
		return zero
	}
	if !exists {
		if rule == required {
			env.err = fmt.Errorf("%s is required (%s)", setting.name, setting.meaning)
		} else if setting.fallback != nil {
			return *setting.fallback
		}
		return zero
	}
	if strings.TrimSpace(raw) == "" {
		env.err = fmt.Errorf("%s: must not be empty or whitespace", setting.name)
		return zero
	}
	value, err := setting.parse(raw)
	if err != nil {
		if setting.sensitive {
			env.err = fmt.Errorf("%s: invalid %s", setting.name, setting.format)
		} else {
			env.err = fmt.Errorf("%s: %w (%s)", setting.name, err, setting.meaning)
		}
		return zero
	}
	return value
}

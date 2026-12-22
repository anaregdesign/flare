// Package checkpoint handles the two Push continuation fields.
package checkpoint

import (
	"net/http"
	"strconv"
	"strings"
)

const (
	Offer  = "Whistle-Progress"
	Marker = "Whistle-Continue"
)

// Parse requires a single canonical decimal uint64, even for headers
// populated without net/http's normal field name canonicalization.
func Parse(h http.Header, name string) (uint64, bool) {
	var field string
	for k, values := range h {
		if strings.EqualFold(k, name) {
			if field != "" || len(values) != 1 || len(values[0]) == 0 || len(values[0]) > 20 {
				return 0, false
			}
			field = values[0]
		}
	}
	n, err := strconv.ParseUint(field, 10, 64)
	if err != nil || strconv.FormatUint(n, 10) != field {
		return 0, false
	}
	return n, true
}

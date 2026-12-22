package sdk

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/anaregdesign/whistle/sdks/go/internal/checkpoint"
)

// PushProgress reads the broker checkpoint from an authenticated Push.
// An absent or invalid offer cannot authorize Continue.
func PushProgress(h http.Header) (uint64, error) {
	n, ok := checkpoint.Parse(h, checkpoint.Offer)
	if !ok {
		return 0, errors.New("missing or invalid Whistle-Progress")
	}
	return n, nil
}

// ContinuePush requests another attempt after committing durable progress
// strictly beyond PushProgress. Call before writing any response. A zero
// checkpoint writes a failure so an ignored error cannot cause an ACK.
func ContinuePush(w http.ResponseWriter, progress uint64) error {
	if progress == 0 {
		w.WriteHeader(http.StatusInternalServerError)
		return errors.New("zero Whistle checkpoint")
	}
	w.Header().Set(checkpoint.Marker, strconv.FormatUint(progress, 10))
	w.WriteHeader(http.StatusConflict)
	return nil
}

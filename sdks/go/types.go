package sdk

import pb "github.com/anaregdesign/whistle/pb/whistle/v1"

// SDK calls use the public Protobuf messages directly.
type (
	Message            = pb.Message
	Origin             = pb.Origin
	Delivery           = pb.Delivery
	Receipt            = pb.Receipt
	SubscriptionStatus = pb.SubscriptionStatus
	HistoryRecord      = pb.HistoryRecord
	DeadLetter         = pb.DeadLetter

	PublishResponse             = pb.PublishResponse
	CancelScheduledResponse     = pb.CancelScheduledResponse
	PullResponse                = pb.PullResponse
	ExtendLeaseResponse         = pb.ExtendLeaseResponse
	GetSubscriptionResponse     = pb.GetSubscriptionResponse
	SetPausedRequest            = pb.SetPausedRequest
	SetPausedResponse           = pb.SetPausedResponse
	AckResponse                 = pb.AckResponse
	NackResponse                = pb.NackResponse
	GetProgressResponse         = pb.GetProgressResponse
	GetEventRequest             = pb.GetEventRequest
	GetEventResponse            = pb.GetEventResponse
	ListDeliveryHistoryRequest  = pb.ListDeliveryHistoryRequest
	ListDeliveryHistoryResponse = pb.ListDeliveryHistoryResponse
	ListDeadLettersRequest      = pb.ListDeadLettersRequest
	ListDeadLettersResponse     = pb.ListDeadLettersResponse
	GetDeadLetterRequest        = pb.GetDeadLetterRequest
	GetDeadLetterResponse       = pb.GetDeadLetterResponse
	RedriveRequest              = pb.RedriveRequest
	RedriveResponse             = pb.RedriveResponse
	DiscardRequest              = pb.DiscardRequest
	DiscardResponse             = pb.DiscardResponse

	Lane   = pb.Lane
	Mode   = pb.Mode
	Reason = pb.Reason
	State  = pb.State
)

const (
	LaneNormal  = pb.Lane_LANE_NORMAL
	LaneRedrive = pb.Lane_LANE_REDRIVE

	ModePull = pb.Mode_MODE_PULL
	ModePush = pb.Mode_MODE_PUSH

	ReasonRetryRequested    = pb.Reason_REASON_RETRY_REQUESTED
	ReasonDependencyFailure = pb.Reason_REASON_DEPENDENCY_FAILURE
	ReasonInvalidData       = pb.Reason_REASON_INVALID_DATA
	ReasonHTTPRejected      = pb.Reason_REASON_HTTP_REJECTED
	ReasonTransportUnknown  = pb.Reason_REASON_TRANSPORT_UNKNOWN
	ReasonLeaseExpired      = pb.Reason_REASON_LEASE_EXPIRED
	ReasonTTLExpired        = pb.Reason_REASON_TTL_EXPIRED
	ReasonRemediated        = pb.Reason_REASON_REMEDIATED
	ReasonRetryApproved     = pb.Reason_REASON_RETRY_APPROVED
	ReasonDuplicate         = pb.Reason_REASON_DUPLICATE
	ReasonObsolete          = pb.Reason_REASON_OBSOLETE
	ReasonUnprocessable     = pb.Reason_REASON_UNPROCESSABLE

	StateAwaitingRelay = pb.State_STATE_AWAITING_RELAY
	StateReady         = pb.State_STATE_READY
	StateActive        = pb.State_STATE_ACTIVE
	StateRetryWaiting  = pb.State_STATE_RETRY_WAITING
	StateAcknowledged  = pb.State_STATE_ACKNOWLEDGED
	StateDeadLettered  = pb.State_STATE_DEAD_LETTERED
	StateRedriveQueued = pb.State_STATE_REDRIVE_QUEUED
	StateDiscarded     = pb.State_STATE_DISCARDED
	StateExpired       = pb.State_STATE_EXPIRED
	StateScheduled     = pb.State_STATE_SCHEDULED
	StateCanceled      = pb.State_STATE_CANCELED
	StateTTLExpired    = pb.State_STATE_TTL_EXPIRED
	StateContinued     = pb.State_STATE_CONTINUED
)

// ByPublicationID looks up the ID returned by Publish.
func ByPublicationID(id string) *GetEventRequest {
	return &GetEventRequest{Lookup: &pb.GetEventRequest_PublicationId{PublicationId: id}}
}

// ByOriginalEventID looks up the event in Delivery.Origin after relay.
func ByOriginalEventID(id []byte) *GetEventRequest {
	return &GetEventRequest{Lookup: &pb.GetEventRequest_OriginalEventId{OriginalEventId: id}}
}

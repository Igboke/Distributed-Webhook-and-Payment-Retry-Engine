package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Provider identifies a webhook sender.
type Provider string

const (
	ProviderPaystack Provider = "paystack"
	ProviderStripe   Provider = "stripe"
)

// ParseProvider normalises a provider path segment. Only supported providers are accepted.
func ParseProvider(raw string) (Provider, error) {
	switch Provider(strings.ToLower(strings.TrimSpace(raw))) {
	case ProviderPaystack:
		return ProviderPaystack, nil
	case ProviderStripe:
		return ProviderStripe, nil
	default:
		return "", ErrUnknownProvider
	}
}

// Valid reports whether p is a supported provider.
func (p Provider) Valid() bool {
	return p == ProviderPaystack || p == ProviderStripe
}

// WebhookEvent is a verified, deduplicated provider event stored by the engine.
type WebhookEvent struct {
	ID              string
	Provider        Provider
	ProviderEventID string
	EventType       string
	Payload         json.RawMessage
	PayloadHash     string
	TraceID         string
	RootSpanID      string
	ReceivedAt      time.Time
}

// ParsedEvent is the identifying information extracted from a provider payload.
type ParsedEvent struct {
	ProviderEventID string
	EventType       string
}

// IngestResult describes what happened when an event was submitted to the store.
type IngestResult int

const (
	// IngestCreated means a new event row and its fan-out tasks were committed.
	IngestCreated IngestResult = iota + 1
	// IngestDuplicate means the same provider event ID and payload hash already existed.
	IngestDuplicate
	// IngestHashConflict means the provider event ID existed with a different payload hash.
	IngestHashConflict
)

// IngestOutcome is returned by an EventIngestor after its transaction commits.
type IngestOutcome struct {
	Result IngestResult
	// Event is the newly created event for IngestCreated, or the existing event for
	// IngestDuplicate and IngestHashConflict.
	Event WebhookEvent
}

// ExtractEvent pulls the provider event ID and event type out of a raw webhook body.
//
// Stripe events carry a top-level "id" and "type". Paystack webhooks carry a top-level
// "event" and usually identify the transaction as data.id (number) or data.reference;
// a top-level "id" is accepted as a last resort.
func ExtractEvent(provider Provider, body []byte) (ParsedEvent, error) {
	if !provider.Valid() {
		return ParsedEvent{}, ErrUnknownProvider
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		return ParsedEvent{}, fmt.Errorf("%w: body must be a JSON object", ErrInvalidPayload)
	}

	switch provider {
	case ProviderStripe:
		id, ok := stringFromJSON(obj["id"])
		if !ok {
			return ParsedEvent{}, fmt.Errorf("%w: stripe payload requires a non-empty string id", ErrInvalidPayload)
		}
		eventType, ok := stringFromJSON(obj["type"])
		if !ok {
			return ParsedEvent{}, fmt.Errorf("%w: stripe payload requires a non-empty string type", ErrInvalidPayload)
		}
		return ParsedEvent{ProviderEventID: id, EventType: eventType}, nil

	case ProviderPaystack:
		eventType, ok := stringFromJSON(obj["event"])
		if !ok {
			return ParsedEvent{}, fmt.Errorf("%w: paystack payload requires a non-empty string event", ErrInvalidPayload)
		}
		var data map[string]json.RawMessage
		if raw, exists := obj["data"]; exists {
			_ = json.Unmarshal(raw, &data) // non-object data is ignored, not fatal
		}
		id, ok := identifierFromJSON(data["id"])
		if !ok {
			id, ok = identifierFromJSON(data["reference"])
		}
		if !ok {
			id, ok = identifierFromJSON(obj["id"])
		}
		if !ok {
			return ParsedEvent{}, fmt.Errorf("%w: paystack payload requires data.id, data.reference, or id", ErrInvalidPayload)
		}
		return ParsedEvent{ProviderEventID: id, EventType: eventType}, nil
	}
	return ParsedEvent{}, ErrUnknownProvider
}

// stringFromJSON accepts a non-empty JSON string and returns it trimmed.
func stringFromJSON(raw json.RawMessage) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return "", false
	}
	s = strings.TrimSpace(s)
	return s, s != ""
}

// identifierFromJSON accepts a non-empty JSON string or number and returns it as a
// trimmed string. Numbers keep their literal representation (e.g. 302961).
func identifierFromJSON(raw json.RawMessage) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", false
	}
	switch trimmed[0] {
	case '"':
		return stringFromJSON(trimmed)
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		var n json.Number
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&n); err != nil {
			return "", false
		}
		s := strings.TrimSpace(n.String())
		return s, s != ""
	default:
		return "", false
	}
}

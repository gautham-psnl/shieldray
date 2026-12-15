
package event

import (
	"encoding/json"
	"testing"
)

func TestNewEvent(t *testing.T) {
	expected := Event{
		EventID:    "evt_001",
		EventType:  "order.created",
		RetryCount: 0,
		Payload:    nil,
	}

	actual := NewEvent("evt_001", "order.created")

	if actual.EventID != expected.EventID {
		t.Errorf("expected EventID %v, got %v", expected.EventID, actual.EventID)
	}

	if actual.EventType != expected.EventType {
		t.Errorf("expected EventType %v, got %v", expected.EventType, actual.EventType)
	}

	if actual.RetryCount != expected.RetryCount {
		t.Errorf("expected RetryCount %v, got %v", expected.RetryCount, actual.RetryCount)
	}

	if len(actual.Payload) != 0 {
		t.Errorf("expected empty Payload, got %s", actual.Payload)
	}
}

func TestEventValidate(t *testing.T) {
	tests := []struct {
		name    string
		event   Event
		wantErr bool
	}{
		{
			name: "valid event",
			event: Event{
				EventID:   "evt_001",
				EventType: "order.created",
				Payload:   json.RawMessage(`{"order_id":123}`),
			},
			wantErr: false,
		},
		{
			name: "missing event ID",
			event: Event{
				EventType: "order.created",
				Payload:   json.RawMessage(`{"order_id":123}`),
			},
			wantErr: true,
		},
		{
			name: "missing event type",
			event: Event{
				EventID: "evt_001",
				Payload: json.RawMessage(`{"order_id":123}`),
			},
			wantErr: true,
		},
		{
			name: "missing payload",
			event: Event{
				EventID:   "evt_001",
				EventType: "order.created",
				Payload:   nil,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.event.Validate()

			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

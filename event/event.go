package event
import "errors"
import "encoding/json"

type Event struct {
    EventID     string `json:"event_id"`
    EventType   string `json:"event_type"`
    RetryCount  int    `json:"retry_count"`
    Payload     json.RawMessage    `json:"payload"`
}



func (e Event) Validate() error {
    if e.EventID == "" {
        return errors.New("event_id is required")
    }

    if e.EventType == "" {
        return errors.New("event_type is required")
    }

    if len(e.Payload) == 0 {
        return errors.New("payload is required")
    }

    return nil
}
func NewEvent(eventID string, eventType string) Event {
    return Event{
        EventID:    eventID,
        EventType:  eventType,
        RetryCount: 0,
    }
}
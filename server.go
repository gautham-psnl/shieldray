package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/gautham-psnl/shieldrelay/event"
)

func handler(w http.ResponseWriter, r *http.Request) {
	slog.Info("ShieldRelay is healthy")
}

func createEventHandler(db *sql.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {

		// 1. Check HTTP method
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		ctx := r.Context()

		// 2. Limit request body to 1 MiB
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

		// 3. Decode incoming JSON
		var evt event.Event

		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()

		err := decoder.Decode(&evt)
		if err != nil {
			var maxBytesErr *http.MaxBytesError

			if errors.As(err, &maxBytesErr) {
				http.Error(w, "Request body too large", http.StatusRequestEntityTooLarge)
				return
			}

			slog.Warn("Invalid event JSON", "error", err)
			http.Error(w, "Invalid JSON", http.StatusBadRequest)
			return
		}

		// 4. Reject multiple JSON values
		err = decoder.Decode(&struct{}{})
		if err != io.EOF {
			http.Error(w, "Request must contain exactly one JSON object", http.StatusBadRequest)
			return
		}

		// 5. Validate event
		if err := evt.Validate(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		// 6. Default missing payload to an empty JSON object
		payload := evt.Payload
		if len(payload) == 0 {
			payload = json.RawMessage(`{}`)
		}

		// 7. Persist event and create deliveries atomically
		err = insertEventTransaction(
			ctx,
			db,
			evt.EventID,
			evt.EventType,
			evt.Payload,
		)

		if err != nil {
			slog.Error("Failed to persist event", "event_id", evt.EventID, "error", err)
			http.Error(w, "Failed to save event", http.StatusInternalServerError)
			return
		}

		// 8. Respond after successful commit
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte(`{"message":"Event received"}`))
	}
}

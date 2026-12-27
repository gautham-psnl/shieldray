package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"

	"github.com/gautham-psnl/shieldrelay/event"
)

func idempotentReceiverHandler(db *sql.DB, limiter *RateLimiter) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// 1. Check HTTP method
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		ctx := r.Context()

		// 2. Limit request body to 1 MiB
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

		if !limiter.Allow() {
			w.Header().Set("Retry-After", "1")
			http.Error(
				w,
				"Rate limit exceeded",
				http.StatusTooManyRequests,
			)
			return
		}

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

		idempotencyKey := r.Header.Get("Idempotency-Key")
		if idempotencyKey == "" {
			http.Error(w, "Idempotency-Key is required", http.StatusBadRequest)
			return
		}
		processed, err := processIdempotentEventTransaction(
			ctx,
			db,
			idempotencyKey,
			payload,
		)

		if err != nil {
			slog.Error("Failed to process webhook",
				"idempotency_key", idempotencyKey,
				"error", err,
			)
			http.Error(w, "Failed to process event", http.StatusInternalServerError)
			return
		}

		if !processed {
			slog.Info("Duplicate webhook received",
				"idempotency_key", idempotencyKey,
			)

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"message":"Duplicate event"}`))
			return
		}

		slog.Info("Webhook processed successfully",
			"idempotency_key", idempotencyKey,
		)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte(`{"message":"Event processed"}`))

	}
}

func processIdempotentEventTransaction(
	ctx context.Context,
	db *sql.DB,
	idempotencyKey string,
	payload json.RawMessage,
) (bool, error) {
	slog.Info("Starting transaction to insert event to inventory....")

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin transaction: %w", err)
	}

	slog.Info("Transaction started to insert event to inventory")

	defer tx.Rollback()

	var key string

	query := `INSERT INTO processed_events (idempotency_key)
			VALUES ($1)
			ON CONFLICT (idempotency_key) DO NOTHING
			RETURNING idempotency_key;`

	row := tx.QueryRowContext(ctx, query, idempotencyKey)

	err = row.Scan(&key)

	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("insert idempotency key: %w", err)
	}

	slog.Info("event inserted")

	query = `INSERT INTO inventory_reservations (idempotency_key)
	VALUES ($1);`

	_, err = tx.ExecContext(ctx, query, idempotencyKey)
	if err != nil {
		return false, fmt.Errorf("create inventory reservation: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit idempotent event: %w", err)
	}

	return true, nil
}

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	_ "github.com/jackc/pgx/v5/stdlib"
	"log/slog"
	"os"
	"time"
)

func connectDB() (*sql.DB, error) {
	dbURL := os.Getenv("DATABASE_URL")

	if dbURL == "" {
		return nil, errors.New("DATABASE_URL is required")
	}

	db, err := sql.Open("pgx", dbURL)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}

	return db, nil
}

func insertEvent(ctx context.Context, db *sql.DB, eventID string, eventType string) error {
	query := `
        INSERT INTO events (event_id, event_type)
        VALUES ($1, $2)
    `

	result, err := db.ExecContext(ctx, query, eventID, eventType)
	if err != nil {
		return err
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}

	fmt.Println("Rows inserted:", rowsAffected)
	return nil
}

func getEventType(db *sql.DB, eventID string) (string, error) {
	var eventType string

	err := db.QueryRow(
		"SELECT event_type FROM events WHERE event_id = $1",
		eventID,
	).Scan(&eventType)

	if err != nil {
		return "", err
	}

	return eventType, nil
}

func getRecentEvents(db *sql.DB) ([]string, error) {
	rows, err := db.Query(`
        SELECT event_id
        FROM events
        ORDER BY created_at DESC
        LIMIT 10
    `)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var eventIDs []string

	for rows.Next() {
		var eventID string

		if err := rows.Scan(&eventID); err != nil {
			return nil, err
		}

		eventIDs = append(eventIDs, eventID)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return eventIDs, nil
}

func insertEventAndGetID(
	ctx context.Context,
	tx *sql.Tx,
	eventID string,
	eventType string,
	payload json.RawMessage,
) (int64, bool, error) {

	query := `
        INSERT INTO events (event_id, event_type, payload)
        VALUES ($1, $2, COALESCE($3::jsonb, '{}'::jsonb))
        ON CONFLICT (event_id) DO NOTHING
        RETURNING id
    `

	var eventDBID int64

	err := tx.QueryRowContext(ctx, query, eventID, eventType, payload).Scan(&eventDBID)

	if errors.Is(err, sql.ErrNoRows) {
		var id int64

		query := `SELECT id FROM events WHERE event_id = $1`

		err := tx.QueryRowContext(ctx, query, eventID).Scan(&id)
		if err != nil {
			return 0, false, err
		}

		return id, false, nil
	}

	if err != nil {
		return 0, false, err
	}

	return eventDBID, true, nil
}

func insertEventTransaction(
	ctx context.Context,
	db *sql.DB,
	eventID string,
	eventType string,
	payload json.RawMessage,
) error {

	slog.Info("Starting transaction....")

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}

	slog.Info("Transaction started")

	defer tx.Rollback()

	var inserted bool

	id, inserted, err := insertEventAndGetID(ctx, tx, eventID, eventType, payload)

	if err != nil {
		return fmt.Errorf("insert event: %w", err)
	}

	if !inserted {
		// Duplicate: no new writes were made.
		slog.Info("event not inserted: duplicate event")
		return tx.Commit()
	}
	slog.Info("event inserted")
	// New event: create deliveries.
	if err := createDeliveries(ctx, tx, id); err != nil {
		return fmt.Errorf("create deliveries: %w", err)
	}

	return tx.Commit()
}

func createDeliveries(
	ctx context.Context,
	tx *sql.Tx,
	eventDBID int64,
) error {
	query := `
        INSERT INTO deliveries (event_id, endpoint_id, status)
SELECT $1, id, 'pending'
FROM endpoints
    `
	_, err := tx.ExecContext(ctx, query, eventDBID)
	return err
}

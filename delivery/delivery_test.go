package delivery

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"
	"fmt"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestClaimDelivery(t *testing.T) {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Fatal("DATABASE_URL is required")
	}

	db, err := sql.Open("pgx", dbURL)
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}

	if err := db.Ping(); err != nil {
		t.Fatalf("database connection failed: %v", err)
	}


	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()


	//Create test event
	var eventID int64

	err = db.QueryRowContext(ctx, `
		INSERT INTO events (event_id, event_type, payload)
		VALUES ($1, $2, $3)
		RETURNING id
	`,
		fmt.Sprintf("test_event_%d", time.Now().UnixNano()),
		"test.event",
		[]byte(`{"test":true}`),
	).Scan(&eventID)

	if err != nil {
		t.Fatalf("failed to create test event: %v", err)
	}


	//Create test enedpoint
	var endpointID int64

	err = db.QueryRowContext(ctx, `
		INSERT INTO endpoints (name, url)
		VALUES ($1, $2)
		RETURNING id
	`,
		fmt.Sprintf("test_endpoint_%d", time.Now().UnixNano()),
		"http://localhost:9999/webhook",
	).Scan(&endpointID)

	if err != nil {
		t.Fatalf("failed to create test endpoint: %v", err)
	}


	var deliveryID int64

	err = db.QueryRowContext(ctx, `
		INSERT INTO deliveries (
			event_id,
			endpoint_id,
			status,
			next_attempt_at
		)
		VALUES ($1, $2, 'pending', NOW())
		RETURNING id
	`, eventID, endpointID).Scan(&deliveryID)

	if err != nil {
		t.Fatalf("failed to create test delivery: %v", err)
	}

	t.Cleanup(func() {
		_, err := db.Exec(`
			DELETE FROM deliveries WHERE id = $1
		`, deliveryID)
		if err != nil {
			t.Errorf("failed to clean up delivery: %v", err)
		}
	
		_, err = db.Exec(`
			DELETE FROM endpoints WHERE id = $1
		`, endpointID)
		if err != nil {
			t.Errorf("failed to clean up endpoint: %v", err)
		}
	
		_, err = db.Exec(`
			DELETE FROM events WHERE id = $1
		`, eventID)
		if err != nil {
			t.Errorf("failed to clean up event: %v", err)
		}

		db.Close()
	})

	//Claim delivery
	delivery, err := ClaimDelivery(ctx, db)
	if err != nil {
		t.Fatalf("ClaimDelivery returned error: %v", err)
	}

	if delivery == nil {
		t.Fatal("expected a delivery, got nil")
	}

	if delivery.DeliveryID == 0 {
		t.Error("expected a valid delivery ID")
	}

	if delivery.EventID == 0 {
		t.Error("expected a valid event ID")
	}

	if delivery.EndpointID == 0 {
		t.Error("expected a valid endpoint ID")
	}

	if delivery.LeaseToken == "" {
		t.Error("expected a lease token, got empty string")
	}

	t.Logf(
		"Claimed delivery: ID=%d, EventID=%d, EndpointID=%d",
		delivery.DeliveryID,
		delivery.EventID,
		delivery.EndpointID,
	)
}

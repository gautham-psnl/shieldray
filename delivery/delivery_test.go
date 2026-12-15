package delivery

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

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
	defer db.Close()

	if err := db.Ping(); err != nil {
		t.Fatalf("database connection failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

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

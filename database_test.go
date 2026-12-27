package main

import (
    "context"
    "encoding/json"
    "fmt"
    "testing"
    "time"
)

func TestInsertEventTransaction(t *testing.T) {
    db, err := connectDB()
    if err != nil {
        t.Fatal(err)
    }
    defer db.Close()

    ctx := context.Background()
    eventID := fmt.Sprintf("evt_test_%d", time.Now().UnixNano())

    payload := json.RawMessage(`{"order_id":123}`)

    err = insertEventTransaction(
        ctx, db, eventID, "order.created", payload,
    )
    if err != nil {
        t.Fatal(err)
    }

    var eventType string
    err = db.QueryRowContext(
        ctx,
        "SELECT event_type FROM events WHERE event_id = $1",
        eventID,
    ).Scan(&eventType)

    if err != nil {
        t.Fatal(err)
    }

    if eventType != "order.created" {
        t.Fatalf("expected order.created, got %s", eventType)
    }
}

func TestDuplicateEventDoesNotCreateDuplicate(t *testing.T) {
    db, err := connectDB()
    if err != nil {
        t.Fatal(err)
    }
    defer db.Close()

    ctx := context.Background()
    eventID := fmt.Sprintf("evt_test_%d", time.Now().UnixNano())
    payload := json.RawMessage(`{"order_id":123}`)

    for i := 0; i < 2; i++ {
        err := insertEventTransaction(
            ctx, db, eventID, "order.created", payload,
        )
        if err != nil {
            t.Fatal(err)
        }
    }

    var count int
    err = db.QueryRowContext(
        ctx,
        "SELECT COUNT(*) FROM events WHERE event_id = $1",
        eventID,
    ).Scan(&count)

    if err != nil {
        t.Fatal(err)
    }

    if count != 1 {
        t.Fatalf("expected 1 event, got %d", count)
    }
}
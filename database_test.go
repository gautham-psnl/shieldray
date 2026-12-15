package main

import (
    "fmt"
    "testing"
    "time"
	"database/sql"
	"errors"
    "context"
)

func TestInsertEvent(t *testing.T) {
    db, err := connectDB()
    if err != nil {
        t.Fatal(err)
    }
    defer db.Close()

    eventID := fmt.Sprintf("evt_test_%d", time.Now().UnixNano())

    ctx := context.Background()

    err = insertEvent(ctx, db, eventID, "order.created")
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


func TestGetEventType(t *testing.T) {
    db, err := connectDB()
    if err != nil {
        t.Fatal(err)
    }
    defer db.Close()

    eventID := fmt.Sprintf("evt_test_%d", time.Now().UnixNano())
    ctx:=context.Background()
    err = insertEvent(ctx, db, eventID, "order.created")
    if err != nil {
        t.Fatal(err)
    }

    eventType, err := getEventType(db, eventID)
    if err != nil {
        t.Fatal(err)
    }

    if eventType != "order.created" {
        t.Fatalf("expected order.created, got %s", eventType)
    }
}


func TestGetEventTypeNotFound(t *testing.T) {
    db, err := connectDB()
    if err != nil {
        t.Fatal(err)
    }
    defer db.Close()

    _, err = getEventType(db, "evt_does_not_exist")

    if !errors.Is(err, sql.ErrNoRows) {
        t.Fatalf("expected sql.ErrNoRows, got %v", err)
    }
}
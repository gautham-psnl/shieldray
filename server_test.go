
package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestCreateEventHandler(t *testing.T) {
	db, err := connectDB()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	eventID := fmt.Sprintf("evt_test_%d", time.Now().UnixNano())
	body := `{"event_id":"` + eventID + `","event_type":"order.created","payload":{"order_id":123}}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/events",
		strings.NewReader(body),
	)

	recorder := httptest.NewRecorder()

	handler := createEventHandler(db)
	handler(recorder, req)

	if recorder.Code != http.StatusCreated {
		t.Errorf("expected status %d, got %d. Response: %s",
			http.StatusCreated,
			recorder.Code,
			recorder.Body.String(),
		)
	}
}

func TestCreateEventHandlerInvalidJSON(t *testing.T) {
	body := `{"event_id":`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/events",
		strings.NewReader(body),
	)

	recorder := httptest.NewRecorder()

	handler := createEventHandler(nil)
	handler(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Errorf("expected status %d, got %d",
			http.StatusBadRequest, recorder.Code)
	}
}

func TestCreateEventHandlerBodyTooLarge(t *testing.T) {
	largeValue := strings.Repeat("a", (1<<20)+1)
	body := `{"event_id":"` + largeValue + `","event_type":"order.created"}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/events",
		strings.NewReader(body),
	)

	recorder := httptest.NewRecorder()

	handler := createEventHandler(nil)
	handler(recorder, req)

	if recorder.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("expected status %d, got %d",
			http.StatusRequestEntityTooLarge, recorder.Code)
	}
}

func TestCreateEventHandlerWrongMethod(t *testing.T) {
	req := httptest.NewRequest(
		http.MethodGet,
		"/v1/events",
		nil,
	)

	recorder := httptest.NewRecorder()

	handler := createEventHandler(nil)
	handler(recorder, req)

	if recorder.Code != http.StatusMethodNotAllowed {
		t.Errorf("expected status %d, got %d",
			http.StatusMethodNotAllowed, recorder.Code)
	}
}

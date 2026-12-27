package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"time"
	"github.com/gautham-psnl/shieldrelay/delivery"
)

func healthHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(`{"status":"ok"}`))
}

func slowHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	slog.Info("Request started")

	select {
	case <-time.After(10 * time.Second):
		fmt.Fprintln(w, "Request completed")
		slog.Info("Request completed")

	case <-ctx.Done():
		slog.Info("Request cancelled", "error", ctx.Err())
	}
}

func simulateDatabaseQuery(ctx context.Context) error {
	select {
	case <-time.After(5 * time.Second):
		slog.Info("Database query completed")
		return nil

	case <-ctx.Done():
		return ctx.Err()
	}
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	port := os.Getenv("PORT")

	if port == "" {
		port = "8080"
	}

	portNumber, err := strconv.Atoi(port)

	if err != nil || portNumber < 1 || portNumber > 65535 {
		slog.Error("Invalid PORT configuration", "port", port)
		os.Exit(1)
	}

	db, err := connectDB()
	if err != nil {
		slog.Error("Database connection failed", "error", err)
		os.Exit(1)
	}

	defer db.Close()

	slog.Info("Connected to PostgreSQL successfully")
	ctx, cancel := context.WithCancel(context.Background())
	client := &http.Client{
		Timeout: 10 * time.Second,
	}
	slog.Info("HTTP client created successfully")
	wg := delivery.StartWorkers(ctx, db, client, 3)
	slog.Info("Workers started successfully")

	limiter := NewRateLimiter(5, 5)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/v1/events", createEventHandler(db))
	mux.HandleFunc("/slow", slowHandler)
	mux.HandleFunc("/receiver/webhook", idempotentReceiverHandler(db,limiter))

	server := &http.Server{
		Addr:    ":" + port,
		Handler: mux,
	}

	slog.Info("Server running", "addr", ":"+port)

	go func() {
		err := server.ListenAndServe()
		if err != nil {
			slog.Error("Server failed", "error", err)
		}
	}()

	stop := make(chan os.Signal, 1)

	signal.Notify(stop, os.Interrupt)

	<-stop

	slog.Info("Shutdown signal received")
	

	// When shutting down:
	cancel()
	wg.Wait()

	// Separate context for server shutdown
	shutdownCtx, shutdownCancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil && err != http.ErrServerClosed {
		slog.Error("Server failed", "error", err)
	}
}

/*type EmailNotifier struct{}

func (e *EmailNotifier) Send(message string) error{
	slog.Info(message)
	return nil
}

type Notifier interface{
	Send(message string) error
}

func notifyUser(n Notifier){
	n.Send("Welcome to ShieldRelay!")
}

func main(){
	emailNotifier := &EmailNotifier{}
	notifyUser(emailNotifier)
} */

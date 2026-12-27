
package delivery

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"encoding/json"
	"bytes"
    "net/http"
    "sync"
    "time"
    "math/rand"
    "math"
    "log/slog"
    "strconv"
)

type Delivery struct {
	DeliveryID int64  `json:"delivery_id"`
	EventID    int64  `json:"event_id"`
	EndpointID int64  `json:"endpoint_id"`
	LeaseToken string `json:"lease_token"`
	Payload     json.RawMessage `json:"payload"`
	EndpointURL string `json:"endpoint_url"`
}

func StartWorkers(
    ctx context.Context,
    db *sql.DB,
    client *http.Client,
    count int,
) *sync.WaitGroup {

    var wg sync.WaitGroup

    wg.Add(count)

    for i := 0; i < count; i++ {
        workerID := fmt.Sprintf("worker-%d", i+1)
    
        go func() {
            defer wg.Done()
            RunWorker(ctx, db, client, workerID)
        }()
    }

    return &wg
}



func RunWorker(
    ctx context.Context,
    db *sql.DB,
    client *http.Client,
    workerID string,
) {
    for {
        if ctx.Err() != nil {
            return
        }

        processed,err := ProcessDelivery(ctx, db, client,workerID)
        if err != nil {
            slog.Error("delivery processing failed", "error", err)
        }
        if !processed{
            select{
            case<-ctx.Done():
                    return
                case <-time.After(500 * time.Millisecond):
            }
        }
    }
}



func ProcessDelivery(
    ctx context.Context,
    db *sql.DB,
    client *http.Client,
    workerID string,
) (bool, error) {

    delivery, err := ClaimDelivery(ctx, db)
    if err != nil {
        return false, fmt.Errorf("claim delivery: %w", err)
    }

    if delivery == nil {
        return false, nil
    }

    slog.Info(
        "delivery claimed",
        "delivery_id", delivery.DeliveryID,
        "worker_id", workerID,
    )

    err = SendDelivery(ctx, client, delivery)

    if err != nil {
        var httpErr *HTTPStatusError
        retryAfter := ""

        if errors.As(err, &httpErr) {
            status := httpErr.StatusCode

            // Permanent 4xx errors, except 429.
            if status >= 400 && status < 500 &&
                status != http.StatusTooManyRequests {

                updated, markErr := MarkDead(
                    ctx,
                    db,
                    delivery.DeliveryID,
                    delivery.LeaseToken,
                )

                if markErr != nil {
                    return false, fmt.Errorf("mark delivery as dead: %w", markErr)
                }

                if !updated {
                    slog.Warn(
                        "delivery ownership lost; could not mark dead",
                        "delivery_id", delivery.DeliveryID,
                        "worker_id", workerID,
                    )
                }

                return true, nil
            }

            // Extract Retry-After only for HTTP 429.
            if status == http.StatusTooManyRequests {
                retryAfter = httpErr.RetryAfter
            }
        }

        // Retry 429, 5xx and network errors.
        updated, markErr := MarkFailed(
            ctx,
            db,
            delivery.DeliveryID,
            delivery.LeaseToken,
            retryAfter,
        )

        if markErr != nil {
            return false, fmt.Errorf("schedule retry: %w", markErr)
        }

        if !updated {
            slog.Warn(
                "delivery ownership lost; could not schedule retry",
                "delivery_id", delivery.DeliveryID,
                "worker_id", workerID,
            )
            return true, nil
        }

        slog.Warn(
            "delivery failed; retry scheduled or dead-lettered",
            "delivery_id", delivery.DeliveryID,
            "error", err,
        )

        return true, nil
    }

    updated, err := MarkDelivered(
        ctx,
        db,
        delivery.DeliveryID,
        delivery.LeaseToken,
    )
    if err != nil {
        return false, fmt.Errorf("mark delivered: %w", err)
    }

    if !updated {
        slog.Warn(
            "delivery ownership lost; could not mark delivered",
            "delivery_id", delivery.DeliveryID,
            "worker_id", workerID,
        )
        return true, nil
    }

    slog.Info(
        "delivery completed",
        "delivery_id", delivery.DeliveryID,
        "worker_id", workerID,
    )

    return true, nil
}





func ClaimDelivery(ctx context.Context, db *sql.DB) (*Delivery, error) {
    tx, err := db.BeginTx(ctx, nil)
    if err != nil {
        return nil, fmt.Errorf("begin transaction: %w", err)
    }
    defer tx.Rollback()

    var delivery Delivery

    // 1. Claim one eligible delivery
    query := `
        UPDATE deliveries
        SET
            status = 'processing',
            leased_until = NOW() + INTERVAL '60 seconds',
            lease_token = gen_random_uuid()
        WHERE id = (
            SELECT id
            FROM deliveries
            WHERE (
                status = 'pending'
                AND next_attempt_at <= NOW()
            )
            OR (
                status = 'processing'
                AND leased_until < NOW()
            )
            ORDER BY created_at, id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        )
        RETURNING id, event_id, endpoint_id, lease_token::text;
    `

    row := tx.QueryRowContext(ctx, query)

    err = row.Scan(
        &delivery.DeliveryID,
        &delivery.EventID,
        &delivery.EndpointID,
        &delivery.LeaseToken,
    )

    if errors.Is(err, sql.ErrNoRows) {
        return nil, nil
    }

    if err != nil {
        return nil, fmt.Errorf("claim delivery: %w", err)
    }

    // 2. Fetch event payload and endpoint URL
    query = `
        SELECT e.payload, ep.url
        FROM deliveries d
        JOIN events e ON e.id = d.event_id
        JOIN endpoints ep ON ep.id = d.endpoint_id
        WHERE d.id = $1;
    `

    row = tx.QueryRowContext(ctx, query, delivery.DeliveryID)

    err = row.Scan(
        &delivery.Payload,
        &delivery.EndpointURL,
    )

    if err != nil {
        return nil, fmt.Errorf("fetch delivery details: %w", err)
    }

    // 3. Commit
    if err := tx.Commit(); err != nil {
        return nil, fmt.Errorf("commit claim: %w", err)
    }

    return &delivery, nil
}

type HTTPStatusError struct {
    StatusCode int
    RetryAfter  string
}

func (e *HTTPStatusError) Error() string {
    return fmt.Sprintf("endpoint returned status %d", e.StatusCode)
}

func SendDelivery(
    ctx context.Context,
    client *http.Client,
    delivery *Delivery,
) error {
    req, err := http.NewRequestWithContext(
        ctx,
        http.MethodPost,
        delivery.EndpointURL,
        bytes.NewReader(delivery.Payload),
    )
    if err != nil {
        return fmt.Errorf("create HTTP request: %w", err)
    }

    req.Header.Set("Content-Type", "application/json")
    req.Header.Set("Idempotency-Key", fmt.Sprint(delivery.EventID))

    resp, err := client.Do(req)

    if err != nil {
        return fmt.Errorf("send delivery: %w", err)
    }

    defer resp.Body.Close()

    if resp.StatusCode<200 || resp.StatusCode>299{
        err = &HTTPStatusError{
            StatusCode: resp.StatusCode,
            RetryAfter: resp.Header.Get("Retry-After"),
        }
        return fmt.Errorf("Delivery error status code: %w", err)
    }
    
    return nil
}



func MarkDelivered(
	ctx context.Context,
	db *sql.DB,
	deliveryID int64,
	leaseToken string,
) (bool, error) {
	query := `UPDATE deliveries
SET
    status = 'delivered',
    next_attempt_at = NULL,
    leased_until = NULL,
    lease_token = NULL
WHERE id = $1
  AND lease_token = $2
  AND status = 'processing';`

	result, err := db.ExecContext(ctx, query, deliveryID, leaseToken)
	if err != nil {
		return false, fmt.Errorf("mark delivery as delivered: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("check affected rows: %w", err)
	}

	return rowsAffected > 0, nil
}


func MarkFailed(
    ctx context.Context,
    db *sql.DB,
    deliveryID int64,
    leaseToken string,
    retryAfter string,
) (bool, error) {

    // 1. Start a transaction
    tx, err := db.BeginTx(ctx, nil)
    if err != nil {
        return false, fmt.Errorf("begin transaction: %w", err)
    }
    defer tx.Rollback()

    // 2. Read the attempt count and lock the delivery row
    var attempt int
    query := `
        SELECT attempt_count
        FROM deliveries
        WHERE id = $1
          AND lease_token = $2
          AND status = 'processing'
        FOR UPDATE;
    `

    row := tx.QueryRowContext(ctx, query, deliveryID, leaseToken)

    err = row.Scan(&attempt)

    if errors.Is(err, sql.ErrNoRows) {
        return false, nil
    }

    if err != nil {
        return false, fmt.Errorf("get attempt count: %w", err)
    }
    var delay time.Duration

    if retryAfter != "" {
        delay, err = parseRetryAfter(retryAfter)
        if err != nil {
            // Fall back to exponential backoff.
            delay = retryDelay(attempt)
        }
    } else {
        delay = retryDelay(attempt)
    }

    delaySeconds := delay.Seconds()
    

    // 4. Update delivery state
    query = `
        UPDATE deliveries
        SET
            attempt_count = attempt_count + 1,
            status = CASE
                WHEN attempt_count + 1 >= 8 THEN 'dead'
                ELSE 'pending'
            END,
            next_attempt_at = CASE
                WHEN attempt_count + 1 >= 8 THEN NULL
                ELSE NOW() + $3 * INTERVAL '1 second'
            END,
            leased_until = NULL,
            lease_token = NULL
        WHERE id = $1
          AND lease_token = $2
          AND status = 'processing';
    `

    result, err := tx.ExecContext(
        ctx,
        query,
        deliveryID,
        leaseToken,
        delaySeconds,
    )

    if err != nil {
        return false, fmt.Errorf("update delivery failure: %w", err)
    }

    rowsAffected, err := result.RowsAffected()
    if err != nil {
        return false, fmt.Errorf("check affected rows: %w", err)
    }

    if rowsAffected == 0 {
        return false, nil
    }

    // 5. Commit the transaction
    if err := tx.Commit(); err != nil {
        return false, fmt.Errorf("commit failed delivery: %w", err)
    }

    return true, nil
}



func parseRetryAfter(value string) (time.Duration, error) {
    // Format 1: Number of seconds.
    seconds, err := strconv.Atoi(value)
    if err == nil {
        if seconds < 0 {
            return 0, fmt.Errorf("negative Retry-After value")
        }

        return time.Duration(seconds) * time.Second, nil
    }

    // Format 2: HTTP date.
    retryTime, err := http.ParseTime(value)
    if err != nil {
        return 0, fmt.Errorf("invalid Retry-After value: %w", err)
    }

    delay := time.Until(retryTime)

    if delay < 0 {
        delay = 0
    }

    return delay, nil
}


func MarkDead(
    ctx context.Context,
    db *sql.DB,
    deliveryID int64,
    leaseToken string,
) (bool, error) {

    query := `
        UPDATE deliveries
        SET
            status = 'dead',
            next_attempt_at = NULL,
            leased_until = NULL,
            lease_token = NULL
        WHERE id = $1
          AND lease_token = $2
          AND status = 'processing';
    `

    result, err := db.ExecContext(ctx, query, deliveryID, leaseToken)
    if err != nil {
        return false, fmt.Errorf("mark delivery as dead: %w", err)
    }

    rowsAffected, err := result.RowsAffected()
    if err != nil {
        return false, fmt.Errorf("check affected rows: %w", err)
    }

    return rowsAffected > 0, nil
}


func retryDelay(attempt int) time.Duration{
	base:=5.0
	multiplier := math.Pow(2, float64(attempt))
	seconds := base * multiplier
	if seconds > 300 {
		seconds = 300
	}
	delay := time.Duration(seconds) * time.Second
	jitter := time.Duration(rand.Int63n(int64(delay)))
	return jitter
}











package delivery

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

type Delivery struct {
	DeliveryID int64  `json:"delivery_id"`
	EventID    int64  `json:"event_id"`
	EndpointID int64  `json:"endpoint_id"`
	LeaseToken string `json:"lease_token"`
}

func ClaimDelivery(ctx context.Context, db *sql.DB) (*Delivery, error) {
	var delivery Delivery

	query := `UPDATE deliveries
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
RETURNING id, event_id, endpoint_id, lease_token::text;`

	row := db.QueryRowContext(ctx, query)

	err := row.Scan(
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

	return &delivery, nil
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

package app

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

func getIdempotencyResponse(ctx context.Context, db DB, key string) (string, []byte, error) {
	var location string
	var body []byte

	err := db.QueryRow(ctx,
		`SELECT location, response_body FROM idempotency_keys WHERE key = $1`,
		key,
	).Scan(&location, &body)

	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil, nil
	}

	return location, body, err
}

func putIdempotencyResponse(ctx context.Context, db DB, key, location string, body []byte) error {
	_, err := db.Exec(ctx,
		`INSERT INTO  idempotency_keys (key, location, response_body) VALUES ($1, $2, $3)`,
		key, location, body,
	)

	return err
}

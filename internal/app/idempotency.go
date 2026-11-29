package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"github.com/jackc/pgx/v5"
)

// ErrIdempotencyInFlight means another request with the same key still holds
// the lock. The handler turns it into a 409 with Retry-After.
var ErrIdempotencyInFlight = errors.New("idempotency key in use")

// ErrIdempotencyMismatch means the key was already used with a different body.
// The handler turns it into a 422.
var ErrIdempotencyMismatch = errors.New("idempotency key reused with a different body")

// IdempotencyRecord is the stored answer for one key.
type IdempotencyRecord struct {
	Key          string
	RequestHash  string
	StatusCode   int
	ResponseBody []byte
}

// HashRequest gives a stable fingerprint of the raw request body.
func HashRequest(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

// lockIdempotencyKey takes a transaction-scoped advisory lock. It returns false
// when another request with the same key still holds the lock.
func lockIdempotencyKey(ctx context.Context, db DB, key string) (bool, error) {
	var ok bool
	err := db.QueryRow(ctx,
		`SELECT pg_try_advisory_xact_lock(hashtext('tenant-create'), hashtext($1))`,
		key,
	).Scan(&ok)
	return ok, err
}

// expireIdempotencyKey removes a row older than 24 hours, so the key can be
// used again. The caller already holds the lock for this key.
func expireIdempotencyKey(ctx context.Context, db DB, key string) error {
	_, err := db.Exec(ctx,
		`DELETE FROM idempotency_keys
		  WHERE key = $1 AND created_at < now() - interval '24 hours'`, key)
	return err
}

// getIdempotencyRecord returns nil when the key has no stored answer.
func getIdempotencyRecord(ctx context.Context, db DB, key string) (*IdempotencyRecord, error) {
	rec := IdempotencyRecord{}
	err := db.QueryRow(ctx,
		`SELECT key, request_hash, status_code, response_body
		   FROM idempotency_keys
		  WHERE key = $1`, key,
	).Scan(&rec.Key, &rec.RequestHash, &rec.StatusCode, &rec.ResponseBody)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

func putIdempotencyRecord(ctx context.Context, db DB, rec IdempotencyRecord) error {
	_, err := db.Exec(ctx,
		`INSERT INTO idempotency_keys (key, request_hash, status_code, response_body)
		 VALUES ($1, $2, $3, $4)`,
		rec.Key, rec.RequestHash, rec.StatusCode, rec.ResponseBody)
	return err
}

package continuity

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// PostgresStore implements Store using PostgreSQL transactions. The caller
// owns DB and supplies its preferred database/sql driver.
type PostgresStore struct {
	db     *sql.DB
	prefix string
}

func NewPostgresStore(db *sql.DB, prefix string) (*PostgresStore, error) {
	if db == nil {
		return nil, errors.New("continuity: nil PostgreSQL database")
	}
	if prefix == "" {
		prefix = "fh_continuity_"
	}
	var b strings.Builder
	for _, r := range prefix {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' {
			b.WriteRune(r)
		}
	}
	prefix = b.String()
	if prefix == "" || len(prefix) > 40 {
		return nil, errors.New("continuity: invalid PostgreSQL table prefix")
	}
	return &PostgresStore{db: db, prefix: prefix}, nil
}

func (s *PostgresStore) Migrate(ctx context.Context) error {
	if s == nil || s.db == nil {
		return errors.New("continuity: unconfigured PostgreSQL store")
	}
	queries := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %ssessions (owner TEXT NOT NULL, id TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL, expires_at TIMESTAMPTZ NOT NULL, next_cursor BIGINT NOT NULL DEFAULT 1, PRIMARY KEY(owner,id))`, s.prefix),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %sevents (owner TEXT NOT NULL, session_id TEXT NOT NULL, cursor BIGINT NOT NULL, event_id TEXT NOT NULL, event_type TEXT NOT NULL, payload JSONB, payload_hash CHAR(64) NOT NULL, created_at TIMESTAMPTZ NOT NULL, PRIMARY KEY(owner,session_id,cursor), UNIQUE(owner,session_id,event_id), FOREIGN KEY(owner,session_id) REFERENCES %ssessions(owner,id) ON DELETE CASCADE)`, s.prefix, s.prefix),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %sacks (owner TEXT NOT NULL, session_id TEXT NOT NULL, consumer TEXT NOT NULL, cursor BIGINT NOT NULL DEFAULT 0, PRIMARY KEY(owner,session_id,consumer), FOREIGN KEY(owner,session_id) REFERENCES %ssessions(owner,id) ON DELETE CASCADE)`, s.prefix, s.prefix),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %sevents_expiry_idx ON %ssessions(expires_at)`, s.prefix, s.prefix),
	}
	for _, q := range queries {
		if _, err := s.db.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

func (s *PostgresStore) Create(ctx context.Context, session Session) error {
	if session.Owner == "" || session.ID == "" || !session.ExpiresAt.After(session.CreatedAt) {
		return ErrInvalid
	}
	_, err := s.db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %ssessions(owner,id,created_at,expires_at) VALUES($1,$2,$3,$4)`, s.prefix), session.Owner, session.ID, session.CreatedAt, session.ExpiresAt)
	return err
}

func (s *PostgresStore) Get(ctx context.Context, owner, id string) (Session, error) {
	var out Session
	err := s.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT owner,id,created_at,expires_at FROM %ssessions WHERE owner=$1 AND id=$2 AND expires_at > now()`, s.prefix), owner, id).Scan(&out.Owner, &out.ID, &out.CreatedAt, &out.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Session{}, ErrNotFound
	}
	return out, err
}

func (s *PostgresStore) Append(ctx context.Context, owner, sessionID, eventID, eventType string, payload json.RawMessage) (Event, error) {
	if owner == "" || sessionID == "" || eventID == "" || len(eventID) > 256 || eventType == "" || len(eventType) > 64 || len(payload) > 1<<20 || len(payload) > 0 && !json.Valid(payload) {
		return Event{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Event{}, err
	}
	defer tx.Rollback()
	var next int64
	err = tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT next_cursor FROM %ssessions WHERE owner=$1 AND id=$2 AND expires_at > now() FOR UPDATE`, s.prefix), owner, sessionID).Scan(&next)
	if errors.Is(err, sql.ErrNoRows) {
		return Event{}, ErrNotFound
	}
	if err != nil {
		return Event{}, err
	}
	h := sha256.Sum256(payload)
	hash := hex.EncodeToString(h[:])
	var existing Event
	var oldHash string
	err = tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT session_id,event_id,cursor,event_type,payload,created_at,payload_hash FROM %sevents WHERE owner=$1 AND session_id=$2 AND event_id=$3`, s.prefix), owner, sessionID, eventID).Scan(&existing.SessionID, &existing.ID, &existing.Cursor, &existing.Type, &existing.Payload, &existing.CreatedAt, &oldHash)
	if err == nil {
		if oldHash != hash || existing.Type != eventType {
			return Event{}, ErrConflict
		}
		if err = tx.Commit(); err != nil {
			return Event{}, err
		}
		return existing, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Event{}, err
	}
	now := time.Now().UTC()
	_, err = tx.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %sevents(owner,session_id,cursor,event_id,event_type,payload,payload_hash,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, s.prefix), owner, sessionID, next, eventID, eventType, nullableJSON(payload), hash, now)
	if err != nil {
		return Event{}, err
	}
	if _, err = tx.ExecContext(ctx, fmt.Sprintf(`UPDATE %ssessions SET next_cursor=$3 WHERE owner=$1 AND id=$2`, s.prefix), owner, sessionID, next+1); err != nil {
		return Event{}, err
	}
	if err = tx.Commit(); err != nil {
		return Event{}, err
	}
	return Event{SessionID: sessionID, ID: eventID, Cursor: uint64(next), Type: eventType, Payload: append(json.RawMessage(nil), payload...), CreatedAt: now}, nil
}

func nullableJSON(b json.RawMessage) any {
	if len(b) == 0 {
		return nil
	}
	return []byte(b)
}

func (s *PostgresStore) ReadAfter(ctx context.Context, owner, sessionID string, after uint64, limit int) ([]Event, error) {
	if limit <= 0 || limit > 256 {
		limit = 64
	}
	if _, err := s.Get(ctx, owner, sessionID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`SELECT session_id,event_id,cursor,event_type,payload,created_at FROM %sevents WHERE owner=$1 AND session_id=$2 AND cursor>$3 ORDER BY cursor LIMIT $4`, s.prefix), owner, sessionID, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		var p []byte
		if err := rows.Scan(&e.SessionID, &e.ID, &e.Cursor, &e.Type, &p, &e.CreatedAt); err != nil {
			return nil, err
		}
		e.Payload = append(json.RawMessage(nil), p...)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *PostgresStore) Acknowledge(ctx context.Context, owner, sessionID, consumer string, cursor uint64) error {
	if owner == "" || sessionID == "" || consumer == "" || len(consumer) > 256 || cursor > 1<<63-1 {
		return ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var next int64
	err = tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT next_cursor FROM %ssessions WHERE owner=$1 AND id=$2 AND expires_at > now() FOR UPDATE`, s.prefix), owner, sessionID).Scan(&next)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	var current int64
	err = tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT cursor FROM %sacks WHERE owner=$1 AND session_id=$2 AND consumer=$3 FOR UPDATE`, s.prefix), owner, sessionID, consumer).Scan(&current)
	if errors.Is(err, sql.ErrNoRows) {
		current = 0
	} else if err != nil {
		return err
	}
	if int64(cursor) == current {
		return tx.Commit()
	}
	if int64(cursor) != current+1 || int64(cursor) >= next {
		return ErrSequence
	}
	_, err = tx.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %sacks(owner,session_id,consumer,cursor) VALUES($1,$2,$3,$4) ON CONFLICT(owner,session_id,consumer) DO UPDATE SET cursor=EXCLUDED.cursor`, s.prefix), owner, sessionID, consumer, cursor)
	if err != nil {
		return err
	}
	return tx.Commit()
}

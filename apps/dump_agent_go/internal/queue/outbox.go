package queue

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/cnesdata/dumpagent/internal/platform"
	"go.etcd.io/bbolt"
)

const bucketName = "outbox"
const rawIndexBucket = "raw_job_fence"
const rawTerminalBucket = "raw_terminal"
const rawStageBucket = "raw_audit_stage"

// Outbox wraps *bbolt.DB with FIFO semantics over a single bucket.
// Keys are 12 bytes: BigEndian(unix_ns)[8] || durable_seq[4]. Values are
// JSON-encoded Envelopes. Each Append commits its own transaction (fsync).
type Outbox struct {
	db      *bbolt.DB
	nowFunc func() time.Time
}

// Item pairs a bbolt key with its decoded Envelope.
type Item struct {
	Key      []byte
	Envelope Envelope
}

// Open creates parent dirs and opens the bbolt file. Bucket created
// if absent. File lock timeout 5s prevents indefinite hang on stale locks.
func Open(path string) (*Outbox, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("outbox: mkdir: %w", err)
	}
	if err := platform.RestrictStateTree(filepath.Dir(path)); err != nil {
		return nil, fmt.Errorf("outbox_restrict_dir=%w", err)
	}
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("outbox: open: %w", err)
	}
	if err := db.Update(func(tx *bbolt.Tx) error {
		names := []string{bucketName, rawIndexBucket, rawTerminalBucket, rawStageBucket}
		for _, name := range names {
			if _, err := tx.CreateBucketIfNotExists([]byte(name)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("outbox: bucket: %w", err)
	}
	return &Outbox{db: db, nowFunc: time.Now}, nil
}

// Append persists env. EnqueuedAt is filled if zero.
func (o *Outbox) Append(env Envelope) error {
	if env.EnqueuedAt.IsZero() {
		env.EnqueuedAt = o.nowFunc()
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("outbox: marshal: %w", err)
	}
	return o.db.Update(func(tx *bbolt.Tx) error {
		if env.Type == TypeRawManifest {
			return o.appendRaw(tx, env, payload)
		}
		_, err := persistEnvelope(tx.Bucket([]byte(bucketName)), env, payload)
		return err
	})
}

func (o *Outbox) appendRaw(tx *bbolt.Tx, env Envelope, payload []byte) error {
	if err := validateRawIdentity(env); err != nil {
		return err
	}
	index := tx.Bucket([]byte(rawIndexBucket))
	b := tx.Bucket([]byte(bucketName))
	identity := rawIdentity(env)
	if key := index.Get(identity); key != nil {
		var existing Envelope
		if err := json.Unmarshal(b.Get(key), &existing); err != nil {
			return fmt.Errorf("raw_envelope_index_invalid=%w", err)
		}
		if existing.SourceKey != env.SourceKey || existing.ManifestSHA256 != env.ManifestSHA256 ||
			existing.SpoolName != env.SpoolName || existing.UploadURL != env.UploadURL ||
			!bytes.Equal(existing.ManifestJSON, env.ManifestJSON) {
			return fmt.Errorf("raw_envelope_conflict=true job_id=%s fence=%d", env.JobID, env.FencingToken)
		}
		return nil
	}
	key, err := persistEnvelope(b, env, payload)
	if err != nil {
		return err
	}
	return index.Put(identity, key)
}

func validateRawIdentity(env Envelope) error {
	if env.JobID == "" || env.FencingToken == 0 || env.SourceKey.Source == "" ||
		env.SourceKey.Intent == "" || env.SourceKey.Competencia == "" ||
		len(env.ManifestJSON) == 0 || env.ManifestSHA256 == "" {
		return fmt.Errorf("raw_envelope_identity_incomplete=true")
	}
	return nil
}

func persistEnvelope(b *bbolt.Bucket, env Envelope, payload []byte) ([]byte, error) {
	for {
		key, err := makeKey(b, env.EnqueuedAt)
		if err != nil {
			return nil, err
		}
		if b.Get(key) == nil {
			return key, b.Put(key, payload)
		}
	}
}

func rawIdentity(env Envelope) []byte {
	return rawIdentityFor(env.JobID, env.FencingToken)
}

func rawIdentityFor(jobID string, fencingToken uint64) []byte {
	return binary.BigEndian.AppendUint64(append([]byte(jobID), 0), fencingToken)
}

// RawItem consulta um envelope raw pelo índice durável de job e fence.
func (o *Outbox) RawItem(jobID string, fencingToken uint64) (Item, bool, error) {
	var item Item
	var found bool
	err := o.db.View(func(tx *bbolt.Tx) error {
		key := tx.Bucket([]byte(rawIndexBucket)).Get(rawIdentityFor(jobID, fencingToken))
		if key == nil {
			return nil
		}
		payload := tx.Bucket([]byte(bucketName)).Get(key)
		if err := json.Unmarshal(payload, &item.Envelope); err != nil {
			return fmt.Errorf("raw_envelope_index_invalid=%w", err)
		}
		item.Key = append([]byte(nil), key...)
		found = true
		return nil
	})
	return item, found, err
}

// Peek returns up to n oldest items in FIFO order.
func (o *Outbox) Peek(n int) ([]Item, error) {
	items := make([]Item, 0, n)
	err := o.db.View(func(tx *bbolt.Tx) error {
		c := tx.Bucket([]byte(bucketName)).Cursor()
		for k, v := c.First(); k != nil && len(items) < n; k, v = c.Next() {
			var env Envelope
			if err := json.Unmarshal(v, &env); err != nil {
				continue
			}
			keyCopy := append([]byte(nil), k...)
			items = append(items, Item{Key: keyCopy, Envelope: env})
		}
		return nil
	})
	return items, err
}

// Delete removes the given keys atomically.
func (o *Outbox) Delete(keys ...[]byte) error {
	return o.db.Update(func(tx *bbolt.Tx) error {
		for _, k := range keys {
			if err := deleteEnvelope(tx, k); err != nil {
				return err
			}
		}
		return nil
	})
}

// RawTerminal consulta o recibo que autoriza a limpeza do spool.
func (o *Outbox) RawTerminal(key []byte) (bool, error) {
	var terminal bool
	err := o.db.View(func(tx *bbolt.Tx) error {
		terminal = tx.Bucket([]byte(rawTerminalBucket)).Get(key) != nil
		return nil
	})
	return terminal, err
}

// MarkRawTerminal persiste o recibo somente para um envelope raw existente.
func (o *Outbox) MarkRawTerminal(key []byte) error {
	return o.db.Update(func(tx *bbolt.Tx) error {
		var env Envelope
		if json.Unmarshal(tx.Bucket([]byte(bucketName)).Get(key), &env) != nil ||
			env.Type != TypeRawManifest {
			return fmt.Errorf("raw_terminal=envelope_missing")
		}
		return tx.Bucket([]byte(rawTerminalBucket)).Put(key, []byte{1})
	})
}

// UpdateRawStage lê e grava, na mesma transação, o estágio de auditoria do envelope.
func (o *Outbox) UpdateRawStage(key []byte, update func(uint8) uint8) error {
	return o.db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket([]byte(rawStageBucket))
		var current uint8
		if value := bucket.Get(key); len(value) == 1 {
			current = value[0]
		}
		if next := update(current); next != current {
			return bucket.Put(key, []byte{next})
		}
		return nil
	})
}

func deleteEnvelope(tx *bbolt.Tx, key []byte) error {
	b := tx.Bucket([]byte(bucketName))
	var env Envelope
	if json.Unmarshal(b.Get(key), &env) == nil && env.Type == TypeRawManifest {
		if err := tx.Bucket([]byte(rawIndexBucket)).Delete(rawIdentity(env)); err != nil {
			return err
		}
	}
	for _, name := range []string{rawTerminalBucket, rawStageBucket} {
		if err := tx.Bucket([]byte(name)).Delete(key); err != nil {
			return err
		}
	}
	return b.Delete(key)
}

// Close releases the bbolt file lock. Idempotent: second call returns nil.
func (o *Outbox) Close() error {
	if o.db == nil {
		return nil
	}
	err := o.db.Close()
	o.db = nil
	return err
}

func makeKey(b *bbolt.Bucket, t time.Time) ([]byte, error) {
	seq, err := b.NextSequence()
	if err != nil {
		return nil, err
	}
	if seq > uint64(^uint32(0)) {
		return nil, fmt.Errorf("outbox_sequence=overflow")
	}
	key := make([]byte, 12)
	// UnixNano is non-negative for any time >= 1970-01-01; safe to cast.
	binary.BigEndian.PutUint64(key[0:8], uint64(t.UnixNano())) //nolint:gosec // G115
	binary.BigEndian.PutUint32(key[8:12], uint32(seq))         //nolint:gosec // Bounds checked above.
	return key, nil
}

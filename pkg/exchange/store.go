package exchange

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var ErrCapacity = errors.New("fhx: exchange store capacity reached")

const (
	recordMetadataBytes = int64(256)
	chunkMetadataBytes  = int64(64)
)

type StoreLimits struct {
	MaxExchanges     int
	MaxBytes         int64 // estimated retained bytes, including record and chunk metadata
	MaxExchangeBytes int64 // estimated retained bytes for one exchange
	MaxChunkBytes    int
	MaxChunks        int // maximum accepted chunks per exchange
}

func (l StoreLimits) normalized() StoreLimits {
	if l.MaxExchanges <= 0 {
		l.MaxExchanges = 10000
	}
	if l.MaxBytes <= 0 {
		l.MaxBytes = 64 << 20
	}
	if l.MaxExchangeBytes <= 0 {
		l.MaxExchangeBytes = 8 << 20
	}
	if l.MaxChunkBytes <= 0 {
		l.MaxChunkBytes = 1 << 20
	}
	if l.MaxChunks <= 0 {
		l.MaxChunks = 65536
	}
	return l
}

type MemoryStore struct {
	mu      sync.RWMutex
	limits  StoreLimits
	records map[string]Record
	bytes   int64
	closed  bool
}

func NewMemoryStore(limits StoreLimits) *MemoryStore {
	return &MemoryStore{limits: limits.normalized(), records: make(map[string]Record)}
}
func (s *MemoryStore) Create(ctx context.Context, r Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.Validate(time.Now()); err != nil {
		return err
	}
	if recordBytes(r) > s.limits.MaxExchangeBytes {
		return ErrCapacity
	}
	if len(r.Chunks) > s.limits.MaxChunks {
		return ErrCapacity
	}
	for _, chunk := range r.Chunks {
		if len(chunk.Payload) > s.limits.MaxChunkBytes {
			return ErrTooLarge
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	if old, ok := s.records[r.ID]; ok {
		if old.Owner == r.Owner && old.RequestHash == r.RequestHash && old.Operation == r.Operation && old.Route == r.Route && EqualToken(old.ResumeTokenHash, r.ResumeTokenHash) {
			return nil
		}
		return ErrConflict
	}
	if len(s.records) >= s.limits.MaxExchanges {
		now := time.Now()
		for id, record := range s.records {
			if !now.Before(record.ExpiresAt) {
				s.bytes -= recordBytes(record)
				delete(s.records, id)
			}
		}
	}
	if len(s.records) >= s.limits.MaxExchanges {
		return ErrCapacity
	}
	if s.bytes+recordBytes(r) > s.limits.MaxBytes {
		return ErrCapacity
	}
	s.records[r.ID] = cloneRecord(r)
	s.bytes += recordBytes(r)
	return nil
}
func (s *MemoryStore) Get(ctx context.Context, id, owner string) (Record, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return Record{}, os.ErrClosed
	}
	r, ok := s.records[id]
	if !ok {
		return Record{}, ErrNotFound
	}
	if r.Owner != owner {
		return Record{}, ErrOwnerMismatch
	}
	if !time.Now().Before(r.ExpiresAt) {
		return Record{}, ErrExpired
	}
	return cloneRecord(r), nil
}
func (s *MemoryStore) Append(ctx context.Context, id, owner string, d Direction, seq uint64, p []byte) (Checkpoint, error) {
	return s.AppendBatch(ctx, id, owner, d, seq, [][]byte{p})
}

func (s *MemoryStore) AppendBatch(ctx context.Context, id, owner string, d Direction, first uint64, payloads [][]byte) (Checkpoint, error) {
	if err := ctx.Err(); err != nil {
		return Checkpoint{}, err
	}
	if d != Upload && d != Download {
		return Checkpoint{}, ErrMalformed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendBatchLocked(id, owner, d, first, payloads)
}

func (s *MemoryStore) appendBatchLocked(id, owner string, d Direction, first uint64, payloads [][]byte) (Checkpoint, error) {
	for _, p := range payloads {
		if len(p) > s.limits.MaxChunkBytes {
			return Checkpoint{}, ErrTooLarge
		}
	}
	if s.closed {
		return Checkpoint{}, os.ErrClosed
	}
	r, ok := s.records[id]
	if !ok {
		return Checkpoint{}, ErrNotFound
	}
	if r.Owner != owner {
		return Checkpoint{}, ErrOwnerMismatch
	}
	if !time.Now().Before(r.ExpiresAt) {
		return Checkpoint{}, ErrExpired
	}
	now := time.Now()
	for otherID, other := range s.records {
		if otherID != id && !now.Before(other.ExpiresAt) {
			s.bytes -= recordBytes(other)
			delete(s.records, otherID)
		}
	}
	cp := r.Upload
	if d == Download {
		cp = r.Download
	}
	if first > cp.Next {
		return cp, ErrSequenceGap
	}
	added := int64(0)
	for i, p := range payloads {
		seq := first + uint64(i)
		digest := PayloadDigest(p)
		if seq < cp.Next {
			found := false
			for _, old := range r.Chunks {
				if old.Direction == d && old.Sequence == seq {
					found = true
					if old.Digest != digest {
						return cp, ErrConflict
					}
					break
				}
			}
			if !found {
				return cp, ErrResumeUnavailable
			}
			continue
		}
		if seq > cp.Next {
			return cp, ErrSequenceGap
		}
		if r.Complete && d == Download {
			return cp, ErrConflict
		}
		if d == Upload && r.UploadEnded {
			return cp, ErrConflict
		}
		if cp.Next >= math.MaxInt64 {
			return cp, ErrCapacity
		}
		chunkBytes := int64(len(p)) + chunkMetadataBytes
		if recordBytes(r)+chunkBytes > s.limits.MaxExchangeBytes || s.bytes+added+chunkBytes > s.limits.MaxBytes {
			return cp, ErrCapacity
		}
		if len(r.Chunks) >= s.limits.MaxChunks {
			return cp, ErrCapacity
		}
		r.Chunks = append(r.Chunks, Chunk{Direction: d, Sequence: seq, Digest: digest, Payload: append([]byte(nil), p...)})
		cp.Next++
		added += chunkBytes
	}
	if d == Upload {
		r.Upload = cp
	} else {
		r.Download = cp
	}
	s.records[id] = r
	s.bytes += added
	return cp, nil
}

// CommitDownload atomically appends the complete response and marks the
// exchange terminal so a reconnect cannot invoke the handler again after the
// result snapshot has been stored.
func (s *MemoryStore) CommitDownload(ctx context.Context, id, owner string, first uint64, payloads [][]byte) (Checkpoint, error) {
	if err := ctx.Err(); err != nil {
		return Checkpoint{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Checkpoint{}, os.ErrClosed
	}
	r, ok := s.records[id]
	if !ok {
		return Checkpoint{}, ErrNotFound
	}
	if r.Owner != owner {
		return Checkpoint{}, ErrOwnerMismatch
	}
	if !time.Now().Before(r.ExpiresAt) {
		return Checkpoint{}, ErrExpired
	}
	if !r.UploadEnded {
		return r.Download, ErrConflict
	}
	cp, err := s.appendBatchLocked(id, owner, Download, first, payloads)
	if err != nil {
		return cp, err
	}
	r = s.records[id]
	r.Complete = true
	s.records[id] = r
	return cp, nil
}
func (s *MemoryStore) Read(ctx context.Context, id, owner string, d Direction, after uint64, limit int) ([]Chunk, Checkpoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, Checkpoint{}, err
	}
	if d != Upload && d != Download {
		return nil, Checkpoint{}, ErrMalformed
	}
	r, err := s.Get(ctx, id, owner)
	if err != nil {
		return nil, Checkpoint{}, err
	}
	cp := r.Upload
	if d == Download {
		cp = r.Download
	}
	out := make([]Chunk, 0)
	for _, c := range r.Chunks {
		if c.Direction == d && c.Sequence > after {
			out = append(out, cloneChunk(c))
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, cp, nil
}
func (s *MemoryStore) EndUpload(ctx context.Context, id, owner string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	r, ok := s.records[id]
	if !ok {
		return ErrNotFound
	}
	if r.Owner != owner {
		return ErrOwnerMismatch
	}
	if !time.Now().Before(r.ExpiresAt) {
		return ErrExpired
	}
	r.UploadEnded = true
	s.records[id] = r
	return nil
}
func (s *MemoryStore) Delete(ctx context.Context, id, owner string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	r, ok := s.records[id]
	if !ok {
		return ErrNotFound
	}
	if r.Owner != owner {
		return ErrOwnerMismatch
	}
	s.bytes -= recordBytes(r)
	delete(s.records, id)
	return nil
}
func (s *MemoryStore) PurgeExpired(ctx context.Context, now time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, os.ErrClosed
	}
	n := 0
	for id, r := range s.records {
		if !now.Before(r.ExpiresAt) {
			s.bytes -= recordBytes(r)
			delete(s.records, id)
			n++
		}
	}
	return n, nil
}
func (s *MemoryStore) Close() error { s.mu.Lock(); s.closed = true; s.mu.Unlock(); return nil }

// FileStore persists each exchange as a private, atomically replaced snapshot.
// It is suitable for a single process/node; shared deployments should provide a
// Store implementation with cross-process coordination.
type FileStore struct {
	mu     sync.Mutex
	dir    string
	memory *MemoryStore
	closed bool
}

func (f *FileStore) maxSnapshotBytes() int64 {
	limits := f.memory.limits
	maxInt := int64(^uint64(0) >> 1)
	base := limits.MaxExchangeBytes
	chunks := int64(limits.MaxChunks)
	if base > (maxInt-(1<<20))/2 {
		return maxInt
	}
	base = base*2 + (1 << 20)
	if chunks > (maxInt-base)/256 {
		return maxInt
	}
	return base + chunks*256
}

func (f *FileStore) readSnapshot(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	limit := f.maxSnapshotBytes()
	if !info.Mode().IsRegular() || info.Size() < 0 || info.Size() > limit {
		return nil, ErrTooLarge
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() < 0 || info.Size() > limit {
		return nil, ErrTooLarge
	}
	var reader io.Reader = file
	if limit < int64(^uint64(0)>>1) {
		reader = io.LimitReader(file, limit+1)
	}
	b, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, ErrTooLarge
	}
	return b, nil
}

func OpenFileStore(dir string, limits StoreLimits) (*FileStore, error) {
	if dir == "" {
		return nil, errors.New("fhx: file store directory required")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, errors.New("fhx: file store path must be a real directory")
	}
	if err := os.Chmod(dir, 0700); err != nil {
		return nil, err
	}
	qdir := filepath.Join(dir, "quarantine")
	if err := os.MkdirAll(qdir, 0700); err != nil {
		return nil, err
	}
	qinfo, err := os.Lstat(qdir)
	if err != nil {
		return nil, err
	}
	if qinfo.Mode()&os.ModeSymlink != 0 || !qinfo.IsDir() {
		return nil, errors.New("fhx: quarantine path must be a real directory")
	}
	if err = os.Chmod(qdir, 0700); err != nil {
		return nil, err
	}
	f := &FileStore{dir: dir, memory: NewMemoryStore(limits)}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".fhx") {
			continue
		}
		path := filepath.Join(dir, e.Name())
		if e.Type()&os.ModeSymlink != 0 {
			_ = os.Rename(path, filepath.Join(qdir, e.Name()+".bad"))
			continue
		}
		b, er := f.readSnapshot(path)
		var r Record
		if er == nil {
			er = json.Unmarshal(b, &r)
		}
		if er == nil && e.Name() != r.ID+".fhx" {
			er = ErrMalformed
		}
		if er == nil {
			er = f.memory.Create(context.Background(), r)
		}
		if errors.Is(er, ErrExpired) {
			_ = os.Remove(path)
			continue
		}
		if er != nil {
			_ = os.Rename(path, filepath.Join(qdir, e.Name()+".bad"))
		}
	}
	return f, nil
}

// persist reports committed=true once the snapshot rename has succeeded. A
// later directory-sync error means durability is uncertain, but the visible
// snapshot has changed and in-memory state must stay aligned with it.
func (f *FileStore) persist(r Record) (committed bool, err error) {
	b, err := json.Marshal(r)
	if err != nil {
		return false, err
	}
	tmp, err := os.CreateTemp(f.dir, ".fhx-*.tmp")
	if err != nil {
		return false, err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if err = tmp.Chmod(0600); err == nil {
		_, err = tmp.Write(b)
	}
	if err == nil {
		err = tmp.Sync()
	}
	closeErr := tmp.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return false, err
	}
	dst := filepath.Join(f.dir, r.ID+".fhx")
	if err = os.Rename(name, dst); err != nil {
		return false, err
	}
	committed = true
	d, err := os.Open(f.dir)
	if err == nil {
		err = d.Sync()
		_ = d.Close()
	}
	return committed, err
}
func (f *FileStore) Create(ctx context.Context, r Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return os.ErrClosed
	}
	if _, err := f.memory.Get(ctx, r.ID, r.Owner); err == nil {
		return f.memory.Create(ctx, r)
	} else if !errors.Is(err, ErrNotFound) {
		return err
	}
	if err := f.memory.Create(ctx, r); err != nil {
		return err
	}
	got, err := f.memory.Get(ctx, r.ID, r.Owner)
	if err != nil {
		return err
	}
	committed, persistErr := f.persist(got)
	if persistErr != nil {
		if committed {
			return persistErr
		}
		_ = f.memory.Delete(context.Background(), r.ID, r.Owner)
		return persistErr
	}
	return nil
}
func (f *FileStore) Get(ctx context.Context, id, owner string) (Record, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return Record{}, os.ErrClosed
	}
	return f.memory.Get(ctx, id, owner)
}
func (f *FileStore) Append(ctx context.Context, id, owner string, d Direction, seq uint64, p []byte) (Checkpoint, error) {
	return f.AppendBatch(ctx, id, owner, d, seq, [][]byte{p})
}
func (f *FileStore) AppendBatch(ctx context.Context, id, owner string, d Direction, seq uint64, payloads [][]byte) (Checkpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return Checkpoint{}, os.ErrClosed
	}
	old, err := f.memory.Get(ctx, id, owner)
	if err != nil {
		return Checkpoint{}, err
	}
	cp, err := f.memory.AppendBatch(ctx, id, owner, d, seq, payloads)
	if err != nil {
		return cp, err
	}
	r, err := f.memory.Get(ctx, id, owner)
	committed := false
	if err == nil {
		committed, err = f.persist(r)
	}
	if err != nil {
		if !committed {
			_ = f.memory.Delete(context.Background(), id, owner)
			_ = f.memory.Create(context.Background(), old)
		}
	}
	return cp, err
}
func (f *FileStore) CommitDownload(ctx context.Context, id, owner string, first uint64, payloads [][]byte) (Checkpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return Checkpoint{}, os.ErrClosed
	}
	old, err := f.memory.Get(ctx, id, owner)
	if err != nil {
		return Checkpoint{}, err
	}
	cp, err := f.memory.CommitDownload(ctx, id, owner, first, payloads)
	if err != nil {
		return cp, err
	}
	r, err := f.memory.Get(ctx, id, owner)
	committed := false
	if err == nil {
		committed, err = f.persist(r)
	}
	if err != nil && !committed {
		_ = f.memory.Delete(context.Background(), id, owner)
		_ = f.memory.Create(context.Background(), old)
	}
	return cp, err
}
func (f *FileStore) Read(ctx context.Context, id, owner string, d Direction, after uint64, limit int) ([]Chunk, Checkpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, Checkpoint{}, os.ErrClosed
	}
	return f.memory.Read(ctx, id, owner, d, after, limit)
}
func (f *FileStore) EndUpload(ctx context.Context, id, owner string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return os.ErrClosed
	}
	old, err := f.memory.Get(ctx, id, owner)
	if err != nil {
		return err
	}
	if err := f.memory.EndUpload(ctx, id, owner); err != nil {
		return err
	}
	r, err := f.memory.Get(ctx, id, owner)
	committed := false
	if err == nil {
		committed, err = f.persist(r)
	}
	if err != nil {
		if !committed {
			_ = f.memory.Delete(context.Background(), id, owner)
			_ = f.memory.Create(context.Background(), old)
		}
	}
	return err
}
func (f *FileStore) Delete(ctx context.Context, id, owner string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return os.ErrClosed
	}
	if _, err := f.memory.Get(ctx, id, owner); err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(f.dir, id+".fhx")); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := f.memory.Delete(context.Background(), id, owner); err != nil {
		return err
	}
	d, err := os.Open(f.dir)
	if err == nil {
		err = d.Sync()
		_ = d.Close()
	}
	if err != nil {
		return err
	}
	return nil
}
func (f *FileStore) PurgeExpired(ctx context.Context, now time.Time) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	entries, err := os.ReadDir(f.dir)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".fhx") {
			continue
		}
		if e.Type()&os.ModeSymlink != 0 {
			continue
		}
		path := filepath.Join(f.dir, e.Name())
		b, readErr := f.readSnapshot(path)
		var r Record
		if readErr == nil {
			readErr = json.Unmarshal(b, &r)
		}
		if readErr != nil || now.Before(r.ExpiresAt) {
			continue
		}
		if err = os.Remove(path); err != nil && !os.IsNotExist(err) {
			return n, err
		}
		if err = f.memory.Delete(context.Background(), r.ID, r.Owner); err != nil && !errors.Is(err, ErrNotFound) {
			return n, err
		}
		n++
	}
	if n > 0 {
		d, openErr := os.Open(f.dir)
		if openErr != nil {
			return n, openErr
		}
		err = d.Sync()
		_ = d.Close()
		if err != nil {
			return n, err
		}
	}
	return n, nil
}
func (f *FileStore) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return f.memory.Close()
}

func cloneRecord(r Record) Record {
	r.Chunks = append([]Chunk(nil), r.Chunks...)
	for i := range r.Chunks {
		r.Chunks[i] = cloneChunk(r.Chunks[i])
	}
	return r
}
func cloneChunk(c Chunk) Chunk { c.Payload = append([]byte(nil), c.Payload...); return c }
func recordPayloadBytes(r Record) int64 {
	var n int64
	for _, c := range r.Chunks {
		n += int64(len(c.Payload))
	}
	return n
}
func recordBytes(r Record) int64 {
	return recordMetadataBytes + int64(len(r.ID)+len(r.Owner)+len(r.Operation)+len(r.Route)+len(r.RequestHash)) + recordPayloadBytes(r) + int64(len(r.Chunks))*chunkMetadataBytes
}

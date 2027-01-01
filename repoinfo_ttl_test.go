package icechunk

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/solomonsealed/icechunk-go/internal/format"
	"github.com/solomonsealed/icechunk-go/storage"
)

// slowStorage is memory storage that can hold up the answer to a request for the
// repo info file, as a slow connection does, or lose it.
type slowStorage struct {
	*storage.Memory
	mu   sync.Mutex
	hold map[string]chan chan bool // by operation, the next one to hold up
	gets int
	lost error // what Put returns after it has stored the file, if set
	asks bool  // whether reads ask if an object has changed, as those of S3 do
}

// answer waits, if the next op is to be held up, until the test lets it go.
func (s *slowStorage) answer(op, key string) {
	if key != repoInfoPath {
		return
	}
	s.mu.Lock()
	if op == "Get" {
		s.gets++
	}
	held := s.hold[op]
	delete(s.hold, op)
	s.mu.Unlock()
	if held != nil {
		release := make(chan bool)
		held <- release
		<-release
	}
}

func (s *slowStorage) Get(ctx context.Context, key string, o *storage.GetOptions) ([]byte, error) {
	if !s.asks || o != nil {
		data, err := s.Memory.Get(ctx, key, o)
		s.answer("Get", key)
		return data, err
	}
	obj, err := storage.ReadIfChanged(ctx, s, key, nil, func(ctx context.Context, key string, _ *storage.GetOptions, last storage.Object) (storage.Object, error) {
		data, version, err := s.Memory.GetVersion(ctx, key)
		if err == nil && version == last.Version {
			data, err = nil, storage.ErrNotModified
		}
		s.answer("Get", key)
		return storage.Object{Data: data, Version: version}, err
	})
	return obj.Data, err
}

func (s *slowStorage) Put(ctx context.Context, key string, data []byte, o *storage.PutOptions) (string, error) {
	version, err := s.Memory.Put(ctx, key, data, o)
	s.answer("Put", key)
	if key == repoInfoPath && err == nil && s.lost != nil {
		return "", s.lost
	}
	return version, err
}

// during starts f and holds up the answer to its first op. The function it
// returns lets f go on, and waits for it.
func (s *slowStorage) during(t *testing.T, op string, f func() error) (finish func()) {
	t.Helper()
	held, done := make(chan chan bool), make(chan error)
	s.mu.Lock()
	s.hold = map[string]chan chan bool{op: held}
	s.mu.Unlock()
	go func() { done <- f() }()
	release := <-held
	return func() {
		t.Helper()
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func openSlow(t *testing.T, opts *Options) (*slowStorage, *Repository) {
	t.Helper()
	ctx := context.Background()
	st := &slowStorage{Memory: storage.NewMemory(nil)}
	if _, err := Create(ctx, st, nil); err != nil {
		t.Fatal(err)
	}
	r, err := Open(ctx, st, opts)
	if err != nil {
		t.Fatal(err)
	}
	return st, r
}

// Requests for the repo info file that overlap can end in another order than the
// store carried them out in. Whichever ends last, a lookup shows every change made
// through the handle, what an earlier lookup showed, and what there was when
// Refresh was called (#128). That holds for a storage whose store says that the
// file has not changed, too: a request that began earlier can end with that answer
// after the handle has seen a newer file (#133).
func TestRepoInfoTTLWithSlowRequests(t *testing.T) {
	for _, c := range []struct {
		name string
		ttl  time.Duration
		asks bool
	}{
		{"TTL", time.Hour, false},
		{"TTL, if changed", time.Hour, true},
		{"no TTL", 0, false},
		{"no TTL, if changed", 0, true},
	} {
		t.Run(c.name, func(t *testing.T) { testSlowRequests(t, c.ttl, c.asks) })
	}
}

func testSlowRequests(t *testing.T, ttl time.Duration, asks bool) {
	ctx := context.Background()
	requests := 1 // of three lookups, at most
	if ttl == 0 {
		requests = 3
	}
	branch := func(r *Repository, name string) func() error {
		return func() error { return r.CreateBranch(ctx, name, InitialSnapshotID) }
	}
	// Each creates the branch "new", through r or another handle, while another
	// request of r is under way.
	for name, run := range map[string]func(t *testing.T, st *slowStorage, r, other *Repository, read func() error){
		"a read that began before a write": func(t *testing.T, st *slowStorage, r, _ *Repository, read func() error) {
			finish := st.during(t, "Get", read)
			if err := branch(r, "new")(); err != nil {
				t.Fatal(err)
			}
			finish()
		},
		"a read that began before Refresh": func(t *testing.T, st *slowStorage, r, other *Repository, read func() error) {
			finish := st.during(t, "Get", read)
			if err := branch(other, "new")(); err != nil {
				t.Fatal(err)
			}
			r.Refresh()
			finish()
		},
		"a write that ended before a newer one": func(t *testing.T, st *slowStorage, r, _ *Repository, _ func() error) {
			finish := st.during(t, "Put", branch(r, "older"))
			if err := branch(r, "new")(); err != nil {
				t.Fatal(err)
			}
			finish()
		},
		"two reads, the older one answered first": func(t *testing.T, st *slowStorage, _, other *Repository, read func() error) {
			older := st.during(t, "Get", read)
			if err := branch(other, "new")(); err != nil {
				t.Fatal(err)
			}
			newer := st.during(t, "Get", read)
			older()
			newer()
		},
		"two reads, the older one answered last": func(t *testing.T, st *slowStorage, _, other *Repository, read func() error) {
			older := st.during(t, "Get", read)
			if err := branch(other, "new")(); err != nil {
				t.Fatal(err)
			}
			newer := st.during(t, "Get", read)
			newer()
			older()
		},
		"a write whose answer is lost": func(t *testing.T, st *slowStorage, r, _ *Repository, _ func() error) {
			st.lost = context.DeadlineExceeded
			if err := branch(r, "new")(); !errors.Is(err, st.lost) {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			st, r := openSlow(t, &Options{RepoInfoTTL: ttl})
			st.asks = asks
			other, err := Open(ctx, st.Memory, nil)
			if err != nil {
				t.Fatal(err)
			}
			read := func() error { // a lookup after the TTL
				r.mu.Lock()
				r.infoAt = time.Time{}
				r.mu.Unlock()
				_, err := r.LookupBranch(ctx, "main")
				return err
			}
			if err := read(); err != nil {
				t.Fatal(err)
			}
			run(t, st, r, other, read)
			st.gets = 0
			for range 3 {
				if _, err := r.LookupBranch(ctx, "new"); err != nil {
					t.Error(err)
				}
			}
			if st.gets > requests {
				t.Errorf("%d requests for three lookups, want at most %d", st.gets, requests)
			}
		})
	}
	t.Run("a write alone", func(t *testing.T) {
		st, r := openSlow(t, &Options{RepoInfoTTL: ttl})
		st.asks = asks
		if err := branch(r, "new")(); err != nil {
			t.Fatal(err)
		}
		st.gets = 0
		if _, err := r.LookupBranch(ctx, "new"); err != nil || ttl > 0 && st.gets > 0 {
			t.Errorf("after %d requests: %v", st.gets, err)
		}
	})
}

// A snapshot that is not in the kept repo info file may be newer than the file.
func TestRepoInfoTTLWithNewSnapshot(t *testing.T) {
	ctx := context.Background()
	for name, version := range map[string]func(SnapshotID) Version{
		"AtSnapshot": AtSnapshot,
		"AtRef":      func(id SnapshotID) Version { return AtRef(id.String()) },
	} {
		t.Run(name, func(t *testing.T) {
			st, r := openSlow(t, &Options{RepoInfoTTL: time.Hour})
			other, err := Open(ctx, st, nil)
			if err != nil {
				t.Fatal(err)
			}
			id, err := flagSession(t, other).Commit(ctx, "elsewhere", &CommitOptions{AllowEmpty: true})
			if err != nil {
				t.Fatal(err)
			}
			st.gets = 0
			for _, err := range r.Ancestry(ctx, version(id)) {
				if err != nil {
					t.Fatal(err)
				}
			}
			if st.gets != 1 {
				t.Errorf("%d requests for a snapshot that the kept file does not list, want 1", st.gets)
			}
		})
	}
}

// Sessions write with the config of the newest file that the handle has read,
// also without a TTL, and if Refresh was called while it was read.
func TestConfigWithSlowRequests(t *testing.T) {
	st, r := openSlow(t, nil)
	rewriteRepo(t, st.Memory, func(doc *repoDoc) {
		cfg := unsetFields(configFields)
		cfg["inline_chunk_threshold_bytes"] = uint64(0)
		var err error
		if doc.config, err = format.EncodeFlexBuffer(cfg); err != nil {
			t.Fatal(err)
		}
		doc.hasConfig = true
	})
	finish := st.during(t, "Get", func() error { _, err := r.WritableSession(context.Background(), "main"); return err })
	r.Refresh()
	finish()
	if n := r.inlineThreshold(); n != 0 {
		t.Errorf("chunks of up to %d bytes are stored inline, and the config allows none", n)
	}
}

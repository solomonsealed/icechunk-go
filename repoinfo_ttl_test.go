package icechunk

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/solomonsealed/icechunk-go/storage"
)

// slowStorage is memory storage that can hold up the answer to a request for the
// repo info file, as a slow connection does.
type slowStorage struct {
	*storage.Memory
	mu   sync.Mutex
	hold map[string]chan chan bool // by operation, the next one to hold up
	gets int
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
	data, err := s.Memory.Get(ctx, key, o)
	s.answer("Get", key)
	return data, err
}

func (s *slowStorage) Put(ctx context.Context, key string, data []byte, o *storage.PutOptions) (string, error) {
	version, err := s.Memory.Put(ctx, key, data, o)
	s.answer("Put", key)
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

// Requests for the repo info file that overlap can end in another order than they
// began. Whichever ends last, a lookup shows every change made through the handle,
// and what there was when Refresh was called (#128).
func TestRepoInfoTTLWithSlowRequests(t *testing.T) {
	ctx := context.Background()
	open := func(t *testing.T) (*slowStorage, *Repository) {
		st := &slowStorage{Memory: storage.NewMemory(nil)}
		if _, err := Create(ctx, st, nil); err != nil {
			t.Fatal(err)
		}
		r, err := Open(ctx, st, &Options{RepoInfoTTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		return st, r
	}
	branch := func(r *Repository, name string) func() error {
		return func() error { return r.CreateBranch(ctx, name, InitialSnapshotID) }
	}
	read := func(r *Repository) func() error {
		return func() error { r.Refresh(); _, err := r.LookupBranch(ctx, "main"); return err }
	}
	// Each creates the branch "new" while another request of r is under way.
	for name, run := range map[string]func(t *testing.T, st *slowStorage, r *Repository) error{
		"a read that began before a write": func(t *testing.T, st *slowStorage, r *Repository) error {
			finish := st.during(t, "Get", read(r))
			defer finish()
			return branch(r, "new")()
		},
		"a read that began before Refresh": func(t *testing.T, st *slowStorage, r *Repository) error {
			finish := st.during(t, "Get", read(r))
			defer finish()
			other, err := Open(ctx, st, nil)
			if err != nil {
				return err
			}
			defer r.Refresh()
			return branch(other, "new")()
		},
		"a write that ended before a newer one": func(t *testing.T, st *slowStorage, r *Repository) error {
			finish := st.during(t, "Put", branch(r, "older"))
			defer finish()
			return branch(r, "new")()
		},
	} {
		t.Run(name, func(t *testing.T) {
			st, r := open(t)
			if err := run(t, st, r); err != nil {
				t.Fatal(err)
			}
			st.gets = 0
			for range 3 {
				if _, err := r.LookupBranch(ctx, "new"); err != nil {
					t.Error(err)
				}
			}
			if st.gets > 1 {
				t.Errorf("%d requests within the TTL, want at most one", st.gets)
			}
		})
	}
	t.Run("a write alone", func(t *testing.T) {
		st, r := open(t)
		if err := branch(r, "new")(); err != nil {
			t.Fatal(err)
		}
		st.gets = 0
		if _, err := r.LookupBranch(ctx, "new"); err != nil || st.gets > 0 {
			t.Errorf("after %d requests: %v", st.gets, err)
		}
	})
}

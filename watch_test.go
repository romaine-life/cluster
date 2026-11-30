package cluster

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func item(name, revision, health, version string) string {
	return fmt.Sprintf(`{"metadata":{"name":%q,"resourceVersion":%q},"spec":{"source":{"repoURL":"https://forgejo.romaine.life/o/%s.git"}},`+
		`"status":{"sync":{"status":"Synced","revision":%q},"health":{"status":%q},"reconciledAt":%q,"summary":{"images":["forgejo.romaine.life/o/%s:v1.0.0"]}}}`,
		name, version, name, revision, health, version, name)
}

// apiServer is the cluster's API: each list answers with the apps, and each watch plays
// the next script of events, then stays open until the client leaves.
type apiServer struct {
	*httptest.Server
	lists   atomic.Int32
	auth    atomic.Value // the Authorization a request must carry
	mu      sync.Mutex
	apps    []string
	scripts [][]string
}

func newAPI(t *testing.T) *apiServer {
	s := &apiServer{}
	s.auth.Store("Bearer t1")
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != applications {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != s.auth.Load().(string) {
			http.Error(w, `{"reason":"Unauthorized"}`, http.StatusUnauthorized)
			return
		}
		if r.URL.Query().Get("watch") != "1" {
			s.lists.Add(1)
			s.mu.Lock()
			fmt.Fprintf(w, `{"metadata":{"resourceVersion":"10"},"items":[%s]}`, strings.Join(s.apps, ","))
			s.mu.Unlock()
			return
		}
		s.mu.Lock()
		var script []string
		if len(s.scripts) > 0 {
			script, s.scripts = s.scripts[0], s.scripts[1:]
		}
		s.mu.Unlock()
		for _, line := range script {
			fmt.Fprintln(w, line)
		}
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(s.Close)
	APIURL = s.URL
	return s
}

type seen struct {
	mu      sync.Mutex
	listed  int
	changed []string
	ch      chan struct{}
}

func (s *seen) note(f func()) {
	s.mu.Lock()
	f()
	s.mu.Unlock()
	select {
	case s.ch <- struct{}{}:
	default:
	}
}

// until waits for what the watch reports to satisfy ok.
func (s *seen) until(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		s.mu.Lock()
		done := ok()
		s.mu.Unlock()
		if done {
			return
		}
		select {
		case <-s.ch:
		case <-deadline:
			t.Fatalf("listed %d, changed %q", s.listed, s.changed)
		}
	}
}

func start(t *testing.T, wanted *atomic.Bool) (*Watch, *seen) {
	s := &seen{ch: make(chan struct{}, 1)}
	w := NewWatch(func(context.Context) (string, error) { return "t1", nil }, wanted.Load,
		func() { s.note(func() { s.listed++ }) },
		func(a App) { s.note(func() { s.changed = append(s.changed, a.Name+" "+a.Health) }) })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return w, s
}

func TestNothingIsReadUntilSomethingWantsTheCluster(t *testing.T) {
	api := newAPI(t)
	api.apps = []string{item("web", "c1", "Healthy", "5")}
	var wanted atomic.Bool
	w, s := start(t, &wanted)
	w.Wake()
	if _, err := w.Apps(); err != ErrNotRead || api.lists.Load() != 0 {
		t.Fatalf("%v, %d lists", err, api.lists.Load())
	}
	wanted.Store(true)
	w.Wake()
	s.until(t, func() bool { return s.listed == 1 })
	apps, err := w.Apps()
	if err != nil || len(apps) != 1 || apps[0].Name != "web" || apps[0].Revision("o/web") != "c1" || apps[0].Tag("forgejo.romaine.life/o/web") != "v1.0.0" {
		t.Fatalf("%+v %v", apps, err)
	}
}

// Argo CD rewrites an app on every refresh; only a change a delivery reads is passed on.
func TestOnlyAChangeADeliveryReadsIsPassedOn(t *testing.T) {
	api := newAPI(t)
	api.apps = []string{item("web", "c1", "Healthy", "5")}
	api.scripts = [][]string{{
		`{"type":"MODIFIED","object":` + item("web", "c1", "Healthy", "6") + `}`,
		`{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"7"}}}`,
		`{"type":"MODIFIED","object":` + item("web", "c2", "Progressing", "8") + `}`,
		`{"type":"ADDED","object":` + item("api", "c1", "Healthy", "9") + `}`,
	}}
	var wanted atomic.Bool
	wanted.Store(true)
	w, s := start(t, &wanted)
	s.until(t, func() bool { return len(s.changed) == 2 })
	if strings.Join(s.changed, "|") != "web Progressing|api Healthy" {
		t.Fatalf("%q", s.changed)
	}
	apps, _ := w.Apps()
	if len(apps) != 2 || apps[1].Revision("o/web") != "c2" {
		t.Fatalf("%+v", apps)
	}
}

// A watch whose version expired lists again, which is a look at everything.
func TestAnExpiredWatchListsAgain(t *testing.T) {
	api := newAPI(t)
	api.apps = []string{item("web", "c1", "Healthy", "5")}
	api.scripts = [][]string{{`{"type":"ERROR","object":{"kind":"Status","code":410,"message":"too old resource version"}}`}}
	var wanted atomic.Bool
	wanted.Store(true)
	_, s := start(t, &wanted)
	s.until(t, func() bool { return s.listed == 2 })
}

// A cluster that turns the PC away is why there is nothing to read, said to the delivery.
func TestARefusedSignInIsWhyNothingIsRead(t *testing.T) {
	api := newAPI(t)
	api.auth.Store("Bearer other")
	w := NewWatch(func(context.Context) (string, error) { return "t1", nil }, func() bool { return true }, func() {}, func(App) {})
	err := w.session(context.Background())
	w.forget(err)
	if _, err := w.Apps(); err == nil || !strings.Contains(err.Error(), "can't read the cluster's Argo CD apps: the cluster answered 401") {
		t.Fatal(err)
	}
}

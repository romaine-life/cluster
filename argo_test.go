package cluster

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// argoItem is an app on AKS, synced from the GitHub copy of a Forgejo repo.
func argoItem(name, revision, health, version string) string {
	return fmt.Sprintf(`{"metadata":{"name":%q,"resourceVersion":%q},"spec":{"source":{"repoURL":"https://github.com/o/%s.git"}},`+
		`"status":{"sync":{"status":"Synced","revision":%q},"health":{"status":%q},"summary":{"images":["romainecr.azurecr.io/%s:v0.1.67@sha256:ab"]}}}`,
		name, version, name, revision, health, name)
}

// Argo CD on AKS is read through its own API: a list, then its stream of changes, each
// framed as {"result": event}, as server-sent events' data or one per line (AGT-64).
func TestAKSIsReadThroughArgoCDsOwnAPI(t *testing.T) {
	var streams atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer m1" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case argoList:
			fmt.Fprintf(w, `{"metadata":{"resourceVersion":"10"},"items":[%s]}`, argoItem("auth", "c1", "Healthy", "10"))
			return
		case argoStream:
			if streams.Add(1) == 1 && r.URL.Query().Get("resourceVersion") == "10" {
				fmt.Fprintln(w, `data: {"result":{"type":"MODIFIED","application":`+argoItem("auth", "c2", "Progressing", "11")+`}}`)
				fmt.Fprintln(w)
				fmt.Fprintln(w, `{"result":{"type":"ADDED","application":`+argoItem("web", "c1", "Healthy", "12")+`}}`)
				w.(http.Flusher).Flush()
			}
			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(s.Close)
	AKSURL = s.URL
	seen := &seen{ch: make(chan struct{}, 1)}
	w := NewArgo(func(context.Context) (string, error) { return "m1", nil }, func() bool { return true },
		func() { seen.note(func() { seen.listed++ }) },
		func(a App) { seen.note(func() { seen.changed = append(seen.changed, a.Name+" "+a.Health) }) })
	if _, err := w.Apps(); err != ErrAKSNotRead {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	seen.until(t, func() bool { return len(seen.changed) == 2 })
	if strings.Join(seen.changed, "|") != "auth Progressing|web Healthy" {
		t.Fatalf("%q", seen.changed)
	}
	apps, err := w.Apps()
	if err != nil || len(apps) != 2 || !apps[0].From("o/auth") || apps[0].Revision("o/auth") != "c2" ||
		apps[0].Tag("romainecr.azurecr.io/auth") != "v0.1.67" {
		t.Fatalf("%+v %v", apps, err)
	}
}

// AKS turning the PC away says it is AKS that can't be read.
func TestARefusedAKSSaysSo(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no", http.StatusUnauthorized)
	}))
	t.Cleanup(s.Close)
	AKSURL = s.URL
	w := NewArgo(func(context.Context) (string, error) { return "m1", nil }, func() bool { return true }, func() {}, func(App) {})
	w.forget(w.session(context.Background()))
	if _, err := w.Apps(); err == nil || !strings.Contains(err.Error(), "can't read AKS's Argo CD apps: AKS answered 401") {
		t.Fatal(err)
	}
}

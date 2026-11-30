package cluster

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// APIURL is the cluster's API as a home PC reaches it: through the home Gateway, whose
// certificate it trusts (nelsong6/home-cluster, k8s/pc-access). A variable so tests can
// serve their own.
var APIURL = "https://cluster.home.romaine.life"

const applications = "/apis/argoproj.io/v1alpha1/namespaces/argocd/applications"

// AKSURL is Argo CD on AKS, whose API reads apps for the token auth.romaine.life signs for
// this PC (infra-bootstrap k8s/argocd/values.yaml). Apps there, auth's server among them,
// are none of the home cluster's (AGT-64). A variable so tests can serve their own.
var AKSURL = "https://argocd.romaine.life"

// Argo CD's own API: the list, and the stream of changes after it.
const (
	argoList   = "/api/v1/applications"
	argoStream = "/api/v1/stream/applications"
)

// watchFor is how long one watch asks to stay open. The Gateway ends a stream it has
// sent nothing on for 5 minutes, and the API sends a bookmark about once a minute.
const watchFor = 4 * time.Minute

// retryMost caps the pause between attempts to reach the cluster.
const retryMost = 30 * time.Second

// ErrNotRead is what Apps says before the first list since watching began.
var ErrNotRead = errors.New("strip-owner hasn't read the cluster's Argo CD apps yet")

// ErrAKSNotRead is ErrNotRead of Argo CD on AKS.
var ErrAKSNotRead = errors.New("strip-owner hasn't read AKS's Argo CD apps yet")

// Watch keeps the cluster's Applications as Argo CD reports them, by one list and then a
// watch, for as long as something wants them. Nothing is asked of the cluster otherwise.
type Watch struct {
	// Argo says the apps are read from Argo CD's own API at AKSURL, not from the home
	// cluster's Kubernetes API at APIURL.
	Argo bool
	// Token is the bearer token the cluster takes from this PC.
	Token func(ctx context.Context) (string, error)
	// Wanted says whether anything waits on the cluster; Run reads it after each watch
	// ends and when woken.
	Wanted func() bool
	// Listed is called after each list: every app is as the cluster says.
	Listed func()
	// Changed is called for an app whose state a delivery reads changed, or that came or
	// went.
	Changed func(App)
	HTTP    *http.Client

	wake chan struct{}
	mu   sync.Mutex
	apps map[string]App
	read bool
	err  error
}

// NewWatch is a Watch that has read nothing yet.
func NewWatch(token func(context.Context) (string, error), wanted func() bool, listed func(), changed func(App)) *Watch {
	return &Watch{Token: token, Wanted: wanted, Listed: listed, Changed: changed, HTTP: &http.Client{},
		wake: make(chan struct{}, 1), apps: map[string]App{}}
}

// Wake says something may now want the cluster.
func (w *Watch) Wake() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// NewArgo is a Watch of Argo CD's apps on AKS that has read nothing yet.
func NewArgo(token func(context.Context) (string, error), wanted func() bool, listed func(), changed func(App)) *Watch {
	w := NewWatch(token, wanted, listed, changed)
	w.Argo = true
	return w
}

// where names the cluster a Watch reads, for what it says.
func (w *Watch) where() string {
	if w.Argo {
		return "AKS"
	}
	return "the cluster"
}

// Apps is every Application as last read, or why there is none to give.
func (w *Watch) Apps() ([]App, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.read {
		if w.err != nil {
			return nil, fmt.Errorf("strip-owner can't read %s's Argo CD apps: %w", w.where(), w.err)
		}
		if w.Argo {
			return nil, ErrAKSNotRead
		}
		return nil, ErrNotRead
	}
	out := make([]App, 0, len(w.apps))
	for _, a := range w.apps {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Run lists and watches while something wants the cluster, until ctx ends.
func (w *Watch) Run(ctx context.Context) {
	pause := time.Second
	for ctx.Err() == nil {
		if !w.Wanted() {
			w.forget(nil)
			select {
			case <-ctx.Done():
				return
			case <-w.wake:
			}
			continue
		}
		started := time.Now()
		err := w.session(ctx)
		if ctx.Err() != nil {
			return
		}
		if err == nil || errors.Is(err, errExpired) {
			pause = time.Second
			continue
		}
		w.forget(err)
		if time.Since(started) > retryMost {
			pause = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
		pause = min(pause*2, retryMost)
	}
}

// forget drops what was read: the cluster may change unseen from here on.
func (w *Watch) forget(err error) {
	w.mu.Lock()
	w.read, w.err, w.apps = false, err, map[string]App{}
	w.mu.Unlock()
}

// errExpired is the API saying the version a watch resumes from is too old to resume.
var errExpired = errors.New("the watch's version expired")

// session lists, then watches from that list until nothing wants the cluster any more.
// nil means it ended because nothing does; an error that it must list again.
func (w *Watch) session(ctx context.Context) error {
	version, err := w.list(ctx)
	if err != nil {
		return err
	}
	w.Listed()
	for w.Wanted() {
		if version, err = w.watch(ctx, version); err != nil {
			return err
		}
	}
	return nil
}

func (w *Watch) get(ctx context.Context, query string) (*http.Response, error) {
	token, err := w.Token(ctx)
	if err != nil {
		return nil, err
	}
	url := APIURL + applications + query
	if w.Argo {
		url = AKSURL + query
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := w.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		resp.Body.Close()
		if resp.StatusCode == http.StatusGone {
			return nil, errExpired
		}
		return nil, fmt.Errorf("%s answered %s: %s", w.where(), resp.Status, strings.TrimSpace(string(body)))
	}
	return resp, nil
}

// list reads every Application, and says the version to watch from.
func (w *Watch) list(ctx context.Context) (string, error) {
	query := ""
	if w.Argo {
		query = argoList
	}
	resp, err := w.get(ctx, query)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var list struct {
		Metadata struct {
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
		Items []application `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		return "", fmt.Errorf("reading the cluster's apps: %w", err)
	}
	apps := map[string]App{}
	for _, item := range list.Items {
		apps[item.Metadata.Name] = item.app()
	}
	w.mu.Lock()
	w.apps, w.read, w.err = apps, true, nil
	w.mu.Unlock()
	return list.Metadata.ResourceVersion, nil
}

// watch follows changes from version until the API ends the watch, and says the version
// reached.
func (w *Watch) watch(ctx context.Context, version string) (string, error) {
	if w.Argo {
		return w.stream(ctx, version)
	}
	resp, err := w.get(ctx, fmt.Sprintf("?watch=1&allowWatchBookmarks=true&timeoutSeconds=%d&resourceVersion=%s", int(watchFor.Seconds()), version))
	if err != nil {
		return version, err
	}
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		var e struct {
			Type   string          `json:"type"`
			Object json.RawMessage `json:"object"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &e); err != nil {
			return version, fmt.Errorf("the cluster sent something unreadable: %w", err)
		}
		if e.Type == "ERROR" {
			var status struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			}
			json.Unmarshal(e.Object, &status)
			if status.Code == http.StatusGone {
				return version, errExpired
			}
			return version, fmt.Errorf("the cluster's watch failed: %s", status.Message)
		}
		var item application
		if err := json.Unmarshal(e.Object, &item); err != nil {
			return version, fmt.Errorf("the cluster sent an unreadable app: %w", err)
		}
		version = item.Metadata.ResourceVersion
		if e.Type == "BOOKMARK" {
			continue
		}
		w.apply(e.Type, item.app())
	}
	if err := scanner.Err(); err != nil {
		return version, err
	}
	return version, nil
}

// stream follows Argo CD's changes from version for watchFor, and says the version
// reached. Argo CD sends no bookmarks, so a stream is ended here after watchFor and started
// again from where it was. It frames each change as {"result": event}, as a server-sent
// event's data where it streams those (argo-cd server/application/application.proto, Watch).
func (w *Watch) stream(ctx context.Context, version string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, watchFor)
	defer cancel()
	resp, err := w.get(ctx, argoStream+"?resourceVersion="+version)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return version, nil
		}
		return version, err
	}
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(strings.TrimPrefix(scanner.Text(), "data:"))
		if line == "" || !strings.HasPrefix(line, "{") {
			continue
		}
		var e struct {
			Result *struct {
				Type        string      `json:"type"`
				Application application `json:"application"`
			} `json:"result"`
			Error *struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			return version, fmt.Errorf("AKS's Argo CD sent something unreadable: %w", err)
		}
		if e.Error != nil {
			return version, fmt.Errorf("AKS's Argo CD watch failed: %s", e.Error.Message)
		}
		if e.Result == nil {
			continue
		}
		if v := e.Result.Application.Metadata.ResourceVersion; v != "" {
			version = v
		}
		w.apply(e.Result.Type, e.Result.Application.app())
	}
	if err := scanner.Err(); err != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return version, err
	}
	return version, nil
}

// apply records one change, and passes it on when a delivery would read it differently.
func (w *Watch) apply(kind string, a App) {
	w.mu.Lock()
	before, had := w.apps[a.Name]
	if kind == "DELETED" {
		delete(w.apps, a.Name)
	} else {
		w.apps[a.Name] = a
	}
	w.mu.Unlock()
	if kind == "DELETED" || !had || !same(before, a) {
		w.Changed(a)
	}
}

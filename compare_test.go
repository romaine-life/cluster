// The Rust crate side by side with the Go (ATT-97): TestCompare runs generated answers of
// the cluster's API and of Argo CD's through a Watch's list and watch, and writes the cases
// and the Go's answers into CMP_DIR, for the Rust crate's compare test (rust/src/compare.rs)
// to run the same answers and compare. Skipped unless CMP_DIR is set; README.md says how to
// run it.

package cluster

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// cmpReply is one answer the server gives: a status and a body (hex), sent with its length
// and closed, or with a longer length than it has and closed, so it is cut short.
type cmpReply struct {
	Status int    `json:"status"`
	Body   string `json:"body"`
	Cut    bool   `json:"cut,omitempty"`
}

// cmpCase is one exchange: a list, then a watch from the version it gave.
type cmpCase struct {
	Argo     bool      `json:"argo,omitempty"`
	TokenErr string    `json:"token_err,omitempty"`
	Refused  bool      `json:"refused,omitempty"`
	List     cmpReply  `json:"list"`
	Watch    *cmpReply `json:"watch,omitempty"`
}

// cmpAnswer is what the Watch did: each call's version or error, each change passed on,
// what Apps gave at the end, and what the server was asked.
type cmpAnswer struct {
	List      string   `json:"list"`
	Watch     string   `json:"watch"`
	Listed    int      `json:"listed"`
	Changed   [][]any  `json:"changed"`
	Apps      [][]any  `json:"apps"`
	AppsErr   string   `json:"apps_err"`
	Requested []string `json:"requested"`
}

// cmpApp is an App as a list of its fields, the same in both languages.
func cmpApp(a App) []any {
	var sources []any
	for _, s := range a.Sources {
		sources = append(sources, s.Repo+"@"+s.Revision)
	}
	var images any
	if a.Images != nil {
		images = a.Images
	}
	return []any{a.Name, sources, a.Sync, a.Health, a.HealthMessage, a.Operation, a.OperationRevision, a.OperationMessage, a.Errors, images}
}

var cmpPort = regexp.MustCompile(`127\.0\.0\.1:[0-9]+`)

func cmpErr(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, errExpired):
		return "expired"
	}
	return cmpPort.ReplaceAllString(err.Error(), "ADDR")
}

// cmpServe answers the list and the watch of c on a local port, recording each request's
// target.
func cmpServe(t *testing.T, c cmpCase, requested *[]string) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				req, err := http.ReadRequest(bufio.NewReader(conn))
				if err != nil {
					return
				}
				*requested = append(*requested, req.URL.RequestURI())
				reply := c.List
				if strings.Contains(req.URL.RawQuery, "watch=1") || strings.Contains(req.URL.Path, "/stream/") {
					reply = *c.Watch
				}
				body, _ := hex.DecodeString(reply.Body)
				length := len(body)
				if reply.Cut {
					length += 10
				}
				fmt.Fprintf(conn, "HTTP/1.1 %d %s\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", reply.Status, http.StatusText(reply.Status), length)
				conn.Write(body)
			}()
		}
	}()
	if c.Refused {
		ln.Close()
	}
	return "http://" + ln.Addr().String()
}

func cmpRun(t *testing.T, c cmpCase) cmpAnswer {
	var a cmpAnswer
	a.Changed, a.Apps, a.Requested = [][]any{}, [][]any{}, []string{}
	url := cmpServe(t, c, &a.Requested)
	if c.Argo {
		AKSURL = url
	} else {
		APIURL = url
	}
	token := func(context.Context) (string, error) {
		if c.TokenErr != "" {
			return "", errors.New(c.TokenErr)
		}
		return "t1", nil
	}
	w := NewWatch(token, func() bool { return true }, func() { a.Listed++ }, func(app App) { a.Changed = append(a.Changed, cmpApp(app)) })
	w.Argo = c.Argo
	ctx := context.Background()
	version, err := w.list(ctx)
	a.List = cmpErr(err)
	if err == nil {
		a.List = "version " + version
		if c.Watch != nil {
			v, err := w.watch(ctx, version)
			a.Watch = "version " + v
			if err != nil {
				a.Watch = cmpErr(err)
			}
		}
	} else {
		w.forget(err)
	}
	apps, err := w.Apps()
	a.AppsErr = cmpErr(err)
	for _, app := range apps {
		a.Apps = append(a.Apps, cmpApp(app))
	}
	return a
}

// The generator: apps with each field present, missing, null or of the wrong type.

var cmpWords = []string{"web", "api", "auth", "x", "", "Web", "a b", `q\"uote`, "\\u00e9t\\u00e9", "\\ud800", "dégât"}

func cmpPick[T any](r *rand.Rand, xs []T) T { return xs[r.IntN(len(xs))] }

// cmpMessy makes a case's values of the wrong type now and then; a clean case has none.
var cmpMessy bool

func cmpStr(r *rand.Rand) string {
	if cmpMessy && r.IntN(12) == 0 {
		return cmpPick(r, []string{"null", "5", "true", "{}", "[]"})
	}
	return `"` + cmpPick(r, cmpWords) + `"`
}

func cmpStrs(r *rand.Rand, each func() string) string {
	switch r.IntN(8) {
	case 0:
		return "null"
	case 1:
		return "[]"
	case 2:
		if cmpMessy {
			return cmpStr(r)
		}
	}
	var xs []string
	for n := 1 + r.IntN(3); n > 0; n-- {
		xs = append(xs, each())
	}
	return "[" + strings.Join(xs, ",") + "]"
}

func cmpRepo(r *rand.Rand) string {
	return `"` + cmpPick(r, []string{
		"https://forgejo.romaine.life/o/web.git", "https://forgejo.romaine.life/o/api", "https://forgejo.romaine.life/o/api/",
		"https://forgejo.romaine.life/ordos/auth.git", "https://github.com/a/b/c", "https://example.com/o/web.git",
		"https://forgejo.romaine.life/web", "http://forgejo.romaine.life/o/web.git", "",
	}) + `"`
}

func cmpObj(r *rand.Rand, fields ...string) string {
	var kept []string
	for i := 0; i+1 < len(fields); i += 2 {
		if r.IntN(7) == 0 {
			continue
		}
		kept = append(kept, `"`+fields[i]+`":`+fields[i+1])
	}
	r.Shuffle(len(kept), func(i, j int) { kept[i], kept[j] = kept[j], kept[i] })
	if cmpMessy && r.IntN(25) == 0 {
		return cmpPick(r, []string{"null", "5", `"s"`, "[]"})
	}
	return "{" + strings.Join(kept, ",") + "}"
}

func cmpItem(r *rand.Rand, name string, version int) string {
	rev := func() string { return `"` + cmpPick(r, []string{"c1", "c2", "abc123", ""}) + `"` }
	var spec string
	switch r.IntN(4) {
	case 0:
		spec = cmpObj(r, "sources", cmpStrs(r, func() string { return cmpObj(r, "repoURL", cmpRepo(r)) }))
	case 1:
		spec = cmpObj(r, "source", cmpObj(r, "repoURL", cmpRepo(r)), "sources", cmpStrs(r, func() string { return cmpObj(r, "RepoURL", cmpRepo(r)) }))
	default:
		spec = cmpObj(r, "source", cmpObj(r, cmpPick(r, []string{"repoURL", "repourl", "REPOURL"}), cmpRepo(r)))
	}
	status := cmpObj(r,
		"sync", cmpObj(r, "status", `"`+cmpPick(r, []string{"Synced", "OutOfSync", "Unknown"})+`"`, "revision", rev(), "revisions", cmpStrs(r, rev)),
		"health", cmpObj(r, "status", `"`+cmpPick(r, []string{"Healthy", "Progressing", "Degraded"})+`"`, "message", cmpStr(r)),
		"operationState", cmpObj(r, "phase", `"`+cmpPick(r, []string{"Running", "Succeeded", "Failed"})+`"`, "message", cmpStr(r),
			"syncResult", cmpObj(r, "revision", rev(), "revisions", cmpStrs(r, rev))),
		"conditions", cmpStrs(r, func() string {
			return cmpObj(r, "type", `"`+cmpPick(r, []string{"ComparisonError", "SyncError", "Warning", "Error", "error"})+`"`, "message", cmpStr(r))
		}),
		"summary", cmpObj(r, "images", cmpStrs(r, func() string {
			return `"` + cmpPick(r, []string{"forgejo.romaine.life/o/web:v1", "romainecr.azurecr.io/auth:v0.1.67@sha256:ab", "x"}) + `"`
		})),
		"reconciledAt", fmt.Sprintf(`"%d"`, version))
	n := `"` + name + `"`
	if cmpMessy && r.IntN(30) == 0 {
		n = cmpStr(r)
	}
	return cmpObj(r, "metadata", cmpObj(r, "name", n, "resourceVersion", fmt.Sprintf(`"%d"`, version)), "spec", spec, "status", status)
}

var cmpNames = []string{"web", "api", "auth"}

// cmpBody wraps a body's text in a reply, sometimes as an error status, sometimes cut short.
func cmpBody(r *rand.Rand, body string) cmpReply {
	reply := cmpReply{Status: 200, Body: hex.EncodeToString([]byte(body))}
	switch r.IntN(25) {
	case 0:
		reply.Status = cmpPick(r, []int{401, 404, 410, 500, 503})
		reply.Body = hex.EncodeToString([]byte(cmpPick(r, []string{"", "  denied \n", `{"reason":"Unauthorized"}`, strings.Repeat("long ", 200)})))
	case 1:
		reply.Cut = true
	}
	return reply
}

func cmpList(r *rand.Rand) cmpReply {
	var items []string
	for i, name := range cmpNames {
		if r.IntN(4) != 0 {
			items = append(items, cmpItem(r, name, 5+i))
		}
	}
	body := cmpObj(r, "metadata", cmpObj(r, "resourceVersion", `"10"`), "items", "["+strings.Join(items, ",")+"]")
	switch r.IntN(20) {
	case 0:
		body = body[:r.IntN(len(body)+1)]
	case 1:
		body += cmpPick(r, []string{" junk", "\n{}", "  "})
	case 2:
		body = cmpPick(r, []string{"", " ", "nul", `{"items":{}}`, `{"items":[5]}`, `{"metadata":[]}`})
	}
	return cmpBody(r, body)
}

func cmpWatchBody(r *rand.Rand, argo bool) cmpReply {
	var lines []string
	for n := r.IntN(8); n > 0; n-- {
		version := 11 + r.IntN(30)
		kind := cmpPick(r, []string{"ADDED", "MODIFIED", "MODIFIED", "DELETED", "BOOKMARK", "ERROR", "Other"})
		obj := cmpItem(r, cmpPick(r, cmpNames), version)
		var line string
		if argo {
			event := cmpObj(r, "type", `"`+kind+`"`, "application", obj)
			switch r.IntN(10) {
			case 0:
				line = `{"error":` + cmpObj(r, "message", cmpStr(r)) + `}`
			case 1:
				line = `{"result":null}`
			default:
				line = `{"result":` + event + `}`
			}
			line = cmpPick(r, []string{"data: ", "data:", "", "  ", "data:  \t"}) + line + cmpPick(r, []string{"", " ", "\r"})
			if r.IntN(10) == 0 {
				line = cmpPick(r, []string{"", ":keepalive", "event: message", "data: [1]", "data:"})
			}
		} else {
			if kind == "BOOKMARK" {
				obj = fmt.Sprintf(`{"metadata":{"resourceVersion":"%d"}}`, version)
			}
			if kind == "ERROR" {
				obj = cmpObj(r, "kind", `"Status"`, "code", cmpPick(r, []string{"410", "500", `"410"`, "null"}), "message", cmpStr(r))
			}
			line = cmpObj(r, "type", `"`+kind+`"`, "object", obj)
			if r.IntN(15) == 0 {
				line = cmpPick(r, []string{"", "{", `{"type":"ADDED"}`, `{"type":"ADDED","object":null}`, `{"type":"ADDED","object":5}`, "[1]"})
			}
		}
		if r.IntN(30) == 0 {
			line = line[:r.IntN(len(line)+1)]
		}
		lines = append(lines, line)
	}
	body := strings.Join(lines, cmpPick(r, []string{"\n", "\r\n"}))
	if r.IntN(3) != 0 {
		body += "\n"
	}
	return cmpBody(r, body)
}

func cmpCases() []cmpCase {
	r := rand.New(rand.NewPCG(97, 52))
	var cases []cmpCase
	for i := range 600 {
		cmpMessy = i%3 == 0
		c := cmpCase{Argo: i%2 == 1, List: cmpList(r)}
		if r.IntN(10) != 0 {
			w := cmpWatchBody(r, c.Argo)
			c.Watch = &w
		}
		switch r.IntN(60) {
		case 0:
			c.TokenErr = "no token: the PC's key is gone"
		case 1:
			c.Refused = true
		}
		cases = append(cases, c)
	}
	// Lines past the scanner's limits: 4 MB for the cluster's watch, 16 MB for Argo CD's.
	for _, argo := range []bool{false, true} {
		limit := 4 << 20
		if argo {
			limit = 16 << 20
		}
		for _, size := range []int{limit - 2, limit - 1, limit} {
			prefix, suffix := `{"type":"ADDED","object":{"metadata":{"name":"big","resourceVersion":"12"},"x":"`, `"}}`
			if argo {
				prefix, suffix = `{"result":{"type":"ADDED","application":{"metadata":{"name":"big","resourceVersion":"12"},"x":"`, `"}}}`
			}
			// A line of size bytes, its line feed after it.
			line := prefix + strings.Repeat("p", size-len(prefix)-len(suffix)) + suffix
			w := cmpReply{Status: 200, Body: hex.EncodeToString([]byte(line + "\nnext\n"))}
			cases = append(cases, cmpCase{Argo: argo, List: cmpReply{Status: 200, Body: hex.EncodeToString([]byte(`{"metadata":{"resourceVersion":"10"},"items":[]}`))}, Watch: &w})
		}
	}
	return cases
}

func TestCompare(t *testing.T) {
	dir := os.Getenv("CMP_DIR")
	if dir == "" {
		t.Skip("CMP_DIR not set")
	}
	defer func(api, aks string) { APIURL, AKSURL = api, aks }(APIURL, AKSURL)
	cases := cmpCases()
	var answers []cmpAnswer
	for _, c := range cases {
		answers = append(answers, cmpRun(t, c))
	}
	write := func(name string, v any) {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("cases.json", cases)
	write("go.json", answers)
	t.Logf("%d exchanges written to %s", len(cases), dir)
}

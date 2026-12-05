// Package cluster reads the home cluster's Argo CD Applications, which say what the
// cluster runs from each repo, so a delivery can wait for the cluster to run a change
// (AGENT-234).
package cluster

import (
	"encoding/json"
	"slices"
	"strings"
)

// forgeHost is where the repos the cluster builds from live.
const forgeHost = "forgejo.romaine.life"

// App is what a delivery reads of one Argo CD Application.
type App struct {
	Name string
	// Sources are the repos it is built from ("owner/name"), each with the commit it last
	// synced from that repo.
	Sources []Source
	Sync    string // Synced, OutOfSync or Unknown
	Health  string // Healthy, Progressing, Degraded, Missing, Suspended or Unknown
	// HealthMessage says why, where Argo CD says.
	HealthMessage string
	// Operation is its last sync: its phase (Running, Succeeded, Failed, Error), the
	// commit it synced and what it said.
	Operation         string
	OperationRevision string
	OperationMessage  string
	// Errors are its error conditions' messages: a manifest that won't render, say.
	Errors []string
	Images []string
}

// Source is one repo an app is built from.
type Source struct {
	Repo     string
	Revision string
}

// Revision is the commit the app last synced from repo, "" when it isn't built from it.
func (a App) Revision(repo string) string {
	for _, s := range a.Sources {
		if s.Repo == repo {
			return s.Revision
		}
	}
	return ""
}

// From says whether the app is built from repo.
func (a App) From(repo string) bool {
	return slices.ContainsFunc(a.Sources, func(s Source) bool { return s.Repo == repo })
}

// Tag is the tag of the app's image named image ("host/owner/name"), "" when it runs none.
func (a App) Tag(image string) string {
	for _, ref := range a.Images {
		ref, _, _ = strings.Cut(ref, "@")
		if name, tag, ok := strings.Cut(ref, ":"); ok && name == image {
			return tag
		}
	}
	return ""
}

// same says whether two looks at an app tell a delivery the same thing.
func same(a, b App) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}

// application is the part of an Argo CD Application that App is read from.
type application struct {
	Metadata struct {
		Name            string `json:"name"`
		ResourceVersion string `json:"resourceVersion"`
	} `json:"metadata"`
	Spec struct {
		Source  *struct{ RepoURL string }  `json:"source"`
		Sources []struct{ RepoURL string } `json:"sources"`
	} `json:"spec"`
	Status struct {
		Sync struct {
			Status    string   `json:"status"`
			Revision  string   `json:"revision"`
			Revisions []string `json:"revisions"`
		} `json:"sync"`
		Health struct {
			Status  string `json:"status"`
			Message string `json:"message"`
		} `json:"health"`
		OperationState *struct {
			Phase      string `json:"phase"`
			Message    string `json:"message"`
			SyncResult *struct {
				Revision  string   `json:"revision"`
				Revisions []string `json:"revisions"`
			} `json:"syncResult"`
		} `json:"operationState"`
		Conditions []struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"conditions"`
		Summary struct {
			Images []string `json:"images"`
		} `json:"summary"`
	} `json:"status"`
}

func (r application) app() App {
	a := App{Name: r.Metadata.Name, Sync: r.Status.Sync.Status, Health: r.Status.Health.Status,
		HealthMessage: r.Status.Health.Message, Images: r.Status.Summary.Images}
	var urls []string
	revisions := r.Status.Sync.Revisions
	if r.Spec.Source != nil {
		urls = []string{r.Spec.Source.RepoURL}
		revisions = []string{r.Status.Sync.Revision}
	}
	for _, s := range r.Spec.Sources {
		urls = append(urls, s.RepoURL)
	}
	for i, u := range urls {
		repo, ok := forgeRepo(u)
		if !ok {
			continue
		}
		s := Source{Repo: repo}
		if i < len(revisions) {
			s.Revision = revisions[i]
		}
		a.Sources = append(a.Sources, s)
	}
	if op := r.Status.OperationState; op != nil {
		a.Operation, a.OperationMessage = op.Phase, op.Message
		if res := op.SyncResult; res != nil {
			a.OperationRevision = res.Revision
			if a.OperationRevision == "" && len(res.Revisions) > 0 {
				a.OperationRevision = res.Revisions[0]
			}
		}
	}
	for _, c := range r.Status.Conditions {
		if strings.HasSuffix(c.Type, "Error") {
			a.Errors = append(a.Errors, c.Message)
		}
	}
	return a
}

// forgeRepo is "owner/name" for a Forgejo repo URL, or for a GitHub one: an app on AKS
// syncs from the GitHub copy of the Forgejo repo of the same owner and name, whose commits
// are the same (infra-bootstrap's auth, from forgejo.romaine.life/ordos/auth, AGT-64).
func forgeRepo(u string) (string, bool) {
	rest, ok := strings.CutPrefix(u, "https://"+forgeHost+"/")
	if !ok {
		rest, ok = strings.CutPrefix(u, "https://github.com/")
	}
	if !ok {
		return "", false
	}
	rest = strings.TrimSuffix(strings.TrimSuffix(rest, "/"), ".git")
	if strings.Count(rest, "/") != 1 {
		return "", false
	}
	return rest, true
}

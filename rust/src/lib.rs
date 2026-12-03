//! The Go package `forgejo.romaine.life/romaine-life/cluster` in Rust, beside it in this
//! repository: reads the home cluster's Argo CD Applications, which say what the cluster
//! runs from each repo, so a delivery can wait for the cluster to run a change
//! (AGENT-234). [`Watch::new_argo`] reads them through Argo CD's own API on AKS;
//! [`Watch::new`] lists and watches them on the home cluster only while something wants
//! the cluster, and passes on only the changes a delivery reads.
//!
//! Each answer is read as Go's `encoding/json` reads it (gojson), so the same answers are
//! read and the same fail with the same words; calls go through netclient.

mod scan;
mod watch;

#[cfg(test)]
mod compare;
#[cfg(test)]
mod tests;

pub use watch::{AKS_URL, API_URL, AppsError, TokenError, Watch};

use gojson::go_struct;

/// Where the repos the cluster builds from live.
const FORGE_HOST: &str = "forgejo.romaine.life";

/// What a delivery reads of one Argo CD Application.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct App {
    pub name: String,
    /// The repos it is built from ("owner/name"), each with the commit it last synced from
    /// that repo.
    pub sources: Vec<Source>,
    /// Synced, OutOfSync or Unknown.
    pub sync: String,
    /// Healthy, Progressing, Degraded, Missing, Suspended or Unknown.
    pub health: String,
    /// Why, where Argo CD says.
    pub health_message: String,
    /// Its last sync: its phase (Running, Succeeded, Failed, Error), the commit it synced
    /// and what it said.
    pub operation: String,
    pub operation_revision: String,
    pub operation_message: String,
    /// Its error conditions' messages: a manifest that won't render, say.
    pub errors: Vec<String>,
    /// Its images, or none when Argo CD gave no list (Go's nil, which reads apart from an
    /// empty list when two looks at an app are compared).
    pub images: Option<Vec<String>>,
}

/// One repo an app is built from.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Source {
    pub repo: String,
    pub revision: String,
}

impl App {
    /// The commit the app last synced from `repo`, "" when it isn't built from it.
    pub fn revision(&self, repo: &str) -> &str {
        self.sources
            .iter()
            .find(|s| s.repo == repo)
            .map_or("", |s| s.revision.as_str())
    }

    /// Whether the app is built from `repo`.
    pub fn from(&self, repo: &str) -> bool {
        self.sources.iter().any(|s| s.repo == repo)
    }

    /// The tag of the app's image named `image` ("host/owner/name"), "" when it runs none.
    pub fn tag(&self, image: &str) -> &str {
        for r in self.images.iter().flatten() {
            let r = r.split_once('@').map_or(r.as_str(), |(r, _)| r);
            // Go cuts at the first colon.
            if let Some((name, tag)) = r.split_once(':')
                && name == image
            {
                return tag;
            }
        }
        ""
    }
}

/// Whether two looks at an app tell a delivery the same thing: Go compares their JSON,
/// which every field and a list's being given at all decide, as equality does here.
pub(crate) fn same(a: &App, b: &App) -> bool {
    a == b
}

// The part of an Argo CD Application that App is read from, with Go's names for each type
// as its decoder's errors give them.

go_struct! {
    pub(crate) struct Metadata as r#"struct { Name string "json:\"name\""; ResourceVersion string "json:\"resourceVersion\"" }"# {
        pub name: String = "name" as "string",
        pub resource_version: String = "resourceVersion" as "string",
    }
}

go_struct! {
    pub(crate) struct RepoUrl as "struct { RepoURL string }" {
        pub repo_url: String = "RepoURL" as "string",
    }
}

go_struct! {
    pub(crate) struct Spec as r#"struct { Source *struct { RepoURL string } "json:\"source\""; Sources []struct { RepoURL string } "json:\"sources\"" }"# {
        pub source: Option<RepoUrl> = "source" as "*struct { RepoURL string }",
        pub sources: Vec<RepoUrl> = "sources" as "[]struct { RepoURL string }",
    }
}

go_struct! {
    pub(crate) struct SyncStatus as r#"struct { Status string "json:\"status\""; Revision string "json:\"revision\""; Revisions []string "json:\"revisions\"" }"# {
        pub status: String = "status" as "string",
        pub revision: String = "revision" as "string",
        pub revisions: Vec<String> = "revisions" as "[]string",
    }
}

go_struct! {
    pub(crate) struct Health as r#"struct { Status string "json:\"status\""; Message string "json:\"message\"" }"# {
        pub status: String = "status" as "string",
        pub message: String = "message" as "string",
    }
}

go_struct! {
    pub(crate) struct SyncResult as r#"struct { Revision string "json:\"revision\""; Revisions []string "json:\"revisions\"" }"# {
        pub revision: String = "revision" as "string",
        pub revisions: Vec<String> = "revisions" as "[]string",
    }
}

go_struct! {
    pub(crate) struct OperationState as r#"struct { Phase string "json:\"phase\""; Message string "json:\"message\""; SyncResult *struct { Revision string "json:\"revision\""; Revisions []string "json:\"revisions\"" } "json:\"syncResult\"" }"# {
        pub phase: String = "phase" as "string",
        pub message: String = "message" as "string",
        pub sync_result: Option<SyncResult> = "syncResult" as r#"*struct { Revision string "json:\"revision\""; Revisions []string "json:\"revisions\"" }"#,
    }
}

go_struct! {
    pub(crate) struct Condition as r#"struct { Type string "json:\"type\""; Message string "json:\"message\"" }"# {
        pub r#type: String = "type" as "string",
        pub message: String = "message" as "string",
    }
}

go_struct! {
    pub(crate) struct Summary as r#"struct { Images []string "json:\"images\"" }"# {
        pub images: Option<Vec<String>> = "images" as "[]string",
    }
}

go_struct! {
    pub(crate) struct Status as r#"struct { Sync struct { Status string "json:\"status\""; Revision string "json:\"revision\""; Revisions []string "json:\"revisions\"" } "json:\"sync\""; Health struct { Status string "json:\"status\""; Message string "json:\"message\"" } "json:\"health\""; OperationState *struct { Phase string "json:\"phase\""; Message string "json:\"message\""; SyncResult *struct { Revision string "json:\"revision\""; Revisions []string "json:\"revisions\"" } "json:\"syncResult\"" } "json:\"operationState\""; Conditions []struct { Type string "json:\"type\""; Message string "json:\"message\"" } "json:\"conditions\""; Summary struct { Images []string "json:\"images\"" } "json:\"summary\"" }"# {
        pub sync: SyncStatus = "sync" as r#"struct { Status string "json:\"status\""; Revision string "json:\"revision\""; Revisions []string "json:\"revisions\"" }"#,
        pub health: Health = "health" as r#"struct { Status string "json:\"status\""; Message string "json:\"message\"" }"#,
        pub operation_state: Option<OperationState> = "operationState" as r#"*struct { Phase string "json:\"phase\""; Message string "json:\"message\""; SyncResult *struct { Revision string "json:\"revision\""; Revisions []string "json:\"revisions\"" } "json:\"syncResult\"" }"#,
        pub conditions: Vec<Condition> = "conditions" as r#"[]struct { Type string "json:\"type\""; Message string "json:\"message\"" }"#,
        pub summary: Summary = "summary" as r#"struct { Images []string "json:\"images\"" }"#,
    }
}

go_struct! {
    pub(crate) struct Application as "cluster.application" {
        pub metadata: Metadata = "metadata" as r#"struct { Name string "json:\"name\""; ResourceVersion string "json:\"resourceVersion\"" }"#,
        pub spec: Spec = "spec" as r#"struct { Source *struct { RepoURL string } "json:\"source\""; Sources []struct { RepoURL string } "json:\"sources\"" }"#,
        pub status: Status = "status" as r#"struct { Sync struct { Status string "json:\"status\""; Revision string "json:\"revision\""; Revisions []string "json:\"revisions\"" } "json:\"sync\""; Health struct { Status string "json:\"status\""; Message string "json:\"message\"" } "json:\"health\""; OperationState *struct { Phase string "json:\"phase\""; Message string "json:\"message\""; SyncResult *struct { Revision string "json:\"revision\""; Revisions []string "json:\"revisions\"" } "json:\"syncResult\"" } "json:\"operationState\""; Conditions []struct { Type string "json:\"type\""; Message string "json:\"message\"" } "json:\"conditions\""; Summary struct { Images []string "json:\"images\"" } "json:\"summary\"" }"#,
    }
}

impl Application {
    /// The App a delivery reads.
    pub(crate) fn app(&self) -> App {
        let s = &self.status;
        let mut a = App {
            name: self.metadata.name.clone(),
            sync: s.sync.status.clone(),
            health: s.health.status.clone(),
            health_message: s.health.message.clone(),
            images: s.summary.images.clone(),
            ..App::default()
        };
        let mut urls = Vec::new();
        let mut revisions = &s.sync.revisions;
        let single;
        if let Some(source) = &self.spec.source {
            urls.push(source.repo_url.as_str());
            single = vec![s.sync.revision.clone()];
            revisions = &single;
        }
        urls.extend(self.spec.sources.iter().map(|s| s.repo_url.as_str()));
        for (i, u) in urls.iter().enumerate() {
            let Some(repo) = forge_repo(u) else { continue };
            a.sources.push(Source {
                repo,
                revision: revisions.get(i).cloned().unwrap_or_default(),
            });
        }
        if let Some(op) = &s.operation_state {
            a.operation = op.phase.clone();
            a.operation_message = op.message.clone();
            if let Some(res) = &op.sync_result {
                a.operation_revision = res.revision.clone();
                if a.operation_revision.is_empty()
                    && let Some(first) = res.revisions.first()
                {
                    a.operation_revision = first.clone();
                }
            }
        }
        for c in &s.conditions {
            if c.r#type.ends_with("Error") {
                a.errors.push(c.message.clone());
            }
        }
        a
    }
}

/// "owner/name" for a Forgejo repo URL, or for a GitHub one: an app on AKS syncs from the
/// GitHub copy of the Forgejo repo of the same owner and name, whose commits are the same
/// (infra-bootstrap's auth, from github.com/romaine-life/auth, AGT-64).
pub(crate) fn forge_repo(u: &str) -> Option<String> {
    let rest = u
        .strip_prefix(&format!("https://{FORGE_HOST}/"))
        .or_else(|| u.strip_prefix("https://github.com/"))?;
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    let rest = rest.strip_suffix(".git").unwrap_or(rest);
    if rest.matches('/').count() != 1 {
        return None;
    }
    Some(rest.to_string())
}

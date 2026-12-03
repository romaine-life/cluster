//! The watch: one list and then a watch of the cluster's Applications, for as long as
//! something wants them, as the Go package's `Watch` does.

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use gojson::{RawMessage, go_struct};
use netclient::{Cancel, Ended, Request};

use crate::scan::{Lines, trim_space};
use crate::{App, Application, same};

/// The cluster's API as a home PC reaches it: through the home Gateway, whose certificate it
/// trusts (nelsong6/home-cluster, k8s/pc-access). [`Watch::with_url`] serves tests their own.
pub const API_URL: &str = "https://cluster.home.romaine.life";

const APPLICATIONS: &str = "/apis/argoproj.io/v1alpha1/namespaces/argocd/applications";

/// Argo CD on AKS, whose API reads apps for the token auth.romaine.life signs for this PC
/// (infra-bootstrap k8s/argocd/values.yaml). Apps there, auth's server among them, are none
/// of the home cluster's (AGT-64).
pub const AKS_URL: &str = "https://argocd.romaine.life";

/// Argo CD's own API: the list, and the stream of changes after it.
const ARGO_LIST: &str = "/api/v1/applications";
const ARGO_STREAM: &str = "/api/v1/stream/applications";

/// How long one watch asks to stay open. The Gateway ends a stream it has sent nothing on
/// for 5 minutes, and the API sends a bookmark about once a minute.
const WATCH_FOR: Duration = Duration::from_secs(4 * 60);

/// A watch's body may be quiet until the API or the deadline ends it: Go's client had no
/// idle limit, so this one is past both, at the Gateway's own 5 minutes.
const WATCH_IDLE: Duration = Duration::from_secs(5 * 60);

/// The most the pause between attempts to reach the cluster grows to.
const RETRY_MOST: Duration = Duration::from_secs(30);

/// Why there are no apps to give: Go's `ErrNotRead`, `ErrAKSNotRead`, or the failure that
/// ended the last read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppsError {
    /// Nothing has been read since watching began.
    NotRead,
    /// Nothing has been read from AKS since watching began.
    AksNotRead,
    /// The last read failed: "strip-owner can't read <where>'s Argo CD apps: <why>".
    CantRead(String),
}

impl std::fmt::Display for AppsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AppsError::NotRead => {
                f.write_str("strip-owner hasn't read the cluster's Argo CD apps yet")
            }
            AppsError::AksNotRead => f.write_str("strip-owner hasn't read AKS's Argo CD apps yet"),
            AppsError::CantRead(text) => f.write_str(text),
        }
    }
}

impl std::error::Error for AppsError {}

/// A token that couldn't be had, in its own words.
pub type TokenError = Box<dyn std::error::Error + Send + Sync>;

type TokenFn = dyn Fn(&Cancel) -> Result<String, TokenError> + Send + Sync;

/// How a session ended: the API saying the version is too old to resume from, or a failure
/// in its words.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    Expired,
    Other(String),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Failure::Expired => f.write_str("the watch's version expired"),
            Failure::Other(text) => f.write_str(text),
        }
    }
}

#[derive(Default)]
struct State {
    apps: BTreeMap<String, App>,
    read: bool,
    err: Option<String>,
}

#[derive(Default)]
struct Wake {
    /// A wake that came while nothing waited, kept for the next wait (Go's channel of one).
    pending: bool,
    /// What the wait in progress waits on.
    waiter: Option<Cancel>,
}

/// Keeps the cluster's Applications as Argo CD reports them, by one list and then a watch,
/// for as long as something wants them. Nothing is asked of the cluster otherwise. Share it
/// with an `Arc`: [`Watch::run`] blocks on one thread while others read [`Watch::apps`] and
/// call [`Watch::wake`].
pub struct Watch {
    argo: bool,
    url: String,
    token: Box<TokenFn>,
    wanted: Box<dyn Fn() -> bool + Send + Sync>,
    listed: Box<dyn Fn() + Send + Sync>,
    changed: Box<dyn Fn(&App) + Send + Sync>,
    http: netclient::Client,
    watch_for: Duration,
    wake: Mutex<Wake>,
    state: Mutex<State>,
}

impl std::fmt::Debug for Watch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Watch")
            .field("argo", &self.argo)
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl Watch {
    /// A watch of the home cluster that has read nothing yet: `token` is the bearer token
    /// the cluster takes from this PC; `wanted` says whether anything waits on the cluster,
    /// read after each watch ends and when woken; `listed` is called after each list, every
    /// app being as the cluster says; `changed` for an app whose state a delivery reads
    /// changed, or that came or went. Go's `NewWatch`.
    pub fn new(
        token: impl Fn(&Cancel) -> Result<String, TokenError> + Send + Sync + 'static,
        wanted: impl Fn() -> bool + Send + Sync + 'static,
        listed: impl Fn() + Send + Sync + 'static,
        changed: impl Fn(&App) + Send + Sync + 'static,
    ) -> Watch {
        Watch {
            argo: false,
            url: API_URL.to_string(),
            token: Box::new(token),
            wanted: Box::new(wanted),
            listed: Box::new(listed),
            changed: Box::new(changed),
            // One attempt per call, as Go's plain client made: the run's own pauses retry.
            http: netclient::Client::new(netclient::Options {
                no_retry: true,
                ..Default::default()
            }),
            watch_for: WATCH_FOR,
            wake: Mutex::default(),
            state: Mutex::default(),
        }
    }

    /// A watch of Argo CD's apps on AKS, read through Argo CD's own API, that has read
    /// nothing yet. Go's `NewArgo`.
    pub fn new_argo(
        token: impl Fn(&Cancel) -> Result<String, TokenError> + Send + Sync + 'static,
        wanted: impl Fn() -> bool + Send + Sync + 'static,
        listed: impl Fn() + Send + Sync + 'static,
        changed: impl Fn(&App) + Send + Sync + 'static,
    ) -> Watch {
        Watch {
            argo: true,
            url: AKS_URL.to_string(),
            ..Watch::new(token, wanted, listed, changed)
        }
    }

    /// The API it reads in place of [`API_URL`] or [`AKS_URL`]: a test's own server.
    pub fn with_url(mut self, url: &str) -> Watch {
        self.url = url.to_string();
        self
    }

    /// The client it calls with in place of its own (Go's `HTTP` field).
    pub fn with_client(mut self, http: netclient::Client) -> Watch {
        self.http = http;
        self
    }

    /// How long an Argo CD stream stays open before it is started again; tests shorten it.
    #[cfg(test)]
    pub(crate) fn with_watch_for(mut self, d: Duration) -> Watch {
        self.watch_for = d;
        self
    }

    /// Says something may now want the cluster.
    pub fn wake(&self) {
        let mut w = self.wake.lock().unwrap();
        match w.waiter.take() {
            Some(waiter) => waiter.cancel(),
            None => w.pending = true,
        }
    }

    /// Waits for a wake, or for `run` to end.
    fn wait_for_wake(&self, run: &Cancel) {
        let waiter = {
            let mut w = self.wake.lock().unwrap();
            if std::mem::take(&mut w.pending) {
                return;
            }
            let waiter = run.child();
            w.waiter = Some(waiter.clone());
            waiter
        };
        waiter.wait();
        let mut w = self.wake.lock().unwrap();
        w.waiter = None;
    }

    /// Names the cluster it reads, for what it says.
    fn place(&self) -> &'static str {
        if self.argo { "AKS" } else { "the cluster" }
    }

    /// Every Application as last read, by name, or why there is none to give.
    pub fn apps(&self) -> Result<Vec<App>, AppsError> {
        let s = self.state.lock().unwrap();
        if !s.read {
            if let Some(err) = &s.err {
                return Err(AppsError::CantRead(format!(
                    "strip-owner can't read {}'s Argo CD apps: {err}",
                    self.place()
                )));
            }
            return Err(if self.argo {
                AppsError::AksNotRead
            } else {
                AppsError::NotRead
            });
        }
        Ok(s.apps.values().cloned().collect())
    }

    /// Lists and watches while something wants the cluster, until `run` ends. Go's `Run`.
    pub fn run(&self, run: &Cancel) {
        let mut pause = Duration::from_secs(1);
        while run.ended().is_none() {
            if !(self.wanted)() {
                self.forget(None);
                self.wait_for_wake(run);
                continue;
            }
            let started = Instant::now();
            let ended = self.session(run);
            if run.ended().is_some() {
                return;
            }
            let err = match ended {
                Ok(()) | Err(Failure::Expired) => {
                    pause = Duration::from_secs(1);
                    continue;
                }
                Err(Failure::Other(err)) => err,
            };
            self.forget(Some(err));
            if started.elapsed() > RETRY_MOST {
                pause = Duration::from_secs(1);
            }
            if run.sleep(pause).is_err() {
                return;
            }
            pause = (pause * 2).min(RETRY_MOST);
        }
    }

    /// Drops what was read: the cluster may change unseen from here on.
    pub(crate) fn forget(&self, err: Option<String>) {
        let mut s = self.state.lock().unwrap();
        s.read = false;
        s.err = err;
        s.apps = BTreeMap::new();
    }

    /// Lists, then watches from that list until nothing wants the cluster any more. Ok
    /// means it ended because nothing does; a failure that it must list again.
    pub(crate) fn session(&self, run: &Cancel) -> Result<(), Failure> {
        let mut version = self.list(run)?;
        (self.listed)();
        while (self.wanted)() {
            version = self.watch(run, &version)?;
        }
        Ok(())
    }

    /// A GET of the API, answered 200, or why not.
    fn get(
        &self,
        cancel: &Cancel,
        query: &str,
        idle: Duration,
    ) -> Result<netclient::Response, Failure> {
        let token = (self.token)(cancel).map_err(|e| Failure::Other(e.to_string()))?;
        let url = if self.argo {
            format!("{}{query}", self.url)
        } else {
            format!("{}{APPLICATIONS}{query}", self.url)
        };
        let req = Request::get(&url)
            .header("Authorization", &format!("Bearer {token}"))
            .cancel_on(cancel)
            .idle(idle);
        let resp = self
            .http
            .send(req)
            .map_err(|e| Failure::Other(e.to_string()))?;
        if resp.status() != 200 {
            let status = resp.status();
            let status_line = resp.status_line().to_string();
            let mut body = Vec::new();
            let _ = resp.into_body().take(512).read_to_end(&mut body);
            if status == 410 {
                return Err(Failure::Expired);
            }
            let body = String::from_utf8_lossy(&body);
            return Err(Failure::Other(format!(
                "{} answered {status_line}: {}",
                self.place(),
                body.trim()
            )));
        }
        Ok(resp)
    }

    /// Reads every Application, and says the version to watch from.
    pub(crate) fn list(&self, run: &Cancel) -> Result<String, Failure> {
        let query = if self.argo { ARGO_LIST } else { "" };
        let resp = self.get(run, query, Duration::ZERO)?;
        let mut data = Vec::new();
        let read_err = resp
            .into_body()
            .read_to_end(&mut data)
            .err()
            .map(|e| e.to_string());
        let list: List = gojson::decode_first(&data, read_err.as_deref())
            .map_err(|e| Failure::Other(format!("reading the cluster's apps: {e}")))?;
        let apps = list
            .items
            .iter()
            .map(|item| (item.metadata.name.clone(), item.app()))
            .collect();
        let mut s = self.state.lock().unwrap();
        s.apps = apps;
        s.read = true;
        s.err = None;
        Ok(list.metadata.resource_version)
    }

    /// Follows changes from `version` until the API ends the watch, and says the version
    /// reached.
    pub(crate) fn watch(&self, run: &Cancel, version: &str) -> Result<String, Failure> {
        if self.argo {
            return self.stream(run, version);
        }
        let mut version = version.to_string();
        let query = format!(
            "?watch=1&allowWatchBookmarks=true&timeoutSeconds={}&resourceVersion={version}",
            WATCH_FOR.as_secs()
        );
        let resp = self.get(run, &query, WATCH_IDLE)?;
        let mut lines = Lines::new(resp.into_body(), 4 << 20);
        while let Some(line) = lines.next_line() {
            let e: Event = gojson::unmarshal(&line).map_err(|e| {
                Failure::Other(format!("the cluster sent something unreadable: {e}"))
            })?;
            if e.r#type == "ERROR" {
                // Go reads what it can of the status, and nothing on a failure.
                let mut status = ErrorStatus::default();
                let _ = gojson::from_raw_into(&e.object, &mut status);
                if status.code == 410 {
                    return Err(Failure::Expired);
                }
                return Err(Failure::Other(format!(
                    "the cluster's watch failed: {}",
                    status.message
                )));
            }
            let item: Application = gojson::from_raw(&e.object)
                .map_err(|e| Failure::Other(format!("the cluster sent an unreadable app: {e}")))?;
            version = item.metadata.resource_version.clone();
            if e.r#type == "BOOKMARK" {
                continue;
            }
            self.apply(&e.r#type, item.app());
        }
        if let Some(err) = lines.err() {
            return Err(Failure::Other(err.to_string()));
        }
        Ok(version)
    }

    /// Follows Argo CD's changes from `version` for the watch's span, and says the version
    /// reached. Argo CD sends no bookmarks, so a stream is ended here after its span and
    /// started again from where it was. It frames each change as {"result": event}, as a
    /// server-sent event's data where it streams those (argo-cd
    /// server/application/application.proto, Watch).
    fn stream(&self, run: &Cancel, version: &str) -> Result<String, Failure> {
        let mut version = version.to_string();
        let cancel = run.child_with_timeout(self.watch_for);
        let deadline = || cancel.ended() == Some(Ended::DeadlineExceeded);
        let resp = match self.get(
            &cancel,
            &format!("{ARGO_STREAM}?resourceVersion={version}"),
            WATCH_IDLE,
        ) {
            Ok(resp) => resp,
            Err(_) if deadline() => return Ok(version),
            Err(e) => return Err(e),
        };
        let mut lines = Lines::new(resp.into_body(), 16 << 20);
        while let Some(line) = lines.next_line() {
            let line = trim_space(line.strip_prefix(b"data:").unwrap_or(&line));
            if !line.starts_with(b"{") {
                continue;
            }
            let e: ArgoEvent = gojson::unmarshal(line).map_err(|e| {
                Failure::Other(format!("AKS's Argo CD sent something unreadable: {e}"))
            })?;
            if let Some(err) = &e.error {
                return Err(Failure::Other(format!(
                    "AKS's Argo CD watch failed: {}",
                    err.message
                )));
            }
            let Some(result) = e.result else { continue };
            let v = &result.application.metadata.resource_version;
            if !v.is_empty() {
                version = v.clone();
            }
            self.apply(&result.r#type, result.application.app());
        }
        if let Some(err) = lines.err()
            && !deadline()
        {
            return Err(Failure::Other(err.to_string()));
        }
        Ok(version)
    }

    /// Records one change, and passes it on when a delivery would read it differently.
    fn apply(&self, kind: &str, a: App) {
        let before = {
            let mut s = self.state.lock().unwrap();
            let before = s.apps.get(&a.name).cloned();
            if kind == "DELETED" {
                s.apps.remove(&a.name);
            } else {
                s.apps.insert(a.name.clone(), a.clone());
            }
            before
        };
        if kind == "DELETED" || before.is_none_or(|b| !same(&b, &a)) {
            (self.changed)(&a);
        }
    }
}

go_struct! {
    struct ListMetadata as r#"struct { ResourceVersion string "json:\"resourceVersion\"" }"# {
        pub resource_version: String = "resourceVersion" as "string",
    }
}

go_struct! {
    struct List as r#"struct { Metadata struct { ResourceVersion string "json:\"resourceVersion\"" } "json:\"metadata\""; Items []cluster.application "json:\"items\"" }"# {
        pub metadata: ListMetadata = "metadata" as r#"struct { ResourceVersion string "json:\"resourceVersion\"" }"#,
        pub items: Vec<Application> = "items" as "[]cluster.application",
    }
}

go_struct! {
    struct Event as r#"struct { Type string "json:\"type\""; Object json.RawMessage "json:\"object\"" }"# {
        pub r#type: String = "type" as "string",
        pub object: RawMessage = "object" as "json.RawMessage",
    }
}

go_struct! {
    struct ErrorStatus as r#"struct { Code int "json:\"code\""; Message string "json:\"message\"" }"# {
        pub code: isize = "code" as "int",
        pub message: String = "message" as "string",
    }
}

go_struct! {
    struct ArgoResult as r#"struct { Type string "json:\"type\""; Application cluster.application "json:\"application\"" }"# {
        pub r#type: String = "type" as "string",
        pub application: Application = "application" as "cluster.application",
    }
}

go_struct! {
    struct ArgoError as r#"struct { Message string "json:\"message\"" }"# {
        pub message: String = "message" as "string",
    }
}

go_struct! {
    struct ArgoEvent as r#"struct { Result *struct { Type string "json:\"type\""; Application cluster.application "json:\"application\"" } "json:\"result\""; Error *struct { Message string "json:\"message\"" } "json:\"error\"" }"# {
        pub result: Option<ArgoResult> = "result" as r#"*struct { Type string "json:\"type\""; Application cluster.application "json:\"application\"" }"#,
        pub error: Option<ArgoError> = "error" as r#"*struct { Message string "json:\"message\"" }"#,
    }
}

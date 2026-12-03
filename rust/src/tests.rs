//! The Go package's tests, carried over one for one (watch_test.go, argo_test.go), on a small
//! scripted server; and a stream ended after its span.

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use netclient::Cancel;

use super::*;
use crate::watch::Failure;

pub(crate) fn item(name: &str, revision: &str, health: &str, version: &str) -> String {
    format!(
        r#"{{"metadata":{{"name":"{name}","resourceVersion":"{version}"}},"spec":{{"source":{{"repoURL":"https://forgejo.romaine.life/o/{name}.git"}}}},"status":{{"sync":{{"status":"Synced","revision":"{revision}"}},"health":{{"status":"{health}"}},"reconciledAt":"{version}","summary":{{"images":["forgejo.romaine.life/o/{name}:v1.0.0"]}}}}}}"#
    )
}

fn argo_item(name: &str, revision: &str, health: &str, version: &str) -> String {
    format!(
        r#"{{"metadata":{{"name":"{name}","resourceVersion":"{version}"}},"spec":{{"source":{{"repoURL":"https://github.com/o/{name}.git"}}}},"status":{{"sync":{{"status":"Synced","revision":"{revision}"}},"health":{{"status":"{health}"}},"summary":{{"images":["romainecr.azurecr.io/{name}:v0.1.67@sha256:ab"]}}}}}}"#
    )
}

/// A request as the server read it.
pub(crate) struct Seen {
    pub path: String,
    pub query: String,
    pub auth: String,
}

/// What the server does with a request: answer with a status and body and close, or send
/// lines as a stream and hold it open until the client leaves.
pub(crate) enum Reply {
    Answer(u16, String),
    Stream(Vec<String>),
}

type Handler = Arc<dyn Fn(&Seen) -> Reply + Send + Sync>;

/// A scripted HTTP server on a local port.
pub(crate) struct Server {
    pub url: String,
}

impl Server {
    pub(crate) fn start(handler: impl Fn(&Seen) -> Reply + Send + Sync + 'static) -> Server {
        let ln = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", ln.local_addr().unwrap());
        let handler: Handler = Arc::new(handler);
        std::thread::spawn(move || {
            for conn in ln.incoming() {
                let Ok(conn) = conn else { return };
                let handler = handler.clone();
                std::thread::spawn(move || serve(conn, &handler));
            }
        });
        Server { url }
    }
}

fn serve(mut conn: TcpStream, handler: &Handler) {
    let mut r = BufReader::new(conn.try_clone().unwrap());
    loop {
        let mut line = String::new();
        if r.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let target = line.split_whitespace().nth(1).unwrap_or("").to_string();
        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
        let mut auth = String::new();
        loop {
            let mut h = String::new();
            if r.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                break;
            }
            if let Some((k, v)) = h.split_once(':')
                && k.eq_ignore_ascii_case("authorization")
            {
                auth = v.trim().to_string();
            }
        }
        let seen = Seen {
            path: path.to_string(),
            query: query.to_string(),
            auth,
        };
        match handler(&seen) {
            Reply::Answer(status, body) => {
                let _ = write!(
                    conn,
                    "HTTP/1.1 {status} {}\r\nContent-Length: {}\r\n\r\n{body}",
                    reason(status),
                    body.len()
                );
            }
            Reply::Stream(lines) => {
                let _ = write!(
                    conn,
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
                );
                for l in lines {
                    let l = format!("{l}\n");
                    let _ = write!(conn, "{:x}\r\n{l}\r\n", l.len());
                }
                // Held open until the client leaves.
                let _ = std::io::copy(&mut r, &mut std::io::sink());
                return;
            }
        }
    }
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        401 => "Unauthorized",
        404 => "Not Found",
        410 => "Gone",
        500 => "Internal Server Error",
        _ => "",
    }
}

/// What the watch reported, with a wait for it to say enough.
#[derive(Default)]
struct Noted {
    state: Mutex<(usize, Vec<String>)>,
    cv: Condvar,
}

impl Noted {
    fn listed(&self) {
        self.state.lock().unwrap().0 += 1;
        self.cv.notify_all();
    }
    fn changed(&self, a: &App) {
        self.state
            .lock()
            .unwrap()
            .1
            .push(format!("{} {}", a.name, a.health));
        self.cv.notify_all();
    }
    fn until(&self, ok: impl Fn(usize, &[String]) -> bool) {
        let s = self.state.lock().unwrap();
        let (s, timeout) = self
            .cv
            .wait_timeout_while(s, Duration::from_secs(5), |s| !ok(s.0, &s.1))
            .unwrap();
        assert!(!timeout.timed_out(), "listed {}, changed {:?}", s.0, s.1);
    }
}

/// The cluster's API: each list answers with the apps, and each watch plays the next
/// script of events, then stays open until the client leaves.
struct Api {
    server: Server,
    lists: Arc<AtomicUsize>,
    auth: Arc<Mutex<String>>,
}

fn api(apps: Vec<String>, scripts: Vec<Vec<String>>) -> Api {
    let lists = Arc::new(AtomicUsize::new(0));
    let auth = Arc::new(Mutex::new("Bearer t1".to_string()));
    let scripts = Arc::new(Mutex::new(scripts));
    let (l, a) = (lists.clone(), auth.clone());
    let server = Server::start(move |r| {
        if r.path != "/apis/argoproj.io/v1alpha1/namespaces/argocd/applications" {
            return Reply::Answer(404, "404 page not found\n".into());
        }
        if r.auth != *a.lock().unwrap() {
            return Reply::Answer(401, "{\"reason\":\"Unauthorized\"}\n".into());
        }
        if !r.query.split('&').any(|p| p == "watch=1") {
            l.fetch_add(1, Ordering::SeqCst);
            return Reply::Answer(
                200,
                format!(
                    r#"{{"metadata":{{"resourceVersion":"10"}},"items":[{}]}}"#,
                    apps.join(",")
                ),
            );
        }
        let mut s = scripts.lock().unwrap();
        let script = if s.is_empty() {
            Vec::new()
        } else {
            s.remove(0)
        };
        Reply::Stream(script)
    });
    Api {
        server,
        lists,
        auth,
    }
}

/// A watch of `url` running on its own thread until the test ends.
struct Running {
    watch: Arc<Watch>,
    noted: Arc<Noted>,
    run: Cancel,
    done: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.run.cancel();
        if let Some(done) = self.done.take() {
            done.join().unwrap();
        }
    }
}

fn start(url: &str, wanted: Arc<AtomicBool>, argo: bool, token: &'static str) -> Running {
    let noted = Arc::new(Noted::default());
    let (n1, n2) = (noted.clone(), noted.clone());
    let token = move |_: &Cancel| Ok(token.to_string());
    let wanted = move || wanted.load(Ordering::SeqCst);
    let listed = move || n1.listed();
    let changed = move |a: &App| n2.changed(a);
    let watch = if argo {
        Watch::new_argo(token, wanted, listed, changed)
    } else {
        Watch::new(token, wanted, listed, changed)
    };
    let watch = Arc::new(watch.with_url(url));
    let run = Cancel::new();
    let (w, r) = (watch.clone(), run.clone());
    let done = std::thread::spawn(move || w.run(&r));
    Running {
        watch,
        noted,
        run,
        done: Some(done),
    }
}

#[test]
fn nothing_is_read_until_something_wants_the_cluster() {
    let api = api(vec![item("web", "c1", "Healthy", "5")], vec![]);
    let wanted = Arc::new(AtomicBool::new(false));
    let r = start(&api.server.url, wanted.clone(), false, "t1");
    r.watch.wake();
    assert_eq!(r.watch.apps(), Err(AppsError::NotRead));
    assert_eq!(api.lists.load(Ordering::SeqCst), 0);
    wanted.store(true, Ordering::SeqCst);
    r.watch.wake();
    r.noted.until(|listed, _| listed == 1);
    let apps = r.watch.apps().unwrap();
    assert_eq!(apps.len(), 1);
    assert_eq!(apps[0].name, "web");
    assert_eq!(apps[0].revision("o/web"), "c1");
    assert_eq!(apps[0].tag("forgejo.romaine.life/o/web"), "v1.0.0");
}

// Argo CD rewrites an app on every refresh; only a change a delivery reads is passed on.
#[test]
fn only_a_change_a_delivery_reads_is_passed_on() {
    let api = api(
        vec![item("web", "c1", "Healthy", "5")],
        vec![vec![
            format!(
                r#"{{"type":"MODIFIED","object":{}}}"#,
                item("web", "c1", "Healthy", "6")
            ),
            r#"{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"7"}}}"#.to_string(),
            format!(
                r#"{{"type":"MODIFIED","object":{}}}"#,
                item("web", "c2", "Progressing", "8")
            ),
            format!(
                r#"{{"type":"ADDED","object":{}}}"#,
                item("api", "c1", "Healthy", "9")
            ),
        ]],
    );
    let r = start(
        &api.server.url,
        Arc::new(AtomicBool::new(true)),
        false,
        "t1",
    );
    r.noted.until(|_, changed| changed.len() == 2);
    assert_eq!(
        r.noted.state.lock().unwrap().1,
        ["web Progressing", "api Healthy"]
    );
    let apps = r.watch.apps().unwrap();
    assert_eq!(apps.len(), 2);
    assert_eq!(apps[1].revision("o/web"), "c2");
}

// A watch whose version expired lists again, which is a look at everything.
#[test]
fn an_expired_watch_lists_again() {
    let api = api(
        vec![item("web", "c1", "Healthy", "5")],
        vec![vec![
            r#"{"type":"ERROR","object":{"kind":"Status","code":410,"message":"too old resource version"}}"#
                .to_string(),
        ]],
    );
    let r = start(
        &api.server.url,
        Arc::new(AtomicBool::new(true)),
        false,
        "t1",
    );
    r.noted.until(|listed, _| listed == 2);
}

// A cluster that turns the PC away is why there is nothing to read, said to the delivery.
#[test]
fn a_refused_sign_in_is_why_nothing_is_read() {
    let api = api(vec![], vec![]);
    *api.auth.lock().unwrap() = "Bearer other".to_string();
    let w = Watch::new(|_| Ok("t1".to_string()), || true, || {}, |_| {}).with_url(&api.server.url);
    let err = w.session(&Cancel::new()).unwrap_err();
    w.forget(Some(err.to_string()));
    let err = w.apps().unwrap_err().to_string();
    assert!(
        err.contains("can't read the cluster's Argo CD apps: the cluster answered 401"),
        "{err}"
    );
}

/// Argo CD on AKS: a list, then its stream of changes, the first stream playing `first`.
fn argo_api(first: Vec<String>) -> (Server, Arc<AtomicUsize>) {
    let streams = Arc::new(AtomicUsize::new(0));
    let s = streams.clone();
    let first = Mutex::new(Some(first));
    let server = Server::start(move |r| {
        if r.auth != "Bearer m1" {
            return Reply::Answer(401, "no\n".into());
        }
        match r.path.as_str() {
            "/api/v1/applications" => Reply::Answer(
                200,
                format!(
                    r#"{{"metadata":{{"resourceVersion":"10"}},"items":[{}]}}"#,
                    argo_item("auth", "c1", "Healthy", "10")
                ),
            ),
            "/api/v1/stream/applications" => {
                let n = s.fetch_add(1, Ordering::SeqCst) + 1;
                match first.lock().unwrap().take() {
                    Some(lines) if n == 1 && r.query == "resourceVersion=10" => {
                        Reply::Stream(lines)
                    }
                    _ => Reply::Stream(vec![]),
                }
            }
            _ => Reply::Answer(404, "404 page not found\n".into()),
        }
    });
    (server, streams)
}

// Argo CD on AKS is read through its own API: a list, then its stream of changes, each
// framed as {"result": event}, as server-sent events' data or one per line (AGT-64).
#[test]
fn aks_is_read_through_argo_cds_own_api() {
    let (server, _) = argo_api(vec![
        format!(
            r#"data: {{"result":{{"type":"MODIFIED","application":{}}}}}"#,
            argo_item("auth", "c2", "Progressing", "11")
        ),
        String::new(),
        format!(
            r#"{{"result":{{"type":"ADDED","application":{}}}}}"#,
            argo_item("web", "c1", "Healthy", "12")
        ),
    ]);
    let w = Watch::new_argo(|_| Ok("m1".to_string()), || true, || {}, |_| {});
    assert_eq!(w.apps(), Err(AppsError::AksNotRead));
    let r = start(&server.url, Arc::new(AtomicBool::new(true)), true, "m1");
    r.noted.until(|_, changed| changed.len() == 2);
    assert_eq!(
        r.noted.state.lock().unwrap().1,
        ["auth Progressing", "web Healthy"]
    );
    let apps = r.watch.apps().unwrap();
    assert_eq!(apps.len(), 2);
    assert!(apps[0].from("o/auth"));
    assert_eq!(apps[0].revision("o/auth"), "c2");
    assert_eq!(apps[0].tag("romainecr.azurecr.io/auth"), "v0.1.67");
}

// AKS turning the PC away says it is AKS that can't be read.
#[test]
fn a_refused_aks_says_so() {
    let server = Server::start(|_| Reply::Answer(401, "no\n".into()));
    let w = Watch::new_argo(|_| Ok("m1".to_string()), || true, || {}, |_| {}).with_url(&server.url);
    let err = w.session(&Cancel::new()).unwrap_err();
    w.forget(Some(err.to_string()));
    let err = w.apps().unwrap_err().to_string();
    assert!(
        err.contains("can't read AKS's Argo CD apps: AKS answered 401"),
        "{err}"
    );
}

// A quiet Argo CD stream is ended after its span and started again from where it was,
// with no failure; the run's own end stops it at once.
#[test]
fn a_quiet_stream_ends_after_its_span_and_starts_again() {
    let (server, streams) = argo_api(vec![]);
    let w = Watch::new_argo(|_| Ok("m1".to_string()), || true, || {}, |_| {})
        .with_url(&server.url)
        .with_watch_for(Duration::from_millis(100));
    let run = Cancel::new();
    assert_eq!(w.list(&run), Ok("10".to_string()));
    assert_eq!(w.watch(&run, "10"), Ok("10".to_string()));
    assert_eq!(w.watch(&run, "10"), Ok("10".to_string()));
    assert_eq!(streams.load(Ordering::SeqCst), 2);
    run.cancel();
    assert_eq!(
        w.watch(&run, "10"),
        Err(Failure::Other(format!(
            "Get \"{}/api/v1/stream/applications?resourceVersion=10\": context canceled",
            server.url
        )))
    );
}

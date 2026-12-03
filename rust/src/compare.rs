//! The crate side by side with the Go package (ATT-97). The Go's `TestCompare` writes
//! generated answers of the cluster's API and Argo CD's, and its own results over them,
//! into `CMP_DIR`; this test serves the same answers to the crate's list and watch, prints
//! how many it compared and every difference, and writes its own results beside the Go's.
//! With no `CMP_DIR` it returns at once, so `cargo test` passes over it. The README says
//! how to run it.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use netclient::Cancel;
use serde_json::{Value, json};

use crate::watch::Failure;
use crate::{App, Watch};

#[derive(serde::Deserialize, Clone)]
struct Reply {
    status: u16,
    body: String,
    #[serde(default)]
    cut: bool,
}

#[derive(serde::Deserialize, Clone)]
struct Case {
    #[serde(default)]
    argo: bool,
    #[serde(default)]
    token_err: String,
    #[serde(default)]
    refused: bool,
    list: Reply,
    #[serde(default)]
    watch: Option<Reply>,
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

/// `127.0.0.1:<port>` as `ADDR`, as the Go side writes it.
fn normal(s: &str) -> String {
    let mut out = String::new();
    let mut rest = s;
    while let Some(i) = rest.find("127.0.0.1:") {
        out.push_str(&rest[..i]);
        let after = &rest[i + "127.0.0.1:".len()..];
        let digits = after.bytes().take_while(u8::is_ascii_digit).count();
        out.push_str(if digits == 0 { "127.0.0.1:" } else { "ADDR" });
        rest = &after[digits..];
    }
    out.push_str(rest);
    out
}

fn failure(f: &Failure) -> String {
    match f {
        Failure::Expired => "expired".to_string(),
        Failure::Other(text) => normal(text),
    }
}

/// An App as a list of its fields, as the Go side writes it: a list it never made is null.
fn app(a: &App) -> Value {
    let list = |xs: Vec<String>| {
        if xs.is_empty() {
            Value::Null
        } else {
            json!(xs)
        }
    };
    json!([
        a.name,
        list(
            a.sources
                .iter()
                .map(|s| format!("{}@{}", s.repo, s.revision))
                .collect()
        ),
        a.sync,
        a.health,
        a.health_message,
        a.operation,
        a.operation_revision,
        a.operation_message,
        list(a.errors.clone()),
        a.images,
    ])
}

/// Go's `http.StatusText` for the statuses the cases use.
fn status_text(code: u16) -> &'static str {
    match code {
        200 => "OK",
        401 => "Unauthorized",
        404 => "Not Found",
        410 => "Gone",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => panic!("no text for {code}"),
    }
}

/// Serves the case's list and watch, recording each request's target.
fn serve(c: &Case, requested: Arc<Mutex<Vec<String>>>) -> String {
    let ln = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", ln.local_addr().unwrap());
    if c.refused {
        return url;
    }
    let c = c.clone();
    std::thread::spawn(move || {
        for conn in ln.incoming() {
            let Ok(mut conn) = conn else { return };
            let (c, requested) = (c.clone(), requested.clone());
            std::thread::spawn(move || {
                let mut r = BufReader::new(conn.try_clone().unwrap());
                let mut line = String::new();
                if r.read_line(&mut line).unwrap_or(0) == 0 {
                    return;
                }
                loop {
                    let mut h = String::new();
                    if r.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                        break;
                    }
                }
                let target = line.split_whitespace().nth(1).unwrap_or("").to_string();
                let path = target.split('?').next().unwrap_or("");
                let reply = if target.contains("watch=1") || path.contains("/stream/") {
                    c.watch.clone().unwrap()
                } else {
                    c.list.clone()
                };
                requested.lock().unwrap().push(target);
                let body = unhex(&reply.body);
                let length = body.len() + if reply.cut { 10 } else { 0 };
                let _ = write!(
                    conn,
                    "HTTP/1.1 {} {}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n",
                    reply.status,
                    status_text(reply.status)
                );
                let _ = conn.write_all(&body);
                let _ = conn.shutdown(std::net::Shutdown::Both);
            });
        }
    });
    url
}

fn run(c: &Case) -> Value {
    let requested = Arc::new(Mutex::new(Vec::new()));
    let url = serve(c, requested.clone());
    let listed = Arc::new(Mutex::new(0));
    let changed = Arc::new(Mutex::new(Vec::new()));
    let token_err = c.token_err.clone();
    let token = move |_: &Cancel| {
        if token_err.is_empty() {
            Ok("t1".to_string())
        } else {
            Err(token_err.clone().into())
        }
    };
    let (l, ch) = (listed.clone(), changed.clone());
    let listed_fn = move || *l.lock().unwrap() += 1;
    let changed_fn = move |a: &App| ch.lock().unwrap().push(app(a));
    let w = if c.argo {
        Watch::new_argo(token, || true, listed_fn, changed_fn)
    } else {
        Watch::new(token, || true, listed_fn, changed_fn)
    }
    .with_url(&url);
    let run = Cancel::new();
    let (mut watch, mut expired) = (String::new(), false);
    let list = match w.list(&run) {
        Ok(version) => {
            if c.watch.is_some() {
                watch = match w.watch(&run, &version) {
                    Ok(v) => format!("version {v}"),
                    Err(f) => failure(&f),
                };
            }
            format!("version {version}")
        }
        Err(f) => {
            expired = f == Failure::Expired;
            w.forget(Some(f.to_string()));
            failure(&f)
        }
    };
    let (apps, apps_err) = match w.apps() {
        Ok(apps) => (apps.iter().map(app).collect(), String::new()),
        // Go's errors.Is finds the expiry inside what Apps wraps it in.
        Err(_) if expired => (Vec::new(), "expired".to_string()),
        Err(e) => (Vec::new(), normal(&e.to_string())),
    };
    let requested = requested.lock().unwrap().clone();
    let changed = changed.lock().unwrap().clone();
    let listed = *listed.lock().unwrap();
    json!({
        "list": list,
        "watch": watch,
        "listed": listed,
        "changed": changed,
        "apps": apps,
        "apps_err": apps_err,
        "requested": requested,
    })
}

#[test]
fn compare_with_go() {
    let Some(dir) = std::env::var("CMP_DIR").ok().filter(|d| !d.is_empty()) else {
        return;
    };
    let dir = std::path::Path::new(&dir);
    let read = |name: &str| {
        std::fs::read_to_string(dir.join(name)).expect("run the Go's TestCompare first")
    };
    let cases: Vec<Case> = serde_json::from_str(&read("cases.json")).unwrap();
    let go: Vec<Value> = serde_json::from_str(&read("go.json")).unwrap();
    let rust: Vec<Value> = cases.iter().map(run).collect();
    std::fs::write(dir.join("rust.json"), serde_json::to_string(&rust).unwrap()).unwrap();
    let mut differ = 0;
    for (i, (g, r)) in go.iter().zip(&rust).enumerate() {
        if g != r {
            differ += 1;
            println!("DIFFERENT case {i}\n  go:   {g}\n  rust: {r}");
        }
    }
    println!(
        "compared {} exchanges with the Go's: {differ} different",
        go.len()
    );
    assert_eq!(go.len(), rust.len());
    assert_eq!(differ, 0, "answers differ from the Go's");
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Native Rust image runtime for the persistent Theseus/Marbles Soil image.
//!
//! Speaks loamd's external-image JSON-line protocol and owns the canonical
//! `soil-lang --repl` child. It preloads the projection adapter, preserves the
//! quiet-window protocol, and restarts/reloads the canonical interpreter child
//! if it exits. No Python runtime is required.

use std::collections::{HashMap, VecDeque};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

const BINDINGS: &[&str] = &[
    "crates/soil-lang/stdlib/cli.soil",
    "crates/soil-lang/bindings/soil-records.soil",
    "crates/soil-lang/bindings/soil-time.soil",
    "crates/soil-lang/bindings/soil-vfs.soil",
    "crates/soil-lang/bindings/soil-vfs-mut.soil",
    "crates/soil-lang/bindings/soil-inference.soil",
    "crates/soil-lang/bindings/soil-unibus.soil",
    "crates/soil-lang/bindings/wasi-cli.soil",
];

const HARNESS: &[&str] = &[
    "capabilities",
    "tools",
    "mcp_server",
    "memory",
    "profile",
    "settings",
    "inference",
    "threads",
    "events",
    "hooks",
    "prompt",
    "skills",
    "lib/records",
    "lib/text",
    "lib/walk",
    "language_gate",
    "skills/gates",
    "skills/hackathon",
    "skills/soil-repl",
    "agent",
    "codemode",
    "channels",
    "bus",
    "control",
    "director",
    "director_sprint",
    "director_manage",
    "inference_control",
    "director_policy",
    "directors",
    "theseus",
    "title",
];

fn env_or(key: &str, default: impl Into<String>) -> String {
    std::env::var(key).unwrap_or_else(|_| default.into())
}

fn adapter_path() -> PathBuf {
    if let Ok(path) = std::env::var("LOAM_IMAGE_WIT_SOIL") {
        if !path.trim().is_empty() {
            return PathBuf::from(path);
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        // Deployed layout: gateway/target/release/mcp-image-runtime ->
        // gateway/runtime/wit-projection.soil
        for ancestor in exe.ancestors().skip(1).take(5) {
            let candidate = ancestor.join("runtime").join("wit-projection.soil");
            if candidate.exists() {
                return candidate;
            }
        }
    }
    PathBuf::from("runtime/wit-projection.soil")
}

struct RawRuntime {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    rx: Option<Receiver<Vec<u8>>>,
    stderr_tail: Arc<Mutex<VecDeque<String>>>,
    workspace: String,
    records: String,
    book: String,
    loaded: HashMap<String, String>,
    session: String,
}

impl RawRuntime {
    fn new(session: String, workspace: String, records: String, book: String) -> Self {
        Self {
            child: None,
            stdin: None,
            rx: None,
            stderr_tail: Arc::new(Mutex::new(VecDeque::new())),
            workspace,
            records,
            book,
            loaded: HashMap::new(),
            session,
        }
    }

    fn err_tail(&self) -> String {
        self.stderr_tail
            .lock()
            .map(|tail| tail.iter().cloned().collect::<Vec<_>>().join("\n"))
            .unwrap_or_default()
    }

    fn spawn_child(&mut self) -> Result<(), String> {
        if self.workspace.trim().is_empty() || self.records.trim().is_empty() {
            return Err("external image attach requires workspace and records roots".into());
        }
        let soil_root = PathBuf::from(env_or(
            "THESEUS_IMAGE_SOIL_ROOT",
            "/home/ajmwagar/work/soil-native-mcp-endpoint",
        ));
        let soil_lang = env_or(
            "THESEUS_IMAGE_SOIL_LANG",
            "/home/ajmwagar/.local/share/soil/bin/soil-lang",
        );
        let theseus_root = PathBuf::from(env_or("THESEUS_ROOT", "/home/ajmwagar/src/theseus-repl"));
        let inference_config = env_or(
            "THESEUS_IMAGE_INFERENCE_CONFIG",
            "/home/ajmwagar/.config/theseus/inference.toml",
        );
        let inference_profile = env_or("THESEUS_IMAGE_INFERENCE_PROFILE", "opencode-go");

        let mut missing = Vec::new();
        for rel in BINDINGS {
            let path = soil_root.join(rel);
            if !path.exists() {
                missing.push(path.display().to_string());
            }
        }
        for name in HARNESS {
            let path = theseus_root
                .join("harness/src")
                .join(format!("{name}.soil"));
            if !path.exists() {
                missing.push(path.display().to_string());
            }
        }
        if !missing.is_empty() {
            missing.truncate(5);
            return Err(format!("missing load sources: {}", missing.join(", ")));
        }

        let mut cmd = Command::new(&soil_lang);
        cmd.arg("--prelude")
            .arg(soil_root.join("crates/soil-lang/stdlib/prelude.soil"))
            .arg("--repl")
            .arg("--allow-exec")
            .arg("--allow-process")
            .arg("--workspace-root")
            .arg(&self.workspace)
            .arg("--records-root")
            .arg(&self.records)
            .arg("--book")
            .arg(&self.book)
            .arg("--inference-config")
            .arg(&inference_config)
            .arg("--inference-profile")
            .arg(&inference_profile);
        for rel in BINDINGS {
            cmd.arg(soil_root.join(rel));
        }
        for name in HARNESS {
            cmd.arg(
                theseus_root
                    .join("harness/src")
                    .join(format!("{name}.soil")),
            );
        }
        cmd.current_dir(&theseus_root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("spawn canonical soil-lang {}: {e}", soil_lang))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "child has no stdin".to_string())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "child has no stdout".to_string())?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| "child has no stderr".to_string())?;

        let (tx, rx) = mpsc::channel::<Vec<u8>>();
        thread::spawn(move || {
            let mut reader = stdout;
            let mut buf = [0u8; 65536];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if tx.send(buf[..n].to_vec()).is_err() {
                            break;
                        }
                    }
                }
            }
        });
        let tail = Arc::clone(&self.stderr_tail);
        thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines().map_while(Result::ok) {
                if let Ok(mut guard) = tail.lock() {
                    guard.push_back(line);
                    while guard.len() > 200 {
                        guard.pop_front();
                    }
                }
            }
        });

        self.child = Some(child);
        self.stdin = Some(stdin);
        self.rx = Some(rx);
        self.loaded.clear();
        thread::sleep(Duration::from_millis(50));
        self.load_adapter()
    }

    fn load_adapter(&mut self) -> Result<(), String> {
        let path = adapter_path();
        if !path.exists() {
            return Err(format!("missing WIT projection adapter {}", path.display()));
        }
        let text = std::fs::read_to_string(&path)
            .map_err(|e| format!("read WIT projection adapter {}: {e}", path.display()))?;
        let source = format!("(load \"{}\")", path.display());
        let (result, error) = self.command(&source, Duration::from_secs(30));
        if let Some(error) = error {
            return Err(format!(
                "load WIT projection adapter {}: {error}",
                path.display()
            ));
        }
        let _ = result;
        self.loaded.insert(path.display().to_string(), text);
        Ok(())
    }

    fn child_alive(&mut self) -> bool {
        let Some(child) = self.child.as_mut() else {
            return false;
        };
        matches!(child.try_wait(), Ok(None))
    }

    fn ensure_child(&mut self) -> Result<(), String> {
        if self.child_alive() && self.stdin.is_some() && self.rx.is_some() {
            return Ok(());
        }
        self.stop_child();
        self.spawn_child()
    }

    fn stop_child(&mut self) {
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.rx.take();
        self.loaded.clear();
    }

    fn read_until_quiet(&mut self, timeout: Duration, quiet: Duration) -> String {
        let Some(rx) = self.rx.as_ref() else {
            return String::new();
        };
        let deadline = Instant::now() + timeout;
        let mut buf: Vec<u8> = Vec::new();
        let mut last = Instant::now();
        loop {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let remaining = deadline.saturating_duration_since(now);
            let wait = quiet.min(remaining);
            match rx.recv_timeout(wait) {
                Ok(chunk) => {
                    buf.extend_from_slice(&chunk);
                    last = Instant::now();
                }
                Err(RecvTimeoutError::Timeout) => {
                    if !buf.is_empty() && last.elapsed() >= quiet {
                        break;
                    }
                    if now.elapsed() >= remaining && buf.is_empty() {
                        break;
                    }
                }
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
        String::from_utf8_lossy(&buf).into_owned()
    }

    fn command(&mut self, source: &str, timeout: Duration) -> (Option<String>, Option<String>) {
        // Drain an idle prompt before sending work, preserving the canonical
        // prompt-without-newline protocol used by the external runtime.
        let _ = self.read_until_quiet(Duration::from_millis(30), Duration::from_millis(10));
        let write_result = match self.stdin.as_mut() {
            Some(stdin) => stdin
                .write_all(source.trim_end_matches('\n').as_bytes())
                .and_then(|_| stdin.write_all(b"\n"))
                .and_then(|_| stdin.flush()),
            None => return (None, Some("image runtime stdin closed".into())),
        };
        if let Err(error) = write_result {
            return (None, Some(format!("image runtime stdin: {error}")));
        }
        let text = self.read_until_quiet(timeout, Duration::from_millis(500));
        let mut lines = Vec::new();
        for raw in text.lines() {
            let mut line = raw;
            if let Some(rest) = line.strip_prefix("... ") {
                line = rest;
            } else if let Some(rest) = line.strip_prefix("> ") {
                line = rest;
            }
            if !line.is_empty() {
                lines.push(line.to_string());
            }
        }
        // Handle REPL prompt concatenated to the last result line.
        let result = match lines.pop() {
            Some(mut line) => {
                while let Some(stripped) = line.strip_suffix("> ") {
                    line = stripped.trim_end().to_string();
                }
                line
            }
            None => {
                let tail = self.err_tail();
                return (
                    None,
                    Some(if tail.trim().is_empty() {
                        "image eval returned no value".into()
                    } else {
                        tail
                    }),
                );
            }
        };
        if result.starts_with("Error:") || result.starts_with("Error ") {
            return (None, Some(result));
        }
        (Some(result), None)
    }

    fn eval(&mut self, source: &str, timeout: Duration) -> Result<String, String> {
        self.ensure_child()?;
        let (result, error) = self.command(source, timeout);
        if let Some(error) = error {
            // Child exit is surfaced once; the next request gets a fresh
            // canonical interpreter with the adapter reloaded.
            if !self.child_alive() {
                self.stop_child();
            }
            return Err(error);
        }
        Ok(result.unwrap_or_else(|| "nil".into()))
    }

    fn load(&mut self, path: &str) -> Result<Value, String> {
        self.ensure_child()?;
        let candidate = if Path::new(path).is_absolute() {
            PathBuf::from(path)
        } else {
            PathBuf::from(&self.workspace).join(path)
        };
        let source = std::fs::read_to_string(&candidate)
            .map_err(|e| format!("read {}: {e}", candidate.display()))?;
        let tmp = std::env::temp_dir().join(format!(
            "mcp-image-{}-{}.soil",
            std::process::id(),
            uuid_like()
        ));
        std::fs::write(&tmp, &source).map_err(|e| format!("write {}: {e}", tmp.display()))?;
        let command = format!("(load \"{}\")", tmp.display());
        let (result, error) = self.command(&command, Duration::from_secs(30));
        let _ = std::fs::remove_file(&tmp);
        if let Some(error) = error {
            return Err(error);
        }
        self.loaded.insert(path.to_string(), source);
        Ok(
            json!({"ok": true, "result": {"session": self.session, "loaded": path, "result": result.unwrap_or_else(|| "nil".into())}}),
        )
    }
}

fn uuid_like() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{nanos:x}")
}

fn main() {
    let stdin = io::stdin();
    let mut runtimes: HashMap<String, RawRuntime> = HashMap::new();
    let mut last_name: Option<String> = None;

    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        if line.trim().is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(&line) {
            Ok(value) => value,
            Err(error) => {
                println!(
                    "{}",
                    json!({"ok": false, "error": format!("invalid request: {error}")})
                );
                let _ = io::stdout().flush();
                continue;
            }
        };
        let op = req.get("op").and_then(Value::as_str).unwrap_or("");
        let name = req
            .get("id")
            .or_else(|| req.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("image")
            .to_string();
        let response = match op {
            "start" | "attach" => {
                let workspace = req
                    .get("workspace")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| env_or("LOAM_IMAGE_WORKSPACE", ""));
                let records = req
                    .get("records")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| env_or("LOAM_IMAGE_RECORDS", ""));
                let book = req
                    .get("book")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| env_or("LOAM_IMAGE_BOOK", "soil"));
                if let Some(old) = runtimes.remove(&name) {
                    let mut old = old;
                    old.stop_child();
                }
                let mut rt = RawRuntime::new(name.clone(), workspace, records, book);
                let result = rt.ensure_child();
                match result {
                    Ok(()) => {
                        last_name = Some(name.clone());
                        runtimes.insert(name.clone(), rt);
                        json!({"ok": true, "result": {"session": name, "image": name, "existing": false}})
                    }
                    Err(error) => {
                        rt.stop_child();
                        json!({"ok": false, "error": error})
                    }
                }
            }
            "eval" => {
                let source = req.get("source").and_then(Value::as_str).unwrap_or("");
                let target = if runtimes.contains_key(&name) {
                    Some(name.clone())
                } else {
                    last_name.clone()
                };
                match target.and_then(|target| runtimes.get_mut(&target).map(|rt| (target, rt))) {
                    Some((target_name, rt)) => match rt.eval(source, Duration::from_secs(30)) {
                        Ok(result) => {
                            json!({"ok": true, "result": {"session": target_name, "result": result}})
                        }
                        Err(error) => json!({"ok": false, "error": error}),
                    },
                    None => json!({"ok": false, "error": "not attached"}),
                }
            }
            "load" => {
                let path = req.get("path").and_then(Value::as_str).unwrap_or("");
                let target = if runtimes.contains_key(&name) {
                    Some(name.clone())
                } else {
                    last_name.clone()
                };
                match target.and_then(|target| runtimes.get_mut(&target)) {
                    Some(rt) => match rt.load(path) {
                        Ok(value) => value,
                        Err(error) => json!({"ok": false, "error": error}),
                    },
                    None => json!({"ok": false, "error": "not attached"}),
                }
            }
            "status" => {
                let target = if runtimes.contains_key(&name) {
                    Some(name.clone())
                } else {
                    last_name.clone()
                };
                match target.and_then(|target| runtimes.get_mut(&target).map(|rt| (target, rt))) {
                    Some((target_name, rt)) => {
                        let alive = rt.child_alive();
                        let pid = rt.child.as_ref().map(|child| child.id());
                        let loaded: Vec<String> = rt.loaded.keys().cloned().collect();
                        json!({"ok": true, "result": {"session": target_name, "attached": true, "child_alive": alive, "child_pid": pid, "loaded": loaded}})
                    }
                    None => json!({"ok": false, "error": "not attached"}),
                }
            }
            "flush" => {
                let target = if runtimes.contains_key(&name) {
                    Some(name.clone())
                } else {
                    last_name.clone()
                };
                match target.and_then(|target| runtimes.get(&target)) {
                    Some(rt) => {
                        let files: Vec<Value> = rt
                            .loaded
                            .iter()
                            .map(|(path, source)| json!({"path": path, "source": source}))
                            .collect();
                        json!({"ok": true, "result": {"session": rt.session, "files": files, "conflicts": [], "flushed": true}})
                    }
                    None => json!({"ok": false, "error": "not attached"}),
                }
            }
            "detach" | "stop" => {
                let target = if runtimes.contains_key(&name) {
                    Some(name.clone())
                } else {
                    last_name.clone()
                };
                match target {
                    Some(target) => {
                        if let Some(mut rt) = runtimes.remove(&target) {
                            rt.stop_child();
                        }
                        if last_name.as_deref() == Some(target.as_str()) {
                            last_name = None;
                        }
                        json!({"ok": true, "result": {"session": target, "detached": true}})
                    }
                    None => json!({"ok": false, "error": "not attached"}),
                }
            }
            _ => json!({"ok": false, "error": format!("unsupported op {op}")}),
        };
        println!("{}", response);
        let _ = io::stdout().flush();
    }
    for (_, mut rt) in runtimes {
        rt.stop_child();
    }
}

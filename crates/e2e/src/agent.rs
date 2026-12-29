//! Runs an SDK's conformance agent as a separate process.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, BufReader, Lines};
use tokio::process::{Child, ChildStdout, Command};
use uuid::Uuid;

/// How to start one SDK's agent.
#[derive(Debug, Clone)]
pub struct Sdk {
    pub name: &'static str,
    pub command: Vec<String>,
}

impl Sdk {
    fn start(&self, args: &[&str], env: &[(&str, &str)]) -> Command {
        let mut command = Command::new(&self.command[0]);
        command
            .args(&self.command[1..])
            .args(args)
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .kill_on_drop(true);
        command
    }

    /// Runs the producer steps and returns one result per step.
    pub async fn produce(&self, url: &str, key: &str, steps: &Value) -> Vec<Value> {
        let steps = steps.to_string();
        let env = [
            ("CONVEYOR_URL", url),
            ("CONVEYOR_API_KEY", key),
            ("CONVEYOR_STEPS", steps.as_str()),
        ];
        let run = self.start(&["produce"], &env).output();
        let output = tokio::time::timeout(Duration::from_secs(30), run)
            .await
            .unwrap_or_else(|_| panic!("{}: the producer hung", self.name))
            .unwrap();
        assert!(
            output.status.success(),
            "{}: the producer failed",
            self.name
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }

    /// Starts a worker.
    pub fn work(&self, url: &str, key: &str, queue: &str, worker_id: &str) -> Agent {
        let env = [
            ("CONVEYOR_URL", url),
            ("CONVEYOR_API_KEY", key),
            ("CONVEYOR_QUEUE", queue),
            ("CONVEYOR_WORKER_ID", worker_id),
        ];
        let mut child = self
            .start(&["work"], &env)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        Agent {
            name: self.name,
            child,
            lines,
        }
    }
}

/// A running worker agent.
pub struct Agent {
    name: &'static str,
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
}

impl Agent {
    /// Waits until the agent prints `line`.
    pub async fn says(&mut self, line: &str) {
        let wait = async {
            while let Some(said) = self.lines.next_line().await.unwrap() {
                if said == line {
                    return true;
                }
            }
            false
        };
        let said = tokio::time::timeout(Duration::from_secs(15), wait).await;
        assert_eq!(said, Ok(true), "{}: never said `{line}`", self.name);
    }

    /// Asks the agent to stop, by closing its input. A signal would not work on Windows.
    pub fn stop(&mut self) {
        drop(self.child.stdin.take());
    }

    pub async fn exit_code(mut self) -> Option<i32> {
        tokio::time::timeout(Duration::from_secs(15), self.child.wait())
            .await
            .unwrap_or_else(|_| panic!("{}: did not exit", self.name))
            .unwrap()
            .code()
    }
}

/// Whether `node` or `bun` can run the TypeScript agent as it is.
fn runs_typescript(program: &str) -> bool {
    let probe = "const ok: boolean = true; process.exit(ok ? 0 : 1)";
    let file = std::env::temp_dir().join(format!("probe-{}.ts", Uuid::new_v4()));
    std::fs::write(&file, probe).unwrap();
    let ran = std::process::Command::new(program).arg(&file).output();
    std::fs::remove_file(&file).unwrap();
    ran.is_ok_and(|out| out.status.success())
}

/// The Rust SDK, whose agent is the program at `rust_agent`, and the TypeScript SDK on every
/// runtime that is installed.
pub fn sdks(rust_agent: &str) -> Vec<Sdk> {
    let mut sdks = vec![Sdk {
        name: "rust",
        command: vec![rust_agent.into()],
    }];
    let package = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sdk/typescript");
    let agent = package.join("test/conformance.ts");
    let local_bun = package.join("node_modules/.bin/bun");
    let bun = if local_bun.exists() {
        local_bun.to_string_lossy().into_owned()
    } else {
        "bun".into()
    };
    for (name, program) in [
        ("typescript on node", "node".into()),
        ("typescript on bun", bun),
    ] {
        if runs_typescript(&program) {
            let command = vec![program, agent.to_string_lossy().into_owned()];
            sdks.push(Sdk { name, command });
        } else {
            let required = std::env::var("CONVEYOR_REQUIRE_TS").is_ok();
            assert!(!required, "{program} cannot run the TypeScript SDK");
            eprintln!("skipped: {name}, because {program} cannot run TypeScript");
        }
    }
    sdks
}

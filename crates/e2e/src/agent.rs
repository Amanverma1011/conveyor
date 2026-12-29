//! Runs an SDK's conformance agent as a separate process.

use std::process::Stdio;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, BufReader, Lines};
use tokio::process::{Child, ChildStdout, Command};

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

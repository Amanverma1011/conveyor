//! `cargo docker-build [--image NAME]` builds the image tagged with the current
//! commit and `latest`. `cargo docker-push --image NAME` builds, then pushes both
//! tags. The image name defaults to `conveyor` for local builds; pushing needs an
//! explicit registry path, so an image is never pushed somewhere by accident.

use std::process::{Command, ExitCode};

const LOCAL_IMAGE: &str = "conveyor";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("xtask: {message}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> Result<(), String> {
    let (task, rest) = args
        .split_first()
        .ok_or("usage: cargo xtask <docker-build|docker-push> [--image NAME]")?;
    let image = image_flag(rest)?;
    if task == "docker-build" {
        build(image.as_deref().unwrap_or(LOCAL_IMAGE))
    } else if task == "docker-push" {
        let image = image.ok_or("docker-push needs --image, e.g. ghcr.io/owner/conveyor")?;
        build(&image)?;
        for tag in tags()? {
            docker(&["push", &format!("{image}:{tag}")])?;
        }
        Ok(())
    } else {
        Err(format!("unknown task `{task}`"))
    }
}

fn image_flag(rest: &[String]) -> Result<Option<String>, String> {
    match rest {
        [] => Ok(None),
        [flag, image] if flag == "--image" => Ok(Some(image.clone())),
        _ => Err("expected only `--image NAME`".to_owned()),
    }
}

/// The short commit hash and `latest`.
fn tags() -> Result<[String; 2], String> {
    let output = Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .map_err(|e| format!("running git: {e}"))?;
    if !output.status.success() {
        return Err("git rev-parse failed; run from inside the repository".to_owned());
    }
    let commit = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    Ok([commit, "latest".to_owned()])
}

fn build(image: &str) -> Result<(), String> {
    let mut args = vec!["build".to_owned()];
    for tag in tags()? {
        args.push("--tag".to_owned());
        args.push(format!("{image}:{tag}"));
    }
    args.push(".".to_owned());
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    docker(&args)
}

fn docker(args: &[&str]) -> Result<(), String> {
    println!("docker {}", args.join(" "));
    let status = Command::new("docker")
        .args(args)
        .status()
        .map_err(|e| format!("running docker: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("docker {} failed with {status}", args[0]))
    }
}

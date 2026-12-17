//! Keeps `spec/embed.allium` clean (skipped if `allium` CLI is absent).

use std::process::Command;

const SPEC: &str = "spec/embed.allium";

fn allium(command: &str) -> Option<String> {
    Command::new("allium")
        .args([command, SPEC])
        .output()
        .ok()
        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
}

#[test]
fn embed_spec_checks_clean() {
    let Some(text) = allium("check") else {
        eprintln!("skipping: allium not found");
        return;
    };
    assert!(!text.contains("\"severity\": \"error\""), "{text}");
    assert!(!text.contains("\"severity\": \"warning\""), "{text}");
    assert_eq!(
        allium("analyse")
            .as_deref()
            .map(|s| s.contains("\"findings\": []")),
        Some(true)
    );
}

//! Keeps `spec/native-adapters.allium` clean (skipped if `allium` absent).

use std::process::Command;

const SPEC: &str = "spec/native-adapters.allium";

fn allium(command: &str) -> Option<String> {
    Command::new("allium")
        .args([command, SPEC])
        .output()
        .ok()
        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
}

#[test]
fn native_adapters_spec_checks_clean() {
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

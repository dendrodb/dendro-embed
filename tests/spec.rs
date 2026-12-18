//! Keeps embed Allium specs clean (skipped if `allium` CLI is absent).

use std::process::Command;

const SPECS: [&str; 3] = ["spec/embed.allium", "spec/sqlite-adapter.allium", "spec/native-adapters.allium"];

fn allium(command: &str, spec: &str) -> Option<String> {
    Command::new("allium")
        .args([command, spec])
        .output()
        .ok()
        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
}

#[test]
fn embed_spec_checks_clean() {
    let mut found = false;
    for spec in SPECS {
        let Some(text) = allium("check", spec) else {
            eprintln!("skipping: allium not found");
            return;
        };
        found = true;
        assert!(!text.contains("\"severity\": \"error\""), "{spec}: {text}");
        assert!(!text.contains("\"severity\": \"warning\""), "{spec}: {text}");
        assert_eq!(
            allium("analyse", spec)
                .as_deref()
                .map(|s| s.contains("\"findings\": []")),
            Some(true),
            "{spec} analyse findings"
        );
    }
    assert!(found);
}

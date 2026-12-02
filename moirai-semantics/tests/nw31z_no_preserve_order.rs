//! NW.31z (vault spec/items/NW.31z.md): the standing check that no workspace crate enables
//! serde_json's `preserve_order`, through a normal, build or dev dependency, on any target. The
//! digests no longer depend on it, so without this check a leak would go unseen; it would still
//! move moirai-interp's key order (eval.rs, keys_are_sorted_because_the_map_behind_them_is_ordered).
use std::process::Command;

#[test]
fn nw31z_no_workspace_crate_enables_serde_json_preserve_order() {
    let out = Command::new(std::env::var("CARGO").unwrap_or_else(|_| "cargo".into()))
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/.."))
        .args([
            "tree",
            "--locked",
            "--offline",
            "--workspace",
            "--target",
            "all",
        ])
        .args(["-e", "features", "-i", "serde_json"])
        .output()
        .expect("set-up: cargo runs");
    let tree = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && tree.contains("serde_json v"),
        "set-up: cargo tree failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let lines: Vec<&str> = tree.lines().collect();
    let enabled: Vec<String> = lines
        .iter()
        .enumerate()
        .filter(|(_, l)| l.contains("serde_json feature \"preserve_order\""))
        .map(|(i, l)| {
            format!(
                "{}  <-  {}",
                l.trim(),
                lines.get(i + 1).map_or("", |n| n.trim())
            )
        })
        .collect();
    assert!(
        enabled.is_empty(),
        "serde_json's preserve_order is enabled:\n{}",
        enabled.join("\n")
    );
}

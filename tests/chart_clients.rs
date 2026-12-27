//! `networkPolicy.clients` is exactly the four callers of `queue` (stage QU5,
//! criterion 11): the gateway (`DeliverNotices`), `memory` and `wiki`
//! (`EnqueueWrite`) and `write` (`ClaimWrites`, `SettleWrites`).
//!
//! Both files: `chart/values.yaml` is what ships, and `chart/ci/values.yaml`
//! is what every offline render measures. A list that differs between them
//! would let the gate pass on a rule that is not shipped.

use std::path::PathBuf;

fn read(relative: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|why| panic!("{} must be readable: {why}", path.display()))
}

/// The flow list under the top-level `networkPolicy:` block, as written.
fn clients(file: &str) -> Vec<String> {
    let text = read(file);
    let mut inside = false;
    for line in text.lines() {
        if line.starts_with("networkPolicy:") {
            inside = true;
            continue;
        }
        if inside && !line.starts_with(' ') && !line.trim().is_empty() && !line.starts_with('#') {
            break;
        }
        if let Some(rest) = line.trim().strip_prefix("clients:").filter(|_| inside) {
            let list = rest.trim();
            let list = list
                .strip_prefix('[')
                .and_then(|l| l.strip_suffix(']'))
                .unwrap_or_else(|| panic!("{file}: `clients` must be a flow list: {list}"));
            return list.split(',').map(|c| c.trim().to_string()).collect();
        }
    }
    panic!("{file}: no `networkPolicy.clients`")
}

#[test]
fn the_shipped_and_ci_client_lists_are_the_four_callers() {
    for file in ["chart/values.yaml", "chart/ci/values.yaml"] {
        assert_eq!(
            clients(file),
            ["gateway", "memory", "wiki", "write"],
            "{file}"
        );
    }
}

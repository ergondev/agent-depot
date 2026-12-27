use serde_json::Value;
use std::fs;
use std::path::PathBuf;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("repo root")
        .to_path_buf()
}

#[test]
fn compatibility_manifest_is_valid_and_references_parse() {
    let root = repo_root();
    let manifest_path = root.join("compatibility.json");
    let raw = fs::read_to_string(&manifest_path)
        .unwrap_or_else(|err| panic!("failed to read {}: {err}", manifest_path.display()));
    let manifest: Value = serde_json::from_str(&raw)
        .unwrap_or_else(|err| panic!("failed to parse {}: {err}", manifest_path.display()));

    assert_eq!(
        manifest.get("schemaVersion").and_then(Value::as_str),
        Some("agent-foundry.compatibility.v1")
    );
    assert_eq!(
        manifest.get("repository").and_then(Value::as_str),
        Some("ergondev/agent-depot")
    );
    assert_eq!(
        manifest.get("version").and_then(Value::as_str),
        Some(env!("CARGO_PKG_VERSION"))
    );
    let next_version = manifest
        .get("nextVersion")
        .and_then(Value::as_str)
        .expect("nextVersion must be present");
    assert!(
        !next_version.trim().is_empty(),
        "nextVersion must not be empty"
    );

    let contracts = manifest
        .get("contracts")
        .and_then(Value::as_object)
        .expect("contracts must be a JSON object");
    assert!(!contracts.is_empty(), "contracts must not be empty");

    for (name, contract) in contracts {
        let obj = contract
            .as_object()
            .unwrap_or_else(|| panic!("contract {name} must be an object"));

        let schema_version = obj
            .get("schemaVersion")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("contract {name} missing schemaVersion"));
        assert!(
            !schema_version.trim().is_empty(),
            "contract {name} schemaVersion is empty"
        );

        let version = obj
            .get("version")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("contract {name} missing version"));
        assert!(!version.is_empty(), "contract {name} version is empty");

        let schema_rel = obj
            .get("schemaPath")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("contract {name} missing schemaPath"));
        let schema_path = root.join(schema_rel);
        assert!(
            schema_path.is_file(),
            "contract {name} schemaPath does not exist: {}",
            schema_path.display()
        );
        let schema_raw = fs::read_to_string(&schema_path)
            .unwrap_or_else(|err| panic!("failed to read {}: {err}", schema_path.display()));
        let schema_json: Value = serde_json::from_str(&schema_raw)
            .unwrap_or_else(|err| panic!("failed to parse {}: {err}", schema_path.display()));
        assert!(
            schema_json.is_object(),
            "contract {name} schema must be a JSON object"
        );

        let spec_rel = obj
            .get("specPath")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("contract {name} missing specPath"));
        let spec_path = root.join(spec_rel);
        assert!(
            spec_path.is_file(),
            "contract {name} specPath does not exist: {}",
            spec_path.display()
        );
        let spec_raw = fs::read_to_string(&spec_path)
            .unwrap_or_else(|err| panic!("failed to read {}: {err}", spec_path.display()));
        assert!(
            !spec_raw.trim().is_empty(),
            "contract {name} specPath is empty: {}",
            spec_path.display()
        );
    }

    let peers = manifest
        .get("peers")
        .and_then(Value::as_object)
        .expect("peers must be a JSON object");
    assert!(!peers.is_empty(), "peers must not be empty");

    for (peer_name, peer) in peers {
        let obj = peer
            .as_object()
            .unwrap_or_else(|| panic!("peer {peer_name} must be an object"));
        let repo = obj
            .get("repository")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("peer {peer_name} missing repository"));
        assert!(
            repo.contains('/'),
            "peer {peer_name} repository must be owner/repo: {repo}"
        );
        let version_range = obj
            .get("versionRange")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("peer {peer_name} missing versionRange"));
        assert!(
            !version_range.trim().is_empty(),
            "peer {peer_name} versionRange is empty"
        );
        let peer_contracts = obj
            .get("contracts")
            .and_then(Value::as_array)
            .unwrap_or_else(|| panic!("peer {peer_name} missing contracts array"));
        assert!(
            !peer_contracts.is_empty(),
            "peer {peer_name} contracts array must not be empty"
        );
    }
}

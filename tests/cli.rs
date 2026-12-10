//! CLI output and fail-fast config path tests.

use std::process::Command;

const BIN: &str = env!("CARGO_BIN_EXE_service-controller");

#[test]
fn cli_help_version_and_missing_path_fail_fast() {
    let help = Command::new(BIN)
        .arg("--help")
        .env("RUST_LOG", "off")
        .output()
        .unwrap();
    assert!(help.status.success());
    let help_out = String::from_utf8_lossy(&help.stdout);
    assert!(help_out.contains("Usage: service-controller"), "{help_out}");
    assert!(
        help_out.contains("SERVICE_CONTROLLER_SERVICES_DIR"),
        "{help_out}"
    );

    let ver = Command::new(BIN)
        .arg("--version")
        .env("RUST_LOG", "off")
        .output()
        .unwrap();
    assert!(ver.status.success());
    assert_eq!(
        String::from_utf8_lossy(&ver.stdout).trim(),
        format!("service-controller {}", env!("CARGO_PKG_VERSION"))
    );

    let bad_flag = Command::new(BIN)
        .arg("--unknown-flag")
        .env("RUST_LOG", "off")
        .output()
        .unwrap();
    assert!(!bad_flag.status.success());
    assert!(String::from_utf8_lossy(&bad_flag.stderr).contains("--unknown-flag"));

    let missing = Command::new(BIN)
        .env_remove("SERVICE_CONTROLLER_SERVICES_DIR")
        .env_remove("RUST_LOG")
        .output()
        .unwrap();
    assert!(!missing.status.success());
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&missing.stdout),
        String::from_utf8_lossy(&missing.stderr)
    );
    assert!(
        combined.contains("SERVICE_CONTROLLER_SERVICES_DIR"),
        "{combined}"
    );
}

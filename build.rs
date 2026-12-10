//! Records the compiler's version for the `process.runtime.version` resource attribute, and
//! whether the target is one where the SDK flushes on `SIGTERM` and `SIGINT`.

fn main() {
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".into());
    let version = std::process::Command::new(rustc)
        .arg("--version")
        .output()
        .ok()
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .and_then(|v| v.split_whitespace().nth(1).map(str::to_owned))
        .unwrap_or_default();
    println!("cargo:rustc-env=TASALIO_RUSTC_VERSION={version}");
    println!("cargo:rerun-if-env-changed=RUSTC");

    // Where src/signals.rs knows the layout of `struct sigaction`: its handler comes first.
    let target = |name: &str| std::env::var(format!("CARGO_CFG_TARGET_{name}")).unwrap_or_default();
    println!("cargo:rustc-check-cfg=cfg(tasalio_signals)");
    if ["linux", "macos", "freebsd"].contains(&target("OS").as_str()) && !target("ARCH").starts_with("mips") {
        println!("cargo:rustc-cfg=tasalio_signals");
    }
}

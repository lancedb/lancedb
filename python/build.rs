// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::path::{Path, PathBuf};
use std::process::Command;

fn main() {
    pyo3_build_config::add_extension_module_link_args();
    emit_object_store_provider_fingerprint();
}

/// Record the parts of this build that an object store provider handed over
/// in a `PyCapsule` must match and that its capsule name carries (see
/// `src/object_store.rs`, which also lists the requirements the name cannot
/// carry, such as `lance-io` cargo features):
///
/// - `LANCEDB_LANCE_VERSION`: the locked `lance-io` version,
/// - `LANCEDB_OBJECT_STORE_VERSION`: the `object_store` version `lance-io` uses,
/// - `LANCEDB_RUSTC_VERSION`: the compiler, as `rustc --version` reports it.
///
/// Versions come from the workspace `Cargo.lock`, which Cargo resolves before
/// it runs any build script.
fn emit_object_store_provider_fingerprint() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let lock_path = find_lockfile(&manifest_dir).unwrap_or_else(|| {
        panic!(
            "Cargo.lock not found in {} or any parent directory",
            manifest_dir.display()
        )
    });
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed={}", lock_path.display());
    let lock = std::fs::read_to_string(&lock_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", lock_path.display()));
    let packages = parse_lockfile(&lock);
    let lance_io = single_package(&packages, "lance-io")
        .unwrap_or_else(|e| panic!("{}: {e}", lock_path.display()));
    let object_store = dependency_version(&packages, lance_io, "object_store")
        .unwrap_or_else(|e| panic!("{}: {e}", lock_path.display()));

    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    let output = Command::new(&rustc)
        .arg("--version")
        .output()
        .unwrap_or_else(|e| panic!("failed to run {rustc} --version: {e}"));
    let rustc_version = String::from_utf8(output.stdout).expect("rustc --version is UTF-8");
    let rustc_version = rustc_version.trim();
    let rustc_version = rustc_version
        .strip_prefix("rustc ")
        .unwrap_or(rustc_version);

    println!("cargo:rustc-env=LANCEDB_LANCE_VERSION={}", lance_io.version);
    println!("cargo:rustc-env=LANCEDB_OBJECT_STORE_VERSION={object_store}");
    println!("cargo:rustc-env=LANCEDB_RUSTC_VERSION={rustc_version}");
}

fn find_lockfile(start: &Path) -> Option<PathBuf> {
    start
        .ancestors()
        .map(|dir| dir.join("Cargo.lock"))
        .find(|path| path.is_file())
}

struct LockedPackage {
    name: String,
    version: String,
    /// Entries of `dependencies`: `"name"`, or `"name version"` when several
    /// versions of `name` are locked.
    dependencies: Vec<String>,
}

fn parse_lockfile(lock: &str) -> Vec<LockedPackage> {
    fn quoted(value: &str) -> Option<&str> {
        value.trim().strip_prefix('"')?.strip_suffix('"')
    }
    let mut packages = Vec::new();
    for block in lock.split("[[package]]").skip(1) {
        let mut name = None;
        let mut version = None;
        let mut dependencies = Vec::new();
        let mut in_dependencies = false;
        for line in block.lines() {
            let line = line.trim();
            if in_dependencies {
                if line == "]" {
                    in_dependencies = false;
                } else if let Some(dep) = quoted(line.trim_end_matches(',')) {
                    dependencies.push(dep.to_string());
                }
            } else if let Some(value) = line.strip_prefix("name = ") {
                name = quoted(value).map(str::to_string);
            } else if let Some(value) = line.strip_prefix("version = ") {
                version = quoted(value).map(str::to_string);
            } else if line == "dependencies = [" {
                in_dependencies = true;
            }
        }
        if let (Some(name), Some(version)) = (name, version) {
            packages.push(LockedPackage {
                name,
                version,
                dependencies,
            });
        }
    }
    packages
}

fn single_package<'a>(
    packages: &'a [LockedPackage],
    name: &str,
) -> Result<&'a LockedPackage, String> {
    let matches: Vec<_> = packages.iter().filter(|p| p.name == name).collect();
    match matches.as_slice() {
        [package] => Ok(package),
        [] => Err(format!("{name} is not locked")),
        _ => Err(format!(
            "{name} is locked at several versions; cannot tell which one object \
             store providers must match"
        )),
    }
}

/// The locked version of `package`'s dependency `name`.
fn dependency_version(
    packages: &[LockedPackage],
    package: &LockedPackage,
    name: &str,
) -> Result<String, String> {
    for dep in &package.dependencies {
        let mut parts = dep.split(' ');
        if parts.next() != Some(name) {
            continue;
        }
        // "name version" when several versions are locked, else just "name".
        return match parts.next() {
            Some(version) => Ok(version.to_string()),
            None => single_package(packages, name).map(|p| p.version.clone()),
        };
    }
    Err(format!("{} does not depend on {name}", package.name))
}

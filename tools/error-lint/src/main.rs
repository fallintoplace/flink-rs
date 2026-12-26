// SPDX-License-Identifier: MIT OR Apache-2.0
//! Checks that each crate exposes its public error types through `errors`.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use syn::{Item, UseTree, Visibility};

fn rust_files(directory: &Path, files: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path.is_dir() {
            rust_files(&path, files)?;
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
    Ok(())
}

fn error_name(name: &str) -> bool {
    name.ends_with("Error") || name.ends_with("Exception")
}

fn use_names(tree: &UseTree, names: &mut BTreeSet<String>) {
    match tree {
        UseTree::Path(path) => use_names(&path.tree, names),
        UseTree::Name(name) => {
            names.insert(name.ident.to_string());
        }
        UseTree::Rename(rename) => {
            names.insert(rename.rename.to_string());
        }
        UseTree::Group(group) => {
            for item in &group.items {
                use_names(item, names);
            }
        }
        UseTree::Glob(_) => {}
    }
}

fn public_errors(items: &[Item], errors: &mut Vec<String>) {
    for item in items {
        let declaration = match item {
            Item::Enum(item) => Some((&item.vis, &item.ident)),
            Item::Struct(item) => Some((&item.vis, &item.ident)),
            Item::Type(item) => Some((&item.vis, &item.ident)),
            _ => None,
        };
        if let Some((Visibility::Public(_), ident)) = declaration {
            let name = ident.to_string();
            if error_name(&name) {
                errors.push(name);
            }
        }
        if let Item::Mod(item) = item {
            let is_test = item.attrs.iter().any(|attribute| {
                attribute.path().is_ident("cfg")
                    && attribute
                        .parse_args::<syn::Ident>()
                        .is_ok_and(|ident| ident == "test")
            });
            if !is_test {
                if let Some((_, items)) = &item.content {
                    public_errors(items, errors);
                }
            }
        }
    }
}

fn check_crate(directory: &Path) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let source = directory.join("src");
    let catalog = source.join("errors.rs");
    let catalog_text = fs::read_to_string(&catalog)?;
    let catalog_ast = syn::parse_file(&catalog_text)?;
    let mut registered = BTreeSet::new();
    for item in &catalog_ast.items {
        if let Item::Use(item) = item {
            if matches!(item.vis, Visibility::Public(_)) {
                use_names(&item.tree, &mut registered);
            }
        }
    }
    let mut files = Vec::new();
    rust_files(&source, &mut files)?;
    files.sort();
    let mut problems = Vec::new();
    for file in files {
        let ast = syn::parse_file(&fs::read_to_string(&file)?)?;
        let mut errors = Vec::new();
        public_errors(&ast.items, &mut errors);
        for error in errors {
            if file == catalog {
                registered.insert(error);
            } else if !registered.contains(&error) {
                problems.push(format!(
                    "{}: {error} is missing from errors.rs",
                    file.display()
                ));
            }
        }
    }
    Ok(problems)
}

fn run() -> Result<bool, Box<dyn std::error::Error>> {
    let root = std::env::args_os()
        .nth(1)
        .map_or_else(|| PathBuf::from("."), PathBuf::from);
    let mut crates = fs::read_dir(root.join("crates"))?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<_>, _>>()?;
    crates.sort();
    let mut problems = Vec::new();
    for directory in crates
        .into_iter()
        .filter(|path| path.join("Cargo.toml").is_file())
    {
        problems.extend(check_crate(&directory)?);
    }
    for problem in &problems {
        eprintln!("{problem}");
    }
    Ok(problems.is_empty())
}

fn main() -> ExitCode {
    match run() {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

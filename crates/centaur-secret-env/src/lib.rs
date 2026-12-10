//! Secrets from mounted files.
//!
//! A service that reads a secret from environment variable `X` also accepts
//! `X_FILE`, the path of a file whose content is the value. A database URL in
//! `NAME_URL` takes its password from the file named by `NAME_PASSWORD_FILE`,
//! so the URL itself carries none. This lets a deployment mount secrets as
//! files (a CSI volume, a projected Secret) instead of placing them in the
//! pod spec's environment. Plain environment values keep working.
//!
//! The rules, the same for every service:
//!
//! - The file's content is the value, with trailing line breaks removed.
//! - `X` and `X_FILE` both set is an error. An empty `X` counts as unset.
//! - A file that is missing, unreadable, empty or not text is an error.
//! - A password file beside a URL that is unset, cannot take a password or
//!   already has one is an error.
//! - An error names the variable and the path, never any content.
//!
//! A binary calls [`install`] first thing in `main`, before it starts a
//! runtime or parses its arguments. The resolved values are placed in the
//! process environment, so every existing reader of `X` (clap's `env`,
//! `std::env::var`, a library such as a Postgres client reading `PGPASSWORD`)
//! sees them without knowing where they came from.
//!
//! A child process inherits that environment, values read from files
//! included, exactly as it inherits plain values. A service that starts
//! another program therefore strips them from that child first:
//! [`secret_vars`] lists the variables of a spec that hold a value.
//!
//! Variables the binary does not list can be named at deploy time in
//! [`EXTRA_VARS`].

use std::{
    collections::BTreeSet,
    env,
    ffi::OsString,
    fs, io,
    path::{Path, PathBuf},
};

use thiserror::Error;
use url::Url;

/// Names more variables that accept `X_FILE`, separated by commas or white
/// space. For secrets a service reads under names it only learns from its
/// configuration, such as a webhook's signing secret.
pub const EXTRA_VARS: &str = "CENTAUR_SECRET_FILE_VARS";

/// A database URL variable and the variable naming its password file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DatabaseUrl {
    pub url: &'static str,
    pub password_file: &'static str,
}

impl DatabaseUrl {
    pub const fn new(url: &'static str, password_file: &'static str) -> Self {
        Self { url, password_file }
    }
}

/// What one binary reads from files.
#[derive(Clone, Copy, Debug, Default)]
pub struct Spec<'a> {
    /// Variables `X` that accept `X_FILE`.
    pub secrets: &'a [&'a str],
    /// Database URLs that accept a password file.
    pub database_urls: &'a [DatabaseUrl],
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum Error {
    #[error("{var} and {var}_FILE are both set; set only one of them")]
    Both { var: String },
    #[error("{file_var} is set but empty; it must name a file")]
    EmptyPath { file_var: String },
    #[error("{file_var} names a file that cannot be read ({kind}): {}", path.display())]
    Unreadable {
        file_var: String,
        path: PathBuf,
        kind: io::ErrorKind,
    },
    #[error("{file_var} names an empty file: {}", path.display())]
    EmptyFile { file_var: String, path: PathBuf },
    #[error("{file_var} names a file whose content is not text without NUL bytes: {}", path.display())]
    NotText { file_var: String, path: PathBuf },
    #[error("{file_var} is set but {url_var} is not")]
    UrlMissing { file_var: String, url_var: String },
    #[error("{url_var} is not a URL that can take the password from {file_var}")]
    UrlInvalid { file_var: String, url_var: String },
    #[error(
        "{url_var} already contains a password and {file_var} is set; remove the password from the URL"
    )]
    PasswordInUrl { file_var: String, url_var: String },
    #[error("{EXTRA_VARS} lists {name:?}, which is not a variable name")]
    InvalidName { name: String },
}

/// Resolve `spec` against the process environment and write the results back
/// into it: `X` for each `X_FILE`, and each database URL with its password.
///
/// # Safety
///
/// This writes the process environment, which is only sound while no other
/// thread can read or write it. Call it at the top of `main`, before a
/// runtime, a thread or a child process is started.
pub unsafe fn install(spec: &Spec<'_>) -> Result<(), Error> {
    for (name, value) in resolve(spec, |name| env::var_os(name))? {
        // SAFETY: the caller guarantees no other thread exists.
        unsafe { env::set_var(name, value) };
    }
    Ok(())
}

/// The variables to set for `spec`, given a way to look a variable up.
/// Returns nothing for a variable that has no file.
pub fn resolve(
    spec: &Spec<'_>,
    lookup: impl Fn(&str) -> Option<OsString>,
) -> Result<Vec<(String, String)>, Error> {
    let mut names: Vec<String> = Vec::new();
    let mut seen = BTreeSet::new();
    let extra = lookup(EXTRA_VARS).unwrap_or_default();
    let extra = extra.to_string_lossy();
    let extra = extra
        .split(|c: char| c == ',' || c.is_whitespace())
        .filter(|name| !name.is_empty());
    for name in spec.secrets.iter().copied().chain(extra) {
        if !is_variable_name(name) {
            return Err(Error::InvalidName {
                name: name.to_owned(),
            });
        }
        if seen.insert(name) {
            names.push(name.to_owned());
        }
    }

    let mut resolved = Vec::new();
    for name in names {
        if let Some(value) = secret_from_file(&name, &lookup)? {
            resolved.push((name, value));
        }
    }
    for database in spec.database_urls {
        let Some(password) = read_file_var(database.password_file, &lookup)? else {
            continue;
        };
        let url = lookup(database.url)
            .filter(|url| !url.is_empty())
            .ok_or_else(|| Error::UrlMissing {
                file_var: database.password_file.to_owned(),
                url_var: database.url.to_owned(),
            })?;
        let url = add_password(
            &url.to_string_lossy(),
            &password,
            database.url,
            database.password_file,
        )?;
        resolved.push((database.url.to_owned(), url));
    }
    Ok(resolved)
}

/// The variables of `spec` that hold a secret value once [`install`] has
/// run: each secret, each database URL, and each name listed in
/// [`EXTRA_VARS`]. A process removes these from the environment of a child
/// that has no use for them. The `X_FILE` variables are not listed; they hold
/// paths.
pub fn secret_vars(spec: &Spec<'_>, lookup: impl Fn(&str) -> Option<OsString>) -> Vec<String> {
    let extra = lookup(EXTRA_VARS).unwrap_or_default();
    let extra = extra.to_string_lossy();
    let extra = extra
        .split(|c: char| c == ',' || c.is_whitespace())
        .filter(|name| is_variable_name(name));
    let mut seen = BTreeSet::new();
    spec.secrets
        .iter()
        .copied()
        .chain(spec.database_urls.iter().map(|database| database.url))
        .chain(extra)
        .filter(|name| seen.insert(*name))
        .map(str::to_owned)
        .collect()
}

/// The value of secret `name`: the content of the file `{name}_FILE` names
/// when that is set, otherwise the plain variable. `None` when neither is
/// set (an empty plain value counts as unset).
pub fn secret(
    name: &str,
    lookup: impl Fn(&str) -> Option<OsString>,
) -> Result<Option<String>, Error> {
    Ok(match secret_from_file(name, &lookup)? {
        Some(value) => Some(value),
        None => lookup(name)
            .filter(|value| !value.is_empty())
            .map(|value| value.to_string_lossy().into_owned()),
    })
}

/// The content of the file `{name}_FILE` names, or `None` when it is unset.
fn secret_from_file(
    name: &str,
    lookup: impl Fn(&str) -> Option<OsString>,
) -> Result<Option<String>, Error> {
    let Some(value) = read_file_var(&format!("{name}_FILE"), &lookup)? else {
        return Ok(None);
    };
    if lookup(name).is_some_and(|plain| !plain.is_empty()) {
        return Err(Error::Both {
            var: name.to_owned(),
        });
    }
    Ok(Some(value))
}

/// `url` with the password from the file that process variable
/// `password_file_var` names, or `url` unchanged when that variable is unset.
/// For a URL given as a command-line flag rather than in the environment;
/// `url_name` is what an error calls it (for example `--database-url`).
pub fn url_with_password_file(
    url: &str,
    url_name: &str,
    password_file_var: &str,
) -> Result<String, Error> {
    add_password_from(url, url_name, password_file_var, |name| env::var_os(name))
}

fn add_password_from(
    url: &str,
    url_name: &str,
    password_file_var: &str,
    lookup: impl Fn(&str) -> Option<OsString>,
) -> Result<String, Error> {
    match read_file_var(password_file_var, lookup)? {
        Some(password) => add_password(url, &password, url_name, password_file_var),
        None => Ok(url.to_owned()),
    }
}

fn add_password(url: &str, password: &str, url_var: &str, file_var: &str) -> Result<String, Error> {
    let invalid = || Error::UrlInvalid {
        file_var: file_var.to_owned(),
        url_var: url_var.to_owned(),
    };
    let mut parsed = Url::parse(url).map_err(|_| invalid())?;
    if parsed
        .password()
        .is_some_and(|password| !password.is_empty())
        || parsed.query_pairs().any(|(key, _)| key == "password")
    {
        return Err(Error::PasswordInUrl {
            file_var: file_var.to_owned(),
            url_var: url_var.to_owned(),
        });
    }
    // Every byte outside the unreserved set is escaped here, `%` included:
    // the URL setter leaves a `%` as it is, and a client would then decode a
    // password such as `a%41` to something else.
    let mut encoded = String::with_capacity(password.len());
    for byte in password.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    parsed
        .set_password(Some(&encoded))
        .map_err(|()| invalid())?;
    Ok(parsed.into())
}

/// The content of the file variable `file_var` names, or `None` when the
/// variable is unset.
fn read_file_var(
    file_var: &str,
    lookup: impl Fn(&str) -> Option<OsString>,
) -> Result<Option<String>, Error> {
    let Some(path) = lookup(file_var) else {
        return Ok(None);
    };
    if path.is_empty() {
        return Err(Error::EmptyPath {
            file_var: file_var.to_owned(),
        });
    }
    read_file(file_var, Path::new(&path)).map(Some)
}

fn read_file(file_var: &str, path: &Path) -> Result<String, Error> {
    let bytes = fs::read(path).map_err(|error| Error::Unreadable {
        file_var: file_var.to_owned(),
        path: path.to_owned(),
        kind: error.kind(),
    })?;
    let not_text = || Error::NotText {
        file_var: file_var.to_owned(),
        path: path.to_owned(),
    };
    let content = String::from_utf8(bytes).map_err(|_| not_text())?;
    let value = content.trim_end_matches(['\n', '\r']);
    if value.is_empty() {
        return Err(Error::EmptyFile {
            file_var: file_var.to_owned(),
            path: path.to_owned(),
        });
    }
    if value.contains('\0') {
        return Err(not_text());
    }
    Ok(value.to_owned())
}

fn is_variable_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[cfg(test)]
mod tests;

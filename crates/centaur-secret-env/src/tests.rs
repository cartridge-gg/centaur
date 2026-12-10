use std::{collections::HashMap, ffi::OsString, fs, path::Path};

use tempfile::TempDir;

use super::*;

const FAKE: &str = "fake-value-for-tests";

#[derive(Default)]
struct Env(HashMap<String, OsString>);

impl Env {
    fn set(mut self, name: &str, value: impl Into<OsString>) -> Self {
        self.0.insert(name.to_owned(), value.into());
        self
    }

    fn lookup(&self) -> impl Fn(&str) -> Option<OsString> + '_ {
        |name| self.0.get(name).cloned()
    }
}

fn file(dir: &TempDir, name: &str, content: impl AsRef<[u8]>) -> OsString {
    let path = dir.path().join(name);
    fs::write(&path, content).unwrap();
    path.into_os_string()
}

const SPEC: Spec<'static> = Spec {
    secrets: &["API_KEY", "PGPASSWORD"],
    database_urls: &[DatabaseUrl::new("DATABASE_URL", "DATABASE_PASSWORD_FILE")],
};

fn resolve_spec(env: &Env) -> Result<Vec<(String, String)>, Error> {
    resolve(&SPEC, env.lookup())
}

fn pair(name: &str, value: &str) -> (String, String) {
    (name.to_owned(), value.to_owned())
}

#[test]
fn a_file_supplies_the_value_without_its_trailing_line_break() {
    let dir = TempDir::new().unwrap();
    for content in [
        FAKE.to_owned(),
        format!("{FAKE}\n"),
        format!("{FAKE}\r\n"),
        format!("{FAKE}\n\n"),
    ] {
        let env = Env::default().set("API_KEY_FILE", file(&dir, "key", content));
        assert_eq!(resolve_spec(&env).unwrap(), [pair("API_KEY", FAKE)]);
    }
}

#[test]
fn only_trailing_line_breaks_are_removed() {
    let dir = TempDir::new().unwrap();
    let env = Env::default().set("API_KEY_FILE", file(&dir, "key", " a\nb \n"));
    assert_eq!(resolve_spec(&env).unwrap(), [pair("API_KEY", " a\nb ")]);
}

#[test]
fn a_plain_value_is_left_alone() {
    let env = Env::default().set("API_KEY", FAKE);
    assert_eq!(resolve_spec(&env).unwrap(), []);
    assert_eq!(
        secret("API_KEY", env.lookup()).unwrap().as_deref(),
        Some(FAKE)
    );
}

#[test]
fn nothing_set_resolves_to_nothing() {
    let env = Env::default();
    assert_eq!(resolve_spec(&env).unwrap(), []);
    assert_eq!(secret("API_KEY", env.lookup()).unwrap(), None);
}

#[test]
fn a_value_and_a_file_together_are_refused() {
    let dir = TempDir::new().unwrap();
    let env = Env::default()
        .set("API_KEY", "plain-fake")
        .set("API_KEY_FILE", file(&dir, "key", FAKE));
    assert_eq!(
        resolve_spec(&env).unwrap_err(),
        Error::Both {
            var: "API_KEY".to_owned()
        }
    );
}

#[test]
fn an_empty_plain_value_counts_as_unset() {
    let dir = TempDir::new().unwrap();
    let env = Env::default()
        .set("API_KEY", "")
        .set("API_KEY_FILE", file(&dir, "key", FAKE));
    assert_eq!(resolve_spec(&env).unwrap(), [pair("API_KEY", FAKE)]);
}

#[test]
fn a_missing_file_is_refused() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("absent");
    let env = Env::default().set("API_KEY_FILE", path.clone());
    assert_eq!(
        resolve_spec(&env).unwrap_err(),
        Error::Unreadable {
            file_var: "API_KEY_FILE".to_owned(),
            path,
            kind: io::ErrorKind::NotFound,
        }
    );
}

#[test]
fn an_unreadable_file_is_refused() {
    // A directory cannot be read as a file, whoever runs the test.
    let dir = TempDir::new().unwrap();
    let env = Env::default().set("API_KEY_FILE", dir.path());
    assert!(matches!(
        resolve_spec(&env).unwrap_err(),
        Error::Unreadable { file_var, .. } if file_var == "API_KEY_FILE"
    ));
}

#[test]
fn an_empty_file_is_refused() {
    let dir = TempDir::new().unwrap();
    for content in ["", "\n", "\r\n\n"] {
        let path = file(&dir, "key", content);
        let env = Env::default().set("API_KEY_FILE", path.clone());
        assert_eq!(
            resolve_spec(&env).unwrap_err(),
            Error::EmptyFile {
                file_var: "API_KEY_FILE".to_owned(),
                path: path.into(),
            }
        );
    }
}

#[test]
fn an_empty_file_variable_is_refused() {
    let env = Env::default().set("API_KEY_FILE", "");
    assert_eq!(
        resolve_spec(&env).unwrap_err(),
        Error::EmptyPath {
            file_var: "API_KEY_FILE".to_owned()
        }
    );
}

#[test]
fn content_that_is_not_text_is_refused() {
    let dir = TempDir::new().unwrap();
    for content in [&b"\xff\xfe"[..], &b"fake\0value"[..]] {
        let env = Env::default().set("API_KEY_FILE", file(&dir, "key", content));
        assert!(matches!(
            resolve_spec(&env).unwrap_err(),
            Error::NotText { file_var, .. } if file_var == "API_KEY_FILE"
        ));
    }
}

#[test]
fn errors_name_the_variable_and_never_the_content() {
    let dir = TempDir::new().unwrap();
    let both = Env::default()
        .set("API_KEY", "plain-fake-content")
        .set("API_KEY_FILE", file(&dir, "key", "file-fake-content"));
    let with_password = Env::default()
        .set(
            "DATABASE_URL",
            "postgres://app:url-fake-content@db.invalid/app",
        )
        .set(
            "DATABASE_PASSWORD_FILE",
            file(&dir, "pw", "file-fake-content"),
        );
    let not_a_url = Env::default().set("DATABASE_URL", "url-fake-content").set(
        "DATABASE_PASSWORD_FILE",
        file(&dir, "pw", "file-fake-content"),
    );
    let not_text = Env::default().set("API_KEY_FILE", file(&dir, "nul", "fake-content\0"));
    for (env, variable) in [
        (both, "API_KEY"),
        (with_password, "DATABASE_PASSWORD_FILE"),
        (not_a_url, "DATABASE_URL"),
        (not_text, "API_KEY_FILE"),
    ] {
        let error = resolve_spec(&env).unwrap_err();
        for text in [error.to_string(), format!("{error:?}")] {
            assert!(text.contains(variable), "{text}");
            assert!(!text.contains("fake-content"), "{text}");
        }
    }
}

#[test]
fn a_password_file_completes_a_database_url() {
    let dir = TempDir::new().unwrap();
    let env = Env::default()
        .set(
            "DATABASE_URL",
            "postgres://app@db.invalid:5432/app?sslmode=verify-full",
        )
        .set("DATABASE_PASSWORD_FILE", file(&dir, "pw", "fake-pw\n"));
    assert_eq!(
        resolve_spec(&env).unwrap(),
        [pair(
            "DATABASE_URL",
            "postgres://app:fake-pw@db.invalid:5432/app?sslmode=verify-full"
        )]
    );
}

#[test]
fn a_password_is_percent_encoded_and_decodes_to_itself() {
    let dir = TempDir::new().unwrap();
    let password = "f@ke:p/w?#%&= +é%41";
    let env = Env::default()
        .set("DATABASE_URL", "postgres://app@db.invalid/app")
        .set("DATABASE_PASSWORD_FILE", file(&dir, "pw", password));
    let resolved = resolve_spec(&env).unwrap();
    let url = Url::parse(&resolved[0].1).unwrap();
    assert_eq!(url.username(), "app");
    assert_eq!(url.host_str(), Some("db.invalid"));
    assert_eq!(url.path(), "/app");
    let decoded = percent_decode(url.password().unwrap());
    assert_eq!(decoded, password);
}

fn percent_decode(text: &str) -> String {
    let mut bytes = Vec::new();
    let mut rest = text.as_bytes();
    while let Some((&byte, tail)) = rest.split_first() {
        if byte == b'%' {
            let hex = std::str::from_utf8(&tail[..2]).unwrap();
            bytes.push(u8::from_str_radix(hex, 16).unwrap());
            rest = &tail[2..];
        } else {
            bytes.push(byte);
            rest = tail;
        }
    }
    String::from_utf8(bytes).unwrap()
}

#[test]
fn a_database_url_without_a_password_file_is_left_alone() {
    let env = Env::default().set("DATABASE_URL", "postgres://app:fake-pw@db.invalid/app");
    assert_eq!(resolve_spec(&env).unwrap(), []);
}

#[test]
fn a_password_in_the_url_and_a_password_file_are_refused() {
    let dir = TempDir::new().unwrap();
    for url in [
        "postgres://app:fake-pw@db.invalid/app",
        "postgres://app@db.invalid/app?password=fake-pw",
    ] {
        let env = Env::default()
            .set("DATABASE_URL", url)
            .set("DATABASE_PASSWORD_FILE", file(&dir, "pw", "fake-pw"));
        assert_eq!(
            resolve_spec(&env).unwrap_err(),
            Error::PasswordInUrl {
                file_var: "DATABASE_PASSWORD_FILE".to_owned(),
                url_var: "DATABASE_URL".to_owned(),
            }
        );
    }
}

#[test]
fn a_password_file_without_its_url_is_refused() {
    let dir = TempDir::new().unwrap();
    for env in [Env::default(), Env::default().set("DATABASE_URL", "")] {
        let env = env.set("DATABASE_PASSWORD_FILE", file(&dir, "pw", "fake-pw"));
        assert_eq!(
            resolve_spec(&env).unwrap_err(),
            Error::UrlMissing {
                file_var: "DATABASE_PASSWORD_FILE".to_owned(),
                url_var: "DATABASE_URL".to_owned(),
            }
        );
    }
}

#[test]
fn a_url_that_cannot_take_a_password_is_refused() {
    let dir = TempDir::new().unwrap();
    for url in ["host=db.invalid user=app", "not a url", "mailto:app"] {
        let env = Env::default()
            .set("DATABASE_URL", url)
            .set("DATABASE_PASSWORD_FILE", file(&dir, "pw", "fake-pw"));
        assert_eq!(
            resolve_spec(&env).unwrap_err(),
            Error::UrlInvalid {
                file_var: "DATABASE_PASSWORD_FILE".to_owned(),
                url_var: "DATABASE_URL".to_owned(),
            }
        );
    }
}

#[test]
fn a_bad_password_file_is_refused_like_any_other_file() {
    let dir = TempDir::new().unwrap();
    let env = Env::default()
        .set("DATABASE_URL", "postgres://app@db.invalid/app")
        .set("DATABASE_PASSWORD_FILE", file(&dir, "pw", "\n"));
    assert!(matches!(
        resolve_spec(&env).unwrap_err(),
        Error::EmptyFile { file_var, .. } if file_var == "DATABASE_PASSWORD_FILE"
    ));
    let env = Env::default()
        .set("DATABASE_URL", "postgres://app@db.invalid/app")
        .set("DATABASE_PASSWORD_FILE", dir.path().join("absent"));
    assert!(matches!(
        resolve_spec(&env).unwrap_err(),
        Error::Unreadable { file_var, .. } if file_var == "DATABASE_PASSWORD_FILE"
    ));
}

#[test]
fn a_url_password_file_and_a_general_password_file_work_together() {
    let dir = TempDir::new().unwrap();
    let env = Env::default()
        .set("DATABASE_URL", "postgres://app@db.invalid/app")
        .set("DATABASE_PASSWORD_FILE", file(&dir, "pw", "fake-pw"))
        .set("PGPASSWORD_FILE", file(&dir, "pgpw", "fake-pw"));
    assert_eq!(
        resolve_spec(&env).unwrap(),
        [
            pair("PGPASSWORD", "fake-pw"),
            pair("DATABASE_URL", "postgres://app:fake-pw@db.invalid/app"),
        ]
    );
}

#[test]
fn extra_variables_are_named_at_deploy_time() {
    let dir = TempDir::new().unwrap();
    let env = Env::default()
        .set(EXTRA_VARS, "HOOK_SECRET, OTHER_TOKEN\nAPI_KEY")
        .set("HOOK_SECRET_FILE", file(&dir, "hook", FAKE))
        .set("UNLISTED_FILE", file(&dir, "unlisted", FAKE));
    assert_eq!(resolve_spec(&env).unwrap(), [pair("HOOK_SECRET", FAKE)]);
}

#[test]
fn an_extra_variable_follows_the_same_rules() {
    let dir = TempDir::new().unwrap();
    let env = Env::default()
        .set(EXTRA_VARS, "HOOK_SECRET")
        .set("HOOK_SECRET", "plain-fake")
        .set("HOOK_SECRET_FILE", file(&dir, "hook", FAKE));
    assert_eq!(
        resolve_spec(&env).unwrap_err(),
        Error::Both {
            var: "HOOK_SECRET".to_owned()
        }
    );
}

#[test]
fn an_extra_name_that_is_not_a_variable_name_is_refused() {
    for name in ["1ST", "A=B", "A-B", "É"] {
        let env = Env::default().set(EXTRA_VARS, name);
        assert_eq!(
            resolve_spec(&env).unwrap_err(),
            Error::InvalidName {
                name: name.to_owned()
            }
        );
    }
}

#[test]
fn a_flag_url_takes_its_password_from_a_file() {
    let dir = TempDir::new().unwrap();
    let password = file(&dir, "pw", "fake-pw\n");
    let lookup = |name: &str| (name == "FLAG_PASSWORD_FILE").then(|| password.clone());
    let with = |url| add_password_from(url, "--database-url", "FLAG_PASSWORD_FILE", lookup);
    assert_eq!(
        with("postgres://app@db.invalid/app").unwrap(),
        "postgres://app:fake-pw@db.invalid/app"
    );
    assert_eq!(
        with("postgres://app:fake-pw@db.invalid/app").unwrap_err(),
        Error::PasswordInUrl {
            file_var: "FLAG_PASSWORD_FILE".to_owned(),
            url_var: "--database-url".to_owned(),
        }
    );
    let unset = |_: &str| None;
    assert_eq!(
        add_password_from(
            "postgres://app:fake-pw@db.invalid/app",
            "--database-url",
            "FLAG_PASSWORD_FILE",
            unset
        )
        .unwrap(),
        "postgres://app:fake-pw@db.invalid/app"
    );
}

#[test]
fn install_writes_the_process_environment() {
    // The names are this test's own, and no other test in this crate reads
    // the process environment, so writing it here races with nothing.
    let dir = TempDir::new().unwrap();
    let key_file = file(&dir, "key", format!("{FAKE}\n"));
    let password_file = file(&dir, "pw", "fake-pw");
    let spec = Spec {
        secrets: &["SECRET_ENV_INSTALL_TEST_KEY"],
        database_urls: &[DatabaseUrl::new(
            "SECRET_ENV_INSTALL_TEST_URL",
            "SECRET_ENV_INSTALL_TEST_PASSWORD_FILE",
        )],
    };
    // SAFETY: see above.
    unsafe {
        env::set_var("SECRET_ENV_INSTALL_TEST_KEY_FILE", &key_file);
        env::set_var(
            "SECRET_ENV_INSTALL_TEST_URL",
            "postgres://app@db.invalid/app",
        );
        env::set_var("SECRET_ENV_INSTALL_TEST_PASSWORD_FILE", &password_file);
        install(&spec).unwrap();
    }
    assert_eq!(env::var("SECRET_ENV_INSTALL_TEST_KEY").unwrap(), FAKE);
    assert_eq!(
        env::var("SECRET_ENV_INSTALL_TEST_URL").unwrap(),
        "postgres://app:fake-pw@db.invalid/app"
    );
    // The file variables stay, so a second install is refused rather than
    // silently doubling up.
    assert_eq!(
        unsafe { install(&spec) }.unwrap_err(),
        Error::Both {
            var: "SECRET_ENV_INSTALL_TEST_KEY".to_owned()
        }
    );
    assert!(Path::new(&key_file).exists());
}

#[test]
fn the_variables_that_hold_a_value_are_listed_for_a_child_to_drop() {
    let env = Env::default().set(EXTRA_VARS, "HOOK_SECRET, API_KEY\nnot-a-name");
    assert_eq!(
        secret_vars(&SPEC, env.lookup()),
        ["API_KEY", "PGPASSWORD", "DATABASE_URL", "HOOK_SECRET"]
    );
    assert_eq!(
        secret_vars(&SPEC, Env::default().lookup()),
        ["API_KEY", "PGPASSWORD", "DATABASE_URL"]
    );
}

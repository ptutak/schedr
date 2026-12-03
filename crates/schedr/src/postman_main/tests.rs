use super::*;

fn call(args: &[&str], env: &[(&str, &str)], files: &[(&str, &str)]) -> (u8, String, String) {
    let env: BTreeMap<String, String> = env
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let files: BTreeMap<PathBuf, String> = files
        .iter()
        .map(|(p, c)| (PathBuf::from(p), (*c).to_owned()))
        .collect();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(
        std::iter::once("schedr-postman")
            .chain(args.iter().copied())
            .map(OsString::from),
        &env,
        |path| {
            files
                .get(path)
                .cloned()
                .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))
        },
        false,
        &mut out,
        &mut err,
    );
    (
        code,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

/// Decision note 80: `keys new` writes the private key and prints the public one; a file there
/// already is never overwritten.
#[test]
fn keys_new_writes_the_key_and_prints_its_public_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("postman.key");
    let file = path.to_str().unwrap();
    let (code, out, err) = call(&["keys", "new", file], &[], &[]);
    assert_eq!(code, 0, "{err}");
    let public = out.lines().next().unwrap();
    assert_eq!(
        schedr_postman::keys::Keys::read(&path).unwrap().public(),
        public
    );
    assert!(out.contains("[[postman.peers]]"), "{out}");
    let (code, _, err) = call(&["keys", "new", file], &[], &[]);
    assert_eq!(code, 1);
    assert!(err.contains("postman.key"), "{err}");
}

/// Decision note 80: run without `[postman] id`, it says which key to set and exits.
#[test]
fn a_postman_without_its_id_says_what_to_set() {
    let config = "[postman]\nfederation = \"acme\"\n\
                  [[postman.deployments]]\nname = \"eu\"\nurl = \"http://127.0.0.1:1\"\n";
    let (code, _, err) = call(&["--config", "/p.toml"], &[], &[("/p.toml", config)]);
    assert_eq!(code, 1);
    assert!(err.contains("[postman] id is not set"), "{err}");
    let (code, _, err) = call(&["--config", "/none.toml"], &[], &[]);
    assert_eq!(code, 1, "a missing file named is refused: {err}");
}

#[test]
fn its_version_and_usage_answer() {
    let (code, out, _) = call(&["--version"], &[], &[]);
    assert_eq!(code, 0);
    assert!(out.contains(VERSION), "{out}");
    let (code, _, err) = call(&["keys"], &[], &[]);
    assert_eq!(code, 2, "{err}");
}

/// agy's review of M5.4d: an `https://` deployment with no certificate to present (mesh mode)
/// is refused at the start, saying what to set.
#[test]
fn an_https_deployment_without_a_certificate_is_refused_at_the_start() {
    let config = "[postman]\nid = \"p1\"\nfederation = \"acme\"\n[tls]\nmode = \"mesh\"\n\
                  [ops]\nport = 0\n\
                  [[postman.deployments]]\nname = \"eu\"\nurl = \"https://127.0.0.1:1\"\n";
    let (code, _, err) = call(&["--config", "/p.toml"], &[], &[("/p.toml", config)]);
    assert_eq!(code, 1);
    assert!(
        err.contains("`eu` is reached over mTLS (https://)"),
        "{err}"
    );
    assert!(err.contains("use http:// in a mesh"), "{err}");
}

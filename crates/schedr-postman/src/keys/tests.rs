use pretty_assertions::assert_eq;

use super::*;

#[test]
fn a_key_made_is_read_back_signs_and_its_public_key_verifies() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("postman.key");
    let made = Keys::create(&path).unwrap();
    let bits = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    assert_eq!(bits, 0o600);
    let read = Keys::read(&path).unwrap();
    assert_eq!(read.public(), made.public());
    assert!(is_public_key(&made.public()));
    let signature = read.sign(b"orders.paid");
    assert!(verify(&made.public(), b"orders.paid", &signature));
    assert!(!verify(&made.public(), b"orders.refunded", &signature));
    assert!(!verify("not base64!", b"orders.paid", &signature));
    let error = Keys::create(&path).unwrap_err().to_string();
    assert!(error.contains("postman.key"), "never overwritten: {error}");
}

/// Decision note 80: a key `openssl genpkey -algorithm ed25519` wrote (PKCS#8 v1) reads as well.
#[test]
fn a_key_openssl_made_reads() {
    // `openssl genpkey -algorithm ed25519` (OpenSSL 3), its private key RFC 8032's test 1.
    let pem = "-----BEGIN PRIVATE KEY-----\n\
               MC4CAQAwBQYDK2VwBCIEIJ1hsZ3v/VpguoRK9JLsLMREScVpezJpGXA7rAMcrn9g\n\
               -----END PRIVATE KEY-----\n";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("openssl.key");
    std::fs::write(&path, pem).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let keys = Keys::read(&path).unwrap();
    assert_eq!(
        keys.public(),
        "11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo="
    );
}

#[test]
fn a_key_others_can_read_or_that_isnt_one_is_refused_saying_what_to_do() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("postman.key");
    Keys::create(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
    let error = Keys::read(&path).unwrap_err().to_string();
    assert!(
        error.contains("can be read by others (mode 640)"),
        "{error}"
    );
    assert!(error.contains("chmod 600"), "{error}");
    let other = dir.path().join("cert.pem");
    std::fs::write(
        &other,
        "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    std::fs::set_permissions(&other, std::fs::Permissions::from_mode(0o600)).unwrap();
    let error = Keys::read(&other).unwrap_err().to_string();
    assert!(error.contains("isn't an Ed25519 private key"), "{error}");
    assert!(error.contains("schedr-postman keys new"), "{error}");
    let missing = Keys::read(&dir.path().join("none"))
        .unwrap_err()
        .to_string();
    assert!(missing.contains("none"), "{missing}");
}

/// agy's review of M5.4d: a key path that isn't a regular file is refused, never waited on.
#[test]
fn a_key_that_isnt_a_regular_file_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let error = Keys::read(dir.path()).unwrap_err().to_string();
    assert!(error.contains("not a regular file"), "{error}");
}

/// agy's second review of M5.4d: a FIFO at the key's path is refused at once, never waited on.
#[test]
fn a_key_path_that_is_a_fifo_is_refused_without_waiting() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("postman.key");
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &path,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::from_raw_mode(0o600),
        0,
    )
    .unwrap();
    let error = Keys::read(&path).unwrap_err().to_string();
    assert!(error.contains("not a regular file"), "{error}");
}

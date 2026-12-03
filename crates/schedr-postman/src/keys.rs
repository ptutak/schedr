//! The postman's Ed25519 key pair (decision note 80): a PKCS#8 PEM file only its owner reads,
//! made by `schedr-postman keys new` or by `openssl genpkey -algorithm ed25519`; its public key,
//! base64, is what other federations' postmen list as a peer's.

use std::io::Write as _;
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};

use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair as _};
use base64::Engine as _;
use rustls::pki_types::PrivatePkcs8KeyDer;
use rustls::pki_types::pem::PemObject as _;

/// What is wrong with a key file, naming it and what to do.
#[derive(Debug, thiserror::Error)]
pub enum KeyError {
    /// The file can't be read or written.
    #[error("{path}: {error}")]
    Io {
        /// The key file.
        path: PathBuf,
        /// What failed.
        error: std::io::Error,
    },
    /// Others may read it.
    #[error(
        "{path} can be read by others (mode {mode:o}): a private key is its owner's alone; \
         `chmod 600` it"
    )]
    Readable {
        /// The key file.
        path: PathBuf,
        /// Its permission bits.
        mode: u32,
    },
    /// It isn't an Ed25519 private key in a PKCS#8 PEM file.
    #[error(
        "{path} isn't an Ed25519 private key in a PKCS#8 PEM file ({why}): make one with \
         `schedr-postman keys new {path}` or `openssl genpkey -algorithm ed25519 -out {path}`"
    )]
    NotAKey {
        /// The key file.
        path: PathBuf,
        /// What the reading said.
        why: String,
    },
    /// Making a key failed.
    #[error("making a key pair failed: {0}")]
    Generate(String),
}

/// A postman's key pair.
#[derive(Debug)]
pub struct Keys {
    pair: Ed25519KeyPair,
}

impl Keys {
    /// Reads the key at `path`: a regular file only its owner may read, holding an Ed25519
    /// private key as PKCS#8 PEM (`PRIVATE KEY`).
    ///
    /// # Errors
    ///
    /// [`KeyError`] naming the file and what is wrong.
    pub fn read(path: &Path) -> Result<Self, KeyError> {
        let io = |error| KeyError::Io {
            path: path.to_owned(),
            error,
        };
        // The file opened once and the open file checked, so what is read is what was
        // checked (agy's review of M5.4d: checked by path, then read by path again).
        // Non-blocking: a FIFO there is refused, never waited on (agy's second review).
        let fd = rustix::fs::open(
            path,
            rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::NONBLOCK | rustix::fs::OFlags::CLOEXEC,
            rustix::fs::Mode::empty(),
        )
        .map_err(|e| io(std::io::Error::from(e)))?;
        let mut file = std::fs::File::from(fd);
        let meta = file.metadata().map_err(io)?;
        if !meta.is_file() {
            return Err(KeyError::NotAKey {
                path: path.to_owned(),
                why: "not a regular file".to_owned(),
            });
        }
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(KeyError::Readable {
                path: path.to_owned(),
                mode,
            });
        }
        let mut pem = Vec::new();
        // A PEM private key is well under 64 KiB.
        std::io::Read::read_to_end(&mut std::io::Read::take(&mut file, 64 * 1024), &mut pem)
            .map_err(io)?;
        let not_a_key = |why: String| KeyError::NotAKey {
            path: path.to_owned(),
            why,
        };
        let der = PrivatePkcs8KeyDer::from_pem_slice(&pem).map_err(|e| not_a_key(e.to_string()))?;
        let pair = Ed25519KeyPair::from_pkcs8(der.secret_pkcs8_der())
            .map_err(|e| not_a_key(e.to_string()))?;
        Ok(Self { pair })
    }

    /// Makes a key pair and writes its private key to `path` (a new file, mode 0600, PKCS#8 v1
    /// PEM, as openssl writes it).
    ///
    /// # Errors
    ///
    /// [`KeyError::Io`] if the file exists or can't be written, [`KeyError::Generate`] if
    /// making the key fails.
    pub fn create(path: &Path) -> Result<Self, KeyError> {
        let rng = aws_lc_rs::rand::SystemRandom::new();
        let document = Ed25519KeyPair::generate_pkcs8v1(&rng)
            .map_err(|e| KeyError::Generate(e.to_string()))?;
        let pair = Ed25519KeyPair::from_pkcs8(document.as_ref())
            .map_err(|e| KeyError::Generate(e.to_string()))?;
        let body = base64::engine::general_purpose::STANDARD.encode(document.as_ref());
        let mut pem = String::from("-----BEGIN PRIVATE KEY-----\n");
        for line in body.as_bytes().chunks(64) {
            pem.push_str(&String::from_utf8_lossy(line));
            pem.push('\n');
        }
        pem.push_str("-----END PRIVATE KEY-----\n");
        let io = |error| KeyError::Io {
            path: path.to_owned(),
            error,
        };
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .map_err(io)?;
        file.write_all(pem.as_bytes()).map_err(io)?;
        file.sync_all().map_err(io)?;
        Ok(Self { pair })
    }

    /// The public key, base64, as a peer lists it.
    #[must_use]
    pub fn public(&self) -> String {
        base64::engine::general_purpose::STANDARD.encode(self.pair.public_key().as_ref())
    }

    /// `message` signed.
    #[must_use]
    pub fn sign(&self, message: &[u8]) -> Vec<u8> {
        self.pair.sign(message).as_ref().to_vec()
    }
}

/// Whether `signature` is `message` signed by the Ed25519 public key `public` (base64).
#[must_use]
pub fn verify(public: &str, message: &[u8], signature: &[u8]) -> bool {
    let Ok(key) = base64::engine::general_purpose::STANDARD.decode(public) else {
        return false;
    };
    aws_lc_rs::signature::UnparsedPublicKey::new(&aws_lc_rs::signature::ED25519, key)
        .verify(message, signature)
        .is_ok()
}

/// Whether `public` is an Ed25519 public key, base64: 32 bytes.
#[must_use]
pub fn is_public_key(public: &str) -> bool {
    base64::engine::general_purpose::STANDARD
        .decode(public)
        .is_ok_and(|key| key.len() == 32)
}

#[cfg(test)]
mod tests;

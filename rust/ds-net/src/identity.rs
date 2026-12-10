//! The client's settlement identity: one secp256k1 key serving as the
//! libp2p identity, the BZZ-address signer, and the chequebook issuer,
//! plus a persisted overlay nonce.
//!
//! The key lives in a Web3 v3 keystore (bee's `swarm.key` format) and
//! is unlocked with a password read from a file that only its owner can
//! read. Neither belongs in a repository: [`create_key_file`] and
//! [`generate_password`] make both, and no password is built in.
//!
//! The overlay nonce is ours (fresh, persisted next to the key). The
//! chequebook contract is bound to the issuer EOA, not to an overlay.

use anyhow::{bail, Context, Result};
use libp2p::identity as p2p_identity;
use std::io::Write as _;
use std::path::Path;

/// Characters in a generated keystore password.
const PASSWORD_LEN: usize = 32;

/// A keystore password from the OS RNG: 32 characters of `[A-Za-z0-9]`,
/// about 190 bits.
///
/// # Errors
/// Fails when the OS RNG is unavailable.
pub fn generate_password() -> Result<String> {
    const ALPHABET: &[u8; 62] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut out = String::with_capacity(PASSWORD_LEN);
    let mut buf = [0u8; 64];
    while out.len() < PASSWORD_LEN {
        getrandom::fill(&mut buf).context("OS RNG")?;
        for b in buf {
            // 248 = 4 × 62: bytes below it map evenly onto the
            // alphabet, the rest are drawn again.
            if b < 248 && out.len() < PASSWORD_LEN {
                out.push(char::from(ALPHABET[usize::from(b % 62)]));
            }
        }
    }
    Ok(out)
}

/// Write a new file that only its owner can read. Never overwrites.
///
/// # Errors
/// Fails if the file exists or cannot be written.
pub fn write_private_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    let mut file = opts
        .open(path)
        .with_context(|| format!("create {}", path.display()))?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .with_context(|| format!("write {}", path.display()))
}

/// Read a keystore password from `path`: the file's content without
/// its trailing line break.
///
/// # Errors
/// Fails on an unreadable or empty file, and on one that anyone but
/// its owner can read (fix with `chmod 600`).
pub fn read_password_file(path: &Path) -> Result<String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(path)
            .with_context(|| format!("password file {}", path.display()))?
            .permissions()
            .mode();
        if mode & 0o077 != 0 {
            bail!(
                "password file {} is readable by others (mode {:o}); run: chmod 600 {}",
                path.display(),
                mode & 0o777,
                path.display()
            );
        }
    }
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("password file {}", path.display()))?;
    let password = text.trim_end_matches(['\n', '\r']);
    if password.is_empty() {
        bail!("password file {} is empty", path.display());
    }
    Ok(password.to_owned())
}

/// Make a new settlement key from the OS RNG and write it to
/// `swarm_key_path` as a Web3 v3 keystore locked with `password`.
/// Never overwrites a key. The file is read back and unlocked before
/// this returns, so a returned address is a key that loads.
///
/// # Errors
/// Fails if the file exists, cannot be written, or does not read back.
pub fn create_key_file(swarm_key_path: &Path, password: &str) -> Result<[u8; 20]> {
    create_key_file_with(swarm_key_path, password, crate::keystore::SCRYPT_LOG_N)
}

/// [`create_key_file`] at a chosen scrypt cost (tests use a low one).
fn create_key_file_with(swarm_key_path: &Path, password: &str, log_n: u8) -> Result<[u8; 20]> {
    let (secret, signing) = loop {
        let mut candidate = [0u8; 32];
        getrandom::fill(&mut candidate).context("OS RNG")?;
        // Zero and values at or above the group order are not keys:
        // draw again (about 1 in 2^128).
        if let Ok(key) = k256::ecdsa::SigningKey::from_bytes((&candidate).into()) {
            break (candidate, key);
        }
    };
    let eth = ant_crypto::ethereum_address_from_public_key(signing.verifying_key());
    let json = crate::keystore::encrypt_v3_with(&secret, &eth, password, log_n)?;
    write_private_new(swarm_key_path, json.as_bytes())?;

    let on_disk = std::fs::read_to_string(swarm_key_path)
        .with_context(|| format!("read back {}", swarm_key_path.display()))?;
    let unlocked = crate::keystore::decrypt_v3(&on_disk, password)
        .with_context(|| format!("unlock {} after writing it", swarm_key_path.display()))?;
    if unlocked != secret {
        bail!(
            "{} does not hold the key just written; do not fund it",
            swarm_key_path.display()
        );
    }
    Ok(eth)
}

/// A loaded settlement identity.
pub struct Identity {
    /// secp256k1 secret: libp2p key, BZZ signer, cheque issuer.
    pub secret: [u8; 32],
    /// Ethereum EOA derived from `secret`.
    pub eth: [u8; 20],
    /// Overlay nonce (persisted; random on first run).
    pub nonce: [u8; 32],
    /// Swarm overlay = `keccak(eth ‖ network_id_le ‖ nonce)`.
    pub overlay: [u8; 32],
    /// libp2p keypair wrapping the same secret.
    pub keypair: p2p_identity::Keypair,
}

impl Identity {
    /// Load from a Web3 v3 keystore file plus a nonce file (created
    /// with fresh randomness if absent).
    ///
    /// # Errors
    /// Fails on unreadable/undecryptable keystore or unwritable nonce
    /// path.
    pub fn load(
        swarm_key_path: &Path,
        password: &str,
        nonce_path: &Path,
        network_id: u64,
    ) -> Result<Self> {
        let json = std::fs::read_to_string(swarm_key_path)
            .with_context(|| format!("read {}", swarm_key_path.display()))?;
        let secret = crate::keystore::decrypt_v3(&json, password)?;

        let mut nonce = [0u8; 32];
        if let Ok(text) = std::fs::read_to_string(nonce_path) {
            hex::decode_to_slice(text.trim(), &mut nonce)
                .with_context(|| format!("parse nonce file {}", nonce_path.display()))?;
        } else {
            getrandom::fill(&mut nonce).context("generate overlay nonce")?;
            if let Some(parent) = nonce_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(nonce_path, hex::encode(nonce))
                .with_context(|| format!("persist nonce to {}", nonce_path.display()))?;
        }

        let signing = k256::ecdsa::SigningKey::from_bytes((&secret).into())
            .context("secret is not a valid secp256k1 scalar")?;
        let eth = ant_crypto::ethereum_address_from_public_key(signing.verifying_key());
        let overlay = ant_crypto::overlay_from_ethereum_address(&eth, network_id, &nonce);

        let mut secret_copy = secret;
        let sk = p2p_identity::secp256k1::SecretKey::try_from_bytes(&mut secret_copy)
            .context("libp2p secret")?;
        let keypair = p2p_identity::Keypair::from(p2p_identity::secp256k1::Keypair::from(sk));

        Ok(Self {
            secret,
            eth,
            nonce,
            overlay,
            keypair,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fresh_dir(tag: &str) -> std::path::PathBuf {
        let mut salt = [0u8; 8];
        getrandom::fill(&mut salt).expect("OS RNG");
        let dir = std::env::temp_dir().join(format!("ds-identity-{tag}-{}", hex::encode(salt)));
        std::fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    #[test]
    fn generated_passwords_are_long_plain_and_distinct() {
        let a = generate_password().expect("a");
        let b = generate_password().expect("b");
        assert_eq!(a.len(), PASSWORD_LEN);
        assert!(a.bytes().all(|c| c.is_ascii_alphanumeric()));
        assert_ne!(a, b);
    }

    /// A created key loads again through the ordinary path, with the
    /// address `create_key_file` reported, and two keys differ.
    #[test]
    fn a_created_key_loads_and_is_never_overwritten() {
        let dir = fresh_dir("create");
        let key = dir.join("swarm.key");
        let eth = create_key_file_with(&key, "a test password", 10).expect("create");

        let id = Identity::load(&key, "a test password", &dir.join("nonce.hex"), 1).expect("load");
        assert_eq!(id.eth, eth);
        assert!(Identity::load(&key, "another password", &dir.join("nonce.hex"), 1).is_err());

        // The same path again: refused, and the first key is intact.
        let before = std::fs::read(&key).expect("read");
        assert!(create_key_file_with(&key, "a test password", 10).is_err());
        assert_eq!(std::fs::read(&key).expect("read"), before);

        let other =
            create_key_file_with(&dir.join("other.key"), "a test password", 10).expect("other");
        assert_ne!(other, eth);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn key_and_password_files_are_owner_only() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = fresh_dir("modes");
        let key = dir.join("swarm.key");
        create_key_file_with(&key, "pw", 10).expect("create");
        let mode = std::fs::metadata(&key).expect("meta").permissions().mode();
        assert_eq!(mode & 0o777, 0o600);

        let pw = dir.join("password");
        write_private_new(&pw, b"s3cret words\n").expect("write");
        assert_eq!(read_password_file(&pw).expect("read"), "s3cret words");

        // Readable by others: refused, with the fix in the message.
        std::fs::set_permissions(&pw, std::fs::Permissions::from_mode(0o644)).expect("chmod");
        let err = read_password_file(&pw).unwrap_err().to_string();
        assert!(err.contains("chmod 600"), "{err}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn an_empty_password_file_is_refused() {
        let dir = fresh_dir("empty");
        let pw = dir.join("password");
        write_private_new(&pw, b"\n").expect("write");
        assert!(read_password_file(&pw).is_err());
        assert!(read_password_file(&dir.join("missing")).is_err());
        std::fs::remove_dir_all(&dir).ok();
    }
}

//! Web3 Secret Storage v3 keystores (bee's `swarm.key` format).
//!
//! Decryption is vendored from `ant` (`crates/antd/src/keystore.rs`,
//! MIT/Apache-2.0, solardev-xyz/ant @ c526a33) — `antd` is a binary
//! crate, so the module can't be depended on directly. Logic unchanged.
//! Encryption ([`encrypt_v3`]) is ours and writes what bee writes
//! (`pkg/keystore/file/key.go`).
//!
//! Decryption:
//! 1. Derive a key from the password (`scrypt` or `pbkdf2` with
//!    `hmac-sha256`).
//! 2. Verify `keccak256(derived[16..32] ‖ ciphertext) == mac`; a
//!    mismatch means the wrong password.
//! 3. AES-128-CTR-decrypt the ciphertext with `derived[0..16]` as key
//!    and the stored `iv` as the initial counter. The plaintext is the
//!    32-byte private key.

use aes::Aes128;
use anyhow::{anyhow, bail, Context, Result};
use ctr::cipher::{KeyIvInit, StreamCipher};
use ctr::Ctr128BE;
use serde::Deserialize;
use sha2::Sha256;

type Aes128Ctr = Ctr128BE<Aes128>;

#[derive(Deserialize)]
struct Keystore {
    #[serde(alias = "Crypto")]
    crypto: Crypto,
    version: u32,
}

#[derive(Deserialize)]
struct Crypto {
    cipher: String,
    cipherparams: CipherParams,
    ciphertext: String,
    kdf: String,
    kdfparams: serde_json::Value,
    mac: String,
}

#[derive(Deserialize)]
struct CipherParams {
    iv: String,
}

/// Decrypt a Web3 v3 keystore JSON blob, returning the 32-byte private
/// key.
///
/// # Errors
/// Distinguishes a wrong password (MAC mismatch) from a malformed /
/// unsupported keystore so the operator gets an actionable message.
pub fn decrypt_v3(json: &str, password: &str) -> Result<[u8; 32]> {
    let ks: Keystore = serde_json::from_str(json).context("parse v3 keystore json")?;
    if ks.version != 3 {
        bail!(
            "unsupported keystore version {} (only v3 is supported)",
            ks.version
        );
    }
    let c = &ks.crypto;
    if !c.cipher.eq_ignore_ascii_case("aes-128-ctr") {
        bail!(
            "unsupported keystore cipher {:?} (only aes-128-ctr)",
            c.cipher
        );
    }

    let ciphertext = decode_hex(&c.ciphertext).context("ciphertext")?;
    let iv = decode_hex(&c.cipherparams.iv).context("cipher iv")?;
    if iv.len() != 16 {
        bail!("cipher iv must be 16 bytes, got {}", iv.len());
    }

    let derived = derive_key(&c.kdf, &c.kdfparams, password.as_bytes())?;
    if derived.len() < 32 {
        bail!("derived key too short ({} bytes)", derived.len());
    }

    // MAC = keccak256(derived[16..32] ‖ ciphertext).
    let mut mac_input = Vec::with_capacity(16 + ciphertext.len());
    mac_input.extend_from_slice(&derived[16..32]);
    mac_input.extend_from_slice(&ciphertext);
    let mac = ant_crypto::keccak256(&mac_input);
    let want_mac = decode_hex(&c.mac).context("mac")?;
    if mac.as_slice() != want_mac.as_slice() {
        bail!("keystore MAC mismatch — wrong password or corrupt keystore");
    }

    // AES-128-CTR decrypt in place.
    let mut buf = ciphertext;
    let mut cipher = Aes128Ctr::new_from_slices(&derived[..16], &iv)
        .map_err(|e| anyhow!("init aes-128-ctr: {e}"))?;
    cipher.apply_keystream(&mut buf);

    if buf.len() != 32 {
        bail!("decrypted secret is {} bytes, expected 32", buf.len());
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(&buf);
    Ok(out)
}

/// Bee's scrypt cost for `swarm.key`: N = 2^15, r = 8, p = 1.
pub(crate) const SCRYPT_LOG_N: u8 = 15;
const SCRYPT_R: u32 = 8;
const SCRYPT_P: u32 = 1;

/// Encrypt a 32-byte private key as a Web3 v3 keystore JSON blob, laid
/// out the way bee writes `swarm.key`: scrypt, AES-128-CTR, a keccak
/// MAC, the address without `0x`. Salt, IV and id come from the OS RNG.
///
/// # Errors
/// Fails on an empty password or when the OS RNG is unavailable.
pub fn encrypt_v3(secret: &[u8; 32], address: &[u8; 20], password: &str) -> Result<String> {
    encrypt_v3_with(secret, address, password, SCRYPT_LOG_N)
}

pub(crate) fn encrypt_v3_with(
    secret: &[u8; 32],
    address: &[u8; 20],
    password: &str,
    log_n: u8,
) -> Result<String> {
    if password.is_empty() {
        bail!("refusing to write a keystore with an empty password");
    }
    let mut salt = [0u8; 32];
    let mut iv = [0u8; 16];
    let mut id = [0u8; 16];
    for buf in [&mut salt[..], &mut iv[..], &mut id[..]] {
        getrandom::fill(buf).map_err(|e| anyhow!("OS RNG: {e}"))?;
    }

    let params = scrypt::Params::new(log_n, SCRYPT_R, SCRYPT_P, 32)
        .map_err(|e| anyhow!("invalid scrypt params: {e}"))?;
    let mut derived = [0u8; 32];
    scrypt::scrypt(password.as_bytes(), &salt, &params, &mut derived)
        .map_err(|e| anyhow!("scrypt: {e}"))?;

    let mut ciphertext = *secret;
    let mut cipher = Aes128Ctr::new_from_slices(&derived[..16], &iv)
        .map_err(|e| anyhow!("init aes-128-ctr: {e}"))?;
    cipher.apply_keystream(&mut ciphertext);

    // MAC = keccak256(derived[16..32] ‖ ciphertext).
    let mut mac_input = Vec::with_capacity(16 + ciphertext.len());
    mac_input.extend_from_slice(&derived[16..32]);
    mac_input.extend_from_slice(&ciphertext);
    let mac = ant_crypto::keccak256(&mac_input);

    // A version-4 (random) UUID, as bee's `uuid.NewString()` gives.
    id[6] = (id[6] & 0x0f) | 0x40;
    id[8] = (id[8] & 0x3f) | 0x80;
    let h = hex::encode(id);
    let uuid = format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    );

    let keystore = serde_json::json!({
        "address": hex::encode(address),
        "crypto": {
            "cipher": "aes-128-ctr",
            "ciphertext": hex::encode(ciphertext),
            "cipherparams": { "iv": hex::encode(iv) },
            "kdf": "scrypt",
            "kdfparams": {
                "n": 1u64 << log_n,
                "r": SCRYPT_R,
                "p": SCRYPT_P,
                "dklen": 32,
                "salt": hex::encode(salt),
            },
            "mac": hex::encode(mac),
        },
        "version": 3,
        "id": uuid,
    });
    serde_json::to_string(&keystore).context("encode keystore json")
}

/// Derive the symmetric key from the password per the `kdf` field.
fn derive_key(kdf: &str, params: &serde_json::Value, password: &[u8]) -> Result<Vec<u8>> {
    let dklen = usize::try_from(
        params
            .get("dklen")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(32),
    )
    .context("dklen out of range")?;
    if dklen < 32 {
        bail!("kdf dklen {dklen} too small (need >= 32)");
    }
    let salt = decode_hex(
        params
            .get("salt")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| anyhow!("kdfparams.salt missing"))?,
    )
    .context("kdf salt")?;

    let mut out = vec![0u8; dklen];
    match kdf.to_ascii_lowercase().as_str() {
        "scrypt" => {
            let n = u64_param(params, "n")?;
            let r = u32::try_from(u64_param(params, "r")?).context("scrypt r")?;
            let p = u32::try_from(u64_param(params, "p")?).context("scrypt p")?;
            if !n.is_power_of_two() {
                bail!("scrypt n={n} is not a power of two");
            }
            let log_n = u8::try_from(n.trailing_zeros()).context("scrypt n")?;
            let sparams = scrypt::Params::new(log_n, r, p, dklen)
                .map_err(|e| anyhow!("invalid scrypt params: {e}"))?;
            scrypt::scrypt(password, &salt, &sparams, &mut out)
                .map_err(|e| anyhow!("scrypt: {e}"))?;
        }
        "pbkdf2" => {
            let prf = params
                .get("prf")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("hmac-sha256");
            if !prf.eq_ignore_ascii_case("hmac-sha256") {
                bail!("unsupported pbkdf2 prf {prf:?} (only hmac-sha256)");
            }
            let c = u32::try_from(u64_param(params, "c")?).context("pbkdf2 c")?;
            pbkdf2::pbkdf2_hmac::<Sha256>(password, &salt, c, &mut out);
        }
        other => bail!("unsupported kdf {other:?}"),
    }
    Ok(out)
}

fn u64_param(params: &serde_json::Value, key: &str) -> Result<u64> {
    params
        .get(key)
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| anyhow!("kdfparams.{key} missing or not an integer"))
}

fn decode_hex(s: &str) -> Result<Vec<u8>> {
    let s = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .unwrap_or(s);
    hex::decode(s).map_err(|e| anyhow!("invalid hex: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Canonical Web3 Secret Storage pbkdf2 test vector (password
    // "testpassword"). The canonical scrypt vector uses `r=1`, which
    // violates RustCrypto's strict scrypt bound; real bee keystores use
    // `r=8`.
    const EXPECTED_KEY: &str = "7a28b5ba57c53603b0b07b56bba752f7784bf506fa95edc395f5cf6c7514fe9d";

    const PBKDF2_KEYSTORE: &str = r#"{
        "crypto": {
            "cipher": "aes-128-ctr",
            "cipherparams": { "iv": "6087dab2f9fdbbfaddc31a909735c1e6" },
            "ciphertext": "5318b4d5bcd28de64ee5559e671353e16f075ecae9f99c7a79a38af5f869aa46",
            "kdf": "pbkdf2",
            "kdfparams": {
                "c": 262144,
                "dklen": 32,
                "prf": "hmac-sha256",
                "salt": "ae3cd4e7013836a3df6bd7241b12db061dbe2c6785853cce422d148a624ce0bd"
            },
            "mac": "517ead924a9d0dc3124507e3393d175ce3ff7c1e96529c6c555ce9e51205e9b2"
        },
        "version": 3
    }"#;

    #[test]
    fn decrypts_canonical_pbkdf2_vector() {
        let key = decrypt_v3(PBKDF2_KEYSTORE, "testpassword").expect("decrypt");
        assert_eq!(hex::encode(key), EXPECTED_KEY);
    }

    #[test]
    fn wrong_password_is_mac_mismatch() {
        let err = decrypt_v3(PBKDF2_KEYSTORE, "nope").unwrap_err();
        assert!(err.to_string().contains("MAC mismatch"), "{err}");
    }

    const SECRET: [u8; 32] = [0x5a; 32];
    const ADDRESS: [u8; 20] = [0xab; 20];

    /// What we write, we read back; a wrong password is told apart.
    /// (A low scrypt cost keeps the debug-build test fast; the layout
    /// is the same.)
    #[test]
    fn encrypt_then_decrypt_round_trips() {
        let json = encrypt_v3_with(&SECRET, &ADDRESS, "correct horse", 10).expect("encrypt");
        assert_eq!(decrypt_v3(&json, "correct horse").expect("decrypt"), SECRET);
        let err = decrypt_v3(&json, "wrong horse").unwrap_err();
        assert!(err.to_string().contains("MAC mismatch"), "{err}");
    }

    /// The fields bee writes, with bee's scrypt cost, and nothing that
    /// gives the key away.
    #[test]
    fn writes_bee_s_keystore_layout() {
        let json = encrypt_v3(&SECRET, &ADDRESS, "pw").expect("encrypt");
        let v: serde_json::Value = serde_json::from_str(&json).expect("json");
        assert_eq!(v["version"], 3);
        assert_eq!(v["address"], hex::encode(ADDRESS));
        assert_eq!(v["crypto"]["cipher"], "aes-128-ctr");
        assert_eq!(v["crypto"]["kdf"], "scrypt");
        let kdf = &v["crypto"]["kdfparams"];
        assert_eq!(
            (&kdf["n"], &kdf["r"], &kdf["p"], &kdf["dklen"]),
            (&32768.into(), &8.into(), &1.into(), &32.into())
        );
        assert_eq!(kdf["salt"].as_str().map(str::len), Some(64));
        assert_eq!(
            v["crypto"]["cipherparams"]["iv"].as_str().map(str::len),
            Some(32)
        );
        assert_eq!(v["crypto"]["mac"].as_str().map(str::len), Some(64));
        let id = v["id"].as_str().expect("id");
        assert_eq!((id.len(), &id[14..15]), (36, "4"));
        assert!(!json.contains(&hex::encode(SECRET)));
        assert_eq!(decrypt_v3(&json, "pw").expect("decrypt"), SECRET);
    }

    /// Fresh salt and IV every time: the same key and password never
    /// give the same file twice.
    #[test]
    fn two_encryptions_differ() {
        let a = encrypt_v3_with(&SECRET, &ADDRESS, "pw", 10).expect("a");
        let b = encrypt_v3_with(&SECRET, &ADDRESS, "pw", 10).expect("b");
        assert_ne!(a, b);
    }

    #[test]
    fn empty_password_is_refused() {
        assert!(encrypt_v3(&SECRET, &ADDRESS, "").is_err());
    }
}

//! Where the settlement identity lives and how every command finds it.
//!
//! One folder, outside any repository, holds the payer:
//!
//! | file | what |
//! |---|---|
//! | `swarm.key` | the key, as a locked Web3 v3 keystore |
//! | `password` | what unlocks it (owner-readable only) |
//! | `overlay-nonce.hex` | our overlay nonce (public) |
//! | `chequebook` | the address `deploy-chequebook` got |
//! | `outbound-cheques.json` | every cheque total we have issued |
//!
//! Nothing here has a built-in value: no password, no key path, no
//! chequebook address. A command that needs one of them and does not
//! find it stops and says which file is missing.

use clap::Args;
use std::path::{Path, PathBuf};

pub const KEY_FILE: &str = "swarm.key";
pub const PASSWORD_FILE: &str = "password";
pub const NONCE_FILE: &str = "overlay-nonce.hex";
pub const CHEQUEBOOK_FILE: &str = "chequebook";
pub const LEDGER_FILE: &str = "outbound-cheques.json";

/// Which key signs: used by every command that dials.
#[derive(Args, Clone, Debug, Default)]
pub struct IdentityArgs {
    /// Folder holding the settlement identity. Default:
    /// `$XDG_DATA_HOME/directswarm/identity`, which is
    /// `~/.local/share/directswarm/identity` unless you changed it.
    /// Keep it out of any repository.
    #[arg(long)]
    pub identity_dir: Option<PathBuf>,
    /// Web3 v3 keystore, if not `swarm.key` in the identity folder.
    #[arg(long)]
    pub swarm_key: Option<PathBuf>,
    /// File holding the keystore password, if not `password` in the
    /// identity folder. Only its owner may be able to read it. There
    /// is no built-in password and none is taken on the command line.
    #[arg(long)]
    pub password_file: Option<PathBuf>,
    /// Overlay nonce file, if not `overlay-nonce.hex` in the identity
    /// folder (created on first use).
    #[arg(long)]
    pub nonce_file: Option<PathBuf>,
}

/// `$XDG_DATA_HOME/directswarm/identity`, falling back to
/// `$HOME/.local/share` as the XDG base-directory spec says.
fn default_identity_dir(
    xdg_data_home: Option<&str>,
    home: Option<&str>,
) -> Result<PathBuf, String> {
    let base = match (xdg_data_home, home) {
        (Some(xdg), _) if Path::new(xdg).is_absolute() => PathBuf::from(xdg),
        (_, Some(home)) if Path::new(home).is_absolute() => Path::new(home).join(".local/share"),
        _ => return Err("neither XDG_DATA_HOME nor HOME is set: pass --identity-dir".to_owned()),
    };
    Ok(base.join("directswarm").join("identity"))
}

impl IdentityArgs {
    /// The identity folder.
    ///
    /// # Errors
    /// Fails when no folder was given and none can be derived.
    pub fn dir(&self) -> Result<PathBuf, String> {
        if let Some(dir) = &self.identity_dir {
            return Ok(dir.clone());
        }
        default_identity_dir(
            std::env::var("XDG_DATA_HOME").ok().as_deref(),
            std::env::var("HOME").ok().as_deref(),
        )
    }

    fn in_dir(&self, explicit: Option<&PathBuf>, name: &str) -> Result<PathBuf, String> {
        match explicit {
            Some(path) => Ok(path.clone()),
            None => Ok(self.dir()?.join(name)),
        }
    }

    pub fn key_path(&self) -> Result<PathBuf, String> {
        self.in_dir(self.swarm_key.as_ref(), KEY_FILE)
    }

    pub fn password_path(&self) -> Result<PathBuf, String> {
        self.in_dir(self.password_file.as_ref(), PASSWORD_FILE)
    }

    pub fn nonce_path(&self) -> Result<PathBuf, String> {
        self.in_dir(self.nonce_file.as_ref(), NONCE_FILE)
    }

    /// Unlock the key and derive the overlay.
    ///
    /// # Errors
    /// Fails, naming the file, when there is no key yet, the password
    /// file is missing or open to others, or the password is wrong.
    pub fn load(&self, network_id: u64) -> Result<ds_net::Identity, String> {
        let key = self.key_path()?;
        if !key.exists() {
            return Err(format!(
                "no settlement key at {} (create one with `directswarm new-identity`)",
                key.display()
            ));
        }
        let password = ds_net::identity::read_password_file(&self.password_path()?)
            .map_err(|e| format!("{e:#}"))?;
        ds_net::Identity::load(&key, &password, &self.nonce_path()?, network_id)
            .map_err(|e| format!("{e:#}"))
    }
}

/// Which chequebook pays and where its cheque totals are kept: used by
/// every command that settles.
#[derive(Args, Clone, Debug, Default)]
pub struct SettleArgs {
    /// Our chequebook contract (0x hex), if not the address in the
    /// identity folder's `chequebook` file.
    #[arg(long)]
    pub chequebook: Option<String>,
    /// Outbound cheque ledger, if not `outbound-cheques.json` in the
    /// identity folder. It belongs to the chequebook: never point a
    /// new chequebook at an old ledger, or lose the ledger of one that
    /// has issued cheques.
    #[arg(long)]
    pub ledger: Option<PathBuf>,
}

/// Parse a 20-byte address, with or without `0x`.
///
/// # Errors
/// Fails on anything that is not 40 hex characters.
pub fn parse_address(text: &str) -> Result<[u8; 20], String> {
    let hex_part = text.trim();
    let hex_part = hex_part
        .strip_prefix("0x")
        .or_else(|| hex_part.strip_prefix("0X"))
        .unwrap_or(hex_part);
    let mut out = [0u8; 20];
    hex::decode_to_slice(hex_part, &mut out).map_err(|e| format!("address {text:?}: {e}"))?;
    Ok(out)
}

impl SettleArgs {
    /// The chequebook address: the flag if given, else the identity
    /// folder's `chequebook` file.
    ///
    /// # Errors
    /// Fails when neither is there or the address does not parse.
    pub fn chequebook(&self, identity: &IdentityArgs) -> Result<[u8; 20], String> {
        if let Some(text) = &self.chequebook {
            return parse_address(text);
        }
        let path = identity.dir()?.join(CHEQUEBOOK_FILE);
        match std::fs::read_to_string(&path) {
            Ok(text) => parse_address(&text).map_err(|e| format!("{}: {e}", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(format!(
                "no chequebook yet: {} is missing (deploy one with `directswarm \
                 deploy-chequebook`, or pass --chequebook)",
                path.display()
            )),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    }

    /// The identity folder's chequebook, if it has one. `None` only
    /// when no chequebook was given and the file does not exist.
    ///
    /// # Errors
    /// Fails on a file or flag that is there but does not parse.
    pub fn chequebook_if_any(&self, identity: &IdentityArgs) -> Result<Option<[u8; 20]>, String> {
        if self.chequebook.is_none() && !identity.dir()?.join(CHEQUEBOOK_FILE).exists() {
            return Ok(None);
        }
        self.chequebook(identity).map(Some)
    }

    /// The ledger path.
    ///
    /// # Errors
    /// Fails when no identity folder can be derived.
    pub fn ledger_path(&self, identity: &IdentityArgs) -> Result<PathBuf, String> {
        match &self.ledger {
            Some(path) => Ok(path.clone()),
            None => Ok(identity.dir()?.join(LEDGER_FILE)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_folder_follows_xdg_then_home() {
        assert_eq!(
            default_identity_dir(Some("/data"), Some("/home/u")).expect("xdg"),
            PathBuf::from("/data/directswarm/identity")
        );
        assert_eq!(
            default_identity_dir(None, Some("/home/u")).expect("home"),
            PathBuf::from("/home/u/.local/share/directswarm/identity")
        );
        // A relative XDG_DATA_HOME is invalid by the spec: ignored.
        assert_eq!(
            default_identity_dir(Some("data"), Some("/home/u")).expect("relative xdg"),
            PathBuf::from("/home/u/.local/share/directswarm/identity")
        );
        assert!(default_identity_dir(None, None).is_err());
        assert!(default_identity_dir(Some(""), Some("")).is_err());
    }

    #[test]
    fn files_sit_in_the_folder_unless_named() {
        let args = IdentityArgs {
            identity_dir: Some(PathBuf::from("/id")),
            password_file: Some(PathBuf::from("/elsewhere/pw")),
            ..IdentityArgs::default()
        };
        assert_eq!(
            args.key_path().expect("key"),
            PathBuf::from("/id/swarm.key")
        );
        assert_eq!(
            args.nonce_path().expect("nonce"),
            PathBuf::from("/id/overlay-nonce.hex")
        );
        assert_eq!(
            args.password_path().expect("pw"),
            PathBuf::from("/elsewhere/pw")
        );
        let settle = SettleArgs::default();
        assert_eq!(
            settle.ledger_path(&args).expect("ledger"),
            PathBuf::from("/id/outbound-cheques.json")
        );
    }

    #[test]
    fn addresses_parse_with_or_without_prefix() {
        let want = [0x41u8; 20];
        let hex40 = "41".repeat(20);
        assert_eq!(parse_address(&hex40).expect("bare"), want);
        assert_eq!(parse_address(&format!("0x{hex40}\n")).expect("0x"), want);
        assert!(parse_address("0x41").is_err());
        assert!(parse_address("").is_err());
    }

    /// No key, no password, no chequebook: each is reported by name,
    /// and nothing falls back to a built-in value.
    #[test]
    fn a_missing_identity_is_an_error_that_names_the_file() {
        let dir = std::env::temp_dir().join(format!("ds-ident-missing-{}", std::process::id()));
        let args = IdentityArgs {
            identity_dir: Some(dir.clone()),
            ..IdentityArgs::default()
        };
        let err = args.load(1).err().expect("no key");
        assert!(
            err.contains("swarm.key") && err.contains("new-identity"),
            "{err}"
        );

        let settle = SettleArgs::default();
        let err = settle.chequebook(&args).expect_err("no chequebook");
        assert!(err.contains("deploy-chequebook"), "{err}");
        assert_eq!(settle.chequebook_if_any(&args).expect("none"), None);

        let given = SettleArgs {
            chequebook: Some(format!("0x{}", "ab".repeat(20))),
            ledger: None,
        };
        assert_eq!(given.chequebook(&args).expect("flag"), [0xab; 20]);
    }
}

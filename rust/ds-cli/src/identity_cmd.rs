//! `directswarm new-identity`, `show-identity`, `deploy-chequebook`:
//! making the settlement identity and looking at what it holds.
//!
//! `new-identity` spends nothing and sends nothing. `deploy-chequebook`
//! sends one transaction and spends gas (xDAI). `show-identity` only
//! reads.

use crate::ident::{IdentityArgs, SettleArgs, CHEQUEBOOK_FILE, LEDGER_FILE};
use clap::Args;
use std::path::{Path, PathBuf};

const DEFAULT_RPC: &str = "https://rpc.gnosischain.com";

#[derive(Args)]
pub struct NewIdentityArgs {
    #[command(flatten)]
    pub identity: IdentityArgs,
    #[arg(long, default_value_t = 1)]
    pub network_id: u64,
}

#[derive(Args)]
pub struct ShowIdentityArgs {
    #[command(flatten)]
    pub identity: IdentityArgs,
    #[command(flatten)]
    pub settle: SettleArgs,
    #[arg(long, default_value = DEFAULT_RPC)]
    pub rpc_url: String,
    #[arg(long, default_value_t = 1)]
    pub network_id: u64,
}

#[derive(Args)]
pub struct DeployChequebookArgs {
    #[command(flatten)]
    pub identity: IdentityArgs,
    #[arg(long, default_value = DEFAULT_RPC)]
    pub rpc_url: String,
    #[arg(long, default_value_t = 1)]
    pub network_id: u64,
}

fn finish(result: Result<(), String>) -> i32 {
    match result {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("error: {e}");
            1
        }
    }
}

/// An amount with `decimals` decimal places, shown with six: integer
/// arithmetic, rounded down, so a balance is never shown larger than
/// it is.
fn fixed6(value: u128, decimals: u32) -> String {
    let unit = 10u128.pow(decimals);
    let micro = 10u128.pow(decimals.saturating_sub(6));
    format!("{}.{:06}", value / unit, (value % unit) / micro)
}

/// PLUR as xBZZ (16 decimals).
fn xbzz(plur: u128) -> String {
    fixed6(plur, 16)
}

/// Wei as xDAI (18 decimals).
fn xdai(wei: u128) -> String {
    fixed6(wei, 18)
}

fn hex0x(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

/// The git work tree `path` would sit in, if any. `path` need not
/// exist yet.
fn enclosing_repository(path: &Path) -> Option<PathBuf> {
    let absolute = std::path::absolute(path).ok()?;
    absolute
        .ancestors()
        .find(|dir| dir.join(".git").exists())
        .map(Path::to_path_buf)
}

/// Make sure `dir` is a folder only its owner can enter. A missing
/// folder is created that way (with its missing parents). One that is
/// already there and open to others is refused: its permissions are
/// its owner's business, not ours to change.
fn make_private_dir(dir: &Path) -> Result<(), String> {
    if dir.exists() {
        let meta = std::fs::metadata(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        if !meta.is_dir() {
            return Err(format!("{} is not a folder", dir.display()));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                return Err(format!(
                    "{} is open to other users (mode {mode:o}). Run `chmod 700 {}` or choose \
                     another --identity-dir; nothing changed",
                    dir.display(),
                    dir.display()
                ));
            }
        }
        return Ok(());
    }
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    builder
        .create(dir)
        .map_err(|e| format!("create {}: {e}", dir.display()))
}

pub fn new_identity(args: &NewIdentityArgs) -> i32 {
    finish(create_identity(args))
}

fn create_identity(args: &NewIdentityArgs) -> Result<(), String> {
    let dir = args.identity.dir()?;
    let key = args.identity.key_path()?;
    let password_path = args.identity.password_path()?;
    if key.exists() {
        return Err(format!(
            "a key already exists at {}; nothing changed",
            key.display()
        ));
    }
    for path in [&dir, &key, &password_path] {
        if let Some(repo) = enclosing_repository(path) {
            return Err(format!(
                "{} is inside the git repository {}: keys and passwords stay out of \
                 repositories. Choose another --identity-dir; nothing changed",
                path.display(),
                repo.display()
            ));
        }
    }
    make_private_dir(&dir)?;

    // A password file put there beforehand is the owner's own choice
    // of password; otherwise one is drawn from the OS RNG. Either way
    // it goes from file to keystore without being shown.
    let (password, generated) = if password_path.exists() {
        let chosen =
            ds_net::identity::read_password_file(&password_path).map_err(|e| format!("{e:#}"))?;
        (chosen, false)
    } else {
        let drawn = ds_net::identity::generate_password().map_err(|e| format!("{e:#}"))?;
        ds_net::identity::write_private_new(&password_path, format!("{drawn}\n").as_bytes())
            .map_err(|e| format!("{e:#}"))?;
        (drawn, true)
    };

    let eth = ds_net::identity::create_key_file(&key, &password).map_err(|e| format!("{e:#}"))?;
    // Through the same door every other command uses, which also
    // creates the overlay nonce.
    let identity = args.identity.load(args.network_id)?;
    if identity.eth != eth {
        return Err(format!(
            "{} loads as {}, not as the key just written ({}); do not fund it",
            key.display(),
            hex0x(&identity.eth),
            hex0x(&eth)
        ));
    }

    println!("new settlement identity in {}", dir.display());
    println!("  wallet address:  {}", hex0x(&identity.eth));
    println!("  overlay:         {}", hex::encode(identity.overlay));
    println!("  key (locked):    {}", key.display());
    println!(
        "  password:        {} ({})",
        password_path.display(),
        if generated {
            "generated, 32 random characters, not shown"
        } else {
            "the one already in that file"
        }
    );
    println!("  both files are readable by their owner only. Back them up together:");
    println!("  the key is useless without the password, and neither can be recovered.");
    println!("nothing was sent and nothing was spent.");
    println!(
        "next: send xDAI (gas) and xBZZ to the wallet address, then run \
         `directswarm deploy-chequebook`"
    );
    Ok(())
}

pub async fn show_identity(args: ShowIdentityArgs) -> i32 {
    finish(show(&args).await)
}

async fn show(args: &ShowIdentityArgs) -> Result<(), String> {
    let identity = args.identity.load(args.network_id)?;
    let chequebook = args.settle.chequebook_if_any(&args.identity)?;
    let balances = ds_net::fund::read_balances(&identity.eth, chequebook, &args.rpc_url)
        .await
        .map_err(|e| format!("{e:#}"))?;

    println!("identity folder: {}", args.identity.dir()?.display());
    println!("wallet:          {}", hex0x(&identity.eth));
    println!(
        "  holds          {} xDAI (gas), {} xBZZ",
        xdai(balances.wallet_xdai_wei),
        xbzz(balances.wallet_bzz_plur)
    );
    println!("overlay:         {}", hex::encode(identity.overlay));
    let (Some(address), Some(state)) = (chequebook, balances.chequebook) else {
        println!("chequebook:      none yet (`directswarm deploy-chequebook`)");
        return Ok(());
    };
    println!("chequebook:      {}", hex0x(&address));
    if !state.from_factory {
        println!("  WARNING        not deployed by bee's factory: peers will refuse its cheques");
    }
    if state.issuer != identity.eth {
        println!(
            "  WARNING        its issuer is {}, not this wallet: cheques signed here are void",
            hex0x(&state.issuer)
        );
    }
    println!(
        "  holds          {} xBZZ ({} free to pay out now)",
        xbzz(state.balance_plur),
        xbzz(state.liquid_plur)
    );
    println!("  cashed by peers {} xBZZ", xbzz(state.total_paid_out_plur));

    let ledger_path = args.settle.ledger_path(&args.identity)?;
    let ledger = ds_net::ledger::FastLedger::open(ledger_path.clone(), &address)
        .map_err(|e| format!("cheque ledger {}: {e}", ledger_path.display()))?;
    let (peers, issued) = ledger.totals();
    // Everything ever promised must fit in what the contract holds
    // plus what it has already paid out.
    let ceiling = state.balance_plur.saturating_add(state.total_paid_out_plur);
    let issued = u128::try_from(issued).unwrap_or(u128::MAX);
    println!(
        "  issued         {} xBZZ in cheques to {peers} peers ({})",
        xbzz(issued),
        ledger_path.display()
    );
    if issued > ceiling {
        println!(
            "  OVER-ISSUED    by {} xBZZ: cheques out exceed what the chequebook can pay",
            xbzz(issued - ceiling)
        );
    } else {
        println!("  left to issue  {} xBZZ", xbzz(ceiling - issued));
    }
    Ok(())
}

pub async fn deploy_chequebook(args: DeployChequebookArgs) -> i32 {
    finish(deploy(&args).await)
}

async fn deploy(args: &DeployChequebookArgs) -> Result<(), String> {
    let dir = args.identity.dir()?;
    let chequebook_path = dir.join(CHEQUEBOOK_FILE);
    if chequebook_path.exists() {
        return Err(format!(
            "this identity already has a chequebook ({}); nothing sent",
            chequebook_path.display()
        ));
    }
    // A ledger without a chequebook file is another chequebook's
    // ledger. A new chequebook must start from zero.
    let ledger_path = dir.join(LEDGER_FILE);
    if ledger_path.exists() {
        return Err(format!(
            "{} exists but {} does not: that ledger belongs to some other chequebook. \
             Move it away first; nothing sent",
            ledger_path.display(),
            chequebook_path.display()
        ));
    }
    let identity = args.identity.load(args.network_id)?;
    // The refusals that cost nothing come first, so that an error
    // from the deployment itself can only mean "look at the chain".
    let held = ds_net::fund::deploy_preflight(&identity, &args.rpc_url)
        .await
        .map_err(|e| format!("{e:#}. Nothing sent"))?;
    eprintln!(
        "deploying a chequebook for {} through bee's factory on Gnosis: one transaction; \
         the wallet holds {} xDAI, {} must be there for it to be accepted, it uses less",
        hex0x(&identity.eth),
        xdai(held),
        xdai(ds_net::fund::deploy_gas_reserve_wei())
    );
    let outcome = ds_net::fund::deploy_chequebook(&identity, &args.rpc_url)
        .await
        .map_err(|e| {
            format!(
                "{e:#}\nThe transaction may have been sent. Look this wallet up on \
                 gnosisscan.io before running this again: a second run deploys a second \
                 chequebook."
            )
        })?;

    let address = hex0x(&outcome.chequebook);
    println!(
        "chequebook deployed: {address} (tx {}, block {})",
        hex0x(&outcome.tx_hash),
        outcome.block_number
    );
    println!(
        "  gas paid: {} xDAI (wallet {} -> {})",
        xdai(
            outcome
                .xdai_before_wei
                .saturating_sub(outcome.xdai_after_wei)
        ),
        xdai(outcome.xdai_before_wei),
        xdai(outcome.xdai_after_wei)
    );
    ds_net::identity::write_private_new(&chequebook_path, format!("{address}\n").as_bytes())
        .map_err(|e| {
            format!(
                "{e:#}\nThe chequebook EXISTS on chain but its address was not saved. \
                 Write {address} into {} by hand.",
                chequebook_path.display()
            )
        })?;
    println!("  address saved to {}", chequebook_path.display());
    println!("next: `directswarm fund-chequebook --amount-plur <PLUR>` (1e16 PLUR = 1 xBZZ)");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn amounts_are_shown_rounded_down() {
        assert_eq!(xbzz(0), "0.000000");
        assert_eq!(xbzz(10_000_000_000_000_000), "1.000000");
        assert_eq!(xbzz(123_456_789_012_345_678), "12.345678");
        assert_eq!(xbzz(9_999_999_999), "0.000000");
        assert_eq!(xdai(3_000_000_000_000_000), "0.003000");
        assert_eq!(xdai(1_234_567_899_999_999_999), "1.234567");
    }

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("ds-idcmd-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("scratch dir");
        dir
    }

    fn args_for(dir: &Path) -> NewIdentityArgs {
        NewIdentityArgs {
            identity: IdentityArgs {
                identity_dir: Some(dir.to_path_buf()),
                ..IdentityArgs::default()
            },
            network_id: 1,
        }
    }

    /// The whole of `new-identity`: a locked key, a password nobody was
    /// shown, a nonce; all of it loadable; and a second run changes
    /// nothing.
    #[test]
    fn new_identity_creates_once_and_never_overwrites() {
        let base = scratch("create");
        let dir = base.join("identity");
        let args = args_for(&dir);
        create_identity(&args).expect("create");

        let key = std::fs::read(dir.join("swarm.key")).expect("key");
        let password = std::fs::read_to_string(dir.join("password")).expect("password");
        assert_eq!(password.trim_end().len(), 32);
        assert!(dir.join("overlay-nonce.hex").exists());
        assert!(!dir.join("chequebook").exists());
        let first = args.identity.load(1).expect("load");

        let err = create_identity(&args).expect_err("second run");
        assert!(err.contains("already exists"), "{err}");
        assert_eq!(std::fs::read(dir.join("swarm.key")).expect("key"), key);
        assert_eq!(args.identity.load(1).expect("reload").eth, first.eth);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = |p: &Path| std::fs::metadata(p).expect("meta").permissions().mode() & 0o777;
            assert_eq!(mode(&dir), 0o700);
            assert_eq!(mode(&dir.join("swarm.key")), 0o600);
            assert_eq!(mode(&dir.join("password")), 0o600);
        }
        std::fs::remove_dir_all(&base).ok();
    }

    /// A password file put there first is used as it is, not replaced.
    #[test]
    fn new_identity_uses_a_password_that_is_already_there() {
        let base = scratch("chosen");
        let dir = base.join("identity");
        make_private_dir(&dir).expect("dir");
        ds_net::identity::write_private_new(&dir.join("password"), b"my own long password\n")
            .expect("password");
        let args = args_for(&dir);
        create_identity(&args).expect("create");
        assert_eq!(
            std::fs::read_to_string(dir.join("password")).expect("password"),
            "my own long password\n"
        );
        args.identity
            .load(1)
            .expect("load with the chosen password");
        std::fs::remove_dir_all(&base).ok();
    }

    /// A folder that others can enter is refused as it is: no key goes
    /// into it and its permissions are left alone.
    #[cfg(unix)]
    #[test]
    fn new_identity_refuses_a_folder_open_to_others() {
        use std::os::unix::fs::PermissionsExt as _;
        let base = scratch("open");
        let dir = base.join("identity");
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        let err = create_identity(&args_for(&dir)).expect_err("open folder");
        assert!(err.contains("chmod 700"), "{err}");
        assert!(!dir.join("swarm.key").exists() && !dir.join("password").exists());
        let mode = std::fs::metadata(&dir).expect("meta").permissions().mode() & 0o777;
        assert_eq!(mode, 0o755);
        std::fs::remove_dir_all(&base).ok();
    }

    /// Keys stay out of repositories: refused before anything is made.
    #[test]
    fn new_identity_refuses_a_folder_inside_a_repository() {
        let base = scratch("repo");
        std::fs::create_dir_all(base.join(".git")).expect("fake repo");
        let dir = base.join("deep").join("identity");
        let err = create_identity(&args_for(&dir)).expect_err("inside a repo");
        assert!(err.contains("inside the git repository"), "{err}");
        assert!(!dir.exists());
        std::fs::remove_dir_all(&base).ok();
    }
}

//! `directswarm fund-chequebook` — move BZZ from the settlement
//! wallet into its chequebook. Spends real xBZZ — prints balances
//! before and after and waits for the receipt. Wallet→chequebook
//! deposits are covered by the user's standing grant (2026-08-22);
//! the run that needs them still gets its own sign-off.

use clap::Args;

#[derive(Args)]
pub struct FundArgs {
    /// Amount to deposit, in PLUR (1e16 PLUR = 1 xBZZ).
    #[arg(long)]
    pub amount_plur: u128,
    #[command(flatten)]
    pub identity: crate::ident::IdentityArgs,
    /// Destination chequebook contract (0x hex), if not the address in
    /// the identity folder's `chequebook` file.
    #[arg(long)]
    pub chequebook: Option<String>,
    #[arg(long, default_value = "https://rpc.gnosischain.com")]
    pub rpc_url: String,
}

#[allow(clippy::cast_precision_loss)]
fn xbzz(plur: u128) -> f64 {
    plur as f64 / 1e16
}

pub async fn run(args: FundArgs) -> i32 {
    let settle = crate::ident::SettleArgs {
        chequebook: args.chequebook.clone(),
        ledger: None,
    };
    let chequebook = match settle.chequebook(&args.identity) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("error: {e}");
            return 2;
        }
    };
    let identity = match args.identity.load(1) {
        Ok(id) => id,
        Err(e) => {
            eprintln!("error: identity: {e}");
            return 1;
        }
    };
    eprintln!(
        "depositing {:.4} xBZZ: wallet 0x{} -> chequebook 0x{}",
        xbzz(args.amount_plur),
        hex::encode(identity.eth),
        hex::encode(chequebook)
    );
    match ds_net::fund::fund_chequebook(&identity, chequebook, args.amount_plur, &args.rpc_url)
        .await
    {
        Ok(o) => {
            println!(
                "deposit done (tx 0x{}, block {}): wallet {:.4} -> {:.4} xBZZ; chequebook {:.4} -> {:.4} xBZZ",
                hex::encode(o.tx_hash),
                o.block_number,
                xbzz(o.wallet_before_plur),
                xbzz(o.wallet_after_plur),
                xbzz(o.book_before_plur),
                xbzz(o.book_after_plur)
            );
            0
        }
        Err(e) => {
            eprintln!("error: {e:#}");
            1
        }
    }
}

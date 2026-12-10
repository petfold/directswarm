//! The settlement identity's on-chain side: deploying its chequebook
//! through bee's factory, funding it, and reading what it holds.
//!
//! Funding is a plain ERC-20 BZZ transfer to the chequebook contract (a
//! chequebook's balance IS its ERC-20 balance). Deploying and funding
//! spend real xDAI and xBZZ; the caller reports balances and tx hashes.

use ant_chain::chequebook::{
    chequebook_balance_selector, chequebook_issuer_selector, chequebook_liquid_balance_selector,
    chequebook_total_paid_out_selector, extract_deployed_chequebook,
    factory_deployed_contracts_calldata, factory_erc20_address_calldata, random_chequebook_salt,
    DEFAULT_HARD_DEPOSIT_TIMEOUT_SECS, GNOSIS_BZZ_TOKEN_BYTES, GNOSIS_CHEQUEBOOK_FACTORY,
};
use ant_chain::tx::{
    erc20_transfer_calldata, sign_legacy_tx, LegacyTx, Wallet, DEFAULT_GAS_PRICE_WEI,
    ERC20_TRANSFER_GAS, FACTORY_DEPLOY_CHEQUEBOOK_GAS, GNOSIS_CHAIN_ID,
};
use ant_chain::ChainClient;
use anyhow::{anyhow, bail, Result};
use primitive_types::U256;
use std::time::Duration;

use crate::identity::Identity;

fn hex0x(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

/// One `eth_call` that must answer with exactly one 32-byte word.
async fn call_word(
    client: &ChainClient,
    to: &[u8; 20],
    data: &[u8],
    what: &str,
) -> Result<[u8; 32]> {
    let out = client
        .eth_call(&hex0x(to), &hex0x(data))
        .await
        .map_err(|e| anyhow!("{what}: {e}"))?;
    <[u8; 32]>::try_from(out.as_slice())
        .map_err(|_| anyhow!("{what}: answered {} bytes, want 32", out.len()))
}

/// A word that holds an amount we can count in `u128` (any real xBZZ
/// or xDAI figure does).
fn word_u128(word: &[u8; 32], what: &str) -> Result<u128> {
    if word[..16].iter().any(|&b| b != 0) {
        bail!("{what}: value does not fit 128 bits");
    }
    let mut low = [0u8; 16];
    low.copy_from_slice(&word[16..]);
    Ok(u128::from_be_bytes(low))
}

/// A word that holds a clean, right-aligned address.
fn word_address(word: &[u8; 32], what: &str) -> Result<[u8; 20]> {
    if word[..12].iter().any(|&b| b != 0) {
        bail!("{what}: not an address");
    }
    let mut addr = [0u8; 20];
    addr.copy_from_slice(&word[12..]);
    Ok(addr)
}

/// What a chequebook contract says about itself, read from the chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChequebookState {
    /// The only key whose cheques the contract pays.
    pub issuer: [u8; 20],
    /// Deployed by bee's factory: peers refuse cheques from any other.
    pub from_factory: bool,
    /// All BZZ the contract holds.
    pub balance_plur: u128,
    /// The part of it free to pay out now.
    pub liquid_plur: u128,
    /// Cashed by beneficiaries so far.
    pub total_paid_out_plur: u128,
}

/// Read a chequebook contract's state.
///
/// # Errors
/// Fails on RPC errors and on answers that are not what a chequebook
/// gives (so: not a chequebook).
pub async fn read_chequebook(
    client: &ChainClient,
    chequebook: &[u8; 20],
) -> Result<ChequebookState> {
    let issuer = call_word(
        client,
        chequebook,
        &chequebook_issuer_selector(),
        "issuer()",
    )
    .await?;
    let balance = call_word(
        client,
        chequebook,
        &chequebook_balance_selector(),
        "balance()",
    )
    .await?;
    let liquid = call_word(
        client,
        chequebook,
        &chequebook_liquid_balance_selector(),
        "liquidBalance()",
    )
    .await?;
    let paid = call_word(
        client,
        chequebook,
        &chequebook_total_paid_out_selector(),
        "totalPaidOut()",
    )
    .await?;
    let registered = call_word(
        client,
        &GNOSIS_CHEQUEBOOK_FACTORY,
        &factory_deployed_contracts_calldata(chequebook),
        "factory.deployedContracts()",
    )
    .await?;
    Ok(ChequebookState {
        issuer: word_address(&issuer, "issuer()")?,
        from_factory: registered.iter().any(|&b| b != 0),
        balance_plur: word_u128(&balance, "balance()")?,
        liquid_plur: word_u128(&liquid, "liquidBalance()")?,
        total_paid_out_plur: word_u128(&paid, "totalPaidOut()")?,
    })
}

/// A wallet's balances and, if it has one, its chequebook's state.
#[derive(Debug, Clone, Copy)]
pub struct Balances {
    pub wallet_xdai_wei: u128,
    pub wallet_bzz_plur: u128,
    pub chequebook: Option<ChequebookState>,
}

/// Read-only snapshot for reports and spend accounting.
///
/// # Errors
/// Fails on RPC errors, or if `chequebook` is not a chequebook.
pub async fn read_balances(
    eth: &[u8; 20],
    chequebook: Option<[u8; 20]>,
    rpc_url: &str,
) -> Result<Balances> {
    let client = ChainClient::new(rpc_url.to_owned());
    let wallet_xdai_wei = client
        .eth_get_balance_lower128(eth)
        .await
        .map_err(|e| anyhow!("xDAI balance read: {e}"))?;
    let wallet_bzz_plur = client
        .erc20_balance_of_lower128(&hex0x(&GNOSIS_BZZ_TOKEN_BYTES), eth)
        .await
        .map_err(|e| anyhow!("xBZZ balance read: {e}"))?;
    let chequebook = match chequebook {
        Some(address) => Some(read_chequebook(&client, &address).await?),
        None => None,
    };
    Ok(Balances {
        wallet_xdai_wei,
        wallet_bzz_plur,
        chequebook,
    })
}

/// xDAI a wallet must hold for a deployment to be accepted: the gas
/// limit at the default gas price. A node refuses a transaction its
/// sender could not pay in full; the deployment itself uses less.
#[must_use]
pub fn deploy_gas_reserve_wei() -> u128 {
    u128::from(FACTORY_DEPLOY_CHEQUEBOOK_GAS) * u128::from(DEFAULT_GAS_PRICE_WEI)
}

#[derive(Debug)]
pub struct DeployOutcome {
    pub chequebook: [u8; 20],
    pub tx_hash: [u8; 32],
    pub block_number: u64,
    pub xdai_before_wei: u128,
    pub xdai_after_wei: u128,
}

/// Everything [`deploy_chequebook`] checks before it sends: the RPC
/// serves Gnosis, the factory pays in BZZ, the wallet can cover the
/// gas. Reads only. Returns the wallet's xDAI balance.
///
/// # Errors
/// Fails on RPC errors or when one of the three does not hold.
pub async fn deploy_preflight(id: &Identity, rpc_url: &str) -> Result<u128> {
    let client = ChainClient::new(rpc_url.to_owned());
    let chain = client
        .eth_chain_id()
        .await
        .map_err(|e| anyhow!("chain id read: {e}"))?;
    if chain != GNOSIS_CHAIN_ID {
        bail!("the RPC serves chain {chain}, not Gnosis ({GNOSIS_CHAIN_ID})");
    }
    let token = call_word(
        &client,
        &GNOSIS_CHEQUEBOOK_FACTORY,
        &factory_erc20_address_calldata(),
        "factory.ERC20Address()",
    )
    .await?;
    if word_address(&token, "factory.ERC20Address()")? != GNOSIS_BZZ_TOKEN_BYTES {
        bail!("the chequebook factory does not pay in the BZZ token");
    }
    let xdai_before = client
        .eth_get_balance_lower128(&id.eth)
        .await
        .map_err(|e| anyhow!("xDAI balance read: {e}"))?;
    let reserve = deploy_gas_reserve_wei();
    if xdai_before < reserve {
        bail!(
            "wallet {} holds {xdai_before} wei of xDAI; a deployment needs {reserve} wei \
             in the wallet to be accepted (it uses less)",
            hex0x(&id.eth)
        );
    }
    Ok(xdai_before)
}

/// Deploy a chequebook for `id` through bee's factory on Gnosis, with
/// `id` as issuer and gas payer, and wait for the receipt. The new
/// contract is then read back from the chain: registered with the
/// factory, issuer = `id`.
///
/// Spends xDAI (gas). Sends one transaction, once. An error from here
/// may come after the send: it then names the transaction, and the
/// caller must look that up before trying again, or a second
/// chequebook gets deployed. Run [`deploy_preflight`] first to get the
/// errors that cost nothing out of the way.
///
/// # Errors
/// Fails before sending as [`deploy_preflight`] does; after sending on
/// a receipt that does not arrive within 90 s or does not show a
/// chequebook of ours.
pub async fn deploy_chequebook(id: &Identity, rpc_url: &str) -> Result<DeployOutcome> {
    let xdai_before = deploy_preflight(id, rpc_url).await?;
    let client = ChainClient::new(rpc_url.to_owned());

    let wallet = Wallet::new(id.secret, GNOSIS_CHAIN_ID)
        .map_err(|e| anyhow!("wallet: {e}"))?
        .wait_for(Duration::from_secs(90));
    let receipt = wallet
        .deploy_chequebook(
            &client,
            &GNOSIS_CHEQUEBOOK_FACTORY,
            &id.eth,
            U256::from(DEFAULT_HARD_DEPOSIT_TIMEOUT_SECS),
            &random_chequebook_salt(),
        )
        .await
        .map_err(|e| anyhow!("deployment transaction: {e}"))?;
    let Some(chequebook) = extract_deployed_chequebook(&receipt, &GNOSIS_CHEQUEBOOK_FACTORY) else {
        bail!(
            "transaction {} confirmed in block {} without a chequebook-deployed event \
             from the factory",
            hex0x(&receipt.tx_hash),
            receipt.block_number
        );
    };

    let state = read_chequebook(&client, &chequebook).await.map_err(|e| {
        anyhow!(
            "chequebook {} deployed (tx {}), but reading it back failed: {e}",
            hex0x(&chequebook),
            hex0x(&receipt.tx_hash)
        )
    })?;
    if !state.from_factory || state.issuer != id.eth {
        bail!(
            "chequebook {} (tx {}) is not ours as deployed: registered with the factory = {}, \
             issuer = {}",
            hex0x(&chequebook),
            hex0x(&receipt.tx_hash),
            state.from_factory,
            hex0x(&state.issuer)
        );
    }
    let xdai_after = client
        .eth_get_balance_lower128(&id.eth)
        .await
        .unwrap_or(xdai_before);
    Ok(DeployOutcome {
        chequebook,
        tx_hash: receipt.tx_hash,
        block_number: receipt.block_number,
        xdai_before_wei: xdai_before,
        xdai_after_wei: xdai_after,
    })
}

#[derive(Debug)]
pub struct FundOutcome {
    pub tx_hash: [u8; 32],
    pub block_number: u64,
    pub wallet_before_plur: u128,
    pub wallet_after_plur: u128,
    pub book_before_plur: u128,
    pub book_after_plur: u128,
}

/// Transfer `amount_plur` BZZ from the identity's wallet to
/// `chequebook`, waiting for the receipt.
///
/// # Errors
/// Fails on RPC errors, an insufficient wallet balance, or a receipt
/// that does not arrive within 90 s (the tx may still mine — the
/// error carries its hash).
pub async fn fund_chequebook(
    id: &Identity,
    chequebook: [u8; 20],
    amount_plur: u128,
    rpc_url: &str,
) -> Result<FundOutcome> {
    let client = ChainClient::new(rpc_url.to_owned());
    let token_hex = format!("0x{}", hex::encode(GNOSIS_BZZ_TOKEN_BYTES));

    let wallet_before = client
        .erc20_balance_of_lower128(&token_hex, &id.eth)
        .await
        .map_err(|e| anyhow!("wallet balance read: {e}"))?;
    let book_before = client
        .erc20_balance_of_lower128(&token_hex, &chequebook)
        .await
        .map_err(|e| anyhow!("chequebook balance read: {e}"))?;
    if wallet_before < amount_plur {
        bail!(
            "wallet holds {wallet_before} PLUR, below the requested deposit of {amount_plur} PLUR"
        );
    }

    let nonce = client
        .eth_get_transaction_count_pending(&id.eth)
        .await
        .map_err(|e| anyhow!("nonce: {e}"))?;
    let tx = LegacyTx {
        nonce,
        gas_price_wei: DEFAULT_GAS_PRICE_WEI,
        gas_limit: ERC20_TRANSFER_GAS,
        to: GNOSIS_BZZ_TOKEN_BYTES,
        value_wei: U256::zero(),
        data: erc20_transfer_calldata(&chequebook, &U256::from(amount_plur)),
        chain_id: GNOSIS_CHAIN_ID,
    };
    let (raw, tx_hash) = sign_legacy_tx(&id.secret, &tx).map_err(|e| anyhow!("sign: {e}"))?;
    client
        .eth_send_raw_transaction(&raw)
        .await
        .map_err(|e| anyhow!("send: {e}"))?;
    let receipt = client
        .wait_for_receipt(&tx_hash, Duration::from_secs(90))
        .await
        .map_err(|e| anyhow!("receipt for 0x{}: {e}", hex::encode(tx_hash)))?;

    let wallet_after = client
        .erc20_balance_of_lower128(&token_hex, &id.eth)
        .await
        .unwrap_or(wallet_before);
    let book_after = client
        .erc20_balance_of_lower128(&token_hex, &chequebook)
        .await
        .unwrap_or(book_before);
    Ok(FundOutcome {
        tx_hash,
        block_number: receipt.block_number,
        wallet_before_plur: wallet_before,
        wallet_after_plur: wallet_after,
        book_before_plur: book_before,
        book_after_plur: book_after,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn words_decode_or_refuse() {
        let mut word = [0u8; 32];
        word[31] = 7;
        assert_eq!(word_u128(&word, "x").expect("small"), 7);
        word[16] = 0x80;
        assert_eq!(word_u128(&word, "x").expect("top bit"), (1u128 << 127) + 7);
        word[15] = 1;
        assert!(word_u128(&word, "x").is_err(), "above 128 bits");

        let mut addr = [0u8; 32];
        addr[12..].copy_from_slice(&[0xab; 20]);
        assert_eq!(word_address(&addr, "x").expect("clean"), [0xab; 20]);
        addr[11] = 1;
        assert!(word_address(&addr, "x").is_err(), "dirty upper bytes");
    }

    /// 1.5M gas at 2 gwei: what the wallet must hold, in xDAI wei.
    #[test]
    fn deploy_reserve_is_gas_limit_times_price() {
        assert_eq!(deploy_gas_reserve_wei(), 3_000_000_000_000_000);
    }
}

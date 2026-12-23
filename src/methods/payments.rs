//  auragram - Telegram MTProto API Client Library for Rust
//  Copyright (C) 2026-present irisXDR <https://github.com/irisXDR>
//
//  This file is part of auragram.
//
//  auragram is free software: you can redistribute it and/or modify
//  it under the terms of the GNU Affero General Public License v3.0 as published
//  by the Free Software Foundation, either version 3 of the License, or
//  (at your option) any later version.
//
//  auragram is distributed in the hope that it will be useful,
//  but WITHOUT ANY WARRANTY; without even the implied warranty of
//  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
//  GNU Affero General Public License v3.0 for more details.
//
//  auragram is inspired from Pyroblack <https://github.com/eymarv/pyroblack>
//
//  You should have received a copy of the GNU Affero General Public License v3.0
//  along with auragram.  If not, see <http://www.gnu.org/licenses/>.

use crate::{Client, ClientError};
use crate::tl::generated::{functions, types};
use std::sync::Arc;
use std::time::Duration;

pub async fn get_stars_status(
    client: Arc<Client>,
    peer: types::InputPeer,
    ton: bool,
) -> Result<types::PaymentsStarsStatus, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetStarsStatus {
                ton,
                peer: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_stars_transactions(
    client: Arc<Client>,
    peer: types::InputPeer,
    offset: String,
    limit: i32,
    inbound: bool,
    outbound: bool,
    ascending: bool,
    ton: bool,
) -> Result<types::PaymentsStarsStatus, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetStarsTransactions {
                inbound,
                outbound,
                ascending,
                ton,
                subscription_id: None,
                peer: Box::new(peer),
                offset,
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn refund_stars_charge(
    client: Arc<Client>,
    user: types::InputUser,
    charge_id: String,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::PaymentsRefundStarsCharge {
                user_id: Box::new(user),
                charge_id,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn send_stars_form(
    client: Arc<Client>,
    form_id: i64,
    invoice: types::InputInvoice,
) -> Result<types::PaymentsPaymentResult, ClientError> {
    client
        .invoke(
            &functions::PaymentsSendStarsForm {
                form_id,
                invoice: Box::new(invoice),
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn get_star_gifts(
    client: Arc<Client>,
    hash: i32,
) -> Result<types::PaymentsStarGifts, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetStarGifts { hash },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_unique_star_gift(
    client: Arc<Client>,
    slug: String,
) -> Result<types::PaymentsUniqueStarGift, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetUniqueStarGift { slug },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_saved_star_gifts(
    client: Arc<Client>,
    peer: types::InputPeer,
    offset: String,
    limit: i32,
) -> Result<types::PaymentsSavedStarGifts, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetSavedStarGifts {
                exclude_unsaved: false,
                exclude_saved: false,
                exclude_unlimited: false,
                exclude_unique: false,
                sort_by_value: false,
                exclude_upgradable: false,
                exclude_unupgradable: false,
                peer_color_available: false,
                exclude_hosted: false,
                peer: Box::new(peer),
                collection_id: None,
                offset,
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn convert_star_gift(
    client: Arc<Client>,
    stargift: types::InputSavedStarGift,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::PaymentsConvertStarGift {
                stargift: Box::new(stargift),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn upgrade_star_gift(
    client: Arc<Client>,
    stargift: types::InputSavedStarGift,
    keep_original_details: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::PaymentsUpgradeStarGift {
                keep_original_details,
                stargift: Box::new(stargift),
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn transfer_star_gift(
    client: Arc<Client>,
    stargift: types::InputSavedStarGift,
    to_peer: types::InputPeer,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::PaymentsTransferStarGift {
                stargift: Box::new(stargift),
                to_id: Box::new(to_peer),
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn get_payment_form(
    client: Arc<Client>,
    invoice: types::InputInvoice,
    theme_params: Option<types::DataJSON>,
) -> Result<types::PaymentsPaymentForm, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetPaymentForm {
                invoice: Box::new(invoice),
                theme_params: theme_params.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_payment_receipt(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
) -> Result<types::PaymentsPaymentReceipt, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetPaymentReceipt {
                peer: Box::new(peer),
                msg_id: message_id,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn validate_requested_info(
    client: Arc<Client>,
    invoice: types::InputInvoice,
    info: types::PaymentRequestedInfo,
    save: bool,
) -> Result<types::PaymentsValidatedRequestedInfo, ClientError> {
    client
        .invoke(
            &functions::PaymentsValidateRequestedInfo {
                save,
                invoice: Box::new(invoice),
                info: Box::new(info),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn send_payment_form(
    client: Arc<Client>,
    form_id: i64,
    invoice: types::InputInvoice,
    requested_info_id: Option<String>,
    shipping_option_id: Option<String>,
    credentials: types::InputPaymentCredentials,
    tip_amount: Option<i64>,
) -> Result<types::PaymentsPaymentResult, ClientError> {
    client
        .invoke(
            &functions::PaymentsSendPaymentForm {
                form_id,
                invoice: Box::new(invoice),
                requested_info_id,
                shipping_option_id,
                credentials: Box::new(credentials),
                tip_amount,
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn get_saved_payment_info(
    client: Arc<Client>,
) -> Result<types::PaymentsSavedInfo, ClientError> {
    client
        .invoke(&functions::PaymentsGetSavedInfo {}, Duration::from_secs(20))
        .await
}

pub async fn clear_saved_payment_info(
    client: Arc<Client>,
    credentials: bool,
    info: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::PaymentsClearSavedInfo { credentials, info },
            Duration::from_secs(20),
        )
        .await
}

pub async fn export_invoice(
    client: Arc<Client>,
    invoice_media: types::InputMedia,
) -> Result<types::PaymentsExportedInvoice, ClientError> {
    client
        .invoke(
            &functions::PaymentsExportInvoice {
                invoice_media: Box::new(invoice_media),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_bank_card_data(
    client: Arc<Client>,
    number: impl Into<String>,
) -> Result<types::PaymentsBankCardData, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetBankCardData {
                number: number.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_premium_gift_code_options(
    client: Arc<Client>,
    boost_peer: Option<types::InputPeer>,
) -> Result<Vec<types::PremiumGiftCodeOption>, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetPremiumGiftCodeOptions {
                boost_peer: boost_peer.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn check_gift_code(
    client: Arc<Client>,
    slug: impl Into<String>,
) -> Result<types::PaymentsCheckedGiftCode, ClientError> {
    client
        .invoke(
            &functions::PaymentsCheckGiftCode { slug: slug.into() },
            Duration::from_secs(20),
        )
        .await
}

pub async fn apply_gift_code(
    client: Arc<Client>,
    slug: impl Into<String>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::PaymentsApplyGiftCode { slug: slug.into() },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_giveaway_info(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
) -> Result<types::PaymentsGiveawayInfo, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetGiveawayInfo {
                peer: Box::new(peer),
                msg_id: message_id,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_stars_topup_options(
    client: Arc<Client>,
) -> Result<Vec<types::StarsTopupOption>, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetStarsTopupOptions {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_stars_gift_options(
    client: Arc<Client>,
    user: Option<types::InputUser>,
) -> Result<Vec<types::StarsGiftOption>, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetStarsGiftOptions {
                user_id: user.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_stars_revenue_stats(
    client: Arc<Client>,
    peer: types::InputPeer,
    dark: bool,
    ton: bool,
) -> Result<types::PaymentsStarsRevenueStats, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetStarsRevenueStats {
                dark,
                ton,
                peer: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_stars_revenue_ads_account_url(
    client: Arc<Client>,
    peer: types::InputPeer,
) -> Result<types::PaymentsStarsRevenueAdsAccountUrl, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetStarsRevenueAdsAccountUrl {
                peer: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_stars_transactions_by_id(
    client: Arc<Client>,
    peer: types::InputPeer,
    transactions: Vec<types::InputStarsTransaction>,
    ton: bool,
) -> Result<types::PaymentsStarsStatus, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetStarsTransactionsByID {
                ton,
                peer: Box::new(peer),
                id: transactions,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_stars_revenue_withdrawal_url(
    client: Arc<Client>,
    peer: types::InputPeer,
    amount: Option<i64>,
    password: types::InputCheckPasswordSRP,
    ton: bool,
) -> Result<types::PaymentsStarsRevenueWithdrawalUrl, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetStarsRevenueWithdrawalUrl {
                ton,
                peer: Box::new(peer),
                amount,
                password: Box::new(password),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_currency_rates(
    client: Arc<Client>,
) -> Result<types::PaymentsCurrencyRates, ClientError> {
    client
        .invoke(
            &functions::PaymentsGetCurrencyRates {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn answer_shipping_query(
    client: Arc<Client>,
    query_id: i64,
    error: Option<String>,
    shipping_options: Option<Vec<types::ShippingOption>>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesSetBotShippingResults {
                query_id,
                error,
                shipping_options,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn answer_pre_checkout_query(
    client: Arc<Client>,
    query_id: i64,
    error: Option<String>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesSetBotPrecheckoutResults {
                success: error.is_none(),
                query_id,
                error,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn create_invoice_link(
    client: Arc<Client>,
    invoice_media: types::InputMedia,
) -> Result<String, ClientError> {
    let result = export_invoice(client, invoice_media).await?;
    match result {
        types::PaymentsExportedInvoice::PaymentsExportedInvoice(value) => Ok(value.url),
    }
}

pub async fn create_star_gift_collection(
    client: Arc<Client>,
    peer: types::InputPeer,
    title: impl Into<String>,
    gifts: Vec<types::InputSavedStarGift>,
) -> Result<types::StarGiftCollection, ClientError> {
    client
        .invoke(
            &functions::PaymentsCreateStarGiftCollection {
                peer: Box::new(peer),
                title: title.into(),
                stargift: gifts,
            },
            Duration::from_secs(20),
        )
        .await
}

#[allow(clippy::too_many_arguments)]
pub async fn update_star_gift_collection(
    client: Arc<Client>,
    peer: types::InputPeer,
    collection_id: i32,
    title: Option<String>,
    delete_gifts: Option<Vec<types::InputSavedStarGift>>,
    add_gifts: Option<Vec<types::InputSavedStarGift>>,
    order: Option<Vec<types::InputSavedStarGift>>,
) -> Result<types::StarGiftCollection, ClientError> {
    client
        .invoke(
            &functions::PaymentsUpdateStarGiftCollection {
                peer: Box::new(peer),
                collection_id,
                title,
                delete_stargift: delete_gifts,
                add_stargift: add_gifts,
                order,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn reorder_star_gift_collections(
    client: Arc<Client>,
    peer: types::InputPeer,
    order: Vec<i32>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::PaymentsReorderStarGiftCollections {
                peer: Box::new(peer),
                order,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_star_gift_collection(
    client: Arc<Client>,
    peer: types::InputPeer,
    collection_id: i32,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::PaymentsDeleteStarGiftCollection {
                peer: Box::new(peer),
                collection_id,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn craft_star_gift(
    client: Arc<Client>,
    gifts: Vec<types::InputSavedStarGift>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::PaymentsCraftStarGift { stargift: gifts },
            Duration::from_secs(30),
        )
        .await
}

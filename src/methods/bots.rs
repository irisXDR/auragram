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

use crate::client::{Client, ClientError};
use crate::tl::generated::{functions, types};
use std::sync::Arc;
use std::time::Duration;

pub async fn answer_inline_query(
    client: Arc<Client>,
    query_id: i64,
    results: Vec<types::InputBotInlineResult>,
    cache_time: i32,
    gallery: bool,
    private: bool,
    next_offset: Option<String>,
    switch_pm: Option<(String, String)>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesSetInlineBotResults {
                gallery,
                private,
                query_id,
                results,
                cache_time,
                next_offset,
                switch_pm: switch_pm.map(|(text, start_param)| {
                    Box::new(types::InlineBotSwitchPM::InlineBotSwitchPM(
                        types::ctor::InlineBotSwitchPM { text, start_param },
                    ))
                }),
                switch_webview: None,
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn get_inline_bot_results(
    client: Arc<Client>,
    bot: types::InputUser,
    peer: types::InputPeer,
    query: String,
    offset: String,
) -> Result<types::MessagesBotResults, ClientError> {
    client
        .invoke(
            &functions::MessagesGetInlineBotResults {
                bot: Box::new(bot),
                peer: Box::new(peer),
                geo_point: None,
                query,
                offset,
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn set_bot_commands(
    client: Arc<Client>,
    scope: types::BotCommandScope,
    lang_code: String,
    commands: Vec<types::BotCommand>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsSetBotCommands {
                scope: Box::new(scope),
                lang_code,
                commands,
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn get_bot_commands(
    client: Arc<Client>,
    scope: types::BotCommandScope,
    lang_code: String,
) -> Result<Vec<types::BotCommand>, ClientError> {
    client
        .invoke(
            &functions::BotsGetBotCommands {
                scope: Box::new(scope),
                lang_code,
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn delete_bot_commands(
    client: Arc<Client>,
    scope: types::BotCommandScope,
    lang_code: String,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsResetBotCommands {
                scope: Box::new(scope),
                lang_code,
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn set_bot_info(
    client: Arc<Client>,
    bot: Option<types::InputUser>,
    lang_code: String,
    name: Option<String>,
    about: Option<String>,
    description: Option<String>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsSetBotInfo {
                bot: bot.map(Box::new),
                lang_code,
                name,
                about,
                description,
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn get_bot_info(
    client: Arc<Client>,
    bot: Option<types::InputUser>,
    lang_code: String,
) -> Result<types::BotsBotInfo, ClientError> {
    client
        .invoke(
            &functions::BotsGetBotInfo {
                bot: bot.map(Box::new),
                lang_code,
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn set_bot_menu_button(
    client: Arc<Client>,
    user: types::InputUser,
    button: types::BotMenuButton,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsSetBotMenuButton {
                user_id: Box::new(user),
                button: Box::new(button),
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn get_bot_menu_button(
    client: Arc<Client>,
    user: types::InputUser,
) -> Result<types::BotMenuButton, ClientError> {
    client
        .invoke(
            &functions::BotsGetBotMenuButton {
                user_id: Box::new(user),
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn send_custom_bot_request(
    client: Arc<Client>,
    custom_method: impl Into<String>,
    params: types::DataJSON,
) -> Result<types::DataJSON, ClientError> {
    client
        .invoke(
            &functions::BotsSendCustomRequest {
                custom_method: custom_method.into(),
                params: Box::new(params),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn answer_webhook_json_query(
    client: Arc<Client>,
    query_id: i64,
    data: types::DataJSON,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsAnswerWebhookJSONQuery {
                query_id,
                data: Box::new(data),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn set_bot_broadcast_default_admin_rights(
    client: Arc<Client>,
    admin_rights: types::ChatAdminRights,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsSetBotBroadcastDefaultAdminRights {
                admin_rights: Box::new(admin_rights),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn set_bot_group_default_admin_rights(
    client: Arc<Client>,
    admin_rights: types::ChatAdminRights,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsSetBotGroupDefaultAdminRights {
                admin_rights: Box::new(admin_rights),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn reorder_bot_usernames(
    client: Arc<Client>,
    bot: types::InputUser,
    order: Vec<String>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsReorderUsernames {
                bot: Box::new(bot),
                order,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn toggle_bot_username(
    client: Arc<Client>,
    bot: types::InputUser,
    username: impl Into<String>,
    active: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsToggleUsername {
                bot: Box::new(bot),
                username: username.into(),
                active,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn add_bot_username(
    client: Arc<Client>,
    bot: types::InputUser,
    username: impl Into<String>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsAddUsername {
                bot: Box::new(bot),
                username: username.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn remove_bot_username(
    client: Arc<Client>,
    bot: types::InputUser,
    username: impl Into<String>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsRemoveUsername {
                bot: Box::new(bot),
                username: username.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn can_send_message_to_bot(
    client: Arc<Client>,
    bot: types::InputUser,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsCanSendMessage { bot: Box::new(bot) },
            Duration::from_secs(20),
        )
        .await
}

pub async fn allow_send_message_to_bot(
    client: Arc<Client>,
    bot: types::InputUser,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::BotsAllowSendMessage { bot: Box::new(bot) },
            Duration::from_secs(20),
        )
        .await
}

pub async fn check_bot_username(
    client: Arc<Client>,
    username: impl Into<String>,
    additional: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsCheckUsername {
                additional,
                username: username.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_admined_bots(client: Arc<Client>) -> Result<Vec<types::User>, ClientError> {
    client
        .invoke(&functions::BotsGetAdminedBots {}, Duration::from_secs(20))
        .await
}

pub async fn get_bot_recommendations(
    client: Arc<Client>,
    bot: types::InputUser,
) -> Result<types::UsersUsers, ClientError> {
    client
        .invoke(
            &functions::BotsGetBotRecommendations { bot: Box::new(bot) },
            Duration::from_secs(20),
        )
        .await
}

pub async fn create_managed_bot(
    client: Arc<Client>,
    name: impl Into<String>,
    username: impl Into<String>,
    manager: types::InputUser,
    via_deeplink: bool,
) -> Result<types::User, ClientError> {
    client
        .invoke(
            &functions::BotsCreateBot {
                via_deeplink,
                name: name.into(),
                username: username.into(),
                manager_id: Box::new(manager),
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn export_managed_bot_token(
    client: Arc<Client>,
    bot: types::InputUser,
    revoke: bool,
) -> Result<types::BotsExportedBotToken, ClientError> {
    client
        .invoke(
            &functions::BotsExportBotToken {
                bot: Box::new(bot),
                revoke,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_bot_access_settings(
    client: Arc<Client>,
    bot: types::InputUser,
) -> Result<types::BotsAccessSettings, ClientError> {
    client
        .invoke(
            &functions::BotsGetAccessSettings { bot: Box::new(bot) },
            Duration::from_secs(20),
        )
        .await
}

pub async fn edit_bot_access_settings(
    client: Arc<Client>,
    bot: types::InputUser,
    restricted: bool,
    add_users: Vec<types::InputUser>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::BotsEditAccessSettings {
                restricted,
                bot: Box::new(bot),
                add_users: (!add_users.is_empty()).then_some(add_users),
            },
            Duration::from_secs(20),
        )
        .await
}

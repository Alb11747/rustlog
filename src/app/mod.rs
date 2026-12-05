pub mod cache;

use self::cache::UsersCache;
use crate::{config::Config, db, db::writer::FlushBuffer, error::Error, Result};
use dashmap::DashSet;
use std::{collections::HashMap, sync::Arc};
use tracing::debug;
use twitch_api::{helix::users::GetUsersRequest, twitch_oauth2::AppAccessToken, HelixClient};

#[derive(Clone)]
pub struct App {
    pub helix_client: HelixClient<'static, reqwest::Client>,
    pub token: Arc<AppAccessToken>,
    pub users: UsersCache,
    pub optout_codes: Arc<DashSet<String>>,
    pub db: Arc<clickhouse::Client>,
    pub config: Arc<Config>,
    pub flush_buffer: FlushBuffer,
}

impl App {
    pub async fn get_users(
        &self,
        ids: Vec<String>,
        names: Vec<String>,
        ignore_cache: bool,
    ) -> Result<HashMap<String, String>> {
        let mut users = HashMap::new();
        let mut ids_to_request = Vec::new();
        let mut names_to_request = Vec::new();

        if ignore_cache {
            ids_to_request.clone_from(&ids);
            names_to_request.clone_from(&names);
        } else {
            for id in ids {
                match self.users.get_login(&id) {
                    Some(Some(login)) => {
                        users.insert(id, login);
                    }
                    Some(None) => (),
                    None => ids_to_request.push(id),
                }
            }

            for name in names {
                match self.users.get_id(&name) {
                    Some(Some(id)) => {
                        users.insert(id, name);
                    }
                    Some(None) => (),
                    None => names_to_request.push(name),
                }
            }
        }

        let mut new_users = Vec::with_capacity(ids_to_request.len() + names_to_request.len());

        // There are no chunks if the vec is empty, so there is no empty request made
        for chunk in ids_to_request.chunks(100) {
            debug!("Requesting user info for ids {chunk:?}");

            let request = GetUsersRequest::ids(chunk);
            let response = self.helix_client.req_get(request, &*self.token).await?;
            new_users.extend(response.data);
        }

        for chunk in names_to_request.chunks(100) {
            debug!("Requesting user info for names {chunk:?}");

            let request = GetUsersRequest::logins(chunk);
            let response = self.helix_client.req_get(request, &*self.token).await?;
            new_users.extend(response.data);
        }

        for user in new_users {
            let id = user.id.to_string();
            let login = user.login.to_string();

            self.users.insert(id.clone(), login.clone());

            users.insert(id, login);
        }

        // Banned users which were not returned by the api
        for id in ids_to_request {
            if !users.contains_key(id.as_str()) {
                self.users.insert_optional(Some(id), None);
            }
        }
        for name in names_to_request {
            if !users.values().any(|login| login == name.as_str()) {
                self.users.insert_optional(None, Some(name));
            }
        }

        Ok(users)
    }

    pub async fn get_user_id_by_name(&self, name: &str) -> Result<String> {
        let cached = self.users.get_id(name);
        if let Some(Some(id)) = cached {
            return Ok(id);
        }
        if let Some(id) = self.users.get_historical_id(name) {
            return id.ok_or(Error::NotFound);
        }

        if cached.is_none() {
            let request = GetUsersRequest::logins(vec![name]);
            let response = self.helix_client.req_get(request, &*self.token).await?;
            if let Some(user) = response.data.into_iter().next() {
                let user_id = user.id.to_string();
                self.users.insert(user_id.clone(), user.login.to_string());
                return Ok(user_id);
            }
        }

        // A Helix miss can still resolve from logs. Keep those results separate
        // so channel joins and other callers of get_users still require Helix IDs.
        let id = db::get_user_id_by_login_history(&self.db, name).await?;
        if id.is_none() && cached.is_none() {
            self.users.insert_optional(None, Some(name.to_owned()));
        }
        self.users.insert_historical_id(name.to_owned(), id.clone());
        id.ok_or(Error::NotFound)
    }

    pub async fn optout_user(&self, _user_id: &str) -> anyhow::Result<()> {
        Ok(())
    }

    pub fn check_opted_out(&self, _channel_id: &str, _user_id: Option<&str>) -> Result<()> {
        Ok(())
    }
}

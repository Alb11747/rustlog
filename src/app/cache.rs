use dashmap::DashMap;
use std::{sync::Arc, time::Instant};
use tracing::trace;

const EXPIRY_INTERVAL: u64 = 7200;

type CachedUserLookup = DashMap<String, (Instant, Option<String>)>;

// A cached miss is stored as None.
#[derive(Clone, Default)]
pub struct UsersCache {
    ids: Arc<CachedUserLookup>,
    logins: Arc<CachedUserLookup>,
    historical_logins: Arc<CachedUserLookup>,
}

impl UsersCache {
    pub fn insert(&self, id: String, name: String) {
        self.insert_optional(Some(id), Some(name));
    }

    pub fn insert_optional(&self, id: Option<String>, name: Option<String>) {
        let inserted_at = Instant::now();

        if let Some(id) = id.clone() {
            self.ids.insert(id, (inserted_at, name.clone()));
        }

        if let Some(name) = name {
            self.logins.insert(name, (inserted_at, id));
        }
    }

    pub fn get_login(&self, id: &str) -> Option<Option<String>> {
        if let Some(entry) = self.ids.get(id) {
            if entry.value().0.elapsed().as_secs() > EXPIRY_INTERVAL {
                drop(entry);
                trace!("Removing {id} from cache");
                self.ids.remove(id);
                None
            } else {
                trace!("Using cached value for id {id}");
                Some(entry.value().1.clone())
            }
        } else {
            None
        }
    }

    pub fn get_id(&self, name: &str) -> Option<Option<String>> {
        Self::get_cached_id(&self.logins, name)
    }

    pub fn get_historical_id(&self, name: &str) -> Option<Option<String>> {
        Self::get_cached_id(&self.historical_logins, name)
    }

    pub fn insert_historical_id(&self, name: String, id: Option<String>) {
        self.historical_logins.insert(name, (Instant::now(), id));
    }

    fn get_cached_id(logins: &CachedUserLookup, name: &str) -> Option<Option<String>> {
        let entry = logins.get(name)?;
        if entry.value().0.elapsed().as_secs() <= EXPIRY_INTERVAL {
            trace!("Using cached value for name {name}");
            return Some(entry.value().1.clone());
        }
        drop(entry);
        trace!("Removing {name} from cache");
        logins.remove_if(name, |_, (inserted_at, _)| {
            inserted_at.elapsed().as_secs() > EXPIRY_INTERVAL
        });
        None
    }
}

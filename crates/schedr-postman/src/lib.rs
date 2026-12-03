//! `schedr-postman` (decision 543, decision notes 78 to 80): carries messages between the
//! deployments of its federation. It keeps no database: each round it fetches every outbox
//! (copies of one postman splitting them by a lease each), computes each message's
//! destinations from what every deployment listens to, delivers, and acks what every
//! destination took. The `schedr-postman` binary of the `schedr` crate runs it.

use std::time::{Duration, Instant};

use schedr_config::config::Config;

pub mod http;
pub mod keys;
pub mod metrics;
pub mod round;
pub mod seen;

pub use round::{Mailbox, Postman, Settings, Target, Turned};

/// What keeps `schedr-postman` from starting, naming the key to set or the file to fix.
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    /// Something `[postman]` must say.
    #[error("{0}")]
    Config(String),
    /// A file it names can't be used.
    #[error("{0}")]
    File(String),
    /// Its key.
    #[error(transparent)]
    Key(#[from] keys::KeyError),
}

/// What a postman needs from the configuration, checked: its id, federation, deployments
/// (their tokens read), its key if it has one, and its peers' keys.
#[derive(Debug)]
pub struct Plan {
    /// `[postman] id`.
    pub id: String,
    /// How it works.
    pub settings: Settings,
    /// The deployments it serves.
    pub targets: Vec<Target>,
    /// How often it runs a round.
    pub round: Duration,
    /// Its key pair, when `[postman] key_file` is set.
    pub keys: Option<keys::Keys>,
}

impl Plan {
    /// The plan of `config`'s `[postman]`.
    ///
    /// # Errors
    ///
    /// [`StartError`] saying what to set or fix.
    pub fn of(config: &Config) -> Result<Self, StartError> {
        let section = &config.postman;
        let needed = |key: &str, what: &str| {
            StartError::Config(format!(
                "[postman] {key} is not set: {what} (SCHEDR_CONFIG__POSTMAN__{})",
                key.to_uppercase()
            ))
        };
        let id = section
            .id
            .clone()
            .ok_or_else(|| needed("id", "the name this postman's copies share"))?;
        let federation = section
            .federation
            .clone()
            .ok_or_else(|| needed("federation", "the federation whose deployments it serves"))?;
        if section.deployments.is_empty() {
            return Err(StartError::Config(
                "[[postman.deployments]] lists none: name each deployment it serves, with its \
                 mailbox port's url"
                    .to_owned(),
            ));
        }
        let recheck = config.timings.auth_recheck;
        let targets = section
            .deployments
            .iter()
            .map(|d| {
                let token = d
                    .token_file
                    .as_deref()
                    .map(|path| {
                        schedr_api::auth::read_postman_token(path, recheck).map_err(|e| {
                            StartError::File(format!(
                                "[[postman.deployments]] `{}`'s token_file: {e}",
                                d.name
                            ))
                        })
                    })
                    .transpose()?;
                Ok(Target {
                    name: d.name.clone(),
                    url: d.url.clone(),
                    token,
                })
            })
            .collect::<Result<Vec<_>, StartError>>()?;
        for peer in &section.peers {
            if let Some(bad) = peer.keys.iter().find(|k| !keys::is_public_key(k)) {
                return Err(StartError::Config(format!(
                    "[[postman.peers]] {:?}: {bad:?} isn't an Ed25519 public key (base64 of 32 \
                     bytes, as `schedr-postman keys new` prints it)",
                    peer.name
                )));
            }
        }
        let keys = section
            .key_file
            .as_deref()
            .map(keys::Keys::read)
            .transpose()?;
        let timings = &config.timings;
        Ok(Self {
            id,
            settings: Settings {
                federation,
                refusals_before_out: section.refusals_before_out,
                out_first: timings.postman_out_first,
                out_most: timings.postman_out_most,
                seen: (config.limits.postman_seen_ids, timings.postman_seen_for),
            },
            targets,
            round: timings.postman_round,
            keys,
        })
    }
}

/// Runs `postman`'s rounds every `every` until `stop` ends; a round runs whole.
pub async fn run<M: Mailbox>(
    mut postman: Postman<M>,
    every: Duration,
    stop: impl std::future::Future<Output = ()>,
) {
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tokio::pin!(stop);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            () = &mut stop => return,
        }
        let turned = postman.round(Instant::now()).await;
        if turned != Turned::default() {
            tracing::debug!(
                fetched = turned.fetched,
                delivered = turned.delivered,
                acked = turned.acked,
                "a round"
            );
        }
    }
}

#[cfg(test)]
mod tests;

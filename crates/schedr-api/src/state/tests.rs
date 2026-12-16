use pretty_assertions::assert_eq;

use super::*;

async fn state(identity_header: Option<&str>) -> ApiState {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    ApiState::new(db, identity_header.map(str::to_owned))
}

#[tokio::test]
async fn the_state_carries_this_builds_version() {
    let state = state(None).await;
    assert_eq!(state.version, SchedrVersion::current());
    assert_eq!(state.version_text, env!("CARGO_PKG_VERSION"));
}

/// R1.5.2e: the webserver takes what it is told whole: its timings, limits, and what it serves
/// of `[messages]` and `[parcels]`.
#[tokio::test]
async fn the_webserver_takes_its_settings_whole() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let limits = ApiLimits {
        memory_peaks_runs: 3,
        ..ApiLimits::default()
    };
    let messages = Messages {
        sender: Some("eu".to_owned()),
        ..Messages::default()
    };
    let parcels = Parcels {
        max_returns: 9,
        ..Parcels::default()
    };
    let state = ApiState::new(db, None).with_settings(ApiSettings {
        events: crate::events::EventTimings {
            keep_alive: std::time::Duration::from_secs(6),
            ..crate::events::EventTimings::default()
        },
        refresh: std::time::Duration::from_secs(7),
        connection_test: std::time::Duration::from_secs(8),
        heartbeat: std::time::Duration::from_secs(9),
        max_event_size: 1234,
        limits,
        cache: crate::series::cache::CacheLimits {
            keys: 5,
            ..crate::series::cache::CacheLimits::default()
        },
        messages: messages.clone(),
        parcels,
    });
    assert_eq!(
        state.connection_test_timeout,
        std::time::Duration::from_secs(8)
    );
    assert_eq!(state.heartbeat_interval, std::time::Duration::from_secs(9));
    assert_eq!(state.max_event_size, 1234);
    assert_eq!(state.limits, limits);
    assert_eq!(state.messages, messages);
    assert_eq!(state.parcels.max_returns, 9);
    assert_eq!(state.feed.keep_alive(), std::time::Duration::from_secs(6));
    assert_eq!(state.feed.refresh(), std::time::Duration::from_secs(7));
    assert_eq!(state.series.limits().keys, 5);
}

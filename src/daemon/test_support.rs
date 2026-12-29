pub(super) async fn test_state(
    dir: &std::path::Path,
) -> (
    crate::daemon::AppState,
    tokio::sync::watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    use crate::config::MemoryConfig;
    use crate::daemon::actors::memory::MemoryLimits;
    use crate::daemon::actors::{SupervisorActor, SupervisorArgs, SupervisorMsg, call};
    use crate::daemon::{AppState, DaemonLocks, message_receiver, retention, standing, temporary};
    use crate::files::StreamSlots;
    use crate::fleet::FleetState;
    use crate::fleet::directory::LocalMachine;
    use crate::fleet::protocol::SUPPORTED_PROTOCOLS;
    use crate::home::Home;
    use crate::machine::{LocalIdentity, MachineName};
    use crate::power::Presence;
    use crate::retention::RetentionConfig;
    use ractor::Actor;
    use tokio::sync::watch;

    let home = Home::resolve(Some(dir.join("state"))).unwrap();
    home.ensure().unwrap();
    let limits = MemoryLimits::new(&MemoryConfig::default());
    let (supervisor, sup_handle) = Actor::spawn(
        None,
        SupervisorActor,
        SupervisorArgs::new(home.clone(), None).with_memory(limits.clone()),
    )
    .await
    .unwrap();
    let store = call(&supervisor, |reply| SupervisorMsg::GetStore { reply })
        .await
        .unwrap();
    let waiters = call(&supervisor, |reply| SupervisorMsg::GetWaiters { reply })
        .await
        .unwrap();
    let memory = call(&supervisor, |reply| SupervisorMsg::GetMemory { reply })
        .await
        .unwrap();
    let (shutdown_tx, shutdown) = watch::channel(false);
    let (retention_handle, _rx) = retention::Retention::new(RetentionConfig::default());

    let state = AppState {
        home: home.clone(),
        store,
        supervisor: supervisor.clone(),
        web: None,
        content: None,
        content_https_port: None,
        stream_slots: StreamSlots::new(),
        machine: LocalMachine {
            identity: LocalIdentity::start(&home).unwrap(),
            name: MachineName::parse("direct-peer").unwrap(),
            protocol: SUPPORTED_PROTOCOLS,
        },
        fleet: FleetState::Disabled,
        presence: Presence::start(Default::default()),
        message_receiver: message_receiver::MessageReceiver::default(),
        locks: DaemonLocks::default(),
        clock: crate::clock::Clock::System,
        thread_titles: None,
        waiters,
        shutdown,
        ci: Default::default(),
        memory,
        memory_limits: limits,
        retention: retention_handle,
        pools: None,
        fleet_link: None,
        temporary: temporary::Member::new(false),
        standing: standing::StandingServices::default(),
        _t3_state: crate::t3::T3State::install(&dir.join("t3")),
    };

    (state, shutdown_tx, sup_handle)
}

//! Real iroh endpoints with an in-memory address book and no public relays

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use http::{Request, StatusCode};
use iroh::address_lookup::memory::MemoryLookup;
use iroh::{EndpointAddr, EndpointId, SecretKey, TransportAddr};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::watch;
use tower_service::Service;

use super::super::{FleetLink, Grant, LinkPeer, SYNC_PATH, routes, serve};
use crate::config::{Config, IrohConfig};
use crate::daemon::{AppState, api, pools, web};
use crate::fleet::FleetState;
use crate::fleet::iroh::{LinkAddr, LinkRelays};
use crate::fleet::protocol::{ClusterProtocolVersion, ProtocolRange, SUPPORTED_PROTOCOLS};
use crate::fleet::roster::{Roster, RosterState};
use crate::fleet::runtime::{FleetRuntime, FleetStart, RuntimeTimings};
use crate::home::Home;
use crate::machine::{LocalIdentity, MachineId, MachineName};
use crate::pool::JoinedMachine;

struct Node {
    state: AppState,
    link: FleetLink,
    address: SocketAddr,
    stop: watch::Sender<bool>,
}

impl Node {
    async fn new(base: &AppState, name: &str, lookup: &MemoryLookup) -> Self {
        // only the unused non-Fleet actors are shared between nodes
        let mut state = base.clone();
        state.home = Home::resolve(Some(base.home.root().join(name))).unwrap();
        state.home.ensure().unwrap();
        state.machine.identity = LocalIdentity::start(&state.home).unwrap();
        state.machine.name = MachineName::parse(name).unwrap();
        let (stop, shutdown) = watch::channel(false);
        state.shutdown = shutdown;
        let config = IrohConfig {
            port: 0,
            peers: Default::default(),
            relays: LinkRelays::Disabled,
        };
        let link = FleetLink::start(&state.home, &config, false).await.unwrap();
        let endpoint = &link.0.endpoint;
        let address = SocketAddr::from(([127, 0, 0, 1], endpoint.bound_sockets()[0].port()));
        endpoint.address_lookup().unwrap().add(lookup.clone());
        lookup.add_endpoint_info(EndpointAddr::from_parts(
            link.id(),
            [TransportAddr::Ip(address)],
        ));
        state.fleet_link = Some(link.clone());
        Self {
            state,
            link,
            address,
            stop,
        }
    }

    fn id(&self) -> EndpointId {
        self.link.id()
    }

    async fn start(&mut self, seeds: &[&Node]) -> FleetRuntime {
        self.start_with_sync(seeds, Roster::sync_parent_dir).await
    }

    async fn start_with_sync(
        &mut self,
        seeds: &[&Node],
        sync_dir: impl Fn(&Path) -> std::io::Result<()> + Send + Sync + 'static,
    ) -> FleetRuntime {
        let mut config = String::from(
            "[fleet]\nenabled=true\n[fleet.discovery]\nmdns=false\n[fleet.iroh]\nrelays='disabled'\n",
        );
        for seed in seeds {
            config.push_str(&format!(
                "[[fleet.machines]]\niroh='{}'\niroh_addrs=['{}']\n",
                seed.id(),
                seed.address
            ));
        }
        let config = Config::parse(&config).unwrap();
        let settings = config.fleet_settings().unwrap();
        let state = &mut self.state;
        let (roster, link_forwarders) = self
            .link
            .allow_fleet_with_sync(
                &state.home,
                state.machine.identity.machine,
                settings,
                pools::member_endpoints(&state.store).await.unwrap(),
                sync_dir,
            )
            .await
            .unwrap();
        let runtime = FleetRuntime::start_with_roster(
            FleetStart {
                local: state.machine.clone(),
                settings: settings.clone(),
                link_forwarders,
                listener: None,
                peers_path: state.home.fleet_peers_path(),
                dashboard_url: None,
                timings: RuntimeTimings {
                    round_interval: Duration::from_secs(3600),
                    ..Default::default()
                },
            },
            &roster,
        )
        .unwrap();
        state.fleet = FleetState::Enabled(runtime.handle());
        let probes = runtime.handle().roster_probes();
        let (link, app) = (self.link.clone(), state.clone());
        tokio::spawn(async move { link.sync_probes(app, probes).await });
        tokio::spawn(serve(state.clone(), self.link.clone()));
        self.link.dial_fleet(state, &roster);
        runtime
    }

    async fn shutdown(&self, runtime: FleetRuntime) {
        self.stop.send_replace(true);
        runtime.shutdown().await;
        self.link.close().await;
    }

    async fn change(&self, path: &str, body: Value) {
        let (status, reply) = post(api::socket_router(self.state.clone()), path, body).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_eq!(reply["changed"], true);
    }

    async fn known(&self, id: EndpointId) -> bool {
        self.state
            .fleet
            .handle()
            .unwrap()
            .peers()
            .await
            .iter()
            .any(|peer| peer.iroh == Some(id))
    }
}

async fn post(mut router: Router, path: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::post(path)
        .header("host", "localhost")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = router.call(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or_else(|_| panic!("{status}: {bytes:?}")),
    )
}

async fn eventually(mut condition: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn live_add_revoke_and_wake_with_a_stale_seed() {
    let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
        .lock()
        .await;
    let dir = tempdir().unwrap();
    let (base, _shutdown, supervisor) = super::test_state(dir.path()).await;
    let lookup = MemoryLookup::new();
    let mut a = Node::new(&base, "alpha", &lookup).await;
    let mut b = Node::new(&base, "beta", &lookup).await;
    let mut c = Node::new(&base, "gamma", &lookup).await;
    let mut d = Node::new(&base, "delta", &lookup).await;
    let ar = a.start(&[&b]).await;
    let br = b.start(&[&a, &d]).await;
    let cr = c.start(&[&a]).await;
    eventually(async || b.known(a.id()).await).await;
    assert_eq!(b.link.grant_of(c.id()), None);

    a.change("/v1/fleet/add", json!({"api_version":1, "iroh":c.id()}))
        .await;
    eventually(async || b.known(c.id()).await && c.known(b.id()).await && a.known(c.id()).await)
        .await;
    assert_eq!(b.link.grant_of(c.id()), Some(Grant::Peer));
    let (dialer, forwarder, connection) = {
        let peers = b.link.0.allowed.borrow();
        let peer = &peers[&c.id()];
        (
            peer.dialer.as_ref().unwrap().1.0.abort_handle(),
            peer.forwarder.as_ref().unwrap().1.0.abort_handle(),
            peer.connection.as_ref().unwrap().connection.clone(),
        )
    };
    a.change(
        "/v1/fleet/remove",
        json!({"api_version":1, "machine_or_address":"gamma", "local_only":true}),
    )
    .await;
    assert_eq!(a.link.grant_of(c.id()), Some(Grant::Peer));
    assert!(!a.link.roster().await.unwrap().removed(c.id()));
    a.change(
        "/v1/fleet/remove",
        json!({"api_version":1, "machine_or_address":c.id()}),
    )
    .await;
    eventually(async || {
        b.link.grant_of(c.id()).is_none()
            && !b.known(c.id()).await
            && dialer.is_finished()
            && forwarder.is_finished()
    })
    .await;
    assert!(connection.close_reason().is_some());
    assert!(b.link.forwarder_address(c.id()).is_none());
    // the sleeping node last saw a real add, newer than any config seed
    a.change("/v1/fleet/add", json!({"api_version":1, "iroh":c.id()}))
        .await;
    eventually(async || b.known(c.id()).await && a.known(c.id()).await).await;
    b.link
        .roster()
        .await
        .unwrap()
        .save(&d.state.home.fleet_roster_path())
        .unwrap();
    c.shutdown(cr).await;
    a.change(
        "/v1/fleet/remove",
        json!({"api_version":1, "machine_or_address":c.state.machine.identity.machine}),
    )
    .await;
    eventually(async || b.link.grant_of(c.id()).is_none() && !b.known(c.id()).await).await;

    let dr = d.start(&[&b, &c]).await;
    eventually(async || d.known(b.id()).await && d.link.roster().await.unwrap().removed(c.id()))
        .await;
    assert_eq!(d.link.grant_of(c.id()), None);
    assert!(
        Roster::load(&d.state.home.fleet_roster_path())
            .unwrap()
            .removed(c.id())
    );
    assert!(b.link.roster().await.unwrap().removed(c.id()));
    assert_eq!(b.link.grant_of(c.id()), None);
    d.shutdown(dr).await;
    a.shutdown(ar).await;
    b.shutdown(br).await;
    base.supervisor.stop(None);
    supervisor.await.unwrap();
}

#[tokio::test]
async fn uuid_removal_retries_directory_sync_after_forgetting_the_link() {
    let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
        .lock()
        .await;
    let dir = tempdir().unwrap();
    let (base, _shutdown, supervisor) = super::test_state(dir.path()).await;
    let lookup = MemoryLookup::new();
    let mut hub = Node::new(&base, "hub", &lookup).await;
    let mut peer = Node::new(&base, "peer", &lookup).await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let syncs = Arc::clone(&attempts);
    let id = peer.id();
    let runtime = hub
        .start_with_sync(&[&peer], move |path| {
            if Roster::load(path).unwrap().removed(id) && syncs.fetch_add(1, Ordering::SeqCst) < 3 {
                return Err(std::io::Error::other("directory sync failed"));
            }
            Roster::sync_parent_dir(path)
        })
        .await;
    let other = peer.start(&[&hub]).await;
    eventually(async || hub.known(peer.id()).await).await;
    let address = hub.link.forwarder_address(peer.id()).unwrap();
    peer.shutdown(other).await;
    let uuid = json!(peer.state.machine.identity.machine);
    let remove = async |target: &Value| {
        post(
            api::socket_router(hub.state.clone()),
            "/v1/fleet/remove",
            json!({"api_version":1, "machine_or_address":target}),
        )
        .await
    };
    for (count, target) in [(1, &uuid), (2, &uuid), (3, &json!(address))] {
        let (status, reply) = remove(target).await;
        assert!(status.is_server_error(), "{status}: {reply}");
        assert_eq!(attempts.load(Ordering::SeqCst), count);
        assert!(!hub.known(peer.id()).await);
        assert_eq!(hub.link.grant_of(peer.id()), None);
        let saved = Roster::load(&hub.state.home.fleet_roster_path()).unwrap();
        assert!(saved.removed(peer.id()));
        assert_eq!(hub.link.roster().await.unwrap(), saved);
    }
    let (status, reply) = remove(&uuid).await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["changed"], false);
    assert_eq!(attempts.load(Ordering::SeqCst), 4);
    assert_eq!(hub.link.grant_of(peer.id()), None);
    hub.shutdown(runtime).await;
    base.supervisor.stop(None);
    supervisor.await.unwrap();
}

async fn release_during_registration(node: &Node) {
    let endpoint = SecretKey::generate().public();
    let machine = MachineId::new();
    let admission = node
        .link
        .admit_member(&node.state, endpoint, machine)
        .await
        .unwrap();
    let joined = JoinedMachine {
        machine,
        endpoint,
        address: admission.address().clone(),
        joined_at: node.state.clock.now(),
        setup: None,
    };
    admission.commit();
    // on the current-thread runtime the route task has not run yet
    let mut release = Box::pin(pools::retire_member(&node.state, &joined));
    tokio::select! {
        biased;
        () = &mut release => panic!("release overtook route registration"),
        () = std::future::ready(()) => {}
    }
    release.await;
    assert_eq!(node.link.grant_of(endpoint), None);
    let mut peers = crate::fleet::directory::PeerDirectory::load(
        node.state.machine.clone(),
        &node.state.home.fleet_peers_path(),
    )
    .unwrap();
    assert!(!peers.remove_explicit(&joined.address));
}

#[tokio::test]
async fn pool_release_waits_for_route_registration_with_a_permanent_roster() {
    let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
        .lock()
        .await;
    let dir = tempdir().unwrap();
    let (base, _shutdown, supervisor) = super::test_state(dir.path()).await;
    let mut node = Node::new(&base, "coordinator", &MemoryLookup::new()).await;
    let runtime = node.start(&[]).await;
    release_during_registration(&node).await;
    node.shutdown(runtime).await;
    base.supervisor.stop(None);
    supervisor.await.unwrap();
}

#[tokio::test]
async fn pool_join_and_release_without_a_permanent_roster_update_the_route() {
    let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
        .lock()
        .await;
    let dir = tempdir().unwrap();
    let (base, _shutdown, supervisor) = super::test_state(dir.path()).await;
    let mut node = Node::new(&base, "temporary", &MemoryLookup::new()).await;
    let config = Config::parse(
        "[fleet]\nenabled=true\n[fleet.discovery]\nmdns=false\n[fleet.iroh]\nrelays='disabled'\n",
    )
    .unwrap();
    let runtime = FleetRuntime::start(FleetStart {
        local: node.state.machine.clone(),
        settings: config.fleet_settings().unwrap().clone(),
        link_forwarders: Default::default(),
        listener: None,
        peers_path: node.state.home.fleet_peers_path(),
        dashboard_url: None,
        timings: RuntimeTimings::default(),
    })
    .unwrap();
    node.state.fleet = FleetState::Enabled(runtime.handle());
    let endpoint = SecretKey::generate().public();
    let machine = MachineId::new();
    let admission = node
        .link
        .admit_member(&node.state, endpoint, machine)
        .await
        .unwrap();
    let address = admission.address().clone();
    admission.commit();
    eventually(async || {
        let mut peers = crate::fleet::directory::PeerDirectory::load(
            node.state.machine.clone(),
            &node.state.home.fleet_peers_path(),
        )
        .unwrap();
        peers.remove_explicit(&address)
    })
    .await;
    assert_eq!(
        node.link.grant_of(endpoint),
        Some(Grant::PoolMember { machine })
    );
    release_during_registration(&node).await;
    node.shutdown(runtime).await;
    base.supervisor.stop(None);
    supervisor.await.unwrap();
}

#[tokio::test]
async fn cancelled_join_leaves_no_pool_grant_or_reservation() {
    let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
        .lock()
        .await;
    let dir = tempdir().unwrap();
    let (base, _shutdown, supervisor) = super::test_state(dir.path()).await;
    let mut node = Node::new(&base, "hub", &MemoryLookup::new()).await;
    let runtime = node.start(&[]).await;
    let endpoint = SecretKey::generate().public();
    let machine = MachineId::new();
    let link = &node.link;
    {
        // the first poll enqueues the command on this current-thread runtime
        let mut join = Box::pin(link.admit_member(&node.state, endpoint, machine));
        tokio::select! {
            biased;
            _ = &mut join => panic!("membership has not run yet"),
            () = std::future::ready(()) => {}
        }
        drop(join);
        link.roster().await.unwrap();
        assert_eq!(link.grant_of(endpoint), None);
        assert_eq!(link.forwarder_address(endpoint), None);
    }
    let pending = link
        .admit_member(&node.state, endpoint, machine)
        .await
        .unwrap();
    assert_eq!(link.grant_of(endpoint), None);
    drop(pending);
    // an abandoned join cannot turn a concurrent permanent add into a removal
    let permanent = SecretKey::generate().public();
    let active = RosterState::Active { relay_url: None };
    link.edit_roster(&node.state, permanent, active.clone())
        .await
        .unwrap();
    let other = SecretKey::generate().public();
    let cancelled = link
        .admit_member(&node.state, other, MachineId::new())
        .await
        .unwrap();
    let mut remote = Roster::default();
    remote
        .edit(permanent, MachineId::new(), other, active)
        .unwrap();
    let mut merge = Box::pin(link.merge_roster(&node.state, permanent, remote));
    tokio::select! {
        biased;
        _ = &mut merge => panic!("join is still pending"),
        () = std::future::ready(()) => {}
    }
    drop(cancelled);
    assert!(!merge.await.unwrap().removed(other));
    assert_eq!(link.grant_of(other), Some(Grant::Peer));

    let retry = link
        .admit_member(&node.state, endpoint, machine)
        .await
        .unwrap();
    let address = retry.address().clone();
    retry.commit();
    assert_eq!(link.grant_of(endpoint), Some(Grant::PoolMember { machine }));
    assert_eq!(link.forwarder_address(endpoint), Some(address));
    assert!(
        link.admit_member(&node.state, endpoint, MachineId::new())
            .await
            .is_err()
    );
    assert_eq!(link.grant_of(endpoint), Some(Grant::PoolMember { machine }));
    node.shutdown(runtime).await;
    base.supervisor.stop(None);
    supervisor.await.unwrap();
}

#[tokio::test]
async fn pool_enrollment_and_tcp_cannot_change_membership() {
    let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
        .lock()
        .await;
    let dir = tempdir().unwrap();
    let (base, _shutdown, supervisor) = super::test_state(dir.path()).await;
    let mut node = Node::new(&base, "hub", &MemoryLookup::new()).await;
    let runtime = node.start(&[]).await;
    let state = &node.state;
    let endpoint = SecretKey::generate().public();
    let machine = MachineId::new();
    let member = Grant::PoolMember { machine };
    let admission = node
        .link
        .admit_member(&node.state, endpoint, machine)
        .await
        .unwrap();
    let address = admission.address().clone();
    admission.commit();
    let peer = LinkPeer {
        endpoint,
        grant: Some(member),
    };
    let enrollment = LinkPeer {
        endpoint: SecretKey::generate().public(),
        grant: None,
    };
    let unauthorized = SecretKey::generate().public();
    let mut proposed = Roster::default();
    proposed
        .edit(
            endpoint,
            MachineId::new(),
            unauthorized,
            RosterState::Active { relay_url: None },
        )
        .unwrap();
    for router in [
        routes(pools::member_routes(state), state, peer),
        routes(pools::enrollment_routes(), state, enrollment),
        web::router(state.clone(), node.address),
    ] {
        let (status, body) = post(router, SYNC_PATH, json!(proposed)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["error"]["code"], "permission");
    }
    let mut member_api = routes(pools::member_routes(state), state, peer);
    for (path, payload) in [
        (
            "/v1/fleet/add",
            json!({"api_version":1, "iroh":unauthorized}),
        ),
        (
            "/v1/fleet/remove",
            json!({"api_version":1, "machine_or_address":endpoint}),
        ),
    ] {
        let request = Request::post(path)
            .header("content-type", "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap();
        assert_eq!(
            member_api.call(request).await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
    }
    assert_eq!(node.link.grant_of(unauthorized), None);
    assert_eq!(node.link.roster().await.unwrap(), Roster::default());
    let permanent = SecretKey::generate().public();
    node.change("/v1/fleet/add", json!({"api_version":1, "iroh":permanent}))
        .await;
    let mut remote = Roster::default();
    // restart with the attempted promotion as the last incoming update
    for entry in [
        RosterState::Removed,
        RosterState::Active { relay_url: None },
    ] {
        remote
            .edit(permanent, MachineId::new(), endpoint, entry)
            .unwrap();
        node.link
            .merge_roster(state, permanent, remote.clone())
            .await
            .unwrap();
        assert_eq!(node.link.grant_of(endpoint), Some(member));
        let saved = Roster::load(&state.home.fleet_roster_path()).unwrap();
        assert!(saved.removed(endpoint));
        assert_eq!(node.link.roster().await.unwrap(), saved);
    }
    assert_eq!(node.link.forwarder_address(endpoint), Some(address));
    node.shutdown(runtime).await;

    // the new process has no live grant and has not run pool reconciliation
    let mut restarted = Node::new(&base, "hub", &MemoryLookup::new()).await;
    let runtime = restarted.start(&[]).await;
    assert_eq!(restarted.link.grant_of(permanent), Some(Grant::Peer));
    assert_eq!(restarted.link.grant_of(endpoint), None);
    restarted.shutdown(runtime).await;
    base.supervisor.stop(None);
    supervisor.await.unwrap();
}

#[tokio::test]
async fn winning_seed_without_a_relay_preserves_the_local_dial_address_after_restart() {
    let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
        .lock()
        .await;
    let dir = tempdir().unwrap();
    let (base, _shutdown, supervisor) = super::test_state(dir.path()).await;
    let peer = SecretKey::generate().public();
    let relay = "http://127.0.0.1:1/";
    let config = Config::parse(&format!(
        r#"
        [fleet]
        enabled = true
        [fleet.iroh]
        relays = ["{relay}"]
        [[fleet.machines]]
        iroh = "{peer}"
        iroh_relay = "{relay}"
    "#
    ))
    .unwrap();
    let settings = config.fleet_settings().unwrap();
    let mut local = Roster::default();
    local.seed(
        base.machine.identity.machine,
        settings.machines[0].iroh().unwrap(),
    );
    let mut remote = Roster::default();
    remote.seed(
        MachineId::from_uuid(uuid::Uuid::max()),
        &LinkAddr {
            id: peer,
            relay: None,
            addrs: vec![],
        },
    );
    let node = Node::new(&base, "relayed", &MemoryLookup::new()).await;
    local.merge(node.id(), remote.clone());
    assert_eq!(local, remote);
    local.save(&node.state.home.fleet_roster_path()).unwrap();
    let (restored, _) = node
        .link
        .allow_fleet(
            &node.state.home,
            base.machine.identity.machine,
            settings,
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(restored, remote);
    node.link.dial_fleet(&node.state, &restored);
    let target = node.link.0.allowed.borrow()[&peer]
        .dialer
        .as_ref()
        .unwrap()
        .0
        .borrow()
        .clone();
    assert_eq!(
        target,
        EndpointAddr::new(peer).with_relay_url(relay.parse().unwrap())
    );
    node.stop.send_replace(true);
    node.link.close().await;
    base.supervisor.stop(None);
    supervisor.await.unwrap();
}

#[tokio::test]
async fn protocol_eleven_routes_work_without_exchanging_rosters() {
    let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
        .lock()
        .await;
    let dir = tempdir().unwrap();
    let (base, _shutdown, supervisor) = super::test_state(dir.path()).await;
    let lookup = MemoryLookup::new();
    let mut a = Node::new(&base, "current", &lookup).await;
    let mut b = Node::new(&base, "previous", &lookup).await;
    let previous = ClusterProtocolVersion(11);
    b.state.machine.protocol = ProtocolRange::new(SUPPORTED_PROTOCOLS.min(), previous).unwrap();
    let ar = a.start(&[&b]).await;
    let br = b.start(&[&a]).await;
    eventually(async || a.known(b.id()).await && b.known(a.id()).await).await;
    let mut probes = ar.handle().roster_probes();
    let peer = ar
        .handle()
        .connect(b.state.machine.identity.machine)
        .await
        .unwrap();
    assert_eq!(peer.protocol, previous);
    assert!(matches!(
        probes.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    assert_eq!(
        br.handle()
            .connect(a.state.machine.identity.machine)
            .await
            .unwrap()
            .protocol,
        previous
    );
    assert_ne!(
        a.link.roster().await.unwrap(),
        b.link.roster().await.unwrap()
    );
    a.shutdown(ar).await;
    b.shutdown(br).await;
    base.supervisor.stop(None);
    supervisor.await.unwrap();
}

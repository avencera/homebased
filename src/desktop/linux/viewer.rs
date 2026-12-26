//! The SSH bridge upgrades only the local daemon socket. Control and RFB use separate pipes

use super::{Handle, Peer, Phase, SocketCaller, now, protocol::*, unit::Service};
use crate::desktop::view::{self, Listing, OwnerLabel, Reply, Request};
use axum::{
    Extension,
    extract::ConnectInfo,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;
use std::time::Duration;
use tokio::io::{self, AsyncReadExt};
use tokio::time::timeout;
use uuid::Uuid;

type Channel = TokioIo<Upgraded>;

pub(super) async fn upgrade(
    _: SocketCaller,
    ConnectInfo(peer): ConnectInfo<Peer>,
    Extension(handle): Extension<Option<Handle>>,
    mut request: axum::extract::Request,
) -> Response {
    let Some(handle) = handle.filter(|_| peer.0) else {
        return StatusCode::FORBIDDEN.into_response();
    };
    let stream = match request.headers().get(header::UPGRADE).map(|v| v.as_bytes()) {
        Some(b"homebased-control") => false,
        Some(b"homebased-vnc") => true,
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    let upgraded = hyper::upgrade::on(&mut request);
    tokio::spawn(async move {
        let Ok(upgraded) = upgraded.await else { return };
        let mut channel = TokioIo::new(upgraded);
        if stream {
            let _ = handle.stream(&mut channel).await;
        } else {
            let mut session = Session {
                handle,
                owner: Uuid::now_v7(),
                attached: None,
            };
            if let Err(error) = session.serve(&mut channel).await {
                tracing::debug!(?error, "desktop control closed");
            }
            let _ = session.command(Operation::Lost).await;
        }
    });
    (
        StatusCode::SWITCHING_PROTOCOLS,
        [
            (header::CONNECTION, "Upgrade"),
            (
                header::UPGRADE,
                if stream {
                    "homebased-vnc"
                } else {
                    "homebased-control"
                },
            ),
        ],
    )
        .into_response()
}

struct Target {
    id: Uuid,
    project: String,
    owner: OwnerLabel,
    seconds_left: u64,
    service: Service,
}

impl Handle {
    async fn targets(&self) -> Vec<Target> {
        let state = self.state.lock().await;
        let time = now();
        state
            .registry
            .sessions
            .iter()
            .filter_map(|b| {
                let d = b.desktop.as_ref()?;
                let Phase::Ready(service) = &d.phase else {
                    return None;
                };
                if b.boot != state.boot || b.valid_until <= time || d.expires <= time {
                    return None;
                }
                let owner = match b.session {
                    super::protocol::Session::Manual(_) => OwnerLabel::Manual,
                };
                Some(Target {
                    id: d.id,
                    project: b.project.display().to_string(),
                    owner,
                    seconds_left: d.expires.abs_diff(time),
                    service: service.clone(),
                })
            })
            .collect()
    }

    async fn target(&self, id: Uuid) -> Result<Service> {
        self.targets()
            .await
            .into_iter()
            .find_map(|d| (d.id == id).then_some(d.service))
            .ok_or(Failure::Stale)
    }

    async fn stream(&self, channel: &mut Channel) -> Result<()> {
        let (ticket, service, mut server) = timeout(Duration::from_secs(10), async {
            let ticket: Ticket = view::read(channel, 1024).await?;
            let service = self.target(ticket.id).await?;
            let mut server = service.connect(ticket.id, Command::Stream(ticket)).await?;
            if server.read_u8().await? != 1 {
                return Err(Failure::Helper);
            }
            Ok((ticket, service, server))
        })
        .await
        .map_err(|_| Failure::Timeout)??;
        // either EOF revokes the grant, even if the other direction stays open
        let (mut from_ssh, mut to_ssh) = io::split(channel);
        let (mut from_server, mut to_server) = server.split();
        tokio::select! {
            _=io::copy(&mut from_ssh,&mut to_server)=>{}
            _=io::copy(&mut from_server,&mut to_ssh)=>{}
        }
        drop(server);
        service
            .send(ticket.id, Command::Disconnected(ticket))
            .await?;
        Ok(())
    }
}

struct Session {
    handle: Handle,
    owner: Uuid,
    attached: Option<(Uuid, Service)>,
}

impl Session {
    async fn command(&self, op: Operation) -> Result<Reply> {
        let (id, service) = self.attached.as_ref().ok_or(Failure::Stale)?;
        match service.send(*id, Command::Control(self.owner, op)).await? {
            Output::Done => Ok(Reply::Ok),
            Output::Stream { ticket } => Ok(Reply::Stream(ticket)),
            _ => Err(Failure::Helper),
        }
    }

    async fn request(&mut self, request: Request) -> Result<Reply> {
        match request {
            Request::List => {
                let mut rows = Vec::new();
                for Target {
                    id,
                    project,
                    owner,
                    seconds_left,
                    service,
                } in self.handle.targets().await
                {
                    let access = service.probe(id).await?;
                    rows.push(Listing {
                        id,
                        project,
                        owner,
                        seconds_left,
                        control: access.control,
                        automation: access.automation,
                        occupied: access.viewer.is_some(),
                    });
                }
                Ok(Reply::List(rows))
            }
            Request::Watch(id) if self.attached.is_none() => {
                self.attached = Some((id, self.handle.target(id).await?));
                let result = self.command(Operation::Watch).await;
                if result.is_err() {
                    self.attached = None;
                }
                result
            }
            Request::Watch(_) => Err(Failure::Busy),
            Request::Take => self.command(Operation::Take).await,
            Request::Release => self.command(Operation::Release).await,
            Request::Pulse => self.command(Operation::Pulse).await,
            Request::Detach => {
                let reply = self.command(Operation::Detach).await?;
                self.attached = None;
                Ok(reply)
            }
        }
    }

    async fn serve(&mut self, channel: &mut Channel) -> Result<()> {
        loop {
            let request = timeout(Duration::from_secs(12), view::read(channel, 1024))
                .await
                .map_err(|_| Failure::Timeout)??;
            let reply = match self.request(request).await {
                Ok(r) => r,
                Err(Failure::Automation) => Reply::Automation,
                Err(Failure::Busy) => Reply::Busy,
                Err(_) => Reply::Lost,
            };
            timeout(Duration::from_secs(5), view::write(channel, &reply))
                .await
                .map_err(|_| Failure::Timeout)??;
        }
    }
}

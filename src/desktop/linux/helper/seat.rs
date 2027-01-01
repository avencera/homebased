//! One control connection owns both handoff and the single-use stream grant

use super::*;
use std::os::fd::OwnedFd;
use std::process::Stdio;
use std::time::Duration;
use tokio::net::UnixStream;
use tokio::process::Child;
use tokio::time::{Instant, timeout};

const LEASE: Duration = Duration::from_secs(10);

pub(super) struct Viewer {
    owner: Uuid,
    ticket: Ticket,
    deadline: Instant,
    child: Option<Child>,
}

impl Viewer {
    fn new(owner: Uuid, id: Uuid) -> Result<Self> {
        Ok(Self {
            owner,
            ticket: Ticket {
                id,
                nonce: random()?,
            },
            deadline: Instant::now() + LEASE,
            child: None,
        })
    }

    async fn stop(&mut self) -> Result<()> {
        if let Some(mut child) = self.child.take() {
            // x11vnc can ignore EOF and TERM. Never grant input until this PID is reaped
            child.start_kill().map_err(|_| Failure::Helper)?;
            timeout(Duration::from_secs(2), child.wait())
                .await
                .map_err(|_| Failure::Timeout)??;
        }
        Ok(())
    }

    fn attach(&mut self, env: &Environment, socket: UnixStream, human: bool) -> Result<()> {
        let socket = socket.into_std()?;
        socket.set_nonblocking(false)?;
        let mut p = env.process("/usr/bin/x11vnc");
        p.args([
            "-norc",
            "-inetd",
            "-once",
            "-nopw",
            "-nosel",
            "-safer",
            "-nocmds",
            "-noultraext",
            "-rfbport",
            "0",
            "-no6",
        ]);
        if !human {
            p.arg("-viewonly");
        }
        p.stdin(Stdio::from(OwnedFd::from(socket.try_clone()?)))
            .stdout(Stdio::from(OwnedFd::from(socket)));
        self.child = Some(
            tokio::process::Command::from(p)
                .kill_on_drop(true)
                .spawn()
                .map_err(|_| Failure::Launch)?,
        );
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum Destination {
    Human,
    Agent,
}

pub(super) enum Seat {
    Agent(Option<Viewer>),
    Paused(Option<Viewer>),
    Draining { owner: Uuid, reply: UnixStream },
    Cancelled,
    Switching(Viewer, Destination),
    Human(Viewer),
}

impl Seat {
    // a reservation blocks competing viewers before a stream can renew idle time
    pub(super) fn occupied(&self) -> bool {
        !matches!(self, Self::Agent(None) | Self::Paused(None))
    }

    fn viewer(&mut self) -> Option<&mut Viewer> {
        match self {
            Self::Agent(v) | Self::Paused(v) => v.as_mut(),
            Self::Human(v) | Self::Switching(v, _) => Some(v),
            Self::Draining { .. } | Self::Cancelled => None,
        }
    }

    pub(super) fn access(&self, automation: bool) -> Access {
        let (control, viewer) = match self {
            Self::Agent(v) => (Control::Agent, v.as_ref()),
            Self::Paused(v) => (Control::Paused, v.as_ref()),
            Self::Cancelled => (Control::Paused, None),
            Self::Human(v) => (Control::Human, Some(v)),
            Self::Switching(..) | Self::Draining { .. } => (Control::Transferring, None),
        };
        Access {
            control,
            automation,
            viewer: viewer.and_then(|v| v.child.as_ref().map(|_| v.owner)),
        }
    }

    pub(super) async fn disconnect(&mut self, h: &mut Helper) -> Result<()> {
        if matches!(self, Self::Draining { .. } | Self::Cancelled) {
            // keep both sides blocked until the in-flight action has actually stopped
            *self = Self::Cancelled;
            return Ok(());
        }
        if let Some(viewer) = self.viewer() {
            viewer.stop().await?;
        }
        if matches!(self, Self::Agent(_)) {
            *self = Self::Agent(None);
        } else {
            *self = Self::Paused(None);
            h.screen.release()?;
        }
        Ok(())
    }

    pub(super) async fn check(&mut self, h: &mut Helper) -> Result<()> {
        if let Some(v) = self.viewer()
            && (Instant::now() >= v.deadline
                || v.child
                    .as_mut()
                    .is_some_and(|c| !matches!(c.try_wait(), Ok(None))))
        {
            self.disconnect(h).await?;
        }
        Ok(())
    }

    pub(super) async fn lost(&mut self, ticket: Ticket, h: &mut Helper) -> Result<()> {
        if self.viewer().is_some_and(|v| v.ticket == ticket) {
            self.disconnect(h).await?;
        }
        Ok(())
    }

    pub(super) async fn attach(
        &mut self,
        ticket: Ticket,
        mut socket: UnixStream,
        h: &mut Helper,
    ) -> Result<()> {
        let human = matches!(self, Self::Switching(_, Destination::Human));
        let Some(viewer) = self
            .viewer()
            .filter(|v| v.ticket == ticket && v.child.is_none())
        else {
            return Ok(());
        };
        if socket.write_u8(1).await.is_err() || viewer.attach(&h.env, socket, human).is_err() {
            return self.disconnect(h).await;
        }
        if human && let Self::Switching(v, _) = std::mem::replace(self, Self::Paused(None)) {
            *self = Self::Human(v);
        }
        Ok(())
    }

    pub(super) async fn control(
        &mut self,
        h: &mut Helper,
        owner: Uuid,
        op: Operation,
        reply: UnixStream,
        queue: &mut Queue,
    ) -> Result<()> {
        let response = match op {
            Operation::Watch if !self.occupied() => {
                let v = Viewer::new(owner, h.id)?;
                let ticket = v.ticket;
                *self = if matches!(self, Self::Agent(_)) {
                    Self::Agent(Some(v))
                } else {
                    Self::Paused(Some(v))
                };
                Ok(Output::Stream { ticket })
            }
            Operation::Lost if matches!(self, Self::Draining{owner:active,..} if *active==owner) => {
                self.disconnect(h).await?;
                Ok(Output::Done)
            }
            _ if !self.viewer().is_some_and(|v| v.owner == owner) => Err(Failure::Busy),
            Operation::Pulse if self.viewer().is_some_and(|v| v.child.is_some()) => {
                if let Some(v) = self.viewer() {
                    v.deadline = Instant::now() + LEASE;
                }
                // the operator confirms only after the replacement viewer connected
                if matches!(self, Self::Switching(_, Destination::Agent))
                    && let Self::Switching(v, _) = std::mem::replace(self, Self::Paused(None))
                {
                    *self = Self::Agent(Some(v));
                }
                Ok(Output::Done)
            }
            Operation::Lost => {
                self.disconnect(h).await?;
                Ok(Output::Done)
            }
            Operation::Detach if !matches!(self, Self::Switching(..)) => {
                let release = matches!(self, Self::Human(_));
                self.disconnect(h).await?;
                if release {
                    *self = Self::Agent(None);
                }
                Ok(Output::Done)
            }
            Operation::Take if h.automation() => Err(Failure::Automation),
            Operation::Take if matches!(self, Self::Agent(Some(_)) | Self::Paused(Some(_))) => {
                queue.cancel();
                self.disconnect(h).await?;
                *self = Self::Draining { owner, reply };
                return Ok(());
            }
            Operation::Release if matches!(self, Self::Human(_) | Self::Paused(Some(_))) => {
                self.disconnect(h).await?;
                self.switch(h, owner, Destination::Agent)
            }
            _ => Err(Failure::Busy),
        };
        queue.respond(reply, response);
        Ok(())
    }

    fn switch(&mut self, h: &Helper, owner: Uuid, to: Destination) -> Result<Output> {
        let v = Viewer::new(owner, h.id)?;
        let ticket = v.ticket;
        *self = Self::Switching(v, to);
        Ok(Output::Stream { ticket })
    }

    pub(super) fn drained(&mut self, h: &mut Helper, queue: &mut Queue) -> Result<()> {
        if matches!(self, Self::Cancelled) {
            h.screen.release()?;
            *self = Self::Paused(None);
        }
        if matches!(self, Self::Draining { .. })
            && let Self::Draining { owner, reply } = std::mem::replace(self, Self::Paused(None))
        {
            let result = h
                .screen
                .release()
                .and_then(|()| self.switch(h, owner, Destination::Human));
            queue.respond(reply, result);
        }
        Ok(())
    }
}

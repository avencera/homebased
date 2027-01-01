//! Framing shared by the Unix operator and Linux socket service

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use uuid::Uuid;

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Control {
    Agent,
    Transferring,
    Human,
    Paused,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Listing {
    pub id: Uuid,
    pub project: String,
    pub owner: OwnerLabel,
    #[serde(flatten)]
    pub availability: Availability,
    pub seconds_left: u64,
}

#[derive(Serialize, Deserialize, Clone, Copy)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(crate) enum Availability {
    Ready {
        control: Control,
        occupied: bool,
        automation: bool,
    },
    Unavailable,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum OwnerLabel {
    Task(Uuid),
    Codex {
        session: Uuid,
        thread: Option<String>,
    },
    Claude {
        session: Uuid,
        thread: Option<String>,
    },
    Manual,
}

#[derive(Serialize, Deserialize)]
pub(crate) enum Request {
    List,
    Watch(Uuid),
    Take,
    Release,
    Pulse,
    Detach,
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Ticket {
    pub id: Uuid,
    pub nonce: [u8; 32],
}

#[derive(Serialize, Deserialize)]
pub(crate) enum Reply {
    List(Vec<Listing>),
    Stream(Ticket),
    Ok,
    Busy,
    Automation,
    Lost,
}

pub(crate) async fn write(
    writer: &mut (impl AsyncWrite + Unpin),
    value: &impl Serialize,
) -> io::Result<()> {
    let data = serde_json::to_vec(value)?;
    let size = u32::try_from(data.len()).map_err(io::Error::other)?;
    writer.write_u32(size).await?;
    writer.write_all(&data).await?;
    writer.flush().await
}

pub(crate) async fn read<T: DeserializeOwned>(
    reader: &mut (impl AsyncRead + Unpin),
    limit: usize,
) -> io::Result<T> {
    let n = reader.read_u32().await? as usize;
    if n > limit {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut data = vec![0; n];
    reader.read_exact(&mut data).await?;
    Ok(serde_json::from_slice(&data)?)
}

impl OwnerLabel {
    pub(crate) fn columns(&self) -> (&'static str, String) {
        match self {
            Self::Manual => ("manual", "-".into()),
            Self::Task(id) => ("task", id.to_string()),
            Self::Codex { session, thread } => (
                "codex",
                thread.clone().unwrap_or_else(|| session.to_string()),
            ),
            Self::Claude { session, thread } => (
                "claude",
                thread.clone().unwrap_or_else(|| session.to_string()),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stream_grant_leaves_every_vnc_byte_untouched() {
        let id = Uuid::from_u128(7);
        let mut data = Vec::new();
        write(
            &mut data,
            &Ticket {
                id,
                nonce: [19; 32],
            },
        )
        .await
        .unwrap();
        data.extend_from_slice(b"RFB 003.008\n");
        let mut reader = data.as_slice();
        let ticket: Ticket = read(&mut reader, 1024).await.unwrap();
        assert_eq!(ticket.id, id);
        assert_eq!(ticket.nonce, [19; 32]);
        assert_eq!(reader, b"RFB 003.008\n");
        assert!(read::<Ticket>(&mut data.as_slice(), 10).await.is_err());
    }
}

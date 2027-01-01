//! Connect to one Unix display with explicit credentials, without reading shell settings

use std::os::unix::net::UnixStream;
use std::path::PathBuf;

use base64::{Engine, engine::general_purpose::STANDARD};
use uuid::Uuid;
use x11rb::{
    connection::Connection,
    protocol::xproto::{AtomEnum, ConnectionExt, ImageFormat},
    rust_connection::{DefaultStream, RustConnection},
};

use super::protocol::{Failure, Input, Output, Result, Window};
use crate::desktop::policy::{DEPTH, HEIGHT, WIDTH};

pub(super) const AUTH: &[u8] = b"MIT-MAGIC-COOKIE-1";

pub(super) fn socket(display: u16) -> PathBuf {
    PathBuf::from(format!("/tmp/.X11-unix/X{display}"))
}

pub(super) struct Screen {
    conn: RustConnection,
    root: u32,
    id: Uuid,
    frame: Option<(Uuid, Target)>,
}

#[derive(PartialEq, Eq)]
struct Target {
    active: Option<Window>,
    windows: Vec<Window>,
    rect: Option<(i16, i16, u16, u16)>,
}

impl Target {
    fn check(&self, window: Window, event: &Input) -> Result<()> {
        if self.active != Some(window) {
            return Err(Failure::Target);
        }
        if let Input::Click { x, y, .. } | Input::Scroll { x, y, .. } = event {
            if *x >= WIDTH || *y >= HEIGHT {
                return Err(Failure::Bounds);
            }
            let (left, top, w, h) = self.rect.ok_or(Failure::Target)?;
            let dx = i32::from(*x) - i32::from(left);
            let dy = i32::from(*y) - i32::from(top);
            if !(0..i32::from(w)).contains(&dx) || !(0..i32::from(h)).contains(&dy) {
                return Err(Failure::Target);
            }
        }
        Ok(())
    }
}

fn x<T, E>(r: std::result::Result<T, E>) -> Result<T> {
    r.map_err(|_| Failure::Frame)
}

impl Screen {
    pub(super) fn release(&mut self) -> Result<()> {
        use x11rb::protocol::{
            xproto::{BUTTON_RELEASE_EVENT, KEY_RELEASE_EVENT},
            xtest::ConnectionExt as _,
        };
        self.frame = None;
        let keys = x(x(self.conn.query_keymap())?.reply())?.keys;
        let buttons = x(x(self.conn.get_pointer_mapping())?.reply())?.map;
        let release = |kind, code| {
            x(x(self
                .conn
                .xtest_fake_input(kind, code, 0, self.root, 0, 0, 0))?
            .check())
        };
        for code in self.conn.setup().min_keycode..=self.conn.setup().max_keycode {
            if keys[usize::from(code / 8)] & (1 << (code % 8)) != 0 {
                release(KEY_RELEASE_EVENT, code)?;
            }
        }
        // the core pointer mask only covers the first five buttons
        for button in 1..=buttons.len() {
            release(
                BUTTON_RELEASE_EVENT,
                u8::try_from(button).map_err(|_| Failure::Input)?,
            )?;
        }
        Ok(())
    }

    pub(super) fn connect(id: Uuid, display: u16, cookie: &[u8]) -> Result<Option<Self>> {
        use std::io::ErrorKind;
        let stream = match UnixStream::connect(socket(display)) {
            Ok(stream) => stream,
            Err(e) if matches!(e.kind(), ErrorKind::ConnectionRefused | ErrorKind::NotFound) => {
                return Ok(None);
            }
            Err(_) => return Err(Failure::Display),
        };
        let (stream, _) = DefaultStream::from_unix_stream(stream).map_err(|_| Failure::Display)?;
        let conn = RustConnection::connect_to_stream_with_auth_info(
            stream,
            0,
            AUTH.to_vec(),
            cookie.to_vec(),
        )
        .map_err(|_| Failure::Cookie)?;
        let screen = conn.setup().roots.first().ok_or(Failure::Display)?;
        if (
            screen.width_in_pixels,
            screen.height_in_pixels,
            screen.root_depth,
        ) != (WIDTH, HEIGHT, DEPTH)
            || !x(x(conn.query_extension(b"XTEST"))?.reply())?.present
        {
            return Err(Failure::Display);
        }
        Ok(Some(Self {
            root: screen.root,
            conn,
            id,
            frame: None,
        }))
    }

    fn property(&self, name: &[u8]) -> Result<Vec<u32>> {
        let atom = x(x(self.conn.intern_atom(false, name))?.reply())?.atom;
        let property =
            x(x(self
                .conn
                .get_property(false, self.root, atom, AtomEnum::WINDOW, 0, 4096))?
            .reply())?;
        Ok(property
            .value32()
            .into_iter()
            .flatten()
            .filter(|id| *id != 0)
            .collect())
    }

    pub(super) fn managed(&self) -> bool {
        self.property(b"_NET_SUPPORTING_WM_CHECK")
            .is_ok_and(|v| !v.is_empty())
    }

    fn handles(&self) -> Result<(Option<Window>, Vec<Window>)> {
        let window = |xid| Window {
            desktop: self.id,
            xid,
        };
        let windows: Vec<_> = self
            .property(b"_NET_CLIENT_LIST_STACKING")?
            .into_iter()
            .map(window)
            .collect();
        let active = self
            .property(b"_NET_ACTIVE_WINDOW")?
            .first()
            .copied()
            .map(window);
        // Openbox can leave the last active XID behind after its client has closed
        Ok((active.filter(|handle| windows.contains(handle)), windows))
    }

    fn target(&self) -> Result<Target> {
        let (active, windows) = self.handles()?;
        let rect = if let Some(w) = active {
            let g = x(x(self.conn.get_geometry(w.xid))?.reply())?;
            let p = x(x(self.conn.translate_coordinates(w.xid, self.root, 0, 0))?.reply())?;
            Some((p.dst_x, p.dst_y, g.width, g.height))
        } else {
            None
        };
        Ok(Target {
            active,
            windows,
            rect,
        })
    }

    pub(super) fn windows(&self) -> Result<Output> {
        // a closing application may already have destroyed the window while the WM updates its list
        let (active, windows) = self.handles()?;
        Ok(Output::Windows { active, windows })
    }

    pub(super) fn focus(&mut self, window: Window) -> Result<()> {
        self.frame = None;
        if self.target()?.windows.contains(&window) {
            Ok(())
        } else {
            Err(Failure::Target)
        }
    }

    pub(super) fn input(&mut self, id: Uuid, window: Window, event: &Input) -> Result<()> {
        let (_, saved) = self
            .frame
            .take_if(|(frame, _)| *frame == id)
            .ok_or(Failure::Stale)?;
        let current = self.target()?;
        if current != saved {
            return Err(Failure::Target);
        }
        current.check(window, event)
    }

    pub(super) fn pixels(&self) -> Result<Vec<u8>> {
        let image = x(x(self.conn.get_image(
            ImageFormat::Z_PIXMAP,
            self.root,
            0,
            0,
            WIDTH,
            HEIGHT,
            u32::MAX,
        ))?
        .reply())?;
        if image.depth != DEPTH || image.data.len() != usize::from(WIDTH) * usize::from(HEIGHT) * 4
        {
            return Err(Failure::Frame);
        }
        Ok(image.data)
    }

    pub(super) fn capture(&mut self) -> Result<Output> {
        self.frame = None;
        let target = self.target()?;
        let pixels = self.pixels()?;
        if self.target()? != target {
            return Err(Failure::Target);
        }
        let mut rgb = Vec::with_capacity(pixels.len() / 4 * 3);
        for p in pixels.as_chunks::<4>().0 {
            rgb.extend_from_slice(&[p[2], p[1], p[0]]);
        }
        let mut bytes = Vec::new();
        let mut encoder = png::Encoder::new(&mut bytes, WIDTH.into(), HEIGHT.into());
        encoder.set_color(png::ColorType::Rgb);
        encoder.set_compression(png::Compression::Fastest);
        x(x(encoder.write_header())?.write_image_data(&rgb))?;
        let frame = Uuid::now_v7();
        let active = target.active;
        self.frame = Some((frame, target));
        Ok(Output::Frame {
            frame,
            width: WIDTH,
            height: HEIGHT,
            active,
            png: STANDARD.encode(bytes),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::desktop::linux::protocol::Button;

    #[test]
    fn same_window_number_on_another_desktop_is_not_the_active_target() {
        let window = Window {
            desktop: Uuid::now_v7(),
            xid: 123,
        };
        let other = Window {
            desktop: Uuid::now_v7(),
            ..window
        };
        let target = Target {
            active: Some(window),
            windows: vec![window],
            rect: Some((0, 0, WIDTH, HEIGHT)),
        };
        let click = |x| Input::Click {
            x,
            y: 100,
            button: Button::Left,
        };
        assert_eq!(target.check(window, &click(1599)), Ok(()));
        assert_eq!(target.check(window, &click(1600)), Err(Failure::Bounds));
        assert_eq!(target.check(other, &click(1599)), Err(Failure::Target));
    }
}

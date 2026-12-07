//! Opaque URL-safe path tokens signed with a per-daemon HMAC-SHA256 key.
//! Encodes raw path bytes so non-UTF-8 names navigate while refusing forged tokens

use std::ffi::OsStr;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::AppError;

const TOKEN_DOMAIN: &[u8] = b"homebased-path-token-v1:";

/// Daemon-scoped HMAC-SHA256 key used to authenticate [`PathToken`] values
#[derive(Clone)]
pub struct TokenKey([u8; 32]);

impl TokenKey {
    /// Generate a fresh random 256-bit key
    #[must_use]
    pub fn generate() -> Self {
        Self(iroh::SecretKey::generate().to_bytes())
    }

    /// Encode and sign an absolute path with this key
    #[must_use]
    pub fn encode_path(&self, path: &Path) -> PathToken {
        let payload = URL_SAFE_NO_PAD.encode(path.as_os_str().as_bytes());
        let mac = hmac_sha256(&self.0, TOKEN_DOMAIN, payload.as_bytes());
        let tag = URL_SAFE_NO_PAD.encode(mac);
        PathToken(format!("{tag}.{payload}"))
    }

    /// Verify the HMAC-SHA256 tag in constant time, then decode the path bytes
    pub fn decode_path(&self, token: &PathToken) -> Result<PathBuf, AppError> {
        let Some((tag_b64, payload_b64)) = token.as_str().split_once('.') else {
            return Err(AppError::Usage {
                message: "invalid path token".into(),
            });
        };
        if payload_b64.is_empty() || payload_b64.contains('.') {
            return Err(AppError::Usage {
                message: "invalid path token".into(),
            });
        }
        let tag_bytes =
            URL_SAFE_NO_PAD
                .decode(tag_b64.as_bytes())
                .map_err(|_| AppError::Usage {
                    message: "invalid path token".into(),
                })?;
        let tag: [u8; 32] = tag_bytes.try_into().map_err(|_| AppError::Usage {
            message: "invalid path token".into(),
        })?;
        let expected = hmac_sha256(&self.0, TOKEN_DOMAIN, payload_b64.as_bytes());
        // verify the MAC in constant time before decoding the path payload
        if !ct_eq(&tag, &expected) {
            return Err(AppError::Usage {
                message: "invalid path token".into(),
            });
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(payload_b64.as_bytes())
            .map_err(|_| AppError::Usage {
                message: "invalid path token".into(),
            })?;
        if bytes.is_empty() || bytes[0] != b'/' {
            return Err(AppError::Usage {
                message: "path token must decode to an absolute path".into(),
            });
        }
        Ok(PathBuf::from(std::ffi::OsString::from_vec(bytes)))
    }
}

fn process_key() -> &'static TokenKey {
    static KEY: OnceLock<TokenKey> = OnceLock::new();
    KEY.get_or_init(TokenKey::generate)
}

/// RFC 2104 HMAC-SHA256 over `domain || message`
fn hmac_sha256(key: &[u8], domain: &[u8], message: &[u8]) -> [u8; 32] {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0_u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let hashed = Sha256::digest(key);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36_u8; BLOCK_SIZE];
    let mut opad = [0x5c_u8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(domain);
    inner.update(message);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let mut out = [0_u8; 32];
    out.copy_from_slice(&outer.finalize());
    out
}

/// Constant-time comparison for 32-byte MAC tags
fn ct_eq(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let mut diff = 0_u8;
    for (a, b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }
    std::hint::black_box(diff) == 0
}

/// Opaque signed token for a filesystem path: `<b64url(mac)>.<b64url(path)>`
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PathToken(String);

impl PathToken {
    /// Wrap an already-encoded token string from a route parameter
    #[must_use]
    pub fn from_encoded(raw: String) -> Self {
        Self(raw)
    }

    /// Borrow the token string
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for PathToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Encode and sign an absolute path with the daemon's ephemeral token key
#[must_use]
pub fn encode_path(path: &Path) -> PathToken {
    process_key().encode_path(path)
}

/// Verify and decode a token back to a path. Does not check that the path exists
pub fn decode_path(token: &PathToken) -> Result<PathBuf, AppError> {
    process_key().decode_path(token)
}

/// Lossy UTF-8 display form of a path
#[must_use]
pub fn path_display(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// Lossy UTF-8 display form of a file name component
#[must_use]
pub fn name_display(name: &OsStr) -> String {
    name.to_string_lossy().into_owned()
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    use std::path::{Path, PathBuf};

    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;

    use super::{PathToken, TokenKey, decode_path, encode_path, hmac_sha256, path_display};
    use crate::error::AppError;

    #[test]
    fn hmac_sha256_matches_rfc_4231_test_vector_2() {
        let mac = hmac_sha256(b"Jefe", b"", b"what do ya want for nothing?");
        let hex: String = mac.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(
            hex,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn round_trips_utf8_and_non_utf8() {
        let utf8 = Path::new("/tmp/hello world");
        let token = encode_path(utf8);
        assert_eq!(decode_path(&token).unwrap(), utf8);

        let raw = OsString::from_vec(b"/tmp/bad\xffname".to_vec());
        let path = PathBuf::from(raw);
        let token = encode_path(&path);
        assert_eq!(decode_path(&token).unwrap(), path);
        assert_eq!(path_display(&path), "/tmp/bad\u{FFFD}name");
    }

    #[test]
    fn rejects_unsigned_forged_and_cross_key_tokens() {
        let key_a = TokenKey([0x11; 32]);
        let key_b = TokenKey([0x22; 32]);
        let path = Path::new("/etc/passwd");

        // legacy plain base64 without MAC is rejected
        let unsigned = PathToken(URL_SAFE_NO_PAD.encode(b"/etc/passwd"));
        assert!(matches!(
            key_a.decode_path(&unsigned),
            Err(AppError::Usage { .. })
        ));

        // valid token signed by key_a works with key_a and fails with key_b
        let signed = key_a.encode_path(path);
        assert_eq!(key_a.decode_path(&signed).unwrap(), path);
        assert!(matches!(
            key_b.decode_path(&signed),
            Err(AppError::Usage { .. })
        ));

        // tampering with either the MAC or the encoded payload is rejected
        let (tag, payload) = signed.as_str().split_once('.').unwrap();
        let mut bad_tag_bytes = URL_SAFE_NO_PAD.decode(tag).unwrap();
        bad_tag_bytes[0] ^= 0x01;
        let bad_tag = PathToken(format!(
            "{}.{payload}",
            URL_SAFE_NO_PAD.encode(bad_tag_bytes)
        ));
        assert!(matches!(
            key_a.decode_path(&bad_tag),
            Err(AppError::Usage { .. })
        ));

        let swapped_payload = PathToken(format!("{tag}.{}", URL_SAFE_NO_PAD.encode(b"/etc/hosts")));
        assert!(matches!(
            key_a.decode_path(&swapped_payload),
            Err(AppError::Usage { .. })
        ));
    }

    #[test]
    fn rejects_relative_decoded_bytes_even_when_signed() {
        let key = TokenKey([0x33; 32]);
        let token = key.encode_path(Path::new("relative"));
        assert!(matches!(
            key.decode_path(&token),
            Err(AppError::Usage { .. })
        ));
    }
}

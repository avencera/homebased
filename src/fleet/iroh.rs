//! Fleet over iroh: the transport's addresses, relays, and protocol name
//!
//! A daemon with `[fleet.iroh]` runs one iroh endpoint whose key, kept in its
//! state directory, is its identity on the link. Peers are authorized by
//! endpoint id, and each Fleet call is one HTTP/1 exchange on its own QUIC
//! stream, so the Fleet API is the same as over plain HTTP; see
//! `daemon::fleet_link`. Fleet machines opt in per peer with an `iroh`
//! transport in `[[fleet.machines]]`; pools' temporary machines always use it
//!
//! With `relays = "n0"`, a `[fleet.iroh.private_relay]` adds one relay that
//! admits only bearers of its token; see [`LinkRelays`]

use std::fmt;
use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use iroh::defaults::DEFAULT_RELAY_QUIC_PORT;
use iroh::{EndpointAddr, EndpointId, RelayConfig, RelayMap, RelayUrl, TransportAddr};
pub use iroh_relay::QadHost;
use iroh_relay::RelayQuicConfig;
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// ALPN of the Fleet link, bumped when the protocol changes incompatibly
pub const FLEET_ALPN: &[u8] = b"homebased/fleet/1";

/// Default UDP port of an endpoint on IPv4, fixed so the direct addresses a
/// peer holds still hold after a restart
pub const DEFAULT_PORT: u16 = 7679;

/// Host whose QUIC address discovery a private relay borrows: n0's
/// North America east relay, which answers QAD from any client
const QAD_HOST: &str = iroh::defaults::prod::NA_EAST_RELAY_HOSTNAME;

/// [`QAD_HOST`], parsed
pub fn n0_qad_host() -> Result<QadHost, String> {
    QAD_HOST
        .parse()
        .map_err(|error| format!("QAD host {QAD_HOST}: {error}"))
}

/// Relay servers both ends of the link use to find a path to each other
///
/// A relay carries traffic only until a direct path works, and whenever none
/// does. n0's public relays are rate-limited and meant for light use;
/// `Custom` names self-hosted `iroh-relay` servers
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Relays {
    /// n0's public relays, with n0's DNS so an endpoint is found by id alone
    #[default]
    N0,
    /// These relays only, and no lookup service
    Custom(Vec<RelayUrl>),
    /// No relay: direct addresses only, for one network or tests
    Disabled,
}

impl Relays {
    /// TOML value for a config file, the same form [`Relays`] parses
    #[must_use]
    pub fn to_toml(&self) -> String {
        match self {
            Self::N0 => "\"n0\"".into(),
            Self::Disabled => "\"disabled\"".into(),
            Self::Custom(urls) => {
                let urls: Vec<String> = urls.iter().map(|url| format!("\"{url}\"")).collect();
                format!("[{}]", urls.join(", "))
            }
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
enum RawRelays {
    Named(String),
    Urls(Vec<String>),
}

impl<'de> Deserialize<'de> for Relays {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let parsed = match RawRelays::deserialize(deserializer)? {
            RawRelays::Named(name) if name == "n0" => Ok(Self::N0),
            RawRelays::Named(name) if name == "disabled" => Ok(Self::Disabled),
            RawRelays::Named(name) => Err(format!(
                "relays must be \"n0\", \"disabled\", or a list of relay URLs, got {name:?}"
            )),
            RawRelays::Urls(urls) if urls.is_empty() => {
                Err("relays must name at least one relay URL".into())
            }
            RawRelays::Urls(urls) => urls
                .iter()
                .map(|url| {
                    RelayUrl::from_str(url).map_err(|error| format!("relay URL {url:?}: {error}"))
                })
                .collect::<Result<Vec<_>, _>>()
                .map(Self::Custom),
        };
        parsed.map_err(serde::de::Error::custom)
    }
}

impl Serialize for Relays {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::N0 => RawRelays::Named("n0".into()),
            Self::Disabled => RawRelays::Named("disabled".into()),
            Self::Custom(urls) => RawRelays::Urls(urls.iter().map(ToString::to_string).collect()),
        }
        .serialize(serializer)
    }
}

impl fmt::Display for Relays {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::N0 => f.write_str("n0"),
            Self::Disabled => f.write_str("disabled"),
            Self::Custom(urls) => {
                let urls: Vec<String> = urls.iter().map(ToString::to_string).collect();
                f.write_str(&urls.join(", "))
            }
        }
    }
}

/// Bearer token a private relay admits, read from a file at daemon start
///
/// It has no `Display` or `Serialize`, and its `Debug` hides it, so it can
/// reach a log, status, or error only through [`RelayToken::expose`]
#[derive(Clone, PartialEq, Eq)]
pub struct RelayToken(String);

impl RelayToken {
    /// Largest token file read, far above any real token
    const MAX_FILE_LEN: u64 = 4096;

    /// The token in `text`: one run of visible ASCII, since it travels in an
    /// HTTP header, with surrounding whitespace dropped. Errors never quote it
    pub fn parse(text: &str) -> Result<Self, String> {
        let token = text.trim();
        if token.is_empty() {
            return Err("the relay token is empty".into());
        }
        if !token.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err("the relay token must be one line of visible ASCII".into());
        }
        Ok(Self(token.to_owned()))
    }

    /// The token in the file at `path`
    pub fn read(path: &Path) -> Result<Self, String> {
        let mut text = String::new();
        std::fs::File::open(path)
            .and_then(|file| file.take(Self::MAX_FILE_LEN + 1).read_to_string(&mut text))
            .map_err(|error| format!("relay token file {}: {error}", path.display()))?;
        if text.len() as u64 > Self::MAX_FILE_LEN {
            return Err(format!(
                "relay token file {} is over {} bytes",
                path.display(),
                Self::MAX_FILE_LEN
            ));
        }
        Self::parse(&text).map_err(|error| format!("{}: {error}", path.display()))
    }

    /// The token text, for the relay's `Authorization` header and the file a
    /// pool machine reads it from
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for RelayToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RelayToken(..)")
    }
}

/// A relay that admits only bearers of its token, used beside n0's relays
///
/// It serves no QUIC address discovery (QAD) itself, so its map entry borrows
/// another host's: the endpoint learns its public address from that host, and
/// the latency it measures there keeps the private relay the home relay
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateRelay {
    url: RelayUrl,
    token: RelayToken,
    qad_host: QadHost,
}

impl PrivateRelay {
    /// The relay at `url`, dialed with `token`, borrowing `qad_host`'s QAD
    #[must_use]
    pub fn new(url: RelayUrl, token: RelayToken, qad_host: QadHost) -> Self {
        Self {
            url,
            token,
            qad_host,
        }
    }

    /// The host its QAD runs against, which is not secret
    #[must_use]
    pub fn qad_host(&self) -> &QadHost {
        &self.qad_host
    }

    /// Its URL, which is not secret
    #[must_use]
    pub fn url(&self) -> &RelayUrl {
        &self.url
    }

    /// Its token
    #[must_use]
    pub fn token(&self) -> &RelayToken {
        &self.token
    }

    /// Its relay map entry, which runs QAD against its QAD host. iroh's
    /// `Debug` of the entry shows the token, so it goes straight to the
    /// endpoint
    fn relay_config(&self) -> RelayConfig {
        let quic = RelayQuicConfig::new(DEFAULT_RELAY_QUIC_PORT).with_host(self.qad_host.clone());
        RelayConfig::new(self.url.clone(), Some(quic)).with_auth_token(self.token.expose())
    }

    /// n0's production relays with QAD off, for dialing peers homed there,
    /// and this one, the only entry that runs QAD: the relay map of an
    /// endpoint that keeps n0's relays and lookup
    ///
    /// iroh's incremental reports measure only relays that run QAD and keep
    /// the home among them, so this relay stays home while it answers its
    /// `/ping`, and an n0 relay takes over when it stops. n0's entries keep
    /// QAD off so that the QAD host's own entry does not tie with this one.
    /// iroh's `Debug` of the map shows the token, so it goes straight to the
    /// endpoint
    #[must_use]
    pub(crate) fn relay_map(&self) -> RelayMap {
        let map: RelayMap = iroh::defaults::prod::default_relay_map()
            .urls::<Vec<RelayUrl>>()
            .into_iter()
            .map(|url| RelayConfig::new(url, None))
            .collect();
        map.insert(self.url.clone(), self.relay_config().into());
        map
    }

    /// n0's production relays with their own QAD, the relays an endpoint
    /// that dropped this one goes back to: without this relay's borrowed
    /// QAD, n0's must run it or the endpoint stops learning its public
    /// address
    #[must_use]
    pub(crate) fn fallback_relays() -> Vec<Arc<RelayConfig>> {
        iroh::defaults::prod::default_relay_map().relays()
    }

    /// `text` with every copy of the token replaced, for error text that
    /// came from code this crate does not control
    #[must_use]
    pub fn redact(&self, text: &str) -> String {
        text.replace(self.token.expose(), "<redacted>")
    }
}

/// `[fleet.iroh.private_relay]`: a private relay and the file holding its
/// token, which the daemon reads when it starts
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "RawPrivateRelaySource")]
pub struct PrivateRelaySource {
    /// The relay's URL
    pub url: RelayUrl,
    /// Absolute path of an owner-only file holding the token
    pub token_file: PathBuf,
}

/// `[fleet.iroh.private_relay]` as written, which may still hold the `qad`
/// and `pool_qad` keys of releases that chose QAD per machine
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPrivateRelaySource {
    url: RelayUrl,
    token_file: PathBuf,
    // ignored rather than refused, so a machine updated before its config
    // was edited still starts; every machine now uses the same relay map
    #[serde(default, rename = "qad")]
    _qad: Option<serde::de::IgnoredAny>,
    #[serde(default, rename = "pool_qad")]
    _pool_qad: Option<serde::de::IgnoredAny>,
}

impl From<RawPrivateRelaySource> for PrivateRelaySource {
    fn from(raw: RawPrivateRelaySource) -> Self {
        Self {
            url: raw.url,
            token_file: raw.token_file,
        }
    }
}

impl PrivateRelaySource {
    /// Check that the URL keeps the token off the wire in cleartext and
    /// names no n0 relay, which the private relay would replace in the map:
    /// `https`, or `http` to a loopback relay for tests
    pub fn check_url(&self) -> Result<(), String> {
        let loopback = self.url.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
        if self.url.scheme() != "https" && !(self.url.scheme() == "http" && loopback) {
            return Err(format!(
                "{} must be https, so the token never travels in cleartext",
                self.url
            ));
        }
        // every machine must name the relay the same way: iroh finds the
        // token by the exact URL a peer advertises
        if self.url.host_str().is_some_and(|host| host.ends_with('.')) {
            return Err(format!(
                "{} must name its host without a trailing dot",
                self.url
            ));
        }
        // hosts compare without case or a trailing dot, which name the same relay
        let host = |url: &RelayUrl| {
            url.host_str()
                .map(|host| host.trim_end_matches('.').to_ascii_lowercase())
        };
        let n0 = iroh::defaults::prod::default_relay_map();
        if n0
            .urls::<Vec<RelayUrl>>()
            .iter()
            .any(|n0_url| host(n0_url) == host(&self.url))
        {
            return Err(format!("{} is one of n0's relays", self.url));
        }
        Ok(())
    }

    /// Read the token, warning when others may read its file
    pub fn load(&self) -> Result<PrivateRelay, String> {
        use std::os::unix::fs::PermissionsExt;
        let token = RelayToken::read(&self.token_file)?;
        if let Ok(metadata) = std::fs::metadata(&self.token_file)
            && metadata.permissions().mode() & 0o077 != 0
        {
            tracing::warn!(
                path = %self.token_file.display(),
                "relay token file is readable by other users; chmod 600 it"
            );
        }
        Ok(PrivateRelay::new(self.url.clone(), token, n0_qad_host()?))
    }
}

/// The relays one endpoint uses: the `relays` setting, and the private relay
/// that only `relays = "n0"` may add
///
/// `P` is how the private relay is known: its [`PrivateRelaySource`] in
/// config, and the [`PrivateRelay`] with its token once the daemon read it.
/// With no private relay this is exactly [`Relays`]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkRelays<P> {
    /// n0's relays and lookup, plus the private relay when there is one
    N0(Option<P>),
    /// These relays only, and no lookup service
    Custom(Vec<RelayUrl>),
    /// No relay
    Disabled,
}

impl<P> LinkRelays<P> {
    /// Combine the `relays` setting with an optional private relay
    pub fn new(relays: Relays, private: Option<P>) -> Result<Self, String> {
        match (relays, private) {
            (Relays::N0, private) => Ok(Self::N0(private)),
            (relays, Some(_)) => Err(format!(
                "fleet.iroh.private_relay needs relays = \"n0\", got relays = {relays}"
            )),
            (Relays::Custom(urls), None) => Ok(Self::Custom(urls)),
            (Relays::Disabled, None) => Ok(Self::Disabled),
        }
    }

    /// The `relays` setting, which holds no secret
    #[must_use]
    pub fn setting(&self) -> Relays {
        match self {
            Self::N0(_) => Relays::N0,
            Self::Custom(urls) => Relays::Custom(urls.clone()),
            Self::Disabled => Relays::Disabled,
        }
    }

    /// The private relay, when there is one
    #[must_use]
    pub fn private(&self) -> Option<&P> {
        match self {
            Self::N0(private) => private.as_ref(),
            Self::Custom(_) | Self::Disabled => None,
        }
    }

    /// The same relays, with the private relay known another way
    #[must_use]
    pub fn map_private<Q>(&self, map: impl FnOnce(&P) -> Q) -> LinkRelays<Q> {
        match self {
            Self::N0(private) => LinkRelays::N0(private.as_ref().map(map)),
            Self::Custom(urls) => LinkRelays::Custom(urls.clone()),
            Self::Disabled => LinkRelays::Disabled,
        }
    }

    /// The same relays, with the private relay known another way that may
    /// fail to load
    pub fn try_map_private<Q, E>(
        &self,
        map: impl FnOnce(&P) -> Result<Q, E>,
    ) -> Result<LinkRelays<Q>, E> {
        Ok(match self {
            Self::N0(private) => LinkRelays::N0(private.as_ref().map(map).transpose()?),
            Self::Custom(urls) => LinkRelays::Custom(urls.clone()),
            Self::Disabled => LinkRelays::Disabled,
        })
    }
}

// config files and `config validate` show the setting and the token's path
impl<P: Serialize> Serialize for LinkRelays<P> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let private = self.private();
        let mut map = serializer.serialize_map(Some(1 + usize::from(private.is_some())))?;
        map.serialize_entry("relays", &self.setting())?;
        if let Some(private) = private {
            map.serialize_entry("private_relay", private)?;
        }
        map.end()
    }
}

/// Where to dial a daemon on the link: its endpoint id, and the relay and
/// direct addresses it had when the address was written down
///
/// None of it is secret. With n0's relays, the id alone is enough once the
/// addresses are stale
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LinkAddr {
    /// The daemon's endpoint id, its public key
    pub id: EndpointId,
    /// Its home relay
    pub relay: Option<RelayUrl>,
    /// Its direct UDP addresses
    pub addrs: Vec<SocketAddr>,
}

impl LinkAddr {
    /// The parts of an endpoint's current address that a dialer can use
    #[must_use]
    pub fn of(addr: &EndpointAddr) -> Self {
        Self {
            id: addr.id,
            relay: addr.relay_urls().next().cloned(),
            addrs: addr.ip_addrs().copied().collect(),
        }
    }

    /// The address to dial
    #[must_use]
    pub fn endpoint_addr(&self) -> EndpointAddr {
        let relay = self.relay.iter().cloned().map(TransportAddr::Relay);
        let direct = self.addrs.iter().copied().map(TransportAddr::Ip);
        EndpointAddr::from_parts(self.id, relay.chain(direct))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Deserialize, Serialize)]
    struct Holder {
        relays: Relays,
    }

    fn parse(text: &str) -> Result<Relays, toml::de::Error> {
        toml::from_str::<Holder>(&format!("relays = {text}")).map(|holder| holder.relays)
    }

    #[test]
    fn a_private_relay_borrows_qad_beside_n0s_relays_and_never_shows_its_token() {
        let secret = "s3cret-relay-token";
        let url: RelayUrl = "https://relay.example.net".parse().unwrap();
        let private = PrivateRelay::new(
            url.clone(),
            RelayToken::parse(secret).unwrap(),
            n0_qad_host().unwrap(),
        );
        let n0 = iroh::defaults::prod::default_relay_map();
        let map = private.relay_map();
        assert_eq!(map.len(), n0.len() + 1);
        // stock iroh runs QAD only against the first 5 relays in URL order,
        // so with more the private relay could sort out of reach
        assert!(map.len() <= 5, "{} relays", map.len());

        // the private relay is the only entry with QAD, and borrows n0 east's
        let entry = map.get(&url).unwrap();
        assert_eq!(entry.auth_token.as_deref(), Some(secret));
        assert!(entry.borrows_qad());
        let quic = entry.quic.as_ref().unwrap();
        assert_eq!(quic.port, 7842);
        assert_eq!(
            entry.qad_host().unwrap().to_string(),
            "use1-1.relay.n0.iroh.link."
        );
        let use1: RelayUrl = "https://use1-1.relay.n0.iroh.link./".parse().unwrap();
        assert!(n0.contains(&use1), "{use1} is no longer one of n0's relays");
        for n0_url in n0.urls::<Vec<RelayUrl>>() {
            let entry = map.get(&n0_url).unwrap();
            assert_eq!(entry.quic, None, "{n0_url}");
            assert_eq!(entry.auth_token, None, "{n0_url}");
        }

        // once the private relay is dropped, n0's relays run QAD again
        let fallback = PrivateRelay::fallback_relays();
        assert_eq!(fallback.len(), n0.len());
        for entry in &fallback {
            assert!(map.contains(&entry.url), "{}", entry.url);
            assert!(entry.quic.is_some(), "{}", entry.url);
            assert!(!entry.borrows_qad(), "{}", entry.url);
            assert_eq!(entry.auth_token, None, "{}", entry.url);
        }

        let relays = LinkRelays::N0(Some(private.clone()));
        for shown in [
            format!("{private:?}"),
            format!("{relays:?}"),
            format!("{:?}", private.token()),
            relays.setting().to_string(),
            relays.setting().to_toml(),
        ] {
            assert!(!shown.contains(secret), "{shown}");
        }
        assert_eq!(relays.setting(), Relays::N0);
        assert_eq!(
            private.redact(&format!("dial failed: Bearer {secret} refused")),
            "dial failed: Bearer <redacted> refused"
        );
    }

    #[test]
    fn relay_tokens_are_one_line_of_visible_ascii_and_errors_never_quote_them() {
        assert_eq!(RelayToken::parse("  abc123\n").unwrap().expose(), "abc123");
        assert!(RelayToken::parse(" \n").unwrap_err().contains("empty"));
        for bad in ["two words", "line\nbreak", "caf\u{e9}"] {
            let err = RelayToken::parse(bad).unwrap_err();
            assert!(err.contains("visible ASCII"), "{err}");
            assert!(!err.contains(bad), "{err}");
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay-token");
        std::fs::write(&path, "tok3n with-space\n").unwrap();
        let err = RelayToken::read(&path).unwrap_err();
        assert!(err.contains("visible ASCII"), "{err}");
        assert!(!err.contains("tok3n"), "{err}");
        std::fs::write(&path, "x".repeat(5000)).unwrap();
        assert!(
            RelayToken::read(&path)
                .unwrap_err()
                .contains("over 4096 bytes")
        );
        let missing = dir.path().join("missing");
        let err = RelayToken::read(&missing).unwrap_err();
        assert!(err.contains("missing"), "{err}");
        std::fs::write(&path, "tok3n\n").unwrap();
        assert_eq!(RelayToken::read(&path).unwrap().expose(), "tok3n");
    }

    #[test]
    fn a_private_relay_needs_relays_n0() {
        let source = PrivateRelaySource {
            url: "https://relay.example.net".parse().unwrap(),
            token_file: "/etc/homebased/relay-token".into(),
        };
        assert_eq!(
            LinkRelays::new(Relays::N0, Some(source.clone())).unwrap(),
            LinkRelays::N0(Some(source.clone()))
        );
        assert_eq!(
            LinkRelays::<PrivateRelaySource>::new(Relays::N0, None).unwrap(),
            LinkRelays::N0(None)
        );
        assert!(LinkRelays::new(Relays::Disabled, Some(source.clone())).is_err());
        let custom = Relays::Custom(vec!["https://relay.example.com".parse().unwrap()]);
        assert!(LinkRelays::new(custom, Some(source)).is_err());
    }

    #[test]
    fn relays_parse_the_form_boot_data_writes() {
        let custom = Relays::Custom(vec!["https://relay.example.com".parse().unwrap()]);
        for relays in [Relays::N0, Relays::Disabled, custom] {
            assert_eq!(parse(&relays.to_toml()).unwrap(), relays);
        }
        assert!(parse("\"tailnet\"").is_err());
        assert!(parse("[]").is_err());
        assert!(parse("[\"not a url\"]").is_err());
    }
}

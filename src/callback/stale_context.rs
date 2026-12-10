//! Whether a Claude session or Codex thread should compact before a callback
//! wakes it
//!
//! Claude Code caches the conversation prefix for one hour. A callback that
//! arrives later pays to read the whole context again, and every later request
//! carries it too. Interactive Claude Code compacts a long idle session before
//! the cache lapses, but Agent SDK hosts such as T3 Code do not, so homebased
//! asks T3 to compact an idle thread that will likely run again at 55 idle
//! minutes, while the cache is warm. A callback that arrives after the cache
//! lapsed compacts first: the compaction's cold write costs less than the
//! callback's turn would pay, and every later request then reads the small
//! summary instead of the whole context
//!
//! The session transcript (`~/.claude/projects/<cwd key>/<id>.jsonl`) is the
//! source: each assistant line carries the API `usage` of its request, and a
//! `compact_boundary` system line carries the size of the conversation after a
//! compaction, which the next request then reports in full
//!
//! A Codex thread that T3 Code runs follows the same rules from its rollout,
//! see [`codex`]. OpenAI publishes no fixed lifetime for its prompt cache, but
//! on this path it behaves like Claude's: on the Codex rollouts of one machine,
//! the first request after an idle gap read its context from the cache up to 50
//! idle minutes, mostly up to 75, and mostly not after that. OpenAI charges no
//! cache write premium, so a cold compaction costs about the cold read the
//! callback's turn would pay anyway, plus the summary, and every later request
//! then reads the summary instead of the whole context

mod codex;

pub(crate) use codex::CodexRollouts;
#[cfg(test)]
pub(crate) use codex::test_support as codex_rollout;

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

use chrono::{DateTime, TimeDelta, Utc};
use serde::Deserialize;

use super::session_files::{Missing, Reading, claude_transcript, read_cached};
use crate::domain::ThreadId;
use crate::t3::{NextSession, ProviderThread, T3Env, TurnStart, next_session};

/// Idle time after which the one-hour prompt cache has lapsed
const CACHE_LIFETIME: TimeDelta = TimeDelta::hours(1);

/// Idle time after which an idle compaction runs while the cache is still warm
///
/// The compaction request reads the cached prefix, so it costs a fraction of
/// a cold read. The margin before [`CACHE_LIFETIME`] covers a slow start
const IDLE_COMPACTION_AFTER: TimeDelta = TimeDelta::minutes(55);

/// How long before an idle compaction a message already waits for it
///
/// A message read as not yet due can reach T3 seconds after the compaction
/// started, and T3 refuses to steer it into the compaction
const QUEUE_MARGIN: TimeDelta = TimeDelta::minutes(1);

/// Smallest context worth an idle compaction, which runs even if the thread
/// never resumes
///
/// Six weeks of Claude usage put a cold resume at 150K to 200K at about $1.25
/// for the cache rewrite, against about $0.50 for a compaction. A smaller
/// context saves less from a compaction and loses detail, so the limit sits in
/// the middle of that range
pub(crate) const MIN_IDLE_CONTEXT_TOKENS: u64 = 175_000;

/// Smallest context worth an idle compaction for a thread a sleep will wake
///
/// The [`MIN_IDLE_CONTEXT_TOKENS`] limit allows for threads that never resume,
/// while a sleeping thread certainly does, usually hours after the cache
/// lapsed. Below this size a cold wake-up costs little, and compacting a
/// context that was already compacted mostly loses detail
pub(crate) const MIN_SLEEPING_CONTEXT_TOKENS: u64 = 60_000;

/// How sure homebased is that an idle thread will take another turn
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Resumption {
    /// It may never run again, so only a large context is worth compacting
    Likely,
    /// A sleep holds work for it, whose final event or alert will wake it
    Certain,
}

impl Resumption {
    /// Resumption of a thread that has a sleep hold when `sleeps`
    pub(crate) fn of(sleeps: bool) -> Self {
        if sleeps { Self::Certain } else { Self::Likely }
    }

    /// Smallest context worth a compaction for such a thread
    pub(crate) fn min_tokens(self) -> u64 {
        match self {
            Self::Likely => MIN_IDLE_CONTEXT_TOKENS,
            Self::Certain => MIN_SLEEPING_CONTEXT_TOKENS,
        }
    }
}

/// Transcript or rollout suffix scanned for the last request
///
/// The final assistant line of a turn is usually short text, so this only
/// misses when tool output after it fills the suffix, and then nothing compacts
const TAIL_SCAN_BYTES: u64 = 4 * 1024 * 1024;

/// First transcript suffix read, grown fourfold up to [`TAIL_SCAN_BYTES`]
/// until it holds the last request
///
/// The dashboard reads every open thread's transcript on each refresh. On 462
/// open threads the last request sat within 159 KiB of the end, and half within
/// 7 KiB, so a full suffix for each read about 1 GB where this reads tens of MB
const FIRST_TAIL_BYTES: u64 = 64 * 1024;

/// Context the system prompt and tool definitions add to the conversation
/// size a compaction records
///
/// On 23 compactions on the Mac mini, the first request after each read 26k to
/// 44k more than the recorded size, the next prompt included. This puts the
/// estimate within 8% of that request at the median and 23% at worst
const PROMPT_OVERHEAD_TOKENS: u64 = 30_000;

/// Context size and last activity of a Claude session or Codex thread
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ContextUse {
    tokens: u64,
    /// Whether `tokens` is an estimate after a compaction, until the next
    /// request reports the real size
    estimated: bool,
    /// Context window of the model, when the record names it
    window: Option<u64>,
    last_active: DateTime<Utc>,
    /// Last compaction the scanned tail shows
    compacted_at: Option<DateTime<Utc>>,
}

impl ContextUse {
    /// Read `thread` from its Claude transcript, Codex rollout, or T3 state
    /// under `home`
    ///
    /// `None` when there is no record or its tail has no request; a Claude
    /// transcript is as sure to be missing as `missing` asks
    pub(crate) fn read(home: &Path, thread: ProviderThread, missing: Missing) -> Option<Self> {
        match thread {
            ProviderThread::Claude(session) => Self::read_claude(home, session, missing),
            ProviderThread::Codex(thread) => CodexRollouts::scan(home).context(thread),
            ProviderThread::Antigravity(session) => Self::read_antigravity(home, session),
            ProviderThread::Cursor(session) => Self::read_cursor(home, session),
        }
    }

    /// Read a thread whose provider is unknown, and name the provider
    ///
    /// The ids are UUIDs, so providers never share one; Claude is checked
    /// first, then Codex, then T3-owned Antigravity, then T3-owned Cursor
    pub(crate) fn find(
        home: &Path,
        thread: ThreadId,
        missing: Missing,
    ) -> Option<(ProviderThread, Self)> {
        if let Some(usage) = Self::read_claude(home, thread, missing) {
            return Some((ProviderThread::Claude(thread), usage));
        }
        if let Some(usage) = CodexRollouts::scan(home).context(thread) {
            return Some((ProviderThread::Codex(thread), usage));
        }
        if let Some(usage) = Self::read_antigravity(home, thread) {
            return Some((ProviderThread::Antigravity(thread), usage));
        }
        let usage = Self::read_cursor(home, thread)?;
        Some((ProviderThread::Cursor(thread), usage))
    }

    /// Read the session where T3 runs the next turn of the T3 thread that owns
    /// `thread`, whose provider is unknown, and name it
    ///
    /// T3's state resolves the thread before any record is read, so a thread
    /// imported with `thread` reads its newer session even once the record of
    /// `thread` is gone. `None` when T3 runs no session homebased can read
    /// next. A session that no T3 thread owns is read as in [`Self::find`]
    pub(crate) fn find_next(
        env: &T3Env,
        thread: ThreadId,
        missing: Missing,
    ) -> Option<(ProviderThread, Self)> {
        for candidate in [
            ProviderThread::Claude(thread),
            ProviderThread::Codex(thread),
            ProviderThread::Antigravity(thread),
            ProviderThread::Cursor(thread),
        ] {
            match next_session(env, candidate) {
                NextSession::Unowned => {}
                NextSession::Resumes(next) => {
                    return Some((next, Self::read(&env.home, next, missing)?));
                }
                NextSession::Other => return None,
            }
        }
        Self::find(&env.home, thread, missing)
    }

    fn read_t3_provider(
        home: &Path,
        thread: ProviderThread,
        with_compaction: bool,
    ) -> Option<Self> {
        let usage = crate::t3::provider_context_usage(home, thread, with_compaction)?;
        Some(Self {
            tokens: usage.tokens,
            estimated: false,
            window: usage.window,
            last_active: usage.last_active,
            compacted_at: if with_compaction {
                usage.compacted_at
            } else {
                None
            },
        })
    }

    /// Read the Antigravity conversation `thread` from T3's state under `home`
    pub(crate) fn read_antigravity(home: &Path, thread: ThreadId) -> Option<Self> {
        Self::read_t3_provider(home, ProviderThread::Antigravity(thread), false)
    }

    /// [`Self::read_antigravity`], with the last completed compaction item
    /// recorded on the owning T3 thread
    pub(crate) fn read_antigravity_with_compaction(home: &Path, thread: ThreadId) -> Option<Self> {
        Self::read_t3_provider(home, ProviderThread::Antigravity(thread), true)
    }

    /// Read the Cursor session `thread` from T3's state under `home`
    pub(crate) fn read_cursor(home: &Path, thread: ThreadId) -> Option<Self> {
        Self::read_t3_provider(home, ProviderThread::Cursor(thread), false)
    }

    /// [`Self::read_cursor`], with the last completed compaction item
    /// recorded on the owning T3 thread
    pub(crate) fn read_cursor_with_compaction(home: &Path, thread: ThreadId) -> Option<Self> {
        Self::read_t3_provider(home, ProviderThread::Cursor(thread), true)
    }

    /// Whether the Claude session `thread` has a transcript under `home`, with
    /// or without a request, as sure of a missing one as `missing` asks
    pub(crate) fn claude_transcript_exists(
        home: &Path,
        thread: ThreadId,
        missing: Missing,
    ) -> bool {
        claude_transcript(&home.join(".claude/projects"), thread, missing).is_some()
    }

    /// Read the Claude session `thread` from its transcript under `home`
    ///
    /// A periodic scan trusts a recent miss with [`Missing::Recent`], while a
    /// lookup someone asked for probes again with [`Missing::Probe`], as the
    /// session may have written its first transcript since
    pub(crate) fn read_claude(home: &Path, thread: ThreadId, missing: Missing) -> Option<Self> {
        let path = claude_transcript(&home.join(".claude/projects"), thread, missing)?;
        read_cached(&path, "claude context", |path| {
            Reading::from(
                last_in_tail(path, Self::from_tail).map(|found| found.map(|(found, _)| found)),
            )
        })
    }

    /// [`Self::read_claude`], with the last compaction looked up as far back
    /// as [`TAIL_SCAN_BYTES`]
    ///
    /// The tail read for the last request is often far shorter than the turns
    /// since a compaction, which T3 runs in the same session
    pub(crate) fn read_claude_with_compaction(
        home: &Path,
        thread: ThreadId,
        missing: Missing,
    ) -> Option<Self> {
        let path = claude_transcript(&home.join(".claude/projects"), thread, missing)?;
        read_cached(
            &path,
            "claude context and compaction",
            |path| match last_in_tail(path, Self::from_tail) {
                Ok(Some(found)) => look_back(path, found, last_boundary),
                read => Reading::from(read.map(|_| None)),
            },
        )
    }

    /// How a T3 thread takes a message for this session at `now`
    ///
    /// A thread due an idle compaction may be running one, which T3 refuses to
    /// steer into, so the message waits for the active run. The transcript
    /// shows a compaction only once it finishes. `resumption` sets the size
    /// at which the idle scan compacts, so both read the same threshold
    pub(crate) fn turn_start(&self, now: DateTime<Utc>, resumption: Resumption) -> TurnStart {
        let idle = now - self.last_active;
        if idle >= IDLE_COMPACTION_AFTER - QUEUE_MARGIN && self.tokens >= resumption.min_tokens() {
            TurnStart::AfterActive
        } else {
            TurnStart::Auto
        }
    }

    /// Whether to compact an idle session at `now`, while its cache is warm
    pub(crate) fn idle_compaction_due(&self, now: DateTime<Utc>, resumption: Resumption) -> bool {
        let idle = now - self.last_active;
        self.tokens >= resumption.min_tokens()
            && idle >= IDLE_COMPACTION_AFTER
            && idle < CACHE_LIFETIME
    }

    /// Whether to compact before a callback at `now`, after the cache lapsed
    pub(crate) fn cold_compaction_due(&self, now: DateTime<Utc>, resumption: Resumption) -> bool {
        self.tokens >= resumption.min_tokens() && !self.cache_warm(now)
    }

    /// Key naming this idle period for a compaction request
    ///
    /// Every compaction of one idle period shares it, so T3 drops a repeat from
    /// the idle scan, a callback, or the dashboard while the first still runs
    pub(crate) fn compaction_key(&self) -> String {
        format!("idle since {}", self.last_active.to_rfc3339())
    }

    /// Whether the prompt cache from the last request is still alive at `now`
    pub(crate) fn cache_warm(&self, now: DateTime<Utc>) -> bool {
        now - self.last_active < CACHE_LIFETIME
    }

    /// Context tokens of the last request or compaction
    pub(crate) fn tokens(&self) -> u64 {
        self.tokens
    }

    /// Whether [`Self::tokens`] is an estimate, until the next request reports
    /// the real size
    pub(crate) fn tokens_estimated(&self) -> bool {
        self.estimated
    }

    /// Context window of the model, which only Codex records
    pub(crate) fn context_window(&self) -> Option<u64> {
        self.window
    }

    /// Time of the last session activity
    pub(crate) fn last_active(&self) -> DateTime<Utc> {
        self.last_active
    }

    /// Last compaction, when the tail read for the last request shows one
    ///
    /// The tail ends at the last request, so an older compaction is unknown
    /// unless the reading looked further back, as
    /// [`Self::read_claude_with_compaction`] and
    /// [`CodexRollouts::context_with_compaction`] do
    pub(crate) fn compacted_at(&self) -> Option<DateTime<Utc>> {
        self.compacted_at
    }

    fn from_tail(tail: &[u8]) -> Option<Self> {
        let mut last_active = None;
        let mut lines = tail.rsplit(|byte| *byte == b'\n');
        while let Some(raw) = lines.next() {
            // the first line of the tail may be cut off and does not parse
            let Ok(line) = serde_json::from_slice::<Line>(raw) else {
                continue;
            };
            if line.is_sidechain
                || !matches!(line.kind.as_deref(), Some("user" | "assistant" | "system"))
            {
                continue;
            }
            let Some(at) = line.timestamp else {
                continue;
            };
            let last_active = *last_active.get_or_insert(at);
            if line.subtype.as_deref() == Some("compact_boundary") {
                // an unknown size after compaction is small enough to skip
                let conversation = line.compact_metadata.and_then(|meta| meta.post_tokens);
                return Some(Self {
                    tokens: conversation.unwrap_or(0) + PROMPT_OVERHEAD_TOKENS,
                    estimated: true,
                    window: None,
                    last_active,
                    compacted_at: Some(at),
                });
            }
            if let Some(tokens) = line.request_tokens() {
                let compacted_at = boundary_in(lines);
                return Some(Self {
                    tokens,
                    estimated: false,
                    window: None,
                    last_active,
                    compacted_at,
                });
            }
        }
        None
    }
}

/// Time of the newest compaction boundary among `lines`, newest first
///
/// Only lines that name a boundary are parsed, so the rest costs a byte scan
fn boundary_in<'a>(lines: impl Iterator<Item = &'a [u8]>) -> Option<DateTime<Utc>> {
    lines
        .filter(|raw| contains(raw, b"compact_boundary"))
        .filter_map(|raw| serde_json::from_slice::<Line>(raw).ok())
        .find(|line| !line.is_sidechain && line.subtype.as_deref() == Some("compact_boundary"))
        .and_then(|line| line.timestamp)
}

/// Time of the newest compaction boundary in a transcript suffix
fn last_boundary(tail: &[u8]) -> Option<DateTime<Utc>> {
    boundary_in(tail.rsplit(|byte| *byte == b'\n'))
}

/// `found`, read from a suffix that began at `start`, with its last
/// compaction looked up as far back as [`TAIL_SCAN_BYTES`] when that suffix
/// showed none
///
/// Only the thread API pays for this: the dashboard reads every open thread
/// and shows no compaction time. A failed look back keeps the request
/// reading, with no compaction, as a [`Reading::Partial`]
fn look_back(
    path: &Path,
    (mut found, start): (ContextUse, u64),
    last: impl Fn(&[u8]) -> Option<DateTime<Utc>>,
) -> Reading<ContextUse> {
    if found.compacted_at.is_some() || start == 0 {
        return Reading::Whole(Some(found));
    }
    let read = || -> io::Result<Option<Vec<u8>>> {
        let mut file = File::open(path)?;
        let len = file.metadata()?.len();
        let from = len.saturating_sub(TAIL_SCAN_BYTES);
        if from >= start {
            return Ok(None);
        }
        file.seek(SeekFrom::Start(from))?;
        let mut tail = Vec::new();
        file.read_to_end(&mut tail)?;
        Ok(Some(tail))
    };
    match read() {
        // the longer suffix holds the shorter one, so its newest marker is
        // the newest the file shows
        Ok(tail) => {
            found.compacted_at = tail.and_then(|tail| last(&tail));
            Reading::Whole(Some(found))
        }
        Err(error) => Reading::Partial(Some(found), error),
    }
}

/// Whether `haystack` holds `needle`
pub(super) fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

/// Scan growing suffixes of the JSON lines file at `path` with `parse`, which
/// looks back from the end for the last request, and return what it found
/// with the offset its suffix began at
///
/// A smaller suffix finds the same line as a larger one, since both scan back
/// from the end and only the first, possibly cut, line differs. `Ok(None)`
/// when the file was read and holds no request, which is worth remembering
/// unlike a failed read
fn last_in_tail<T>(
    path: &Path,
    parse: impl Fn(&[u8]) -> Option<T>,
) -> io::Result<Option<(T, u64)>> {
    let mut file = File::open(path)?;
    let len = file.metadata()?.len();
    let mut window = FIRST_TAIL_BYTES;
    loop {
        let start = len.saturating_sub(window);
        file.seek(SeekFrom::Start(start))?;
        let mut tail = Vec::new();
        file.read_to_end(&mut tail)?;
        if let Some(found) = parse(&tail) {
            return Ok(Some((found, start)));
        }
        if start == 0 || window >= TAIL_SCAN_BYTES {
            return Ok(None);
        }
        window = (window * 4).min(TAIL_SCAN_BYTES);
    }
}

/// Transcript line fields this module reads
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Line {
    #[serde(rename = "type")]
    kind: Option<String>,
    subtype: Option<String>,
    timestamp: Option<DateTime<Utc>>,
    #[serde(default)]
    is_sidechain: bool,
    message: Option<Message>,
    compact_metadata: Option<CompactMetadata>,
}

impl Line {
    fn request_tokens(&self) -> Option<u64> {
        let usage = self.message.as_ref()?.usage.as_ref()?;
        // the reply joins the context of the next request
        let tokens = [
            usage.input_tokens,
            usage.cache_creation_input_tokens,
            usage.cache_read_input_tokens,
            usage.output_tokens,
        ]
        .into_iter()
        .map(|count| count.unwrap_or(0))
        .sum();
        // error and interrupt lines carry zero usage and say nothing of the context
        (tokens > 0).then_some(tokens)
    }
}

#[derive(Deserialize)]
struct Message {
    usage: Option<Usage>,
}

#[derive(Deserialize)]
struct Usage {
    input_tokens: Option<u64>,
    cache_creation_input_tokens: Option<u64>,
    cache_read_input_tokens: Option<u64>,
    output_tokens: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CompactMetadata {
    post_tokens: Option<u64>,
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::str::FromStr;

    use serde_json::{Value, json};

    use super::*;

    const THREAD: &str = "01a0ab97-a7aa-7463-a5b0-8d500e40e431";

    fn at(minutes_ago: i64) -> String {
        (now() - TimeDelta::minutes(minutes_ago)).to_rfc3339()
    }

    fn now() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-10-09T12:00:00Z")
            .unwrap()
            .to_utc()
    }

    fn assistant(minutes_ago: i64, cache_read: u64) -> Value {
        json!({
            "type": "assistant",
            "timestamp": at(minutes_ago),
            "message": { "usage": {
                "input_tokens": 2,
                "cache_creation_input_tokens": 1000,
                "cache_read_input_tokens": cache_read,
                "output_tokens": 300,
            }}
        })
    }

    fn context(lines: &[Value]) -> Option<ContextUse> {
        let home = tempfile::tempdir().unwrap();
        let project = home.path().join(".claude/projects/-work-repo");
        fs::create_dir_all(&project).unwrap();
        let body: Vec<String> = lines.iter().map(Value::to_string).collect();
        fs::write(project.join(format!("{THREAD}.jsonl")), body.join("\n")).unwrap();
        ContextUse::read_claude(
            home.path(),
            ThreadId::from_str(THREAD).unwrap(),
            Missing::Recent,
        )
    }

    #[test]
    fn a_transcript_that_failed_to_read_is_read_again_unchanged() {
        use std::os::unix::fs::PermissionsExt;

        let home = tempfile::tempdir().unwrap();
        let project = home.path().join(".claude/projects/-work-repo");
        fs::create_dir_all(&project).unwrap();
        let path = project.join(format!("{THREAD}.jsonl"));
        fs::write(&path, assistant(5, 250_000).to_string()).unwrap();
        let thread = ThreadId::from_str(THREAD).unwrap();
        let read = || ContextUse::read_claude(home.path(), thread, Missing::Recent);

        // a permission change keeps the inode, size, and modification time
        fs::set_permissions(&path, fs::Permissions::from_mode(0o000)).unwrap();
        if fs::File::open(&path).is_ok() {
            // a user that ignores file modes cannot fail the read
            return;
        }
        assert!(read().is_none());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(read().map(|usage| usage.tokens()), Some(251_302));
    }

    #[test]
    fn reads_the_last_request_and_skips_lines_that_are_not_context() {
        let metadata = json!({ "type": "last-prompt", "lastPrompt": "hi" });
        let idle = context(&[assistant(56, 250_000), metadata]).unwrap();
        assert_eq!(idle.tokens(), 251_302);
        assert!(idle.idle_compaction_due(now(), Resumption::Likely));

        // a later user line is activity even before a reply has usage
        let answered = context(&[
            assistant(56, 250_000),
            json!({ "type": "user", "timestamp": at(5), "message": { "content": "go" } }),
        ])
        .unwrap();
        assert!(!answered.idle_compaction_due(now(), Resumption::Likely));

        // an API error line has zero usage and hides nothing
        let errored = context(&[assistant(56, 250_000), {
            let mut line = assistant(56, 0);
            line["message"]["usage"] = json!({ "input_tokens": 0, "output_tokens": 0 });
            line
        }])
        .unwrap();
        assert_eq!(errored.tokens(), 251_302);

        // a subagent's request is not the session's context
        let sidechain = context(&[assistant(56, 250_000), {
            let mut line = assistant(5, 10);
            line["isSidechain"] = json!(true);
            line
        }])
        .unwrap();
        assert!(sidechain.idle_compaction_due(now(), Resumption::Likely));
    }

    #[test]
    fn tool_output_past_the_first_read_grows_the_scan() {
        // a single tool result larger than the first suffix, after the last request
        let output = json!({
            "type": "user",
            "timestamp": at(56),
            "isSidechain": true,
            "message": { "content": "x".repeat(3 * FIRST_TAIL_BYTES as usize) }
        });
        let found = context(&[assistant(56, 250_000), output]).unwrap();
        assert_eq!(found.tokens(), 251_302);
    }

    #[test]
    fn idle_compaction_runs_between_55_minutes_and_the_cache_lapse() {
        let large = |minutes_ago| context(&[assistant(minutes_ago, 250_000)]).unwrap();
        let likely = Resumption::Likely;

        assert!(!large(50).idle_compaction_due(now(), likely));
        assert!(large(56).idle_compaction_due(now(), likely));
        assert!(!large(61).idle_compaction_due(now(), likely));
        assert!(
            context(&[assistant(56, 175_000)])
                .unwrap()
                .idle_compaction_due(now(), likely)
        );
        let medium = context(&[assistant(56, 172_000)]).unwrap();
        assert!(!medium.idle_compaction_due(now(), likely));

        // a message arriving mid-compaction queues instead of steering into it
        assert_eq!(large(56).turn_start(now(), likely), TurnStart::AfterActive);
        assert_eq!(large(54).turn_start(now(), likely), TurnStart::AfterActive);
        assert_eq!(large(50).turn_start(now(), likely), TurnStart::Auto);
        // the compaction may still run once the window closed
        assert_eq!(large(90).turn_start(now(), likely), TurnStart::AfterActive);
        assert_eq!(medium.turn_start(now(), likely), TurnStart::Auto);
    }

    #[test]
    fn a_sleeping_thread_compacts_and_queues_from_60k_tokens() {
        let certain = Resumption::Certain;
        let medium = context(&[assistant(56, 100_000)]).unwrap();
        let small = context(&[assistant(56, 50_000)]).unwrap();

        // the idle scan and the callback route read the same threshold, so a
        // final event never steers into the compaction the scan started
        assert!(medium.idle_compaction_due(now(), certain));
        assert_eq!(medium.turn_start(now(), certain), TurnStart::AfterActive);
        assert!(!medium.idle_compaction_due(now(), Resumption::Likely));
        assert_eq!(
            medium.turn_start(now(), Resumption::Likely),
            TurnStart::Auto
        );

        assert!(!small.idle_compaction_due(now(), certain));
        assert_eq!(small.turn_start(now(), certain), TurnStart::Auto);
    }

    #[test]
    fn a_compaction_since_the_last_request_resets_the_size_until_the_next_request() {
        let boundary = json!({
            "type": "system",
            "subtype": "compact_boundary",
            "timestamp": at(120),
            "compactMetadata": { "preTokens": 701_302, "postTokens": 14_131 }
        });

        let compacted = context(&[assistant(200, 700_000), boundary.clone()]).unwrap();
        assert_eq!(compacted.tokens(), 14_131 + PROMPT_OVERHEAD_TOKENS);
        assert!(compacted.tokens_estimated());
        assert_eq!(
            compacted.turn_start(now(), Resumption::Likely),
            TurnStart::Auto
        );

        let measured = context(&[assistant(200, 700_000), boundary, assistant(5, 40_000)]).unwrap();
        assert_eq!(measured.tokens(), 41_302);
        assert!(!measured.tokens_estimated());
    }

    #[test]
    fn a_compaction_far_behind_the_last_request_still_reads_through_the_thread_api() {
        // shaped like a T3 `/compact` in a Claude session: the boundary, its
        // summary, then turns whose request logs and attachments fill far more
        // than the first suffix before the last request
        let boundary = json!({
            "parentUuid": null,
            "logicalParentUuid": "41c2748e-1dab-4730-80b4-218a0c91a505",
            "isSidechain": false,
            "type": "system",
            "subtype": "compact_boundary",
            "content": "Conversation compacted",
            "isMeta": false,
            "timestamp": at(30),
            "uuid": "190fac4b-b3b5-4a5a-adbf-a63b98cfc988",
            "level": "info",
            "compactMetadata": {
                "trigger": "manual",
                "preTokens": 203_010,
                "durationMs": 56_280,
                "preservedSegment": { "headUuid": "659a4049-0a8c-48e5-bec9-7fe416328dab" },
                "postTokens": 15_859,
                "cumulativeDroppedTokens": 187_151
            },
            "userType": "external",
            "entrypoint": "t3-code",
            "sessionId": THREAD,
            "version": "2.1.319"
        });
        let summary = json!({
            "parentUuid": "190fac4b-b3b5-4a5a-adbf-a63b98cfc988",
            "isSidechain": false,
            "type": "user",
            "isVisibleInTranscriptOnly": true,
            "isCompactSummary": true,
            "timestamp": at(30),
            "message": { "role": "user", "content": "This session is being continued" }
        });
        let request_log = json!({
            "type": "api-request-blob",
            "timestamp": at(20),
            "blob": "x".repeat(2 * FIRST_TAIL_BYTES as usize)
        });
        let lines = [
            assistant(40, 200_000),
            boundary,
            summary,
            assistant(29, 50_000),
            request_log.clone(),
            request_log,
            assistant(10, 52_000),
        ];

        let home = tempfile::tempdir().unwrap();
        let project = home.path().join(".claude/projects/-work-repo");
        fs::create_dir_all(&project).unwrap();
        let body: Vec<String> = lines.iter().map(Value::to_string).collect();
        fs::write(project.join(format!("{THREAD}.jsonl")), body.join("\n")).unwrap();
        let thread = ThreadId::from_str(THREAD).unwrap();

        let found =
            ContextUse::read_claude_with_compaction(home.path(), thread, Missing::Recent).unwrap();
        assert_eq!(found.tokens(), 53_302);
        assert_eq!(
            found.compacted_at(),
            Some(DateTime::parse_from_rfc3339(&at(30)).unwrap().to_utc())
        );
        // the dashboard's read stops at the last request, which is cheaper
        let quick = ContextUse::read_claude(home.path(), thread, Missing::Recent).unwrap();
        assert_eq!((quick.tokens(), quick.compacted_at()), (53_302, None));
    }
}

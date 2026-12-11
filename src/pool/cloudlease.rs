//! Client of the cloudlease API that creates, renews, and deletes temporary
//! machines
//!
//! The coordinator calls it with the app's client token; a temporary machine
//! calls it with its own lease token, which can renew or release only that
//! lease. The contract is the "Temporary machines contract" section of the
//! cloudlease design note, mirrored in `docs/temporary-machines.md`

use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::boot::BootPayload;
use super::{LeaseId, MachineClass, PoolName, PoolSettings, ReleaseReason, RunId, SlotId};
use crate::http::{self, HttpMethod, HttpRequest, HttpResponse};
use crate::machine::MachineName;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// A cloudlease call that did not succeed
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CloudleaseError {
    /// cloudlease answered with a definite refusal; retrying the same call will not help
    #[error("cloudlease refused ({status} {code}): {message}")]
    Refused {
        /// HTTP status
        status: u16,
        /// Error code
        code: String,
        /// Error message
        message: String,
    },
    /// The call may succeed later: transport failure, timeout, or a retryable answer
    #[error("cloudlease unavailable: {message}")]
    Unavailable {
        /// What went wrong
        message: String,
    },
}

impl CloudleaseError {
    /// Error code of a refusal
    #[must_use]
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Refused { code, .. } => Some(code),
            Self::Unavailable { .. } => None,
        }
    }

    /// Whether the refusal says the run or lease no longer exists or has ended
    #[must_use]
    pub fn is_gone(&self) -> bool {
        matches!(
            self.code(),
            Some("run_not_found" | "lease_not_found" | "lease_ended")
        )
    }

    /// Whether the refusal only means no more machines this round
    #[must_use]
    pub fn is_capacity(&self) -> bool {
        matches!(self.code(), Some("run_full" | "request_conflict"))
    }
}

/// Where a run is in its life
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    /// It takes new machines
    Open,
    /// It takes no new machines and its leases are ending
    Releasing,
    /// Every lease of it is released
    Released,
}

/// Where a lease is in its life
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaseState {
    /// The provider is creating the machine
    Provisioning,
    /// The machine exists
    Running,
    /// Its resources are being deleted
    Releasing,
    /// Every resource of it was confirmed absent
    Released,
}

/// Who started a release
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReleaseBy {
    /// The app, with its client token
    Client,
    /// The machine, with its lease token
    Machine,
    /// cloudlease itself: a deadline, a lapsed heartbeat, or a cap
    Cloudlease,
}

/// A started release
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRelease {
    /// Why, as cloudlease names it
    pub reason: String,
    /// Who started it
    pub by: ReleaseBy,
    /// When
    pub at: DateTime<Utc>,
}

/// One machine's lease
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    /// Its id
    pub lease_id: LeaseId,
    /// Its run
    pub run_id: RunId,
    /// The create's `request_id`, the coordinator's slot
    pub request_id: Uuid,
    /// The machine's hostname
    pub hostname: String,
    /// Where it is in its life
    pub state: LeaseState,
    /// When cloudlease created it
    pub created_at: DateTime<Utc>,
    /// cloudlease deletes the machine at this time whatever else happens
    pub hard_deadline_at: DateTime<Utc>,
    /// cloudlease deletes the machine at this time unless it renews
    pub heartbeat_deadline_at: DateTime<Utc>,
    /// Its release, once started
    #[serde(default)]
    pub release: Option<LeaseRelease>,
    /// When every resource was confirmed absent
    #[serde(default)]
    pub gone_at: Option<DateTime<Utc>>,
    /// Where AWS placed its Spot instance and what it costs; absent on other
    /// providers and from a cloudlease that predates Spot cost
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spot: Option<AwsSpot>,
}

/// An AWS Spot lease's placement and actual cost, as cloudlease reports it
///
/// Amounts are cloudlease's decimal US dollar strings, such as `"1.269600"`,
/// kept as sent so they print exactly as cloudlease bills them
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AwsSpot {
    /// EC2 instance type AWS launched, such as `g6e.xlarge`
    pub instance_type: String,
    /// Availability zone it runs in, such as `us-east-1f`
    pub availability_zone: String,
    /// Latest Spot clearing price per hour; absent when AWS price history
    /// was unavailable
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spot_price_per_hour_usd: Option<String>,
    /// Per-hour cost on top of the Spot price, such as its root volume
    pub overhead_per_hour_usd: String,
    /// Actual cost so far, or in total once `finalized`; absent when AWS
    /// price history was unavailable
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_cost_usd: Option<String>,
    /// Whether `actual_cost_usd` is the lease's final cost, priced after the
    /// instance was confirmed gone
    #[serde(default)]
    pub finalized: bool,
}

impl Lease {
    /// Why it was released, when it is releasing or released
    #[must_use]
    pub fn release_reason(&self) -> Option<ReleaseReason> {
        self.release
            .as_ref()
            .map(|release| ReleaseReason::from_wire(&release.reason))
    }
}

/// One pool's run
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Run {
    /// Its id
    pub run_id: RunId,
    /// Its name, the pool's
    pub name: String,
    /// Machine class of every lease
    pub class: MachineClass,
    /// Most live leases at once
    pub max_machines: u32,
    /// No lease outlives this
    pub deadline_at: DateTime<Utc>,
    /// Where it is in its life
    pub state: RunState,
    /// When it was created
    pub created_at: DateTime<Utc>,
    /// Every lease of the run
    #[serde(default)]
    pub machines: Vec<Lease>,
    /// What the run spent at its classes' ceiling prices, the rate its
    /// spend cap counts; absent from a cloudlease that predates it
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accrued_usd: Option<String>,
    /// What the run actually cost; absent when any billed lease has no
    /// actual cost, so it is never a partial sum
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_cost_usd: Option<String>,
    /// Whether `actual_cost_usd` is final; absent when the run has no
    /// actual cost to report
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_cost_final: Option<bool>,
}

/// Answer to a renew
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Renewed {
    /// The lease ends at this time unless renewed again
    pub heartbeat_deadline_at: DateTime<Utc>,
    /// The lease ends at this time whatever happens
    pub hard_deadline_at: DateTime<Utc>,
    /// An idle machine may stay until this time without adding to its bill,
    /// as the rest of a provider hour already paid for; absent when holding
    /// it gains nothing, as on a provider that bills by the second
    #[serde(default)]
    pub idle_hold_until: Option<DateTime<Utc>>,
}

/// Why a machine releases its own lease
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SelfRelease {
    /// It had no work for its idle limit
    Idle,
    /// Its work is done
    Done,
}

/// The coordinator's connection to cloudlease, with the app's client token
#[derive(Debug, Clone)]
pub struct CloudleaseClient {
    base: String,
    token_file: PathBuf,
}

impl CloudleaseClient {
    /// A client of the API at `base`, reading its token from `token_file` for each call
    #[must_use]
    pub fn new(base: &str, token_file: PathBuf) -> Self {
        Self {
            base: base.trim_end_matches('/').to_owned(),
            token_file,
        }
    }

    /// Create a pool's run, or read it back when `request_id` was used before
    ///
    /// A retry sends the same settings, spend cap included, as cloudlease
    /// matches a retried create by its whole body
    pub fn create_run(
        &self,
        request_id: Uuid,
        pool: &PoolName,
        settings: &PoolSettings,
    ) -> Result<Run, CloudleaseError> {
        let mut body = json!({
            "request_id": request_id,
            "name": pool,
            "class": settings.machine_class,
            "max_machines": settings.max_machines,
            "deadline_at": settings.deadline_at,
        });
        // absent means cloudlease's own per-run cap
        if let Some(cap) = settings.spend_cap_cents {
            body["spend_cap_cents"] = json!(cap);
        }
        self.call(HttpMethod::Post, "/v1/runs", Some(&body))
    }

    /// Create a pool's run asynchronously
    pub async fn create_run_async(
        &self,
        request_id: Uuid,
        pool: &PoolName,
        settings: &PoolSettings,
    ) -> Result<Run, CloudleaseError> {
        let mut body = json!({
            "request_id": request_id,
            "name": pool,
            "class": settings.machine_class,
            "max_machines": settings.max_machines,
            "deadline_at": settings.deadline_at,
        });
        if let Some(cap) = settings.spend_cap_cents {
            body["spend_cap_cents"] = json!(cap);
        }
        self.call_async(HttpMethod::Post, "/v1/runs", Some(&body))
            .await
    }

    /// Read a run with every lease
    pub fn run(&self, run: &RunId) -> Result<Run, CloudleaseError> {
        self.call(HttpMethod::Get, &format!("/v1/runs/{run}"), None)
    }

    /// Read a run with every lease asynchronously
    pub async fn run_async(&self, run: &RunId) -> Result<Run, CloudleaseError> {
        self.call_async(HttpMethod::Get, &format!("/v1/runs/{run}"), None)
            .await
    }

    /// Stop a run taking machines and release all of its leases
    pub fn release_run(&self, run: &RunId) -> Result<(), CloudleaseError> {
        let body = json!({ "reason": "requested" });
        self.call::<Value>(
            HttpMethod::Post,
            &format!("/v1/runs/{run}/release"),
            Some(&body),
        )
        .map(drop)
    }

    /// Stop a run taking machines and release all of its leases asynchronously
    pub async fn release_run_async(&self, run: &RunId) -> Result<(), CloudleaseError> {
        let body = json!({ "reason": "requested" });
        self.call_async::<Value>(
            HttpMethod::Post,
            &format!("/v1/runs/{run}/release"),
            Some(&body),
        )
        .await
        .map(drop)
    }

    /// Ask for one machine; a retry with the same slot returns the same lease
    pub fn create_machine(
        &self,
        run: &RunId,
        slot: SlotId,
        hostname: &MachineName,
        boot: &BootPayload,
    ) -> Result<Lease, CloudleaseError> {
        let body = json!({
            "request_id": slot,
            "hostname": hostname,
            "boot": boot,
        });
        self.call(
            HttpMethod::Post,
            &format!("/v1/runs/{run}/machines"),
            Some(&body),
        )
    }

    /// Ask for one machine asynchronously
    pub async fn create_machine_async(
        &self,
        run: &RunId,
        slot: SlotId,
        hostname: &MachineName,
        boot: &BootPayload,
    ) -> Result<Lease, CloudleaseError> {
        let body = json!({
            "request_id": slot,
            "hostname": hostname,
            "boot": boot,
        });
        self.call_async(
            HttpMethod::Post,
            &format!("/v1/runs/{run}/machines"),
            Some(&body),
        )
        .await
    }

    /// Release one lease
    pub fn release_lease(&self, lease: &LeaseId) -> Result<(), CloudleaseError> {
        let body = json!({ "reason": "requested" });
        self.call::<Value>(
            HttpMethod::Post,
            &format!("/v1/leases/{lease}/release"),
            Some(&body),
        )
        .map(drop)
    }

    /// Release one lease asynchronously
    pub async fn release_lease_async(&self, lease: &LeaseId) -> Result<(), CloudleaseError> {
        let body = json!({ "reason": "requested" });
        self.call_async::<Value>(
            HttpMethod::Post,
            &format!("/v1/leases/{lease}/release"),
            Some(&body),
        )
        .await
        .map(drop)
    }

    fn call<T: DeserializeOwned>(
        &self,
        method: HttpMethod,
        path: &str,
        body: Option<&Value>,
    ) -> Result<T, CloudleaseError> {
        let token = read_token(&self.token_file)?;
        request(method, &format!("{}{path}", self.base), &token, body)
    }

    async fn call_async<T: DeserializeOwned>(
        &self,
        method: HttpMethod,
        path: &str,
        body: Option<&Value>,
    ) -> Result<T, CloudleaseError> {
        let token = read_token(&self.token_file)?;
        request_async(method, &format!("{}{path}", self.base), &token, body).await
    }
}

/// A machine's lease as cloudlease wrote it to `lease.json` at boot
#[derive(Clone, Deserialize)]
pub struct LeaseCredential {
    /// The lease
    pub lease_id: LeaseId,
    /// Token that renews or releases only this lease
    token: String,
    /// Base URL of the cloudlease API
    pub api_base: String,
    /// cloudlease deletes the machine at this time whatever happens
    pub hard_deadline_at: DateTime<Utc>,
    /// cloudlease deletes the machine this long after its last renew
    heartbeat_ttl_secs: u64,
}

impl std::fmt::Debug for LeaseCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseCredential")
            .field("lease_id", &self.lease_id)
            .field("api_base", &self.api_base)
            .field("hard_deadline_at", &self.hard_deadline_at)
            .field("heartbeat_ttl_secs", &self.heartbeat_ttl_secs)
            .finish_non_exhaustive()
    }
}

impl LeaseCredential {
    /// Read `lease.json`
    pub fn read(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|error| format!("read {}: {error}", path.display()))?;
        serde_json::from_str(&text).map_err(|error| format!("parse {}: {error}", path.display()))
    }

    /// Time between renewals: `configured`, but never slower than a quarter
    /// of the lease's heartbeat window, so a failed renew has rounds to spare
    #[must_use]
    pub fn renew_interval(&self, configured: Duration) -> Duration {
        let quarter = Duration::from_secs(self.heartbeat_ttl_secs) / 4;
        if quarter.is_zero() {
            return configured;
        }
        configured.min(quarter)
    }

    /// Move the heartbeat deadline; `410 lease_ended` means the machine is going away
    pub fn renew(&self) -> Result<Renewed, CloudleaseError> {
        request(
            HttpMethod::Post,
            &self.url("renew"),
            &self.token,
            Some(&json!({})),
        )
    }

    /// Move the heartbeat deadline asynchronously
    pub async fn renew_async(&self) -> Result<Renewed, CloudleaseError> {
        request_async(
            HttpMethod::Post,
            &self.url("renew"),
            &self.token,
            Some(&json!({})),
        )
        .await
    }

    /// Release this lease
    pub fn release(&self, reason: SelfRelease) -> Result<(), CloudleaseError> {
        request::<Value>(
            HttpMethod::Post,
            &self.url("release"),
            &self.token,
            Some(&json!({ "reason": reason })),
        )
        .map(drop)
    }

    /// Release this lease asynchronously
    pub async fn release_async(&self, reason: SelfRelease) -> Result<(), CloudleaseError> {
        request_async::<Value>(
            HttpMethod::Post,
            &self.url("release"),
            &self.token,
            Some(&json!({ "reason": reason })),
        )
        .await
        .map(drop)
    }

    fn url(&self, action: &str) -> String {
        format!(
            "{}/v1/leases/{}/{action}",
            self.api_base.trim_end_matches('/'),
            self.lease_id
        )
    }
}

fn read_token(path: &Path) -> Result<String, CloudleaseError> {
    // a missing or unreadable token file is retried, since it may be mid-rotation;
    // only cloudlease's own answer ends a pool
    let text = std::fs::read_to_string(path).map_err(|error| CloudleaseError::Unavailable {
        message: format!("read {}: {error}", path.display()),
    })?;
    Ok(text.trim().to_owned())
}

#[derive(Deserialize)]
struct ErrorBody {
    error: ErrorDetail,
}

#[derive(Deserialize)]
struct ErrorDetail {
    code: String,
    message: String,
    #[serde(default)]
    retryable: bool,
}

fn request<T: DeserializeOwned>(
    method: HttpMethod,
    url: &str,
    token: &str,
    body: Option<&Value>,
) -> Result<T, CloudleaseError> {
    let response = http::send(&HttpRequest {
        method,
        url,
        bearer: Some(token),
        json_body: body,
        timeout: REQUEST_TIMEOUT,
    })
    .map_err(|message| CloudleaseError::Unavailable { message })?;
    decode_response(url, &response)
}

async fn request_async<T: DeserializeOwned>(
    method: HttpMethod,
    url: &str,
    token: &str,
    body: Option<&Value>,
) -> Result<T, CloudleaseError> {
    let response = http::send_async(&HttpRequest {
        method,
        url,
        bearer: Some(token),
        json_body: body,
        timeout: REQUEST_TIMEOUT,
    })
    .await
    .map_err(|message| CloudleaseError::Unavailable { message })?;
    decode_response(url, &response)
}

fn decode_response<T: DeserializeOwned>(
    url: &str,
    response: &HttpResponse,
) -> Result<T, CloudleaseError> {
    if (200..300).contains(&response.status) {
        return serde_json::from_str(&response.body).map_err(|error| {
            CloudleaseError::Unavailable {
                message: format!("unreadable answer from {url}: {error}"),
            }
        });
    }
    let detail = serde_json::from_str::<ErrorBody>(&response.body).ok();
    let retryable = response.status >= 500
        || response.status == 408
        || detail.as_ref().is_some_and(|body| body.error.retryable);
    let (code, message) = detail.map_or_else(
        || {
            (
                "http_error".to_owned(),
                response.body.chars().take(300).collect(),
            )
        },
        |body| (body.error.code, body.error.message),
    );
    if retryable {
        return Err(CloudleaseError::Unavailable {
            message: format!("{} {code}: {message}", response.status),
        });
    }
    Err(CloudleaseError::Refused {
        status: response.status,
        code,
        message,
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{AwsSpot, LeaseCredential, Run};

    fn lease(ttl: u64) -> LeaseCredential {
        serde_json::from_value(serde_json::json!({
            "lease_id": "run_1-1",
            "token": "cll_secret",
            "api_base": "https://cloudlease.example",
            "hard_deadline_at": "2026-11-25T02:00:00Z",
            "heartbeat_ttl_secs": ttl,
        }))
        .unwrap()
    }

    fn run_json(extra: serde_json::Value, lease_extra: serde_json::Value) -> serde_json::Value {
        let mut lease = serde_json::json!({
            "lease_id": "lease-1",
            "run_id": "run-1",
            "request_id": "01938f2e-0000-7000-8000-000000000001",
            "hostname": "afv-00000001",
            "state": "released",
            "created_at": "2026-12-11T04:00:00Z",
            "hard_deadline_at": "2026-12-11T10:00:00Z",
            "heartbeat_deadline_at": "2026-12-11T04:03:00Z",
            "release": {"reason": "idle", "by": "machine", "at": "2026-12-11T05:00:00Z"},
            "gone_at": "2026-12-11T05:00:30Z",
        });
        let mut run = serde_json::json!({
            "run_id": "run-1",
            "name": "afv",
            "class": "aws-g6e",
            "max_machines": 4,
            "deadline_at": "2026-12-11T10:00:00Z",
            "state": "released",
            "created_at": "2026-12-11T04:00:00Z",
        });
        for (key, value) in lease_extra.as_object().into_iter().flatten() {
            lease[key] = value.clone();
        }
        for (key, value) in extra.as_object().into_iter().flatten() {
            run[key] = value.clone();
        }
        run["machines"] = serde_json::json!([lease]);
        run
    }

    #[test]
    fn a_run_from_a_cloudlease_without_spend_reads_with_none() {
        let run: Run =
            serde_json::from_value(run_json(serde_json::json!({}), serde_json::json!({}))).unwrap();
        assert_eq!(run.accrued_usd, None);
        assert_eq!(run.actual_cost_usd, None);
        assert_eq!(run.actual_cost_final, None);
        assert_eq!(run.machines[0].spot, None);
        // and writes none back, so a stored copy stays as it was
        let back = serde_json::to_value(&run).unwrap();
        assert!(back.get("accrued_usd").is_none());
        assert!(back["machines"][0].get("spot").is_none());
    }

    #[test]
    fn a_run_reads_live_and_final_aws_spot_cost() {
        let live: Run = serde_json::from_value(run_json(
            serde_json::json!({"accrued_usd": "1.250000", "actual_cost_usd": "0.401200", "actual_cost_final": false}),
            serde_json::json!({"spot": {
                "instance_type": "g6e.xlarge",
                "availability_zone": "us-east-1f",
                "spot_price_per_hour_usd": "1.269600",
                "overhead_per_hour_usd": "0.010000",
                "actual_cost_usd": "0.401200",
            }}),
        ))
        .unwrap();
        assert_eq!(live.accrued_usd.as_deref(), Some("1.250000"));
        assert_eq!(live.actual_cost_final, Some(false));
        let spot = live.machines[0].spot.as_ref().unwrap();
        assert_eq!(
            spot,
            &AwsSpot {
                instance_type: "g6e.xlarge".into(),
                availability_zone: "us-east-1f".into(),
                spot_price_per_hour_usd: Some("1.269600".into()),
                overhead_per_hour_usd: "0.010000".into(),
                actual_cost_usd: Some("0.401200".into()),
                finalized: false,
            }
        );

        let finalized: Run = serde_json::from_value(run_json(
            serde_json::json!({"accrued_usd": "1.250000", "actual_cost_usd": "0.412000", "actual_cost_final": true}),
            serde_json::json!({"spot": {
                "instance_type": "g6e.xlarge",
                "availability_zone": "us-east-1f",
                "spot_price_per_hour_usd": "1.269600",
                "overhead_per_hour_usd": "0.010000",
                "actual_cost_usd": "0.412000",
                "finalized": true,
            }}),
        ))
        .unwrap();
        assert_eq!(finalized.actual_cost_final, Some(true));
        let spot = finalized.machines[0].spot.as_ref().unwrap();
        assert!(spot.finalized);
        assert_eq!(spot.actual_cost_usd.as_deref(), Some("0.412000"));

        // AWS price history unavailable: placement only, no actual cost
        let unpriced: Run = serde_json::from_value(run_json(
            serde_json::json!({"accrued_usd": "1.250000"}),
            serde_json::json!({"spot": {
                "instance_type": "g6e.xlarge",
                "availability_zone": "us-east-1f",
                "overhead_per_hour_usd": "0.010000",
                "finalized": false,
            }}),
        ))
        .unwrap();
        assert_eq!(unpriced.actual_cost_usd, None);
        let spot = unpriced.machines[0].spot.as_ref().unwrap();
        assert_eq!(spot.spot_price_per_hour_usd, None);
        assert_eq!(spot.actual_cost_usd, None);
    }

    #[test]
    fn renewals_come_at_least_four_times_per_heartbeat_window() {
        let configured = Duration::from_secs(30);
        // the default 3-minute window leaves the configured 30 s alone
        assert_eq!(lease(180).renew_interval(configured), configured);
        // the shortest window cloudlease allows forces 15 s
        assert_eq!(
            lease(60).renew_interval(configured),
            Duration::from_secs(15)
        );
    }

    #[tokio::test]
    async fn renew_async_parses_success_and_maps_refusal() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        use super::CloudleaseError;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let responses = [
                (
                    200,
                    serde_json::json!({
                        "heartbeat_deadline_at": "2026-11-25T01:03:00Z",
                        "hard_deadline_at": "2026-11-25T02:00:00Z",
                        "idle_hold_until": null,
                    })
                    .to_string(),
                ),
                (
                    410,
                    serde_json::json!({
                        "error": {
                            "code": "lease_ended",
                            "message": "lease already released",
                            "retryable": false
                        }
                    })
                    .to_string(),
                ),
            ];
            for (status, body) in responses {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf);
                let resp = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(resp.as_bytes()).unwrap();
            }
        });

        let cred: LeaseCredential = serde_json::from_value(serde_json::json!({
            "lease_id": "run_1-1",
            "token": "cll_secret",
            "api_base": format!("http://{addr}"),
            "hard_deadline_at": "2026-11-25T02:00:00Z",
            "heartbeat_ttl_secs": 180,
        }))
        .unwrap();

        let renewed = cred.renew_async().await.unwrap();
        assert_eq!(renewed.hard_deadline_at, cred.hard_deadline_at);

        let err = cred.renew_async().await.unwrap_err();
        server.join().unwrap();
        assert!(matches!(err, CloudleaseError::Refused { status: 410, .. }));
        assert!(err.is_gone());
    }
}

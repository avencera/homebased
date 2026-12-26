//! Supervise long-running agent and general task workloads and report them to a Codex thread
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

pub mod agents;
pub mod busy_retry;
pub mod callback;
pub mod cancellation;
pub mod child_thread;
pub mod cleanup;
pub mod cli;
pub mod client;
pub mod clock;
pub mod config;
pub mod container;
pub mod daemon;
pub mod dependency;
mod desktop;
pub mod domain;
pub mod envrc;
pub mod error;
pub mod events;
pub mod files;
pub mod fleet;
pub mod home;
pub(crate) mod http;
pub mod install;
pub mod invocation;
pub mod machine;
pub mod machine_wait;
pub mod memory;
pub mod message;
pub mod notify;
pub mod pool;
pub mod power;
pub mod queue;
pub mod report;
pub mod retention;
pub mod run_env;
pub mod runner;
pub mod service;
pub mod spec;
pub mod store;
pub mod submission;
pub mod t3;
pub mod task_wait;
pub mod thread_control;
pub mod thread_read;
pub mod thread_ref;
pub mod thread_title;
pub mod thread_watch;
pub mod update;
pub mod usage;
pub mod waiting;

#[cfg(test)]
mod dispatcher_tests;
#[cfg(test)]
mod test_support;

pub use domain::API_VERSION;

//! Console BFF: topology aggregation and Broker Admin reverse proxy (design/25 §6).

mod catalog;
mod config;
mod keys;
mod server;
mod topology;

pub use config::{from_env, Config};
pub use keys::{capability, env, http, paths, GAPS, IMPLEMENTED};
pub use server::{resolve_static_dir, router, serve, AppState};
pub use topology::{TopoEdge, TopoNode, Topology};

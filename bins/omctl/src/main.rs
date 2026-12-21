//! Ops CLI that speaks published Broker Admin HTTP (design/25) and Broker `/metrics`.
//!
//! Apps and SDKs still dial Proxy. This binary is the scriptable ops client of
//! the published Admin contract and the Broker Prometheus listen.

use clap::{Args, Parser, Subcommand, ValueEnum};
use om_admin::{admin, env, paths, policy, AdminClient};
use serde_json::{json, Map, Value};

/// Output encoding for Admin response bodies.
#[derive(Clone, Copy, Debug, ValueEnum)]
enum Output {
    /// Pretty-print JSON when the body parses; otherwise raw text.
    Json,
    /// Print the raw Admin body.
    Text,
}

/// Root CLI flags shared by every subcommand.
#[derive(Parser, Debug)]
#[command(
    name = "omctl",
    about = "open-message ops CLI over Broker Admin HTTP and /metrics"
)]
struct Cli {
    /// Broker Admin HTTP base URL.
    #[arg(
        long = "admin",
        env = env::OM_ADMIN_URL,
        default_value = admin::DEFAULT_ADMIN_URL,
        global = true
    )]
    admin: String,
    /// Broker Prometheus HTTP base URL (`omctl metrics`).
    #[arg(
        long = "metrics",
        env = env::OM_METRICS_URL,
        default_value = om_admin::DEFAULT_BROKER_METRICS_URL,
        global = true
    )]
    metrics: String,
    /// Bearer token matching Broker `AUTH_TOKEN` (empty disables the header).
    #[arg(long, env = env::AUTH_TOKEN, default_value = "", global = true)]
    token: String,
    /// Print JSON (default) or raw text.
    #[arg(long, value_enum, default_value_t = Output::Json, global = true)]
    output: Output,
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// GET /admin/v1/health
    Health,
    /// GET /admin/v1/stats
    Stats,
    /// GET /metrics on the Broker metrics port (not Admin)
    Metrics,
    /// GET /admin/v1/brokers
    Brokers,
    /// GET /admin/v1/load/alerts
    Alerts,
    /// POST /admin/v1/brokers/drain
    Drain,
    /// GET /admin/v1/brokers/scale-in-check
    ScaleInCheck {
        #[arg(long)]
        tenant: Option<String>,
        #[arg(long)]
        ns: Option<String>,
        #[arg(long)]
        after: Option<i32>,
    },
    /// Tenant registry PUT / DELETE
    Tenants {
        #[command(subcommand)]
        cmd: TenantCmd,
    },
    /// Namespace policy PUT / DELETE
    Namespaces {
        #[command(subcommand)]
        cmd: NamespaceCmd,
    },
    /// Topic create / delete / stats / partitions / schema
    Topics {
        #[command(subcommand)]
        cmd: TopicCmd,
    },
    /// Bundle unload / load / standby / promote
    Bundles {
        #[command(subcommand)]
        cmd: BundleCmd,
    },
    /// Create high-water GET / PUT
    Bookies {
        #[command(subcommand)]
        cmd: BookieCmd,
    },
    /// Orphan list and force-delete
    Ledgers {
        #[command(subcommand)]
        cmd: LedgerCmd,
    },
    /// Debug fault inject (requires OM_FAULT_INJECT on the Broker)
    Debug {
        #[command(subcommand)]
        cmd: DebugCmd,
    },
}

#[derive(Subcommand, Debug)]
enum TenantCmd {
    /// PUT /admin/v1/tenants/{tenant}
    Create {
        tenant: String,
        /// Optional TenantValue JSON; default `{}`.
        #[arg(long)]
        json: Option<String>,
    },
    /// DELETE /admin/v1/tenants/{tenant}
    Delete {
        tenant: String,
        #[arg(long)]
        force: bool,
    },
    /// GET /admin/v1/tenants/{tenant}/stats
    Stats { tenant: String },
}

#[derive(Subcommand, Debug)]
enum NamespaceCmd {
    /// PUT /admin/v1/namespaces/{tenant}/{ns} (durable policy)
    Create {
        tenant: String,
        ns: String,
        #[command(flatten)]
        policy: PolicyFlags,
    },
    /// PUT /admin/v1/namespaces/{tenant}/{ns}/policies
    SetPolicy {
        tenant: String,
        ns: String,
        #[command(flatten)]
        policy: PolicyFlags,
    },
    /// DELETE /admin/v1/namespaces/{tenant}/{ns}
    Delete {
        tenant: String,
        ns: String,
        #[arg(long)]
        force: bool,
    },
    /// GET /admin/v1/namespaces/{tenant}/{ns}/stats
    Stats { tenant: String, ns: String },
}

/// Namespace policy flags mapped to Admin PascalCase JSON fields.
#[derive(Args, Debug, Default)]
struct PolicyFlags {
    /// Full Admin policy JSON; flags overlay this object when set.
    #[arg(long)]
    json: Option<String>,
    #[arg(long)]
    publish_rate_msg: Option<i64>,
    #[arg(long)]
    publish_rate_byte: Option<i64>,
    #[arg(long)]
    backlog_bytes: Option<i64>,
    #[arg(long)]
    min_brokers: Option<i32>,
    #[arg(long)]
    min_bookies: Option<i32>,
    #[arg(long)]
    isolation_group: Option<String>,
    #[arg(long)]
    retention_ms: Option<i64>,
    #[arg(long)]
    ttl_ms: Option<i64>,
    #[arg(long)]
    dispatch_rate_msg: Option<i64>,
    #[arg(long)]
    persistence_e: Option<u32>,
    #[arg(long)]
    persistence_qw: Option<u32>,
    #[arg(long)]
    persistence_qa: Option<u32>,
}

#[derive(Subcommand, Debug)]
enum TopicCmd {
    /// PUT /admin/v1/topics/{topic}
    Create { topic: String },
    /// DELETE /admin/v1/topics/{topic} (`--force` uses `.../force`)
    Delete {
        topic: String,
        #[arg(long)]
        force: bool,
    },
    /// DELETE /admin/v1/topics/{topic}/subscriptions/{sub}
    DeleteSubscription { topic: String, sub: String },
    /// GET .../stats
    Stats { topic: String },
    /// GET .../internalStats
    InternalStats { topic: String },
    /// GET or PUT .../partitions
    Partitions {
        #[command(subcommand)]
        cmd: PartitionCmd,
    },
    /// GET or PUT .../schema
    Schema {
        #[command(subcommand)]
        cmd: SchemaCmd,
    },
    /// POST .../orphans/reconcile
    OrphansReconcile {
        topic: String,
        /// Optional JSON body `{ "candidates": [id, ...] }`.
        #[arg(long)]
        json: Option<String>,
    },
}

#[derive(Subcommand, Debug)]
enum PartitionCmd {
    Get {
        topic: String,
    },
    Set {
        topic: String,
        #[arg(long)]
        n: i32,
    },
}

#[derive(Subcommand, Debug)]
enum SchemaCmd {
    Get {
        topic: String,
    },
    Set {
        topic: String,
        #[arg(long, default_value = admin::SCHEMA_TYPE_BYTES)]
        type_name: String,
        #[arg(long, default_value = "")]
        data: String,
    },
}

#[derive(Subcommand, Debug)]
enum BundleCmd {
    Unload {
        tenant: String,
        ns: String,
        bundle: String,
    },
    Load {
        tenant: String,
        ns: String,
        bundle: String,
        /// Forward load to this broker id (`?broker=`).
        #[arg(long)]
        broker: Option<String>,
    },
    AssignStandby {
        tenant: String,
        ns: String,
        bundle: String,
    },
    Promote {
        tenant: String,
        ns: String,
        bundle: String,
    },
}

#[derive(Subcommand, Debug)]
enum BookieCmd {
    /// GET /admin/v1/bookies/create-highwater
    GetCreateHighwater,
    /// PUT /admin/v1/bookies/create-highwater
    SetCreateHighwater {
        #[arg(long)]
        writable_highwater: u32,
    },
}

#[derive(Subcommand, Debug)]
enum LedgerCmd {
    /// GET /admin/v1/ledgers/orphans
    Orphans,
    /// POST /admin/v1/ledgers/{id}/delete?confirm=delete
    Delete {
        id: u64,
        /// Must equal `delete`.
        #[arg(long)]
        confirm: String,
    },
}

#[derive(Subcommand, Debug)]
enum DebugCmd {
    /// GET /admin/v1/debug/fault
    FaultStatus,
    /// POST action=clear
    FaultClear,
    /// POST action=arm
    FaultArm {
        #[arg(long)]
        kind: String,
        #[arg(long, default_value_t = 1)]
        times: u64,
    },
}

/// Purpose: Parse CLI flags and run one published ops HTTP call.
///
/// Steps:
/// 1. Parse `--admin` / `--metrics` / `--token` / `--output` and the subcommand.
/// 2. Build [`AdminClient`] for Broker Admin, or for the metrics base when the command is `metrics`.
/// 3. Dispatch the subcommand, print the body, and exit non-zero on non-2xx.
///
/// Metrics scrape has no Bearer; other commands keep `--token`.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let metrics_cmd = matches!(cli.cmd, Command::Metrics);
    let client = if metrics_cmd {
        AdminClient::new(cli.metrics, String::new())?
    } else {
        AdminClient::new(cli.admin, cli.token)?
    };
    let resp = dispatch(&client, cli.cmd).await?;
    print_body(cli.output, &resp.body);
    if !resp.ok() {
        eprintln!("http status {}", resp.status);
        std::process::exit(1);
    }
    Ok(())
}

/// Purpose: Map one CLI subcommand onto a published Admin HTTP call.
///
/// Steps:
/// 1. Build the contract path / query / JSON body for `cmd`.
/// 2. Issue GET/PUT/POST/DELETE through [`AdminClient`].
/// 3. Return the raw response so [`main`] can print and set the exit code.
async fn dispatch(client: &AdminClient, cmd: Command) -> anyhow::Result<om_admin::AdminResponse> {
    Ok(match cmd {
        Command::Health => client.get(paths::HEALTH, &[]).await?,
        Command::Stats => client.get(paths::STATS, &[]).await?,
        Command::Metrics => client.get(paths::METRICS, &[]).await?,
        Command::Brokers => client.get(paths::BROKERS, &[]).await?,
        Command::Alerts => client.get(paths::LOAD_ALERTS, &[]).await?,
        Command::Drain => client.post(paths::DRAIN, &[], None).await?,
        Command::ScaleInCheck { tenant, ns, after } => {
            let mut q = Vec::new();
            if let Some(t) = tenant {
                q.push((admin::QUERY_TENANT, t));
            }
            if let Some(n) = ns {
                q.push((admin::QUERY_NS, n));
            }
            if let Some(a) = after {
                q.push((admin::QUERY_AFTER, a.to_string()));
            }
            client.get(paths::SCALE_IN_CHECK, &q).await?
        }
        Command::Tenants { cmd } => match cmd {
            TenantCmd::Create { tenant, json } => {
                let body = json.unwrap_or_else(|| "{}".into());
                client
                    .put(&om_admin::tenant(&tenant), &[], Some(&body))
                    .await?
            }
            TenantCmd::Delete { tenant, force } => {
                client
                    .delete(&om_admin::tenant(&tenant), &force_query(force))
                    .await?
            }
            TenantCmd::Stats { tenant } => {
                client.get(&om_admin::tenant_stats(&tenant), &[]).await?
            }
        },
        Command::Namespaces { cmd } => match cmd {
            NamespaceCmd::Create { tenant, ns, policy } => {
                let body = policy_json(&policy)?;
                client
                    .put(&om_admin::namespace(&tenant, &ns), &[], Some(&body))
                    .await?
            }
            NamespaceCmd::SetPolicy { tenant, ns, policy } => {
                let body = policy_json(&policy)?;
                client
                    .put(
                        &om_admin::namespace_policies(&tenant, &ns),
                        &[],
                        Some(&body),
                    )
                    .await?
            }
            NamespaceCmd::Delete { tenant, ns, force } => {
                client
                    .delete(&om_admin::namespace(&tenant, &ns), &force_query(force))
                    .await?
            }
            NamespaceCmd::Stats { tenant, ns } => {
                client
                    .get(&om_admin::namespace_stats(&tenant, &ns), &[])
                    .await?
            }
        },
        Command::Topics { cmd } => match cmd {
            TopicCmd::Create { topic } => client.put(&om_admin::topic(&topic), &[], None).await?,
            TopicCmd::Delete { topic, force } => {
                let path = if force {
                    om_admin::topic_force(&topic)
                } else {
                    om_admin::topic(&topic)
                };
                client.delete(&path, &[]).await?
            }
            TopicCmd::DeleteSubscription { topic, sub } => {
                client
                    .delete(&om_admin::topic_subscription(&topic, &sub), &[])
                    .await?
            }
            TopicCmd::Stats { topic } => {
                client.get(&om_admin::topic_stats_path(&topic), &[]).await?
            }
            TopicCmd::InternalStats { topic } => {
                client
                    .get(&om_admin::topic_internal_stats(&topic), &[])
                    .await?
            }
            TopicCmd::Partitions { cmd } => match cmd {
                PartitionCmd::Get { topic } => {
                    client.get(&om_admin::topic_partitions(&topic), &[]).await?
                }
                PartitionCmd::Set { topic, n } => {
                    client
                        .put(
                            &om_admin::topic_partitions(&topic),
                            &[(admin::QUERY_N, n.to_string())],
                            None,
                        )
                        .await?
                }
            },
            TopicCmd::Schema { cmd } => match cmd {
                SchemaCmd::Get { topic } => {
                    client.get(&om_admin::topic_schema(&topic), &[]).await?
                }
                SchemaCmd::Set {
                    topic,
                    type_name,
                    data,
                } => {
                    client
                        .put(
                            &om_admin::topic_schema(&topic),
                            &[(admin::TYPE, type_name), (admin::DATA, data)],
                            None,
                        )
                        .await?
                }
            },
            TopicCmd::OrphansReconcile { topic, json } => {
                client
                    .post(
                        &om_admin::topic_orphans_reconcile(&topic),
                        &[],
                        json.as_deref(),
                    )
                    .await?
            }
        },
        Command::Bundles { cmd } => match cmd {
            BundleCmd::Unload { tenant, ns, bundle } => {
                client
                    .post(&om_admin::bundle_unload(&tenant, &ns, &bundle), &[], None)
                    .await?
            }
            BundleCmd::Load {
                tenant,
                ns,
                bundle,
                broker,
            } => {
                let mut q = Vec::new();
                if let Some(id) = broker {
                    q.push((admin::QUERY_BROKER, id));
                }
                client
                    .post(&om_admin::bundle_load(&tenant, &ns, &bundle), &q, None)
                    .await?
            }
            BundleCmd::AssignStandby { tenant, ns, bundle } => {
                client
                    .post(
                        &om_admin::bundle_assign_standby(&tenant, &ns, &bundle),
                        &[],
                        None,
                    )
                    .await?
            }
            BundleCmd::Promote { tenant, ns, bundle } => {
                client
                    .post(&om_admin::bundle_promote(&tenant, &ns, &bundle), &[], None)
                    .await?
            }
        },
        Command::Bookies { cmd } => match cmd {
            BookieCmd::GetCreateHighwater => client.get(&om_admin::bookie_create(), &[]).await?,
            BookieCmd::SetCreateHighwater { writable_highwater } => {
                let body = json!({ (admin::WRITABLE_HIGHWATER): writable_highwater }).to_string();
                client
                    .put(&om_admin::bookie_create(), &[], Some(&body))
                    .await?
            }
        },
        Command::Ledgers { cmd } => match cmd {
            LedgerCmd::Orphans => client.get(paths::LEDGER_ORPHANS, &[]).await?,
            LedgerCmd::Delete { id, confirm } => {
                if confirm != admin::CONFIRM_DELETE {
                    anyhow::bail!("{}", admin::CONFIRM_REQUIRED);
                }
                client
                    .post(
                        &om_admin::ledger_delete(id),
                        &[(admin::QUERY_CONFIRM, confirm)],
                        None,
                    )
                    .await?
            }
        },
        Command::Debug { cmd } => match cmd {
            DebugCmd::FaultStatus => client.get(paths::DEBUG_FAULT, &[]).await?,
            DebugCmd::FaultClear => {
                let body = json!({ (admin::ACTION): admin::ACTION_CLEAR }).to_string();
                client.post(paths::DEBUG_FAULT, &[], Some(&body)).await?
            }
            DebugCmd::FaultArm { kind, times } => {
                let body = json!({
                    (admin::ACTION): admin::ACTION_ARM,
                    (admin::KIND): kind,
                    (admin::TIMES): times,
                })
                .to_string();
                client.post(paths::DEBUG_FAULT, &[], Some(&body)).await?
            }
        },
    })
}

/// Purpose: Build `?force=true` when cascade delete is requested.
fn force_query(force: bool) -> Vec<(&'static str, String)> {
    if force {
        vec![(admin::QUERY_FORCE, admin::QUERY_TRUE.to_string())]
    } else {
        Vec::new()
    }
}

/// Purpose: Merge optional `--json` with policy flags into an Admin PUT body.
///
/// Steps:
/// 1. Parse `--json` as an object, or start from `{}`.
/// 2. Overlay any set flags using published policy field names.
/// 3. Serialize the object.
fn policy_json(flags: &PolicyFlags) -> anyhow::Result<String> {
    let mut obj = match flags.json.as_deref() {
        Some(raw) => match serde_json::from_str::<Value>(raw)? {
            Value::Object(m) => m,
            other => anyhow::bail!("policy --json must be an object, got {other}"),
        },
        None => Map::new(),
    };
    if let Some(v) = flags.publish_rate_msg {
        obj.insert(policy::PUBLISH_RATE_MSG.into(), json!(v));
    }
    if let Some(v) = flags.publish_rate_byte {
        obj.insert(policy::PUBLISH_RATE_BYTE.into(), json!(v));
    }
    if let Some(v) = flags.backlog_bytes {
        obj.insert(policy::BACKLOG_BYTES.into(), json!(v));
    }
    if let Some(v) = flags.min_brokers {
        obj.insert(policy::MIN_BROKERS.into(), json!(v));
    }
    if let Some(v) = flags.min_bookies {
        obj.insert(policy::MIN_BOOKIES.into(), json!(v));
    }
    if let Some(v) = &flags.isolation_group {
        obj.insert(policy::ISOLATION_GROUP.into(), json!(v));
    }
    if let Some(v) = flags.retention_ms {
        obj.insert(policy::RETENTION_MS.into(), json!(v));
    }
    if let Some(v) = flags.ttl_ms {
        obj.insert(policy::TTL_MS.into(), json!(v));
    }
    if let Some(v) = flags.dispatch_rate_msg {
        obj.insert(policy::DISPATCH_RATE_MSG.into(), json!(v));
    }
    if let Some(v) = flags.persistence_e {
        obj.insert(policy::PERSISTENCE_E.into(), json!(v));
    }
    if let Some(v) = flags.persistence_qw {
        obj.insert(policy::PERSISTENCE_QW.into(), json!(v));
    }
    if let Some(v) = flags.persistence_qa {
        obj.insert(policy::PERSISTENCE_QA.into(), json!(v));
    }
    Ok(Value::Object(obj).to_string())
}

/// Purpose: Print an Admin body according to `--output`.
///
/// Steps: JSON mode pretty-prints parseable bodies; otherwise print raw text.
fn print_body(output: Output, body: &str) {
    match output {
        Output::Text => println!("{body}"),
        Output::Json => match serde_json::from_str::<Value>(body) {
            Ok(v) => println!(
                "{}",
                serde_json::to_string_pretty(&v).unwrap_or_else(|_| body.into())
            ),
            Err(_) => println!("{body}"),
        },
    }
}

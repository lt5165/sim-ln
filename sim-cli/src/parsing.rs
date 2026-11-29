use anyhow::anyhow;
use bitcoin::secp256k1::PublicKey;
use clap::{builder::TypedValueParser, Parser};
use log::LevelFilter;
use serde::{Deserialize, Serialize};
use simln_lib::clock::SimulationClock;
use simln_lib::probing::{start_probing, ProbingConfig};
use simln_lib::sim_node::{
    ln_node_from_graph, populate_network_graph, run_graph_snapshots, run_scorer_decay,
    ChannelPolicy, CustomRecords, Interceptor, SimGraph, SimNode, SimulatedChannel,
    SCORER_DECAY_INTERVAL,
};
use simln_lib::{
    cln, cln::ClnNode, eclair, eclair::EclairNode, ldk_server, ldk_server::LdkServerNode, lnd,
    lnd::LndNode, serializers, ActivityDefinition, Amount, Interval, LightningError, LightningNode,
    NodeId, NodeInfo, SampledWorkload, Simulation, SimulationCfg, TracePayment, WriteResults,
};
use simln_lib::{ShortChannelID, SimulationError};
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio_util::task::TaskTracker;

/// The default directory where the simulation files are stored and where the results will be written to.
pub const DEFAULT_DATA_DIR: &str = ".";

/// The default simulation file to be used by the simulator.
pub const DEFAULT_SIM_FILE: &str = "sim.json";

/// The default expected payment amount for the simulation, around ~$10 at the time of writing.
pub const DEFAULT_EXPECTED_PAYMENT_AMOUNT: u64 = 3_800_000;

/// The default minimum payment amount for random activity (1 sat). Most channels require HTLCs of at least 1 sat, so
/// smaller payments mostly fail to find a route.
pub const DEFAULT_MIN_PAYMENT_AMOUNT: u64 = 1_000;

/// The number of times over each node in the network sends its total deployed capacity in a calendar month.
pub const DEFAULT_ACTIVITY_MULTIPLIER: f64 = 2.0;

/// Default batch size to flush result data to disk
const DEFAULT_PRINT_BATCH_SIZE: u32 = 500;

/// Deserializes a f64 as long as it is positive and greater than 0.
fn deserialize_f64_greater_than_zero(x: String) -> Result<f64, String> {
    match x.parse::<f64>() {
        Ok(x) => {
            if x > 0.0 {
                Ok(x)
            } else {
                Err(format!(
                    "capacity_multiplier must be higher than 0. {x} received."
                ))
            }
        },
        Err(e) => Err(e.to_string()),
    }
}

#[derive(Parser)]
#[command(version, about)]
pub struct Cli {
    /// Path to a directory containing simulation files, and where simulation results will be stored
    #[clap(long, short, default_value = DEFAULT_DATA_DIR)]
    pub data_dir: PathBuf,
    /// Path to the simulation file to be used by the simulator
    /// This can either be an absolute path, or relative path with respect to data_dir
    #[clap(long, short, default_value = DEFAULT_SIM_FILE)]
    pub sim_file: PathBuf,
    /// Total time the simulator will be running
    #[clap(long, short)]
    pub total_time: Option<u32>,
    /// Number of activity results to batch together before printing to csv file [min: 1]
    #[clap(long, short, default_value_t = DEFAULT_PRINT_BATCH_SIZE, value_parser = clap::builder::RangedU64ValueParser::<u32>::new().range(1..u32::MAX as u64))]
    pub print_batch_size: u32,
    /// Level of verbosity of the messages displayed by the simulator.
    /// Possible values: [off, error, warn, info, debug, trace]
    #[clap(long, short, verbatim_doc_comment, default_value = "info")]
    pub log_level: LevelFilter,
    /// Expected payment amount for the random activity generator
    #[clap(long, short, default_value_t = DEFAULT_EXPECTED_PAYMENT_AMOUNT, value_parser = clap::builder::RangedU64ValueParser::<u64>::new().range(1..u64::MAX))]
    pub expected_pmt_amt: u64,
    /// Minimum payment amount for the random activity generator, in msat: smaller amounts are redrawn. Must be below
    /// --expected-pmt-amt. Set to 0 for no minimum.
    #[clap(long, default_value_t = DEFAULT_MIN_PAYMENT_AMOUNT)]
    pub min_pmt_amt: u64,
    /// Multiplier of the overall network capacity used by the random activity generator
    #[clap(long, short, default_value_t = DEFAULT_ACTIVITY_MULTIPLIER, value_parser = clap::builder::StringValueParser::new().try_map(deserialize_f64_greater_than_zero))]
    pub capacity_multiplier: f64,
    /// Do not create an output file containing the simulations results
    #[clap(long, default_value_t = false)]
    pub no_results: bool,
    /// Seed to run random activity generator deterministically
    #[clap(long, short)]
    pub fix_seed: Option<u64>,
    /// Mean per-hop latency in milliseconds to optionally introduce for payments in a simulated network. Each hop
    /// samples a Poisson-distributed delay as the HTLC is forwarded, and again as its settle or failure travels back.
    #[clap(long)]
    pub latency_ms: Option<u32>,
    /// Write a JSON snapshot of every channel's capacity, policies, balances and in-flight HTLCs to
    /// results/graph_snapshots/graph_<time_ms>.json at the start and then every this many seconds of simulation time.
    /// Only available on a simulated network, and not with --no-results.
    #[clap(long, value_parser = clap::builder::RangedU64ValueParser::<u32>::new().range(1..u32::MAX as u64))]
    pub graph_snapshot_interval: Option<u32>,
    /// Compress graph snapshots with zstd, writing graph_<time_ms>.json.zst (about 10x smaller).
    #[clap(long, default_value_t = false, requires = "graph_snapshot_interval")]
    pub graph_snapshot_zstd: bool,
    /// Run the simulated network on virtual time: time advances instantly to the next event instead of sleeping on the
    /// wall clock, so the run finishes as fast as the CPU allows and is reproducible for a given seed. Only available on
    /// a simulated network, and requires --total-time to bound the run.
    #[clap(long, default_value_t = false)]
    pub virtual_time: bool,
}

impl Cli {
    pub fn validate(&self, sim_params: &SimParams) -> Result<(), anyhow::Error> {
        // Validate that nodes and sim_graph are exclusively set
        if !sim_params.nodes.is_empty() && !sim_params.sim_network.is_empty() {
            return Err(anyhow!(
                "Simulation file cannot contain {} nodes and {} sim_graph entries, 
                simulation can only be run with real or simulated nodes not both.",
                sim_params.nodes.len(),
                sim_params.sim_network.len()
            ));
        }
        if sim_params.nodes.is_empty() && sim_params.sim_network.is_empty() {
            return Err(anyhow!(
                "Simulation file must contain nodes to run with real lightning 
                nodes or sim_graph to run with simulated nodes"
            ));
        }
        if !sim_params.nodes.is_empty() && self.latency_ms.is_some() {
            return Err(anyhow!(
                "Latency for payments is only allowed when running on a simulated network"
            ));
        }

        if self.virtual_time {
            if !sim_params.nodes.is_empty() {
                return Err(anyhow!(
                    "Virtual time is only allowed when running on a simulated network; real nodes run on wall time"
                ));
            }
            if self.total_time.is_none() {
                return Err(anyhow!(
                    "Virtual time requires --total-time, otherwise it advances forever"
                ));
            }
        }

        if self.graph_snapshot_interval.is_some() {
            if sim_params.sim_network.is_empty() {
                return Err(anyhow!(
                    "Graph snapshots are only allowed when running on a simulated network"
                ));
            }
            if self.no_results {
                return Err(anyhow!(
                    "Graph snapshots are written to the results directory, so they can't be used with --no-results"
                ));
            }
        }

        if self.min_pmt_amt >= self.expected_pmt_amt {
            return Err(anyhow!(
                "Minimum payment amount ({}) must be below the expected payment amount ({})",
                self.min_pmt_amt,
                self.expected_pmt_amt
            ));
        }

        if let Some(probing) = &sim_params.probing {
            if sim_params.sim_network.is_empty() {
                return Err(anyhow!(
                    "Background probing is only allowed when running on a simulated network"
                ));
            }
            probing.validate()?;
        }

        if sim_params.trace.is_some() {
            if sim_params.sim_network.is_empty() {
                return Err(anyhow!(
                    "Trace replay is only allowed when running on a simulated network"
                ));
            }
            if !sim_params.activity.is_empty() {
                return Err(anyhow!(
                    "Simulation file cannot contain both a trace and activity"
                ));
            }
            if !sim_params.exclude.is_empty() {
                return Err(anyhow!(
                    "List of nodes to exclude is only allowed on random activity, not with a trace"
                ));
            }
        }

        if sim_params.sampled.is_some() {
            if sim_params.sim_network.is_empty() {
                return Err(anyhow!(
                    "Sampled payments are only allowed when running on a simulated network"
                ));
            }
            if sim_params.trace.is_some() || !sim_params.activity.is_empty() {
                return Err(anyhow!(
                    "Simulation file cannot contain sampled payments together with a trace or activity"
                ));
            }
            if !sim_params.exclude.is_empty() {
                return Err(anyhow!(
                    "List of nodes to exclude is only allowed on random activity, not with sampled payments"
                ));
            }
        }

        if !sim_params.exclude.is_empty() {
            if sim_params.sim_network.is_empty() {
                return Err(anyhow!(
                    "List of nodes to exclude from sending/receiving
                    in random activity is only allowed on a simulated network"
                ));
            }

            if !sim_params.activity.is_empty() {
                return Err(anyhow!(
                    "List of nodes to exclude from sending/receiving is only allowed on random activity"
                ));
            }
        }

        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct SimParams {
    #[serde(default)]
    pub nodes: Vec<NodeConnection>,
    #[serde(default)]
    pub sim_network: Vec<NetworkParser>,
    #[serde(default)]
    pub activity: Vec<ActivityParser>,
    #[serde(default)]
    pub exclude: Vec<PublicKey>,
    /// Optional background probing configuration, only available on a simulated network.
    #[serde(default)]
    pub probing: Option<ProbingConfig>,
    /// Optional path to a CSV trace of payments to replay (`time_secs,source,destination,amount_msat`), relative to
    /// the simulation file's folder. Only available on a simulated network, and not with `activity` or `exclude`.
    #[serde(default)]
    pub trace: Option<PathBuf>,
    /// Optional sampled payments: each sender draws its payments from a pool of amounts, at a network-wide rate. Only
    /// available on a simulated network, and not with `trace`, `activity` or `exclude`.
    #[serde(default)]
    pub sampled: Option<SampledParams>,
}

/// The `sampled` section of a simulation file. Paths are relative to the simulation file's folder.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SampledParams {
    /// CSV with an `amount_msat` column: the pool of amounts that payments are drawn from.
    pub amounts: PathBuf,
    /// Optional CSV with a `source` column (public key or unique alias) listing the nodes that send. Every node sends
    /// when it is not set.
    #[serde(default)]
    pub senders: Option<PathBuf>,
    /// The average number of payments per second across the whole network, split equally between the senders.
    #[serde(default = "default_payments_per_sec")]
    pub payments_per_sec: f64,
}

fn default_payments_per_sec() -> f64 {
    2.0
}

#[derive(Debug, Deserialize)]
struct AmountRow {
    amount_msat: u64,
}

#[derive(Debug, Deserialize)]
struct SenderRow {
    #[serde(with = "serializers::serde_node_id")]
    source: NodeId,
}

/// One row of a trace CSV: `source` pays `destination` `amount_msat` (excluding routing fees) at `time_secs` after the
/// start of the simulation.
#[derive(Debug, Deserialize)]
struct TraceRow {
    time_secs: f64,
    #[serde(with = "serializers::serde_node_id")]
    source: NodeId,
    #[serde(with = "serializers::serde_node_id")]
    destination: NodeId,
    amount_msat: u64,
}

/// The payments that a simulation sends.
pub enum Payments {
    /// Defined activities, or random activity if there are none.
    Activity(Vec<ActivityDefinition>),
    /// Payments replayed from a trace.
    Trace(Vec<TracePayment>),
    /// Payments drawn from a pool of amounts.
    Sampled(SampledWorkload),
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(untagged)]
pub enum NodeConnection {
    Lnd(lnd::LndConnection),
    Cln(cln::ClnConnection),
    Eclair(eclair::EclairConnection),
    LdkServer(ldk_server::LdkServerConnection),
}

/// Data structure that is used to parse information from the simulation file. It is used to
/// create a mocked network.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NetworkParser {
    pub scid: ShortChannelID,
    pub capacity_msat: u64,
    pub node_1: ChannelPolicy,
    pub node_2: ChannelPolicy,
}

/// Data structure used to parse information from the simulation file. It allows source and destination to be
/// [NodeId], which enables the use of public keys and aliases in the simulation description.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActivityParser {
    /// The source of the payment.
    #[serde(with = "serializers::serde_node_id")]
    pub source: NodeId,
    /// The destination of the payment.
    #[serde(with = "serializers::serde_node_id")]
    pub destination: NodeId,
    /// The time in the simulation to start the payment.
    pub start_secs: Option<u16>,
    /// The number of payments to send over the course of the simulation.
    #[serde(default)]
    pub count: Option<u64>,
    /// The interval of the event, as in every how many seconds the payment is performed.
    #[serde(with = "serializers::serde_value_or_range")]
    pub interval_secs: Interval,
    /// The amount of m_sat to used in this payment.
    #[serde(with = "serializers::serde_value_or_range")]
    pub amount_msat: Amount,
}

struct ActivityValidationParams {
    pk_node_map: HashMap<PublicKey, NodeInfo>,
    alias_node_map: HashMap<String, NodeInfo>,
    graph_nodes_by_pk: HashMap<PublicKey, NodeInfo>,
    // Store graph nodes' information keyed by their alias.
    // An alias can be mapped to multiple nodes because it is not a unique identifier.
    graph_nodes_by_alias: HashMap<String, Vec<NodeInfo>>,
}

impl ActivityValidationParams {
    /// Looks up a payment source, which must be a node that we control. `kind` names the payment's origin (activity
    /// or trace) in errors.
    fn source(&self, id: &NodeId, kind: &str) -> Result<NodeInfo, LightningError> {
        // We can only map source aliases to nodes we control, so if the source alias
        // is not in alias_node_map, we fail
        match id {
            NodeId::PublicKey(pk) => self.pk_node_map.get(pk),
            NodeId::Alias(a) => self.alias_node_map.get(a),
        }
        .cloned()
        .ok_or_else(|| {
            LightningError::ValidationError(format!("{kind} source {id} not found in nodes."))
        })
    }

    /// Looks up a payment destination, which can be any node in the graph. `kind` names the payment's origin
    /// (activity or trace) in errors.
    fn destination(&self, id: &NodeId, kind: &str) -> Result<NodeInfo, LightningError> {
        let unknown =
            || LightningError::ValidationError(format!("unknown {kind} destination: {id}."));
        match id {
            NodeId::Alias(a) => {
                if let Some(node_info) = self.alias_node_map.get(a) {
                    Ok(node_info.clone())
                } else if let Some(node_infos) = self.graph_nodes_by_alias.get(a) {
                    if node_infos.len() > 1 {
                        let pks: Vec<PublicKey> = node_infos
                            .iter()
                            .map(|node_info| node_info.pubkey)
                            .collect();
                        return Err(LightningError::ValidationError(format!(
                            "Multiple nodes in the graph have the same destination alias - {}. 
                            Use one of these public keys as the destination instead - {:?}",
                            a, pks
                        )));
                    }
                    Ok(node_infos[0].clone())
                } else {
                    Err(unknown())
                }
            },
            NodeId::PublicKey(pk) => self
                .pk_node_map
                .get(pk)
                .or_else(|| self.graph_nodes_by_pk.get(pk))
                .cloned()
                .ok_or_else(unknown),
        }
    }
}

impl TryFrom<&Cli> for SimulationCfg {
    type Error = anyhow::Error;

    fn try_from(cli: &Cli) -> Result<Self, Self::Error> {
        Ok(SimulationCfg::new(
            cli.total_time,
            cli.expected_pmt_amt,
            cli.capacity_multiplier,
            if !cli.no_results {
                Some(WriteResults {
                    results_dir: mkdir(cli.data_dir.join("results"))?,
                    batch_size: cli.print_batch_size,
                })
            } else {
                None
            },
            cli.fix_seed,
        )
        .with_min_payment_msat(cli.min_pmt_amt)
        .with_graph_snapshot_zstd(cli.graph_snapshot_zstd)
        .with_graph_snapshot_interval(
            cli.graph_snapshot_interval
                .map(|secs| Duration::from_secs(secs.into())),
        ))
    }
}

struct NodeMapping {
    pk_node_map: HashMap<PublicKey, NodeInfo>,
    alias_node_map: HashMap<String, NodeInfo>,
}

/// Creates a simulation that will run on an entirely-simulated network defined in `sim_params`,
/// returning the simulation, a validated vector of any defined activities that were specified and
/// a map of all the simulated nodes in the network. Note that if `sim_params::exclude` was set,
/// the nodes will be excluded from the set of nodes actively sending/receiving random payments,
/// but they will be included in the map so that they are available for use outside of the
/// simulation.
///
/// This network can be customized by providing `interceptors` that will act on every HTLC that is
/// forwarded by the network, and setting `custom_records` which will be set as the default TLV
/// records set by the original sender of payments in their simulated `update_add_htlc`.
pub async fn create_simulation_with_network(
    cfg: SimulationCfg,
    sim_params: &SimParams,
    clock: Arc<SimulationClock>,
    tasks: TaskTracker,
    interceptors: Vec<Arc<dyn Interceptor>>,
    custom_records: CustomRecords,
) -> Result<
    (
        Simulation<SimulationClock>,
        Payments,
        HashMap<PublicKey, Arc<SimNode<SimGraph, SimulationClock>>>,
    ),
    anyhow::Error,
> {
    let SimParams {
        nodes: _,
        sim_network,
        activity: _activity,
        exclude,
        probing,
        trace,
        sampled,
    } = sim_params;

    // Convert nodes representation for parsing to SimulatedChannel
    let channels = sim_network
        .clone()
        .into_iter()
        .map(|channel| {
            let exclude_capacity = exclude.contains(&channel.node_1.pubkey)
                || exclude.contains(&channel.node_2.pubkey);
            SimulatedChannel::new(
                channel.capacity_msat,
                channel.scid,
                channel.node_1,
                channel.node_2,
                exclude_capacity,
            )
        })
        .collect::<Vec<SimulatedChannel>>();

    let mut nodes_info = HashMap::new();
    for channel in &channels {
        let (node_1_info, node_2_info) = channel.create_simulated_nodes();
        nodes_info.insert(node_1_info.pubkey, node_1_info);
        nodes_info.insert(node_2_info.pubkey, node_2_info);
    }

    let (shutdown_trigger, shutdown_listener) = triggered::trigger();

    // Setup a simulation graph that will handle propagation of payments through the network
    let simulation_graph = Arc::new(Mutex::new(
        SimGraph::new(
            channels.clone(),
            tasks.clone(),
            interceptors,
            custom_records,
            (shutdown_trigger.clone(), shutdown_listener.clone()),
        )
        .map_err(|e| SimulationError::SimulatedNetworkError(format!("{:?}", e)))?,
    ));
    let snapshotter = simulation_graph.lock().await.snapshotter();

    // Copy all simulated channels into a read-only routing graph, allowing to pathfind for
    // individual payments without locking the simulation graph (this is a duplication of the channels,
    // but the performance tradeoff is worthwhile for concurrent pathfinding).
    let routing_graph = Arc::new(
        populate_network_graph(channels, clock.clone())
            .map_err(|e| SimulationError::SimulatedNetworkError(format!("{:?}", e)))?,
    );

    // We want the full set of nodes in our graph to return to the caller so that they can take
    // custom actions on the simulated network. For the nodes we'll pass our simulation, cast them
    // to a dyn trait and exclude any nodes that shouldn't be included in random activity
    // generation.
    let nodes = ln_node_from_graph(simulation_graph, routing_graph, clock.clone()).await?;
    let mut nodes_dyn: HashMap<_, Arc<dyn LightningNode>> = nodes
        .iter()
        .map(|(pk, node)| (*pk, Arc::clone(node) as Arc<dyn LightningNode>))
        .collect();
    for pk in exclude {
        nodes_dyn.remove(pk);
    }

    let payments = match (trace, sampled) {
        (Some(path), _) => {
            Payments::Trace(get_validated_trace(&nodes_dyn, &nodes_info, path).await?)
        },
        (None, Some(sampled)) => {
            Payments::Sampled(get_validated_sampled(&nodes_dyn, &nodes_info, sampled).await?)
        },
        (None, None) => Payments::Activity(
            get_validated_activities(&nodes_dyn, nodes_info, sim_params.activity.clone()).await?,
        ),
    };

    let seed = cfg.seed();
    let graph_snapshot_zstd = cfg.graph_snapshot_zstd();
    let graph_snapshots = match (cfg.graph_snapshot_interval(), cfg.results_dir()) {
        (Some(interval), Some(results_dir)) => {
            Some((interval, mkdir(results_dir.join("graph_snapshots"))?))
        },
        (Some(_), None) => return Err(anyhow!("Graph snapshots require results to be written")),
        (None, _) => None,
    };
    let simulation = Simulation::new(
        cfg,
        nodes_dyn,
        tasks.clone(),
        clock.clone(),
        shutdown_trigger,
        shutdown_listener.clone(),
    );

    // Start background probing last, so that no probers are left running if setup fails. Probers run on the
    // simulation's task tracker until it shuts down, and log probes to the same log as the simulation's payments. Note
    // that all nodes in the simulated network (including excluded nodes) can probe, because probing is separate from
    // payment activity.
    if let Some(probing) = probing {
        start_probing(
            probing,
            &nodes,
            seed,
            simulation.event_log(),
            &tasks,
            shutdown_listener.clone(),
        )?;
    }

    if let Some((interval, dir)) = graph_snapshots {
        log::info!(
            "Writing graph snapshots every {}s to {}.",
            interval.as_secs(),
            dir.display()
        );
        tasks.spawn(run_graph_snapshots(
            snapshotter,
            clock.clone(),
            interval,
            dir,
            graph_snapshot_zstd,
            shutdown_listener.clone(),
        ));
    }

    // Decay every node's scorer on the simulation clock, as LDK's background processor does, so that what nodes learn
    // about channel liquidity fades over (simulated) time.
    tasks.spawn(run_scorer_decay(
        nodes.values().cloned().collect(),
        clock,
        SCORER_DECAY_INTERVAL,
        shutdown_listener,
    ));

    Ok((simulation, payments, nodes))
}

/// Creates a simulation to be run against a set of real lightning nodes, connecting to the nodes described in
/// `sim_params` and validating any activity described in the simulation file. The simulation is driven by `clock`,
/// which must be constructed on the runtime that will run the simulation.
pub async fn create_simulation(
    cfg: SimulationCfg,
    sim_params: &SimParams,
    clock: Arc<SimulationClock>,
    tasks: TaskTracker,
) -> Result<(Simulation<SimulationClock>, Payments), anyhow::Error> {
    let SimParams {
        nodes,
        sim_network: _sim_network,
        activity: _activity,
        exclude: _,
        probing: _,
        trace: _,
        sampled: _,
    } = sim_params;

    let (clients, clients_info) = get_clients(nodes.to_vec()).await?;
    let (shutdown_trigger, shutdown_listener) = triggered::trigger();

    let validated_activities =
        get_validated_activities(&clients, clients_info, sim_params.activity.clone()).await?;

    Ok((
        Simulation::new(
            cfg,
            clients,
            tasks,
            clock,
            shutdown_trigger,
            shutdown_listener,
        ),
        Payments::Activity(validated_activities),
    ))
}

/// Connects to the set of nodes providing, returning a map of node public keys to LightningNode implementations and
/// a map of public key to node info to be used for validation.
async fn get_clients(
    nodes: Vec<NodeConnection>,
) -> Result<
    (
        HashMap<PublicKey, Arc<dyn LightningNode>>,
        HashMap<PublicKey, NodeInfo>,
    ),
    LightningError,
> {
    let mut clients: HashMap<PublicKey, Arc<dyn LightningNode>> = HashMap::new();
    let mut clients_info: HashMap<PublicKey, NodeInfo> = HashMap::new();

    for connection in nodes {
        // We won't know the size of the dyn LightningNode at compile time, so the node is boxed into an Arc to
        // store it in the clients map.
        let node: Arc<dyn LightningNode> = match connection {
            NodeConnection::Lnd(c) => Arc::new(LndNode::new(c).await?),
            NodeConnection::Cln(c) => Arc::new(ClnNode::new(c).await?),
            NodeConnection::Eclair(c) => Arc::new(EclairNode::new(c).await?),
            NodeConnection::LdkServer(c) => Arc::new(LdkServerNode::new(c).await?),
        };

        let node_info = node.get_info().clone();

        clients.insert(node_info.pubkey, node);
        clients_info.insert(node_info.pubkey, node_info);
    }

    Ok((clients, clients_info))
}

/// Adds a lightning node to a client map and tracking maps used to lookup node pubkeys and aliases for activity
/// validation.
fn add_node_to_maps(nodes: &HashMap<PublicKey, NodeInfo>) -> Result<NodeMapping, LightningError> {
    let mut pk_node_map = HashMap::new();
    let mut alias_node_map = HashMap::new();

    for node_info in nodes.values() {
        log::info!(
            "Connected to {} - Node ID: {}.",
            node_info.alias,
            node_info.pubkey
        );

        if pk_node_map.contains_key(&node_info.pubkey) {
            return Err(LightningError::ValidationError(format!(
                "duplicated node: {}.",
                node_info.pubkey
            )));
        }

        if !node_info.alias.is_empty() {
            if alias_node_map.contains_key(&node_info.alias) {
                return Err(LightningError::ValidationError(format!(
                    "duplicated alias: {}.",
                    node_info.alias
                )));
            }

            alias_node_map.insert(node_info.alias.clone(), node_info.clone());
        }

        pk_node_map.insert(node_info.pubkey, node_info.clone());
    }

    Ok(NodeMapping {
        pk_node_map,
        alias_node_map,
    })
}

/// Validates a set of defined activities, cross-checking aliases and public keys against the set of clients that
/// have been configured.
async fn validate_activities(
    activity: Vec<ActivityParser>,
    activity_validation_params: ActivityValidationParams,
) -> Result<Vec<ActivityDefinition>, LightningError> {
    let mut validated_activities = vec![];

    // Make all the activities identifiable by PK internally
    for act in activity.into_iter() {
        let source = activity_validation_params.source(&act.source, "activity")?;
        let destination = activity_validation_params.destination(&act.destination, "activity")?;

        validated_activities.push(ActivityDefinition {
            source,
            destination,
            interval_secs: act.interval_secs,
            start_secs: act.start_secs,
            count: act.count,
            amount_msat: act.amount_msat,
        });
    }

    Ok(validated_activities)
}

fn read_sim_path(data_dir: PathBuf, sim_file: PathBuf) -> anyhow::Result<PathBuf> {
    if sim_file.exists() {
        Ok(sim_file)
    } else if sim_file.is_relative() {
        let sim_path = data_dir.join(sim_file);
        if sim_path.exists() {
            Ok(sim_path)
        } else {
            log::info!("Simulation file '{}' does not exist.", sim_path.display());
            select_sim_file(data_dir)
        }
    } else {
        log::info!("Simulation file '{}' does not exist.", sim_file.display());
        select_sim_file(data_dir)
    }
}

pub fn select_sim_file(data_dir: PathBuf) -> anyhow::Result<PathBuf> {
    let sim_files = std::fs::read_dir(data_dir.clone())?
        .filter_map(|f| {
            f.ok().and_then(|f| {
                if f.path().extension()?.to_str()? == "json" {
                    f.file_name().into_string().ok()
                } else {
                    None
                }
            })
        })
        .collect::<Vec<_>>();

    if sim_files.is_empty() {
        anyhow::bail!(
            "no simulation files found in {}.",
            data_dir.canonicalize()?.display()
        );
    }

    let selection = dialoguer::Select::new()
        .with_prompt(format!(
            "Select a simulation file. Found these in {}",
            data_dir.canonicalize()?.display()
        ))
        .items(&sim_files)
        .default(0)
        .interact()?;

    Ok(data_dir.join(sim_files[selection].clone()))
}

fn mkdir(dir: PathBuf) -> anyhow::Result<PathBuf> {
    fs::create_dir_all(&dir)?;
    Ok(dir)
}

pub fn parse_sim_params(cli: &Cli) -> anyhow::Result<SimParams> {
    let sim_path = read_sim_path(cli.data_dir.clone(), cli.sim_file.clone())?;
    let mut sim_params: SimParams = serde_json::from_str(&std::fs::read_to_string(&sim_path)?).map_err(|e| {
        anyhow!(
            "Could not deserialize node connection data or activity description from simulation file (line {}, col {}, err: {}).",
            e.line(),
            e.column(),
            e.to_string()
        )
        })?;

    // A relative trace path is relative to the simulation file, not the working directory.
    if let Some(trace) = &sim_params.trace {
        if trace.is_relative() {
            let dir = sim_path.parent().unwrap_or(std::path::Path::new(""));
            sim_params.trace = Some(dir.join(trace));
        }
    }
    if let Some(sampled) = &mut sim_params.sampled {
        let dir = sim_path.parent().unwrap_or(std::path::Path::new(""));
        if sampled.amounts.is_relative() {
            sampled.amounts = dir.join(&sampled.amounts);
        }
        if let Some(senders) = &sampled.senders {
            if senders.is_relative() {
                sampled.senders = Some(dir.join(senders));
            }
        }
    }
    Ok(sim_params)
}

pub async fn get_validated_activities(
    clients: &HashMap<PublicKey, Arc<dyn LightningNode>>,
    nodes_info: HashMap<PublicKey, NodeInfo>,
    activity: Vec<ActivityParser>,
) -> Result<Vec<ActivityDefinition>, LightningError> {
    let activity_validation_params = get_validation_params(clients, &nodes_info).await?;
    validate_activities(activity.to_vec(), activity_validation_params).await
}

/// Reads a trace CSV and checks every row, returning its payments. Sources must be nodes that we control and
/// destinations nodes in the graph (by public key or unique alias); times must be finite and not negative, and are
/// rounded to the millisecond.
pub async fn get_validated_trace(
    clients: &HashMap<PublicKey, Arc<dyn LightningNode>>,
    nodes_info: &HashMap<PublicKey, NodeInfo>,
    path: &std::path::Path,
) -> anyhow::Result<Vec<TracePayment>> {
    let params = get_validation_params(clients, nodes_info).await?;
    let mut reader = csv::Reader::from_path(path)
        .map_err(|e| anyhow!("Could not open trace {}: {e}", path.display()))?;

    let mut trace = Vec::new();
    for (i, row) in reader.deserialize::<TraceRow>().enumerate() {
        // Line 1 is the header.
        let line = i + 2;
        let row = row.map_err(|e| anyhow!("Trace {} line {line}: {e}", path.display()))?;
        if !row.time_secs.is_finite() || row.time_secs < 0.0 {
            anyhow::bail!(
                "Trace {} line {line}: time_secs must be a non-negative number, got {}",
                path.display(),
                row.time_secs
            );
        }
        trace.push(TracePayment {
            time: Duration::from_millis((row.time_secs * 1000.0).round() as u64),
            source: params
                .source(&row.source, "trace")
                .map_err(|e| anyhow!("Trace {} line {line}: {e}", path.display()))?,
            destination: params
                .destination(&row.destination, "trace")
                .map_err(|e| anyhow!("Trace {} line {line}: {e}", path.display()))?,
            amount_msat: row.amount_msat,
        });
    }

    log::info!(
        "Read {} payments from trace {}.",
        trace.len(),
        path.display()
    );
    Ok(trace)
}

/// Reads the files of the `sampled` section: the pool of amounts, which must all be non-zero, and the senders (if
/// listed), which must be nodes that we control.
pub async fn get_validated_sampled(
    clients: &HashMap<PublicKey, Arc<dyn LightningNode>>,
    nodes_info: &HashMap<PublicKey, NodeInfo>,
    sampled: &SampledParams,
) -> anyhow::Result<SampledWorkload> {
    let path = &sampled.amounts;
    let mut reader = csv::Reader::from_path(path)
        .map_err(|e| anyhow!("Could not open amounts {}: {e}", path.display()))?;
    let mut amounts_msat = Vec::new();
    for (i, row) in reader.deserialize::<AmountRow>().enumerate() {
        let line = i + 2;
        let row = row.map_err(|e| anyhow!("Amounts {} line {line}: {e}", path.display()))?;
        if row.amount_msat == 0 {
            anyhow::bail!(
                "Amounts {} line {line}: amount_msat must be non-zero",
                path.display()
            );
        }
        amounts_msat.push(row.amount_msat);
    }
    log::info!(
        "Read {} amounts from {}.",
        amounts_msat.len(),
        path.display()
    );

    let senders = match &sampled.senders {
        Some(path) => {
            let params = get_validation_params(clients, nodes_info).await?;
            let mut reader = csv::Reader::from_path(path)
                .map_err(|e| anyhow!("Could not open senders {}: {e}", path.display()))?;
            let mut senders = Vec::new();
            for (i, row) in reader.deserialize::<SenderRow>().enumerate() {
                let line = i + 2;
                let row =
                    row.map_err(|e| anyhow!("Senders {} line {line}: {e}", path.display()))?;
                let source = params
                    .source(&row.source, "sampled payment")
                    .map_err(|e| anyhow!("Senders {} line {line}: {e}", path.display()))?;
                senders.push(source.pubkey);
            }
            log::info!("Read {} senders from {}.", senders.len(), path.display());
            Some(senders)
        },
        None => None,
    };

    Ok(SampledWorkload {
        amounts_msat,
        senders,
        payments_per_sec: sampled.payments_per_sec,
    })
}

/// Builds the node lookups used to validate activity and traces: the nodes we control (`nodes_info`) and every node
/// in the graph, by public key and by alias.
async fn get_validation_params(
    clients: &HashMap<PublicKey, Arc<dyn LightningNode>>,
    nodes_info: &HashMap<PublicKey, NodeInfo>,
) -> Result<ActivityValidationParams, LightningError> {
    // We need to be able to look up destination nodes in the graph, because we allow defined activities to send to
    // nodes that we do not control. To do this, we can just grab the first node in our map and perform the lookup.
    let graph = match clients.values().next() {
        Some(client) => client
            .get_graph()
            .await
            .map_err(|e| LightningError::GetGraphError(format!("Error getting graph {:?}", e))),
        None => Err(LightningError::GetGraphError("Graph is empty".to_string())),
    }?;
    let mut graph_nodes_by_alias: HashMap<String, Vec<NodeInfo>> = HashMap::new();

    for node in &graph.nodes_by_pk {
        graph_nodes_by_alias
            .entry(node.1.alias.clone())
            .or_default()
            .push(node.1.clone());
    }

    let NodeMapping {
        pk_node_map,
        alias_node_map,
    } = add_node_to_maps(nodes_info)?;

    Ok(ActivityValidationParams {
        pk_node_map,
        alias_node_map,
        graph_nodes_by_pk: graph.nodes_by_pk,
        graph_nodes_by_alias,
    })
}

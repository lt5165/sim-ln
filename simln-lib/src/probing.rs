//! Background probing for training the payment scorers of simulated nodes.
//!
//! Lightning nodes only learn about the liquidity of channels in the network by trying to send payments through them.
//! Background probing sends probes (payments that can't be settled by the recipient) to learn about the live state of
//! channels, which trains the node's scorer and improves the routes that it picks for real payments.
//!
//! This module is a port of LDK Node's background probing service (`ldk-node/src/probing.rs`) to the simulated
//! network. It provides the [`ProbingStrategy`] trait and LDK Node's two built-in strategies, [`HighDegreeStrategy`]
//! and [`RandomWalkStrategy`]. Probes are sent with [`SimNode::probe`], which updates the node's scorer in the same
//! way that LDK's background processor handles probe events.
//!
//! Differences from LDK Node, which are specific to the simulated network:
//! - Time is read from the simulation's [`Clock`], so that probing works with sped-up or virtual time.
//! - Randomness is drawn from a per-node seeded RNG, so that runs are reproducible when a seed is provided.
//! - [`HighDegreeStrategy`] breaks ties between nodes of equal degree by node id (for reproducibility) and skips the
//!   probing node itself.
//! - [`RandomWalkStrategy`] never reuses a channel within a path, because the simulated network treats the same payment
//!   hash being added to a channel twice as a critical error.

// Portions of this file are adapted from LDK Node (https://github.com/lightningdevkit/ldk-node), which is licensed
// under either of the Apache License, Version 2.0 or the MIT license, at your option.

use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bitcoin::secp256k1::PublicKey;
use lightning::routing::gossip::{ChannelUpdateInfo, NodeId, ReadOnlyNetworkGraph};
use lightning::routing::router::{Path, RouteHop, MAX_PATH_LENGTH_ESTIMATE};
use lightning::routing::scoring::ProbabilisticScoringFeeParameters;
use lightning::types::features::{ChannelFeatures, NodeFeatures};
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use tokio::select;
use tokio_util::task::TaskTracker;
use triggered::Listener;

use crate::clock::Clock;
use crate::event_log::{BdaBalanceRecord, EventLog, ProbeBalanceRecord};
use crate::sim_node::{
    find_payment_route_with_params, LocalChannel, ProbeResult, SimNetwork, SimNode,
};
use crate::{LightningNode, PaymentOutcome, SimulationError};

/// Default interval between probe attempts, in seconds. Matches LDK Node.
pub const DEFAULT_PROBING_INTERVAL_SECS: u64 = 10;
/// Default maximum amount that may be locked in a node's in-flight probes at any time. Matches LDK Node.
pub const DEFAULT_MAX_PROBE_LOCKED_MSAT: u64 = 100_000_000;
/// Default lower bound for randomly chosen probe amounts. Matches LDK Node.
pub const DEFAULT_MIN_PROBE_AMOUNT_MSAT: u64 = 1_000_000;
/// Default upper bound for randomly chosen probe amounts. Matches LDK Node.
pub const DEFAULT_MAX_PROBE_AMOUNT_MSAT: u64 = 10_000_000;
/// Default time that a node stays ineligible for [`HighDegreeStrategy`] after being probed. Matches LDK Node.
pub const DEFAULT_PROBED_NODE_COOLDOWN_SECS: u64 = 60 * 60;

/// Which built-in probing strategy to use, with its strategy-specific settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProbingStrategyConfig {
    /// Use [`HighDegreeStrategy`], cycling through the `top_node_count` most-connected nodes.
    HighDegree { top_node_count: usize },
    /// Use [`RandomWalkStrategy`], with paths of at most `max_hops` hops.
    RandomWalk { max_hops: usize },
    /// Use [`BalanceDiscoveryStrategy`]: measure channel balances by binary search with probes, reading where each
    /// probe failed from its error (the error-message "oracle" balance discovery attack).
    BalanceDiscovery {
        /// The most hops from the probing node to the start of a target channel. 1 only targets channels that start
        /// at one of the node's peers (the 2-hop setup of the attack in the literature).
        #[serde(default = "default_bda_max_hops_to_target")]
        max_hops_to_target: usize,
        /// A search stops once the balance is known to within this many msat.
        #[serde(default = "default_bda_precision_msat")]
        precision_msat: u64,
        /// The most channels that are searched at the same time.
        #[serde(default = "default_bda_max_concurrent_searches")]
        max_concurrent_searches: usize,
        /// A search is abandoned after this many probes that say nothing about the target channel (e.g. a failure at
        /// an earlier hop).
        #[serde(default = "default_bda_max_inconclusive")]
        max_inconclusive: u32,
        /// Re-measure a channel by first checking whether its last measurement still holds (two probes), instead of
        /// searching from scratch. Off by default, which is the attack as published.
        #[serde(default)]
        incremental: bool,
    },
}

/// Default for [`ProbingStrategyConfig::BalanceDiscovery`]'s `max_hops_to_target`.
pub const DEFAULT_BDA_MAX_HOPS_TO_TARGET: usize = 1;
/// Default for [`ProbingStrategyConfig::BalanceDiscovery`]'s `precision_msat`: 1 sat.
pub const DEFAULT_BDA_PRECISION_MSAT: u64 = 1_000;
/// Default for [`ProbingStrategyConfig::BalanceDiscovery`]'s `max_concurrent_searches`.
pub const DEFAULT_BDA_MAX_CONCURRENT_SEARCHES: usize = 100;
/// Default for [`ProbingStrategyConfig::BalanceDiscovery`]'s `max_inconclusive`.
pub const DEFAULT_BDA_MAX_INCONCLUSIVE: u32 = 3;

fn default_bda_max_hops_to_target() -> usize {
    DEFAULT_BDA_MAX_HOPS_TO_TARGET
}

fn default_bda_precision_msat() -> u64 {
    DEFAULT_BDA_PRECISION_MSAT
}

fn default_bda_max_concurrent_searches() -> usize {
    DEFAULT_BDA_MAX_CONCURRENT_SEARCHES
}

fn default_bda_max_inconclusive() -> u32 {
    DEFAULT_BDA_MAX_INCONCLUSIVE
}

/// Configuration for background probing in a simulated network, read from the `probing` section of a simulation file.
/// Every field other than `strategy` is optional, with defaults that match LDK Node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbingConfig {
    /// The probing strategy to use.
    pub strategy: ProbingStrategyConfig,
    /// The nodes that run background probing. If empty, every node in the simulated network probes.
    #[serde(default)]
    pub nodes: Vec<PublicKey>,
    /// The interval between probe attempts for each probing node.
    #[serde(default = "default_interval_secs")]
    pub interval_secs: u64,
    /// The interval between probe attempts in milliseconds, for intervals shorter than a second. If set, it is used
    /// instead of `interval_secs`.
    #[serde(default)]
    pub interval_ms: Option<u64>,
    /// The maximum amount that may be locked in each node's in-flight probes at any time.
    #[serde(default = "default_max_locked_msat")]
    pub max_locked_msat: u64,
    /// The lower bound for randomly chosen probe amounts.
    #[serde(default = "default_min_amount_msat")]
    pub min_amount_msat: u64,
    /// The upper bound for randomly chosen probe amounts.
    #[serde(default = "default_max_amount_msat")]
    pub max_amount_msat: u64,
    /// How long a node stays ineligible after being probed. Only applies to [`HighDegreeStrategy`].
    #[serde(default = "default_cooldown_secs")]
    pub cooldown_secs: u64,
    /// A penalty applied to recently probed channels when finding probe routes, which encourages path diversity. Only
    /// applies to [`HighDegreeStrategy`]. If unset, no penalty is applied.
    #[serde(default)]
    pub diversity_penalty_msat: Option<u64>,
}

fn default_interval_secs() -> u64 {
    DEFAULT_PROBING_INTERVAL_SECS
}

fn default_max_locked_msat() -> u64 {
    DEFAULT_MAX_PROBE_LOCKED_MSAT
}

fn default_min_amount_msat() -> u64 {
    DEFAULT_MIN_PROBE_AMOUNT_MSAT
}

fn default_max_amount_msat() -> u64 {
    DEFAULT_MAX_PROBE_AMOUNT_MSAT
}

fn default_cooldown_secs() -> u64 {
    DEFAULT_PROBED_NODE_COOLDOWN_SECS
}

impl ProbingConfig {
    /// Creates a config for the strategy provided, with every other setting at its default.
    pub fn new(strategy: ProbingStrategyConfig) -> Self {
        Self {
            strategy,
            nodes: vec![],
            interval_secs: DEFAULT_PROBING_INTERVAL_SECS,
            interval_ms: None,
            max_locked_msat: DEFAULT_MAX_PROBE_LOCKED_MSAT,
            min_amount_msat: DEFAULT_MIN_PROBE_AMOUNT_MSAT,
            max_amount_msat: DEFAULT_MAX_PROBE_AMOUNT_MSAT,
            cooldown_secs: DEFAULT_PROBED_NODE_COOLDOWN_SECS,
            diversity_penalty_msat: None,
        }
    }

    /// Validates that the config's values are usable.
    pub fn validate(&self) -> Result<(), SimulationError> {
        let err = |msg: &str| Err(SimulationError::ProbingConfigError(msg.to_string()));

        if self.interval_secs == 0 {
            return err("interval_secs must be at least 1");
        }
        if self.interval_ms == Some(0) {
            return err("interval_ms must be at least 1");
        }
        if self.min_amount_msat == 0 {
            return err("min_amount_msat must be greater than 0");
        }
        if self.min_amount_msat > self.max_amount_msat {
            return err("min_amount_msat must not exceed max_amount_msat");
        }
        if let ProbingStrategyConfig::HighDegree { top_node_count: 0 } = self.strategy {
            return err("top_node_count must be at least 1");
        }
        if let ProbingStrategyConfig::BalanceDiscovery {
            max_hops_to_target,
            precision_msat,
            max_concurrent_searches,
            max_inconclusive,
            ..
        } = self.strategy
        {
            // The target channel adds one more hop to the path.
            if max_hops_to_target == 0 || max_hops_to_target >= MAX_PATH_LENGTH_ESTIMATE as usize {
                return err(&format!(
                    "max_hops_to_target must be between 1 and {}",
                    MAX_PATH_LENGTH_ESTIMATE - 1
                ));
            }
            if precision_msat == 0 {
                return err("precision_msat must be at least 1");
            }
            if max_concurrent_searches == 0 {
                return err("max_concurrent_searches must be at least 1");
            }
            if max_inconclusive == 0 {
                return err("max_inconclusive must be at least 1");
            }
        }

        Ok(())
    }

    /// The interval between probe attempts: `interval_ms` if set, otherwise `interval_secs`.
    pub fn interval(&self) -> Duration {
        match self.interval_ms {
            Some(ms) => Duration::from_millis(ms),
            None => Duration::from_secs(self.interval_secs),
        }
    }
}

impl ProbingStrategyConfig {
    /// The strategy's name, as written in the simulation file and in the `strategy` column of the logs.
    pub fn name(&self) -> &'static str {
        match self {
            ProbingStrategyConfig::HighDegree { .. } => "high_degree",
            ProbingStrategyConfig::RandomWalk { .. } => "random_walk",
            ProbingStrategyConfig::BalanceDiscovery { .. } => "balance_discovery",
        }
    }
}

/// The `probing` section of a simulation file: which nodes probe, and with which strategy and settings.
///
/// Two forms are accepted:
/// - A single [ProbingConfig] (an object with `strategy`): its `nodes` probe with it, or every node if `nodes` is
///   empty.
/// - An object with `groups` and `default`. Each group is a [ProbingConfig] that must list its `nodes`, and a node can
///   only be in one group. `default` applies to every node that isn't in a group: either `"none"` (they don't probe)
///   or a [ProbingConfig] without `nodes` (they probe with it).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "serde_json::Value")]
pub struct ProbingSetup {
    /// The settings for nodes that aren't in a group, or `None` if they don't probe.
    pub default: Option<ProbingConfig>,
    /// Groups of nodes, each with its own settings.
    pub groups: Vec<ProbingConfig>,
}

/// The `default` of a [ProbingSetup] in a simulation file.
#[derive(Deserialize)]
#[serde(untagged)]
enum ProbingDefault {
    None(String),
    Probe(ProbingConfig),
}

/// The grouped form of a [ProbingSetup] in a simulation file.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProbingGroups {
    default: Option<serde_json::Value>,
    #[serde(default)]
    groups: Vec<ProbingConfig>,
}

impl TryFrom<serde_json::Value> for ProbingSetup {
    type Error = String;

    fn try_from(value: serde_json::Value) -> Result<Self, Self::Error> {
        // The single-strategy form.
        if value.get("strategy").is_some() {
            let config: ProbingConfig = serde_json::from_value(value).map_err(|e| e.to_string())?;
            return Ok(if config.nodes.is_empty() {
                ProbingSetup {
                    default: Some(config),
                    groups: vec![],
                }
            } else {
                ProbingSetup {
                    default: None,
                    groups: vec![config],
                }
            });
        }

        let parsed: ProbingGroups = serde_json::from_value(value).map_err(|e| {
            format!(
                "expected a probing config with \"strategy\", or \"groups\" and \"default\": {e}"
            )
        })?;
        let default = match parsed.default {
            None => {
                return Err(
                    "probing groups need a \"default\" for the nodes that aren't in a group: \
                            \"none\", or a probing config without \"nodes\""
                        .to_string(),
                )
            },
            Some(value) => match serde_json::from_value(value).map_err(|e| {
                format!("probing \"default\" must be \"none\" or a probing config: {e}")
            })? {
                ProbingDefault::None(s) if s == "none" => None,
                ProbingDefault::None(s) => {
                    return Err(format!(
                        "probing \"default\" must be \"none\" or a probing config, got \"{s}\""
                    ))
                },
                ProbingDefault::Probe(config) => {
                    if !config.nodes.is_empty() {
                        return Err(
                            "the probing \"default\" applies to every node that isn't in a group, so it can't \
                             list \"nodes\""
                                .to_string(),
                        );
                    }
                    Some(config)
                },
            },
        };
        Ok(ProbingSetup {
            default,
            groups: parsed.groups,
        })
    }
}

impl ProbingSetup {
    /// Validates every group and the default, that every group lists nodes, and that no node is in two groups.
    pub fn validate(&self) -> Result<(), SimulationError> {
        let mut seen = std::collections::HashSet::new();
        for (i, group) in self.groups.iter().enumerate() {
            group.validate()?;
            if group.nodes.is_empty() {
                return Err(SimulationError::ProbingConfigError(format!(
                    "probing group {i} lists no nodes"
                )));
            }
            for node in &group.nodes {
                if !seen.insert(*node) {
                    return Err(SimulationError::ProbingConfigError(format!(
                        "node {node} is in more than one probing group"
                    )));
                }
            }
        }
        if let Some(default) = &self.default {
            default.validate()?;
        }
        Ok(())
    }

    /// Returns the settings that each node probes with, sorted by public key: the node's group, or the default for
    /// nodes that aren't in a group. Nodes that don't probe are left out. Every node in a group must be in `nodes`.
    pub fn assignments<'a>(
        &'a self,
        nodes: &[PublicKey],
    ) -> Result<Vec<(PublicKey, &'a ProbingConfig)>, SimulationError> {
        let known: std::collections::HashSet<&PublicKey> = nodes.iter().collect();
        let mut by_node = HashMap::new();
        for group in &self.groups {
            for node in &group.nodes {
                if !known.contains(node) {
                    return Err(SimulationError::ProbingConfigError(format!(
                        "probing node {node} not found in simulated network"
                    )));
                }
                by_node.insert(*node, group);
            }
        }

        let mut assigned: Vec<(PublicKey, &ProbingConfig)> = nodes
            .iter()
            .filter_map(|pk| {
                by_node
                    .get(pk)
                    .copied()
                    .or(self.default.as_ref())
                    .map(|config| (*pk, config))
            })
            .collect();
        assigned.sort_by_key(|(pk, _)| *pk);
        Ok(assigned)
    }
}

/// The CLTV expiry delta used for the final hop of probes that are built by hand. This matches the final CLTV delta
/// used for payments in the simulated network.
const FINAL_CLTV_EXPIRY_DELTA: u32 = 0;

/// Default multiplier used to avoid probing with a large share of a first hop's outbound liquidity: a path is skipped
/// if the first hop can send less than `path_value * DEFAULT_LIQUIDITY_LIMIT_MULTIPLIER`. Matches LDK Node.
pub const DEFAULT_LIQUIDITY_LIMIT_MULTIPLIER: u64 = 3;

/// A strategy that decides which path a node should probe next.
#[async_trait]
pub trait ProbingStrategy: Send + Sync {
    /// Returns the next path to probe, or `None` to skip this tick.
    async fn next_probe(&self) -> Option<Path>;

    /// The strategy's name, as written in the `strategy` column of the logs.
    fn name(&self) -> &'static str;

    /// Called once for every path returned by [`ProbingStrategy::next_probe`], when its outcome is known: with the
    /// probe's result once it resolves, or `None` if it was never sent (over the locked-liquidity budget) or never
    /// resolved (the simulation shut down). Strategies that don't adapt to results can ignore it.
    async fn on_probe_result(&self, _path: &Path, _result: Option<&ProbeResult>) {}
}

/// Creates the RNG used by a node's probing strategy. If a seed is provided, it is salted with the node's public key
/// (so each node gets a different sequence) and a probing-specific salt (so that probing does not share a sequence
/// with random activity generation).
pub(crate) fn probing_rng(seed: Option<u64>, node: &PublicKey) -> ChaCha8Rng {
    match seed {
        Some(seed) => {
            let mut hasher = DefaultHasher::new();
            node.serialize().hash(&mut hasher);
            seed.hash(&mut hasher);
            b"background-probing".hash(&mut hasher);
            ChaCha8Rng::seed_from_u64(hasher.finish())
        },
        None => ChaCha8Rng::from_entropy(),
    }
}

/// Returns a node's probing start offset, drawn uniformly from `[0, interval)` to the millisecond. Real nodes start
/// probing whenever they come online, so their probes are spread across the interval rather than all sent at the same
/// instant. If a seed is provided, the offset is deterministic, and drawn from its own sequence (salted with the node's
/// public key and an offset-specific salt) so that it is independent of the node's probing strategy.
pub(crate) fn probing_start_offset(
    seed: Option<u64>,
    node: &PublicKey,
    interval: Duration,
) -> Duration {
    let interval_ms = interval.as_millis() as u64;
    if interval_ms == 0 {
        return Duration::ZERO;
    }
    let mut rng = match seed {
        Some(seed) => {
            let mut hasher = DefaultHasher::new();
            node.serialize().hash(&mut hasher);
            seed.hash(&mut hasher);
            b"probing-start-offset".hash(&mut hasher);
            ChaCha8Rng::seed_from_u64(hasher.finish())
        },
        None => ChaCha8Rng::from_entropy(),
    };
    Duration::from_millis(rng.gen_range(0..interval_ms))
}

/// Returns a random value in the inclusive range `[min, max]`.
fn random_range(rng: &StdMutex<ChaCha8Rng>, min: u64, max: u64) -> u64 {
    debug_assert!(min <= max);
    rng.lock()
        .unwrap_or_else(|e| e.into_inner())
        .gen_range(min..=max)
}

/// Probes toward the most-connected nodes in the graph.
///
/// On each tick the strategy reads the graph, sorts nodes by channel count, and picks the highest-degree node from
/// the top `top_node_count` that has not been probed within `cooldown`. Nodes probed more recently are skipped so that
/// the strategy spreads across the top nodes. If all top nodes are on cooldown, the cooldown map is cleared and a new
/// cycle begins immediately.
///
/// The route to the chosen node is found with the node's own scorer, so probes follow the routes that real payments
/// would take. The probe amount is chosen uniformly at random from `[min_amount_msat, max_amount_msat]`.
pub struct HighDegreeStrategy<T: SimNetwork, C: Clock> {
    node: Arc<SimNode<T, C>>,
    /// Fee parameters used for pathfinding, which may include a probing diversity penalty. These are only used for
    /// probing, so they don't affect the routes picked for real payments.
    fee_params: ProbabilisticScoringFeeParameters,
    /// How many of the highest-degree nodes to cycle through.
    pub top_node_count: usize,
    /// Lower bound for the randomly chosen probe amount.
    pub min_amount_msat: u64,
    /// Upper bound for the randomly chosen probe amount.
    pub max_amount_msat: u64,
    /// How long a node stays ineligible after being probed.
    pub cooldown: Duration,
    /// Skip a path when the first-hop outbound liquidity is less than `path_value * liquidity_limit_multiplier`.
    pub liquidity_limit_multiplier: u64,
    /// Nodes probed recently, with the (simulation) time they were last probed.
    recently_probed: StdMutex<HashMap<NodeId, SystemTime>>,
    rng: StdMutex<ChaCha8Rng>,
}

impl<T: SimNetwork, C: Clock> HighDegreeStrategy<T, C> {
    /// Creates a new high-degree probing strategy. If `diversity_penalty_msat` is set, the scorer will penalize
    /// channels that have been recently probed when finding probe routes, encouraging path diversity.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        node: Arc<SimNode<T, C>>,
        top_node_count: usize,
        min_amount_msat: u64,
        max_amount_msat: u64,
        cooldown: Duration,
        liquidity_limit_multiplier: u64,
        diversity_penalty_msat: Option<u64>,
        seed: Option<u64>,
    ) -> Self {
        assert!(
            min_amount_msat <= max_amount_msat,
            "min_amount_msat must not exceed max_amount_msat"
        );

        let mut fee_params = ProbabilisticScoringFeeParameters::default();
        if let Some(penalty) = diversity_penalty_msat {
            fee_params.probing_diversity_penalty_msat = penalty;
        }

        let rng = StdMutex::new(probing_rng(seed, &node.get_info().pubkey));
        Self {
            node,
            fee_params,
            top_node_count,
            min_amount_msat,
            max_amount_msat,
            cooldown,
            liquidity_limit_multiplier,
            recently_probed: StdMutex::new(HashMap::new()),
            rng,
        }
    }

    /// Picks the next node to probe toward, recording it as probed.
    fn next_target(&self) -> Option<NodeId> {
        let our_node_id = NodeId::from_pubkey(&self.node.get_info().pubkey);

        let mut nodes_by_degree: Vec<(NodeId, usize)> = {
            let graph = self.node.pathfinding_graph.read_only();
            graph
                .nodes()
                .unordered_iter()
                .filter(|(id, _)| **id != our_node_id)
                .map(|(id, info)| (*id, info.channels.len()))
                .collect()
        };

        if nodes_by_degree.is_empty() {
            return None;
        }

        // Sort by degree (highest first), breaking ties by node id so that the order is reproducible.
        nodes_by_degree.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        let top_node_count = self.top_node_count.min(nodes_by_degree.len());
        let now = self.node.clock.now();

        let mut probed = self
            .recently_probed
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        probed.retain(|_, probed_at| {
            now.duration_since(*probed_at)
                .map(|elapsed| elapsed < self.cooldown)
                .unwrap_or(true)
        });

        // If all top nodes are on cooldown, reset and start a new cycle.
        let final_node_id = match nodes_by_degree[..top_node_count]
            .iter()
            .find(|(node_id, _)| !probed.contains_key(node_id))
        {
            Some((node_id, _)) => *node_id,
            None => {
                probed.clear();
                nodes_by_degree[0].0
            },
        };

        probed.insert(final_node_id, now);
        Some(final_node_id)
    }
}

#[async_trait]
impl<T: SimNetwork, C: Clock> ProbingStrategy for HighDegreeStrategy<T, C> {
    fn name(&self) -> &'static str {
        "high_degree"
    }

    async fn next_probe(&self) -> Option<Path> {
        let final_node = PublicKey::try_from(self.next_target()?).ok()?;
        let amount_msat = random_range(&self.rng, self.min_amount_msat, self.max_amount_msat);

        let path = {
            let scorer = self.node.scorer.read().ok()?;
            let route = find_payment_route_with_params(
                &self.node.get_info().pubkey,
                final_node,
                amount_msat,
                &self.node.pathfinding_graph,
                &scorer,
                &self.fee_params,
            )
            .ok()?;
            route.paths.into_iter().next()?
        };

        if path.hops.len() < 2 && path.blinded_tail.is_none() {
            return None;
        }

        // Liquidity-limit check (mirrors LDK's send_preflight_probes): skip the path when the first-hop outbound
        // liquidity is less than path_value * liquidity_limit_multiplier.
        let first_hop_scid = path.hops.first()?.short_channel_id;
        let local_channels = self.node.local_channels().await.ok()?;
        if let Some(channel) = local_channels
            .iter()
            .find(|c| c.short_channel_id == first_hop_scid)
        {
            let path_value = path.final_value_msat() + path.fee_msat();
            if channel.next_outbound_htlc_limit_msat
                < path_value.saturating_mul(self.liquidity_limit_multiplier)
            {
                return None;
            }
        }

        Some(path)
    }
}

/// Explores the graph by walking a random number (≥2) of hops outward from one of the node's own channels,
/// constructing the [`Path`] explicitly.
///
/// On each tick:
///   1. Picks one of the node's channels to start from.
///   2. Performs a random walk of a chosen depth (up to [`MAX_PATH_LENGTH_ESTIMATE`]) through the graph, skipping
///      disabled channels, dead-ends and channels already used in the path.
///
/// The probe amount is chosen uniformly at random from `[min_amount_msat, max_amount_msat]`, then clamped to the HTLC
/// limits along the path.
///
/// Because path selection ignores the scorer, this probes channels the router would never try on its own, teaching
/// the scorer about previously unknown paths.
pub struct RandomWalkStrategy<T: SimNetwork, C: Clock> {
    node: Arc<SimNode<T, C>>,
    /// Upper bound on the number of hops in a randomly constructed path.
    pub max_hops: usize,
    /// Lower bound for the randomly chosen probe amount.
    pub min_amount_msat: u64,
    /// Upper bound for the randomly chosen probe amount.
    pub max_amount_msat: u64,
    rng: StdMutex<ChaCha8Rng>,
}

impl<T: SimNetwork, C: Clock> RandomWalkStrategy<T, C> {
    /// Creates a new random-walk probing strategy. `max_hops` is clamped to `[2, MAX_PATH_LENGTH_ESTIMATE]`.
    pub fn new(
        node: Arc<SimNode<T, C>>,
        max_hops: usize,
        min_amount_msat: u64,
        max_amount_msat: u64,
        seed: Option<u64>,
    ) -> Self {
        assert!(
            min_amount_msat <= max_amount_msat,
            "min_amount_msat must not exceed max_amount_msat"
        );
        let rng = StdMutex::new(probing_rng(seed, &node.get_info().pubkey));
        Self {
            node,
            max_hops: max_hops.clamp(2, MAX_PATH_LENGTH_ESTIMATE as usize),
            min_amount_msat,
            max_amount_msat,
            rng,
        }
    }

    /// Tries to build a path of `target_hops` hops. Returns `None` if the node has no channels, or the walk
    /// terminates before reaching two hops.
    async fn try_build_path(&self, target_hops: usize, amount_msat: u64) -> Option<Path> {
        let initial_channels = self.node.local_channels().await.ok()?;
        if initial_channels.is_empty() {
            return None;
        }

        // Everything below is synchronous, so we can hold the RNG and graph locks for the rest of the walk.
        let mut rng = self.rng.lock().unwrap_or_else(|e| e.into_inner());
        let graph = self.node.pathfinding_graph.read_only();

        let first_hop = &initial_channels[rng.gen_range(0..initial_channels.len())];
        let first_hop_scid = first_hop.short_channel_id;
        let next_peer_pubkey = first_hop.counterparty;
        let next_peer_node_id = NodeId::from_pubkey(&next_peer_pubkey);

        // Track the tightest HTLC limit across all hops to cap the probe amount. The first hop limit comes from our
        // live channel state; subsequent hops use htlc_maximum_msat from the channel update in the graph.
        let mut route_least_htlc_upper_bound = first_hop.next_outbound_htlc_limit_msat;
        let mut route_greatest_htlc_lower_bound = first_hop.next_outbound_htlc_minimum_msat;

        // Walk the graph: each entry is (node_id, arrived_via_scid, pubkey); first entry is set.
        let mut route: Vec<(NodeId, u64, PublicKey)> =
            vec![(next_peer_node_id, first_hop_scid, next_peer_pubkey)];

        // Unlike LDK Node, we skip every channel already in the path (not just the one we arrived on): adding the same
        // payment hash to a simulated channel twice is a critical error that would shut down the simulation.
        let mut used_scids: HashSet<u64> = HashSet::from([first_hop_scid]);
        let mut current_node_id = next_peer_node_id;

        for _ in 1..target_hops {
            let node_info = match graph.node(&current_node_id) {
                Some(n) => n,
                None => break,
            };

            let candidates: Vec<u64> = node_info
                .channels
                .iter()
                .copied()
                .filter(|scid| !used_scids.contains(scid))
                .collect();

            if candidates.is_empty() {
                break;
            }

            let next_scid = candidates[rng.gen_range(0..candidates.len())];
            let next_channel = match graph.channel(next_scid) {
                Some(c) => c,
                None => break,
            };

            // as_directed_from validates that current_node_id is a channel endpoint and that both direction updates
            // are present.
            let Some((directed, next_node_id)) = next_channel.as_directed_from(&current_node_id)
            else {
                break;
            };
            let channel_update_info = match if directed.source() == &next_channel.node_one {
                next_channel.one_to_two.as_ref()
            } else {
                next_channel.two_to_one.as_ref()
            } {
                Some(u) => u,
                None => break,
            };

            if !channel_update_info.enabled {
                break;
            }

            route_least_htlc_upper_bound =
                route_least_htlc_upper_bound.min(channel_update_info.htlc_maximum_msat);
            route_greatest_htlc_lower_bound =
                route_greatest_htlc_lower_bound.max(channel_update_info.htlc_minimum_msat);

            let next_pubkey = match PublicKey::try_from(*next_node_id) {
                Ok(pk) => pk,
                Err(_) => break,
            };

            route.push((*next_node_id, next_scid, next_pubkey));
            used_scids.insert(next_scid);
            current_node_id = *next_node_id;
        }

        if route_greatest_htlc_lower_bound > route_least_htlc_upper_bound {
            return None;
        }
        let amount_msat = amount_msat
            .max(route_greatest_htlc_lower_bound)
            .min(route_least_htlc_upper_bound);
        if amount_msat < self.min_amount_msat || amount_msat > self.max_amount_msat {
            return None;
        }

        let path = assemble_path(&graph, &route, amount_msat)?;
        if path.hops.len() < 2 {
            return None;
        }

        // The first-hop HTLC carries amount_msat + all intermediate fees. Verify the total fits within our live
        // outbound limit before returning.
        let total_outgoing: u64 = path.hops.iter().map(|h| h.fee_msat).sum();
        if total_outgoing > first_hop.next_outbound_htlc_limit_msat {
            return None;
        }

        Some(path)
    }
}

/// Builds a [`Path`] that delivers `amount_msat` along `route`, where each entry is `(node_id, arrived_via_scid,
/// pubkey)` and the first entry is reached over one of the sending node's own channels. Fees are computed from the
/// graph's channel updates, backwards from the final hop, so each hop's proportional fee is charged on the amount it
/// actually forwards. Returns `None` if a channel is missing from the graph, or if an amount forwarded over a channel
/// after the first is outside that channel's advertised HTLC limits. The first hop's limits are not checked here,
/// because the sender knows its own channel's live limits.
fn assemble_path(
    graph: &ReadOnlyNetworkGraph,
    route: &[(NodeId, u64, PublicKey)],
    amount_msat: u64,
) -> Option<Path> {
    let last = route.len().checked_sub(1)?;
    let mut hops = Vec::with_capacity(route.len());
    let mut forwarded = amount_msat;

    // Resolve (node_features, channel_features) for a hop. The simulated network does not have node announcements,
    // so node features fall back to empty. All channels in the simulated network are announced.
    let hop_features =
        |node_id: &NodeId, via_scid: u64| -> Option<(NodeFeatures, ChannelFeatures)> {
            let node_features = graph
                .node(node_id)
                .and_then(|n| n.announcement_info.as_ref().map(|a| a.features().clone()))
                .unwrap_or_else(NodeFeatures::empty);
            let channel_features = graph.channel(via_scid)?.features.clone();
            Some((node_features, channel_features))
        };

    // Final hop: fee_msat carries the delivery amount; cltv_expiry_delta carries the destination's final CLTV
    // (matching LDK's shifted-by-one RouteHop convention).
    {
        let (node_id, via_scid, pubkey) = route[last];
        let (node_features, channel_features) = hop_features(&node_id, via_scid)?;
        hops.push(RouteHop {
            pubkey,
            node_features,
            short_channel_id: via_scid,
            channel_features,
            fee_msat: amount_msat,
            cltv_expiry_delta: FINAL_CLTV_EXPIRY_DELTA,
            maybe_announced_channel: true,
        });
    }

    // Non-final hops, from second-to-last back to first.
    for i in (0..last).rev() {
        let (node_id, via_scid, pubkey) = route[i];
        let (node_features, channel_features) = hop_features(&node_id, via_scid)?;

        let (_, next_scid, _) = route[i + 1];
        let channel_update_info = directed_update(graph, next_scid, &node_id)?;

        // forwarded is the amount sent over next_channel (before this hop's own fee is added on top for the
        // preceding channel), so check it against next_channel's own advertised bounds before computing the fee.
        if forwarded > channel_update_info.htlc_maximum_msat
            || forwarded < channel_update_info.htlc_minimum_msat
        {
            return None;
        }

        let fee = forwarding_fee(channel_update_info, forwarded)?;
        forwarded = forwarded.checked_add(fee)?;

        hops.push(RouteHop {
            pubkey,
            node_features,
            short_channel_id: via_scid,
            channel_features,
            fee_msat: fee,
            cltv_expiry_delta: channel_update_info.cltv_expiry_delta as u32,
            maybe_announced_channel: true,
        });
    }

    hops.reverse();
    Some(Path {
        hops,
        blinded_tail: None,
    })
}

/// Returns the channel update that `from` advertises for sending over channel `scid`, or `None` if the channel isn't
/// in the graph, `from` isn't one of its ends, or `from` hasn't advertised an update.
fn directed_update<'a>(
    graph: &'a ReadOnlyNetworkGraph,
    scid: u64,
    from: &NodeId,
) -> Option<&'a ChannelUpdateInfo> {
    let channel = graph.channel(scid)?;
    let (directed, _) = channel.as_directed_from(from)?;
    if directed.source() == &channel.node_one {
        channel.one_to_two.as_ref()
    } else {
        channel.two_to_one.as_ref()
    }
}

/// The fee charged by a node to forward `amount_msat` over a channel with the update provided.
fn forwarding_fee(update: &ChannelUpdateInfo, amount_msat: u64) -> Option<u64> {
    let proportional_fee = amount_msat
        .checked_mul(update.fees.proportional_millionths as u64)
        .map(|v| v / 1_000_000)?;
    (update.fees.base_msat as u64).checked_add(proportional_fee)
}

#[async_trait]
impl<T: SimNetwork, C: Clock> ProbingStrategy for RandomWalkStrategy<T, C> {
    fn name(&self) -> &'static str {
        "random_walk"
    }

    async fn next_probe(&self) -> Option<Path> {
        let target_hops = random_range(&self.rng, 2, self.max_hops as u64) as usize;
        let amount_msat = random_range(&self.rng, self.min_amount_msat, self.max_amount_msat);

        self.try_build_path(target_hops, amount_msat).await
    }
}

/// The error-message ("oracle") balance discovery attack (Herrera-Joancomartí et al. 2019; Kappos et al. 2021): a
/// single node measures the balances of channels elsewhere in the network by binary search with probes.
///
/// To measure how much `X` can send over its channel to `Y`, the node probes along a path that ends with that channel,
/// `us -> ... -> X -> Y`, with `Y` as the destination. Probes carry a payment hash that can't be settled, so they
/// never move balances. The probe's error says where it stopped:
/// - It reached `Y` ([`PaymentOutcome::Success`]): `X` can send at least the amount.
/// - It failed at the `X -> Y` hop with `InsufficientBalance`: `X` can send less than the amount.
/// - Anything else (a failure at an earlier hop, or another reason) says nothing about `X -> Y`, and is counted as
///   inconclusive. A search is abandoned after `max_inconclusive` of them.
///
/// Each search halves the range of possible balances until it is narrower than `precision_msat`, then writes its
/// bounds to the balance discovery log (`bda_balances_*.csv`). Amounts are tested between the target channel's
/// minimum and maximum HTLC size: if the maximum is smaller than the capacity and every probe gets through, the result
/// is only a lower bound. If balances change during a search so that a new result contradicts an earlier one, the
/// earlier bound is dropped and the search continues.
///
/// Targets are every channel direction whose sending end is at most `max_hops_to_target` hops from the node (by the
/// node's own graph), one direction per channel (the end nearest to the node, ties broken at random), excluding the
/// node's own channels. They are searched in a random order that is fixed for the run, starting again from the top
/// when the list is exhausted (a new sweep). Up to `max_concurrent_searches` channels are searched at once, each
/// with at most one probe in flight. No channel other than the node's own is on the path of two in-flight probes, so
/// that the node's probes don't lock liquidity that another of its probes is measuring. The node's own channels can
/// carry several of its probes at once, as long as each fits in the channel's live outbound liquidity: the node knows
/// how much its own probes lock there, and waits for them rather than giving up on a target when they lock too much.
/// (Kappos et al. don't model probe concurrency at all; their simulation measures the whole network at each snapshot.)
///
/// Paths go through the node's own channels: with `max_hops_to_target = 1`, the node must have a channel to the
/// target channel's sending end with enough outbound liquidity for the probe. If it can't route an amount to the
/// target, the search ends with what it knows so far (`route_limited`).
///
/// The probe amounts are set by the search, so the probing config's `min_amount_msat` and `max_amount_msat` don't
/// apply, and `max_locked_msat` must be large enough for probes of up to the targets' capacities.
pub struct BalanceDiscoveryStrategy<T: SimNetwork, C: Clock> {
    node: Arc<SimNode<T, C>>,
    /// The most hops from the node to the start of a target channel.
    pub max_hops_to_target: usize,
    /// A search stops once the balance is known to within this many msat.
    pub precision_msat: u64,
    /// The most channels searched at the same time.
    pub max_concurrent_searches: usize,
    /// A search is abandoned after this many inconclusive probes.
    pub max_inconclusive: u32,
    /// Whether a re-measurement starts by checking the channel's last measurement.
    pub incremental: bool,
    /// The most new searches tried on a single tick, which bounds the work done per tick when targets can't be
    /// reached.
    new_searches_per_tick: usize,
    event_log: Option<Arc<EventLog>>,
    state: StdMutex<BdaState>,
    rng: StdMutex<ChaCha8Rng>,
}

/// One channel direction measured by [`BalanceDiscoveryStrategy`]: how much `from` can send to `to` over `scid`.
#[derive(Debug, Clone)]
struct BdaTarget {
    scid: u64,
    from: NodeId,
    from_pubkey: PublicKey,
    to: NodeId,
    to_pubkey: PublicKey,
    capacity_msat: u64,
    htlc_minimum_msat: u64,
    htlc_maximum_msat: u64,
}

/// The state of one binary search.
#[derive(Debug)]
struct BdaSearch {
    target: BdaTarget,
    /// The largest amount known to get through the channel.
    lower_msat: u64,
    /// The smallest amount known to fail at the channel for lack of balance, or `max_testable_msat + 1` if none has.
    fail_msat: u64,
    /// The largest amount that can be sent over the channel: its capacity, capped by its maximum HTLC size.
    max_testable_msat: u64,
    /// The largest amount that the probing node could route to the channel, if it couldn't route an amount that the
    /// search wanted to test.
    route_cap_msat: Option<u64>,
    /// Amounts to test before bisecting, from the channel's last measurement (incremental re-measurement). Each is
    /// tested only while it is still strictly between the bounds.
    checks: Vec<u64>,
    probes: u32,
    inconclusive: u32,
    started: SystemTime,
    /// The amount of this search's probe that is in flight, if any.
    in_flight_msat: Option<u64>,
    hops_to_target: usize,
    sweep: u64,
}

/// What a search does next.
enum BdaStep {
    /// Probe with this amount.
    Probe(u64),
    /// The search is finished, with this outcome.
    Done(&'static str),
}

impl BdaSearch {
    /// Starts the search by checking a previous measurement, `[lower, upper]`: whether the target can still send
    /// `lower`, and still can't send `upper + 1`. If both hold, the search is done.
    fn check_previous(&mut self, lower_msat: u64, upper_msat: u64) {
        self.checks = [lower_msat, upper_msat.saturating_add(1)]
            .into_iter()
            .filter(|a| *a > 0 && *a <= self.max_testable_msat)
            .collect();
    }

    fn new(target: BdaTarget, started: SystemTime, sweep: u64) -> Self {
        let max_testable_msat = target.capacity_msat.min(target.htlc_maximum_msat);
        BdaSearch {
            target,
            lower_msat: 0,
            fail_msat: max_testable_msat + 1,
            max_testable_msat,
            route_cap_msat: None,
            checks: vec![],
            probes: 0,
            inconclusive: 0,
            started,
            in_flight_msat: None,
            hops_to_target: 0,
            sweep,
        }
    }

    /// The largest amount that the target may be able to send, given what is known.
    fn upper_msat(&self) -> u64 {
        self.fail_msat - 1
    }

    fn next_step(&self, precision_msat: u64, max_inconclusive: u32) -> BdaStep {
        if self.inconclusive >= max_inconclusive {
            return BdaStep::Done("abandoned");
        }
        let nothing_failed = self.fail_msat > self.max_testable_msat;
        if self.fail_msat - self.lower_msat <= precision_msat {
            return BdaStep::Done(
                if nothing_failed && self.max_testable_msat < self.target.capacity_msat {
                    "at_htlc_max"
                } else {
                    "measured"
                },
            );
        }
        // A check from the last measurement that is still between the bounds comes first. Otherwise bisect: fail -
        // lower > precision >= 1, so the midpoint is strictly between the bounds.
        let check = self.checks.iter().copied().find(|a| {
            *a > self.lower_msat && *a < self.fail_msat && *a >= self.target.htlc_minimum_msat
        });
        let mut amount = check.unwrap_or_else(|| {
            (self.lower_msat + (self.fail_msat - self.lower_msat) / 2)
                .max(self.target.htlc_minimum_msat)
        });
        // If the probing node can't route the midpoint, test the most it can route instead: that either raises the
        // lower bound to it (and the search can go no higher) or narrows the range below it.
        if let Some(cap) = self.route_cap_msat {
            if cap < amount {
                if cap <= self.lower_msat || cap < self.target.htlc_minimum_msat {
                    return BdaStep::Done("route_limited");
                }
                amount = cap;
            }
        }
        if amount >= self.fail_msat {
            // Amounts below the channel's minimum HTLC size can't be tested, so this is as close as we can get.
            return BdaStep::Done("measured");
        }
        BdaStep::Probe(amount)
    }

    /// Updates the bounds with a probe of `amount_msat` that reached the destination (`got_through`) or failed at the
    /// target channel for lack of balance. A result that contradicts an earlier one means that the balance has
    /// changed, so the earlier bound is dropped.
    fn record(&mut self, amount_msat: u64, got_through: bool) {
        if got_through {
            self.lower_msat = amount_msat;
            if self.fail_msat <= amount_msat {
                self.fail_msat = self.max_testable_msat + 1;
            }
        } else {
            self.fail_msat = amount_msat;
            if self.lower_msat >= amount_msat {
                self.lower_msat = 0;
            }
        }
    }
}

/// The mutable state of a [`BalanceDiscoveryStrategy`].
#[derive(Default)]
struct BdaState {
    initialized: bool,
    targets: Vec<BdaTarget>,
    /// Index of the next target to start a search for.
    next_target: usize,
    /// How many times the target list has been worked through.
    sweep: u64,
    searches: Vec<BdaSearch>,
    /// Index into `searches` to start looking for a search to probe from, so that searches take turns.
    cursor: usize,
    /// Channels after the first hop on the path of an in-flight probe. The node's own channels are never busy: it
    /// knows how much its own probes lock on them, so several probes can share one as long as each fits.
    busy_scids: HashSet<u64>,
    /// The number of the node's probes in flight on each of its own channels.
    own_in_flight: HashMap<u64, u32>,
    /// The bounds of each channel's last `measured` result, for incremental re-measurement.
    last_measured: HashMap<u64, (u64, u64)>,
}

impl BdaState {
    /// Remembers the bounds of measured channels among finished searches, for incremental re-measurement.
    fn remember(&mut self, finished: &[BdaBalanceRecord]) {
        for record in finished.iter().filter(|r| r.outcome == "measured") {
            self.last_measured
                .insert(record.scid, (record.lower_msat, record.upper_msat));
        }
    }
}

/// The result of trying to build a probe path for a search.
enum BdaPath {
    /// A path, with the number of hops before the target channel.
    Ready(Path, usize),
    /// Every route goes through a channel that is busy with another probe, so try again later.
    Busy,
    /// The node can't route this amount to the target channel. Holds the largest smaller amount it could route along
    /// the same route, if any.
    Limited(Option<u64>),
}

/// What a search does on this tick.
enum BdaAction {
    /// Send this probe.
    Probe(Path),
    /// Wait for a busy route to be free.
    Wait,
    /// The search is finished, with this outcome.
    Finished(&'static str),
}

/// The probing node's own channels, read once per tick: sorted by outbound liquidity (most first, then by scid), and
/// grouped by peer in the same order.
struct FirstHops {
    sorted: Vec<LocalChannel>,
    by_peer: HashMap<NodeId, Vec<usize>>,
}

impl FirstHops {
    fn new(mut local: Vec<LocalChannel>) -> Self {
        local.sort_by(|a, b| {
            b.next_outbound_htlc_limit_msat
                .cmp(&a.next_outbound_htlc_limit_msat)
                .then(a.short_channel_id.cmp(&b.short_channel_id))
        });
        let mut by_peer: HashMap<NodeId, Vec<usize>> = HashMap::new();
        for (i, c) in local.iter().enumerate() {
            by_peer
                .entry(NodeId::from_pubkey(&c.counterparty))
                .or_default()
                .push(i);
        }
        FirstHops {
            sorted: local,
            by_peer,
        }
    }

    fn get(&self, scid: u64) -> Option<&LocalChannel> {
        self.sorted.iter().find(|c| c.short_channel_id == scid)
    }
}

impl<T: SimNetwork, C: Clock> BalanceDiscoveryStrategy<T, C> {
    /// Creates a new balance discovery strategy. `max_hops_to_target` is clamped to `[1, MAX_PATH_LENGTH_ESTIMATE -
    /// 1]`, and the other settings to at least 1.
    pub fn new(
        node: Arc<SimNode<T, C>>,
        max_hops_to_target: usize,
        precision_msat: u64,
        max_concurrent_searches: usize,
        max_inconclusive: u32,
        seed: Option<u64>,
    ) -> Self {
        let rng = StdMutex::new(probing_rng(seed, &node.get_info().pubkey));
        Self {
            node,
            max_hops_to_target: max_hops_to_target.clamp(1, MAX_PATH_LENGTH_ESTIMATE as usize - 1),
            precision_msat: precision_msat.max(1),
            max_concurrent_searches: max_concurrent_searches.max(1),
            max_inconclusive: max_inconclusive.max(1),
            incremental: false,
            new_searches_per_tick: 16,
            event_log: None,
            state: StdMutex::new(BdaState::default()),
            rng,
        }
    }

    /// Re-measures channels starting from their last measurement: it is checked with two probes (the old lower bound
    /// should get through, and one more than the old upper bound should fail), and the search only continues if the
    /// balance has moved.
    pub fn with_incremental(mut self, incremental: bool) -> Self {
        self.incremental = incremental;
        self
    }

    /// Writes the result of every finished search to the log provided.
    pub fn with_event_log(mut self, event_log: Option<Arc<EventLog>>) -> Self {
        self.event_log = event_log;
        self
    }

    fn our_node_id(&self) -> NodeId {
        NodeId::from_pubkey(&self.node.get_info().pubkey)
    }

    /// Builds the target list from the node's graph: every channel direction whose sending end is within
    /// `max_hops_to_target` hops, shuffled.
    fn init_targets(&self, state: &mut BdaState, graph: &ReadOnlyNetworkGraph) {
        let ours = self.our_node_id();

        // Hop distances from our node, over channel directions that are enabled.
        let mut distance: HashMap<NodeId, usize> = HashMap::from([(ours, 0)]);
        let mut frontier = vec![ours];
        for depth in 1..=self.max_hops_to_target {
            let mut next = vec![];
            for current in frontier {
                let Some(info) = graph.node(&current) else {
                    continue;
                };
                for scid in &info.channels {
                    let Some(channel) = graph.channel(*scid) else {
                        continue;
                    };
                    let Some((_, neighbor)) = channel.as_directed_from(&current) else {
                        continue;
                    };
                    if distance.contains_key(neighbor)
                        || !directed_update(graph, *scid, &current).is_some_and(|u| u.enabled)
                    {
                        continue;
                    }
                    distance.insert(*neighbor, depth);
                    next.push(*neighbor);
                }
            }
            frontier = next;
        }

        let mut channels: Vec<(u64, NodeId, NodeId, u64)> = graph
            .channels()
            .unordered_iter()
            .filter_map(|(scid, c)| {
                Some((
                    *scid,
                    c.node_one,
                    c.node_two,
                    c.capacity_sats?.checked_mul(1000)?,
                ))
            })
            .collect();
        channels.sort_unstable_by_key(|c| c.0);

        let mut rng = self.rng.lock().unwrap_or_else(|e| e.into_inner());
        let mut targets = vec![];
        for (scid, one, two, capacity_msat) in channels {
            if one == ours || two == ours {
                continue;
            }
            // Directions whose sending end is close enough and that are enabled, nearest first.
            let mut candidates: Vec<(usize, NodeId, NodeId)> = [(one, two), (two, one)]
                .into_iter()
                .filter_map(|(from, to)| {
                    let d = *distance.get(&from)?;
                    directed_update(graph, scid, &from)
                        .is_some_and(|u| u.enabled)
                        .then_some((d, from, to))
                })
                .collect();
            if candidates.is_empty() {
                continue;
            }
            candidates.sort_by_key(|c| c.0);
            let (_, from, to) = if candidates.len() == 2 && candidates[0].0 == candidates[1].0 {
                candidates[rng.gen_range(0..2)]
            } else {
                candidates[0]
            };
            let (Ok(from_pubkey), Ok(to_pubkey), Some(update)) = (
                PublicKey::try_from(from),
                PublicKey::try_from(to),
                directed_update(graph, scid, &from),
            ) else {
                continue;
            };
            targets.push(BdaTarget {
                scid,
                from,
                from_pubkey,
                to,
                to_pubkey,
                capacity_msat,
                htlc_minimum_msat: update.htlc_minimum_msat,
                htlc_maximum_msat: update.htlc_maximum_msat,
            });
        }
        targets.shuffle(&mut *rng);

        log::info!(
            "Balance discovery from {} will measure {} channels within {} hop(s).",
            self.node.get_info().pubkey,
            targets.len(),
            self.max_hops_to_target
        );
        state.targets = targets;
        state.initialized = true;
    }

    /// Finds the shortest route from our node to the target's sending end, of at most `max_hops_to_target` hops,
    /// that avoids the target channel, the target's receiving end and (if `busy` is provided) busy channels. The first
    /// hop to each peer is our channel to it with the most outbound liquidity. Returns `(node_id, arrived_via_scid,
    /// pubkey)` for each hop.
    fn route_to(
        &self,
        graph: &ReadOnlyNetworkGraph,
        first_hops: &FirstHops,
        target: &BdaTarget,
        busy: Option<&HashSet<u64>>,
    ) -> Option<Vec<(NodeId, u64, PublicKey)>> {
        let is_busy = |scid: u64| busy.is_some_and(|b| b.contains(&scid));

        // The target starts at one of our peers: use our best channel to it.
        if let Some(channels) = first_hops.by_peer.get(&target.from) {
            if let Some(c) = channels
                .iter()
                .map(|i| &first_hops.sorted[*i])
                .find(|c| !is_busy(c.short_channel_id))
            {
                return Some(vec![(target.from, c.short_channel_id, c.counterparty)]);
            }
        }
        if self.max_hops_to_target == 1 {
            return None;
        }

        let ours = self.our_node_id();
        let mut parent: HashMap<NodeId, (NodeId, u64, PublicKey)> = HashMap::new();
        let mut frontier = vec![];
        for channel in &first_hops.sorted {
            let peer = NodeId::from_pubkey(&channel.counterparty);
            if peer == target.to || is_busy(channel.short_channel_id) || parent.contains_key(&peer)
            {
                continue;
            }
            parent.insert(peer, (ours, channel.short_channel_id, channel.counterparty));
            frontier.push(peer);
        }

        let mut depth = 1;
        while !parent.contains_key(&target.from) && depth < self.max_hops_to_target {
            let mut next = vec![];
            for current in frontier {
                let Some(info) = graph.node(&current) else {
                    continue;
                };
                for scid in &info.channels {
                    if *scid == target.scid || is_busy(*scid) {
                        continue;
                    }
                    let Some(channel) = graph.channel(*scid) else {
                        continue;
                    };
                    let Some((_, neighbor)) = channel.as_directed_from(&current) else {
                        continue;
                    };
                    if *neighbor == ours || *neighbor == target.to || parent.contains_key(neighbor)
                    {
                        continue;
                    }
                    if !directed_update(graph, *scid, &current).is_some_and(|u| u.enabled) {
                        continue;
                    }
                    let Ok(pubkey) = PublicKey::try_from(*neighbor) else {
                        continue;
                    };
                    parent.insert(*neighbor, (current, *scid, pubkey));
                    next.push(*neighbor);
                }
            }
            frontier = next;
            depth += 1;
        }

        let mut route = vec![];
        let mut current = target.from;
        while current != ours {
            let (previous, scid, pubkey) = *parent.get(&current)?;
            route.push((current, scid, pubkey));
            current = previous;
        }
        route.reverse();
        Some(route)
    }

    /// Builds the path for a probe of `amount_msat` over `route` (which ends with the target channel), if the first
    /// hop can carry it.
    fn path_on_route(
        graph: &ReadOnlyNetworkGraph,
        first_hop: &LocalChannel,
        route: &[(NodeId, u64, PublicKey)],
        amount_msat: u64,
    ) -> Option<Path> {
        let path = assemble_path(graph, route, amount_msat)?;
        let total_msat: u64 = path.hops.iter().map(|h| h.fee_msat).sum();
        (total_msat <= first_hop.next_outbound_htlc_limit_msat
            && total_msat >= first_hop.next_outbound_htlc_minimum_msat)
            .then_some(path)
    }

    /// Builds a path that probes the target channel with `amount_msat`. `own_in_flight` counts the node's probes in
    /// flight on each of its channels: if the first hop is short of liquidity while some are, the search waits for
    /// them rather than concluding that the amount can't be routed.
    fn probe_path(
        &self,
        graph: &ReadOnlyNetworkGraph,
        first_hops: &FirstHops,
        target: &BdaTarget,
        amount_msat: u64,
        busy: &HashSet<u64>,
        own_in_flight: &HashMap<u64, u32>,
    ) -> BdaPath {
        if busy.contains(&target.scid) {
            return BdaPath::Busy;
        }
        let Some(mut route) = self.route_to(graph, first_hops, target, Some(busy)) else {
            // If the only routes are busy, wait for them. Otherwise the target is out of reach.
            return match self.route_to(graph, first_hops, target, None) {
                Some(_) => BdaPath::Busy,
                None => BdaPath::Limited(None),
            };
        };
        let hops_to_target = route.len();
        route.push((target.to, target.scid, target.to_pubkey));
        let Some(first_hop) = first_hops.get(route[0].1) else {
            return BdaPath::Limited(None);
        };

        if let Some(path) = Self::path_on_route(graph, first_hop, &route, amount_msat) {
            return BdaPath::Ready(path, hops_to_target);
        }
        if own_in_flight
            .get(&first_hop.short_channel_id)
            .is_some_and(|n| *n > 0)
            && assemble_path(graph, &route, amount_msat).is_some()
        {
            // Only the first hop's liquidity is short, and some of it is locked by our own probes.
            return BdaPath::Busy;
        }

        // Find the largest smaller amount that this route can carry, by binary search.
        let (mut ok, mut too_big) = (0, amount_msat);
        while too_big - ok > 1 {
            let mid = ok + (too_big - ok) / 2;
            if Self::path_on_route(graph, first_hop, &route, mid).is_some() {
                ok = mid;
            } else {
                too_big = mid;
            }
        }
        BdaPath::Limited((ok > 0).then_some(ok))
    }

    /// Works out what a search that isn't waiting for a probe does next, and marks it in flight if it probes.
    fn step_search(
        &self,
        search: &mut BdaSearch,
        graph: &ReadOnlyNetworkGraph,
        first_hops: &FirstHops,
        busy: &HashSet<u64>,
        own_in_flight: &HashMap<u64, u32>,
    ) -> BdaAction {
        // At most twice: once with the search's chosen amount, and once more with a route cap if that was too much.
        for _ in 0..2 {
            let amount = match search.next_step(self.precision_msat, self.max_inconclusive) {
                BdaStep::Done(outcome) => return BdaAction::Finished(outcome),
                BdaStep::Probe(amount) => amount,
            };
            match self.probe_path(
                graph,
                first_hops,
                &search.target,
                amount,
                busy,
                own_in_flight,
            ) {
                BdaPath::Ready(path, hops) => {
                    search.in_flight_msat = Some(amount);
                    search.hops_to_target = hops;
                    return BdaAction::Probe(path);
                },
                BdaPath::Busy => return BdaAction::Wait,
                BdaPath::Limited(Some(cap)) if cap < amount => search.route_cap_msat = Some(cap),
                BdaPath::Limited(_) => return BdaAction::Finished("route_limited"),
            }
        }
        BdaAction::Finished("route_limited")
    }

    /// Turns a finished search into a log row, without the actual balances (which are filled in when it is logged).
    fn finished_record(&self, search: &BdaSearch, outcome: &'static str) -> BdaBalanceRecord {
        BdaBalanceRecord {
            time: self.node.clock.now(),
            start_time: search.started,
            observer: self.node.get_info().pubkey,
            scid: search.target.scid,
            from_node: search.target.from_pubkey,
            to_node: search.target.to_pubkey,
            capacity_msat: search.target.capacity_msat,
            lower_msat: search.lower_msat,
            upper_msat: search.upper_msat(),
            outcome,
            probes: search.probes,
            inconclusive: search.inconclusive,
            hops_to_target: search.hops_to_target,
            sweep: search.sweep,
            from_previous: !search.checks.is_empty(),
            actual_balance_msat: None,
            actual_sendable_msat: None,
            strategy: "balance_discovery",
        }
    }

    /// Logs finished searches, with the measured channel's actual state for analysis.
    async fn log_finished(&self, finished: Vec<BdaBalanceRecord>) {
        let Some(event_log) = &self.event_log else {
            return;
        };
        for mut record in finished {
            if let Ok(channels) = self.node.network_channels(&record.from_node).await {
                if let Some(c) = channels.iter().find(|c| c.short_channel_id == record.scid) {
                    record.actual_balance_msat = Some(c.local_balance_msat);
                    record.actual_sendable_msat = Some(c.next_outbound_htlc_limit_msat);
                }
            }
            if let Err(e) = event_log.log_bda_balance(&record) {
                log::error!("Could not log balance discovery result: {e}");
            }
        }
    }

    /// Picks the next probe: a step in a search that isn't waiting for a probe, or else the first step of a new
    /// search. Searches that turn out to be finished are moved to `finished`.
    fn pick_probe(
        &self,
        state: &mut BdaState,
        graph: &ReadOnlyNetworkGraph,
        first_hops: &FirstHops,
        finished: &mut Vec<BdaBalanceRecord>,
    ) -> Option<Path> {
        let now = self.node.clock.now();
        let mut done: Vec<usize> = vec![];
        let mut chosen: Option<(usize, Path)> = None;

        let n = state.searches.len();
        for j in 0..n {
            let i = (state.cursor + j) % n;
            if state.searches[i].in_flight_msat.is_some() {
                continue;
            }
            let search = &mut state.searches[i];
            match self.step_search(
                search,
                graph,
                first_hops,
                &state.busy_scids,
                &state.own_in_flight,
            ) {
                BdaAction::Probe(path) => {
                    chosen = Some((i, path));
                    break;
                },
                BdaAction::Wait => {},
                BdaAction::Finished(outcome) => {
                    finished.push(self.finished_record(search, outcome));
                    done.push(i);
                },
            }
        }

        // Start new searches if nothing is ready and there is room.
        if chosen.is_none() {
            let active: HashSet<u64> = state.searches.iter().map(|s| s.target.scid).collect();
            let mut tried = 0;
            while tried < self.new_searches_per_tick.min(state.targets.len())
                && state.searches.len() - done.len() < self.max_concurrent_searches
            {
                tried += 1;
                if state.next_target >= state.targets.len() {
                    state.next_target = 0;
                    state.sweep += 1;
                }
                let target = state.targets[state.next_target].clone();
                state.next_target += 1;
                if active.contains(&target.scid) {
                    continue;
                }

                let mut search = BdaSearch::new(target, now, state.sweep);
                if self.incremental {
                    if let Some((lower, upper)) = state.last_measured.get(&search.target.scid) {
                        search.check_previous(*lower, *upper);
                    }
                }
                match self.step_search(
                    &mut search,
                    graph,
                    first_hops,
                    &state.busy_scids,
                    &state.own_in_flight,
                ) {
                    BdaAction::Probe(path) => {
                        state.searches.push(search);
                        chosen = Some((state.searches.len() - 1, path));
                        break;
                    },
                    // Keep the search, and probe it once its route is free.
                    BdaAction::Wait => state.searches.push(search),
                    BdaAction::Finished(outcome) => {
                        finished.push(self.finished_record(&search, outcome));
                    },
                }
            }
        }

        let path = chosen.map(|(i, path)| {
            state.cursor = i + 1;
            state
                .busy_scids
                .extend(path.hops.iter().skip(1).map(|h| h.short_channel_id));
            if let Some(first) = path.hops.first() {
                *state
                    .own_in_flight
                    .entry(first.short_channel_id)
                    .or_default() += 1;
            }
            path
        });

        // Remove finished searches, highest index first. Searches that move are not waiting on anything that depends
        // on their index (results are matched by target channel).
        done.sort_unstable();
        for i in done.into_iter().rev() {
            state.searches.swap_remove(i);
        }
        if !state.searches.is_empty() {
            state.cursor %= state.searches.len();
        } else {
            state.cursor = 0;
        }
        path
    }
}

#[async_trait]
impl<T: SimNetwork, C: Clock> ProbingStrategy for BalanceDiscoveryStrategy<T, C> {
    fn name(&self) -> &'static str {
        "balance_discovery"
    }

    async fn next_probe(&self) -> Option<Path> {
        let first_hops = FirstHops::new(self.node.local_channels().await.ok()?);
        let mut finished = vec![];
        let path = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let graph = self.node.pathfinding_graph.read_only();
            if !state.initialized {
                self.init_targets(&mut state, &graph);
            }
            if state.targets.is_empty() {
                None
            } else {
                let path = self.pick_probe(&mut state, &graph, &first_hops, &mut finished);
                state.remember(&finished);
                path
            }
        };
        self.log_finished(finished).await;
        path
    }

    async fn on_probe_result(&self, path: &Path, result: Option<&ProbeResult>) {
        let Some(target_hop) = path.hops.last() else {
            return;
        };
        let target_index = path.hops.len() - 1;
        let mut finished = vec![];
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            for hop in path.hops.iter().skip(1) {
                state.busy_scids.remove(&hop.short_channel_id);
            }
            if let Some(first) = path.hops.first() {
                if let Some(n) = state.own_in_flight.get_mut(&first.short_channel_id) {
                    *n -= 1;
                    if *n == 0 {
                        state.own_in_flight.remove(&first.short_channel_id);
                    }
                }
            }
            let Some(i) = state.searches.iter().position(|s| {
                s.target.scid == target_hop.short_channel_id && s.in_flight_msat.is_some()
            }) else {
                return;
            };
            let search = &mut state.searches[i];
            let amount = search.in_flight_msat.take().expect("checked above");

            // Without a result (not sent, or not resolved) nothing was learned, and the step is retried.
            if let Some(probe) = result {
                search.probes += 1;
                let failed_for_balance = |index: usize| {
                    index == target_index
                        && probe
                            .result
                            .failure
                            .as_ref()
                            .is_some_and(|f| f.reason == "InsufficientBalance")
                };
                match probe.result.payment_outcome {
                    PaymentOutcome::Success => search.record(amount, true),
                    PaymentOutcome::IndexFailure(index) if failed_for_balance(index) => {
                        search.record(amount, false)
                    },
                    _ => search.inconclusive += 1,
                }
            }

            if let BdaStep::Done(outcome) =
                search.next_step(self.precision_msat, self.max_inconclusive)
            {
                finished.push(self.finished_record(search, outcome));
                state.searches.swap_remove(i);
                if state.cursor >= state.searches.len() {
                    state.cursor = 0;
                }
                state.remember(&finished);
            }
        }
        self.log_finished(finished).await;
    }
}

/// Counts of the probes sent by a [`Prober`].
#[derive(Debug, Default)]
pub struct ProbeStats {
    /// Probes dispatched into the network.
    pub sent: AtomicU64,
    /// Probes that reached their destination.
    pub reached_destination: AtomicU64,
    /// Probes that failed before reaching their destination.
    pub failed: AtomicU64,
    /// Probes that were not sent because they would have exceeded the locked-liquidity budget.
    pub skipped_over_budget: AtomicU64,
}

/// Periodically dispatches probes from a node according to a [`ProbingStrategy`]. This is a port of LDK Node's
/// `Prober` and `run_prober`.
pub struct Prober<T: SimNetwork, C: Clock> {
    node: Arc<SimNode<T, C>>,
    /// The strategy that decides what to probe. Shared with the tasks that track probes, which report results to it.
    strategy: Arc<dyn ProbingStrategy>,
    /// How often to fire a probe attempt.
    interval: Duration,
    /// How long to wait before the first interval starts, so that nodes' probes are spread across the interval.
    start_offset: Duration,
    /// Maximum total millisatoshis that may be locked in in-flight probes at any time.
    max_locked_msat: u64,
    /// Total millisatoshis currently locked in in-flight probes.
    locked_msat: Arc<AtomicU64>,
    stats: Arc<ProbeStats>,
    /// Log that probes and probe balance estimates are written to, if any.
    event_log: Option<Arc<EventLog>>,
}

impl<T: SimNetwork + 'static, C: Clock + 'static> Prober<T, C> {
    /// Creates a prober for the node provided.
    pub fn new(
        node: Arc<SimNode<T, C>>,
        strategy: Box<dyn ProbingStrategy>,
        interval: Duration,
        max_locked_msat: u64,
    ) -> Self {
        Self {
            node,
            strategy: Arc::from(strategy),
            interval,
            start_offset: Duration::ZERO,
            max_locked_msat,
            locked_msat: Arc::new(AtomicU64::new(0)),
            stats: Arc::new(ProbeStats::default()),
            event_log: None,
        }
    }

    /// Waits `start_offset` before the first interval starts, so the node's probes go out at `start_offset +
    /// interval`, `start_offset + 2 * interval`, and so on.
    pub fn with_start_offset(mut self, start_offset: Duration) -> Self {
        self.start_offset = start_offset;
        self
    }

    /// Logs every probe that this prober sends, with the probing node's balance estimates for each channel on the
    /// probe's path, to the log provided.
    pub fn with_event_log(mut self, event_log: Arc<EventLog>) -> Self {
        self.event_log = Some(event_log);
        self
    }

    /// Returns the total millisatoshis currently locked in in-flight probes.
    pub fn locked_msat(&self) -> u64 {
        self.locked_msat.load(Ordering::SeqCst)
    }

    /// Returns the prober's probe counts, which can be read while the prober runs.
    pub fn stats(&self) -> Arc<ProbeStats> {
        self.stats.clone()
    }

    /// Runs the probing loop until `listener` is triggered. Each probe is tracked in its own task, spawned on `tasks`,
    /// so that slow probes don't hold up the loop.
    pub async fn run(self, tasks: TaskTracker, listener: Listener) {
        let pubkey = self.node.get_info().pubkey;
        log::info!(
            "Starting background probing for {pubkey} every {:?}, offset by {:?}.",
            self.interval,
            self.start_offset
        );

        select! {
            biased;
            _ = listener.clone() => return,
            _ = self.node.clock.sleep(self.start_offset) => {},
        }

        loop {
            select! {
                biased;
                _ = listener.clone() => break,
                _ = self.node.clock.sleep(self.interval) => {},
            }

            let path = match self.strategy.next_probe().await {
                Some(path) => path,
                None => continue,
            };

            let amount_msat: u64 = path.hops.iter().map(|h| h.fee_msat).sum();
            if self.locked_msat() + amount_msat > self.max_locked_msat {
                log::debug!("Skipping probe from {pubkey}: locked-msat budget exceeded.");
                self.stats
                    .skipped_over_budget
                    .fetch_add(1, Ordering::SeqCst);
                self.strategy.on_probe_result(&path, None).await;
                continue;
            }

            self.locked_msat.fetch_add(amount_msat, Ordering::SeqCst);
            self.stats.sent.fetch_add(1, Ordering::SeqCst);
            log::debug!(
                "Background probe from {pubkey} sent: locked {amount_msat} msat, path: {}",
                fmt_path(&path)
            );

            let node = self.node.clone();
            let locked_msat = self.locked_msat.clone();
            let stats = self.stats.clone();
            let listener = listener.clone();
            let event_log = self.event_log.clone();
            let strategy_impl = self.strategy.clone();
            let strategy = strategy_impl.name();
            tasks.spawn(async move {
                let result = node.probe(path.clone(), listener).await;
                locked_msat.fetch_sub(amount_msat, Ordering::SeqCst);

                let probe = match result {
                    Ok(probe) => probe,
                    Err(e) => {
                        log::debug!("Background probe from {pubkey} not resolved: {e}");
                        strategy_impl.on_probe_result(&path, None).await;
                        return;
                    },
                };
                strategy_impl.on_probe_result(&path, Some(&probe)).await;

                if probe.result.payment_outcome == PaymentOutcome::Success {
                    stats.reached_destination.fetch_add(1, Ordering::SeqCst);
                    log::debug!(
                        "Background probe from {pubkey} succeeded along the path: {}",
                        fmt_path(&path)
                    );
                } else {
                    stats.failed.fetch_add(1, Ordering::SeqCst);
                    log::debug!(
                        "Background probe from {pubkey} failed with {:?} ({}) along the path: {}",
                        probe.result.payment_outcome,
                        probe
                            .result
                            .failure
                            .as_ref()
                            .map_or("unknown reason".to_string(), |f| f.detail.clone()),
                        fmt_path(&path)
                    );
                }

                if let Some(event_log) = event_log {
                    if let Err(e) = record_probe(&node, &path, &probe, strategy, &event_log).await {
                        log::error!("Could not log probe from {pubkey}: {e}");
                    }
                }
            });
        }

        log::info!(
            "Stopped background probing for {pubkey}: {} probes sent, {} reached destination, {} failed, {} skipped \
             over budget.",
            self.stats.sent.load(Ordering::SeqCst),
            self.stats.reached_destination.load(Ordering::SeqCst),
            self.stats.failed.load(Ordering::SeqCst),
            self.stats.skipped_over_budget.load(Ordering::SeqCst),
        );
    }
}

/// One channel's estimates from a node's scorer, read when a probe resolves.
struct ScorerEstimate {
    live_range: Option<(u64, u64)>,
    live_success_prob: Option<f64>,
    hist_success_prob: Option<f64>,
    hist_min_buckets: Option<[u16; 32]>,
    hist_max_buckets: Option<[u16; 32]>,
}

/// Writes a resolved probe to the event log, along with a row for each channel on its path that compares the probing
/// node's (just updated) scorer estimate of the channel's liquidity with its actual balance.
async fn record_probe<T: SimNetwork, C: Clock>(
    node: &SimNode<T, C>,
    path: &Path,
    probe: &ProbeResult,
    strategy: &'static str,
    event_log: &EventLog,
) -> Result<(), SimulationError> {
    let observer = node.get_info().pubkey;
    event_log.log_probe(observer, path, probe, strategy)?;

    let time = node.clock.now();

    // The amount sent over each hop's channel is the final amount plus the fees of the hops after it, which in LDK's
    // path representation is the sum of fee_msat from that hop to the end of the path.
    let hop_amounts: Vec<u64> = (0..path.hops.len())
        .map(|i| path.hops[i..].iter().map(|h| h.fee_msat).sum())
        .collect();

    // Read every estimate under one scorer lock, so that all rows for this probe see the same scorer state.
    let estimates: Vec<ScorerEstimate> = {
        let scorer = node.scorer.read().map_err(|e| {
            SimulationError::SimulatedNetworkError(format!("scorer lock poisoned: {e}"))
        })?;
        let params = ProbabilisticScoringFeeParameters::default();
        path.hops
            .iter()
            .zip(&hop_amounts)
            .map(|(hop, amount)| {
                let scid = hop.short_channel_id;
                let target = NodeId::from_pubkey(&hop.pubkey);
                let historical =
                    scorer.historical_estimated_channel_liquidity_probabilities(scid, &target);
                ScorerEstimate {
                    live_range: scorer.estimated_channel_liquidity_range(scid, &target),
                    live_success_prob: scorer.live_estimated_payment_success_probability(
                        scid, &target, *amount, &params,
                    ),
                    hist_success_prob: scorer.historical_estimated_payment_success_probability(
                        scid, &target, *amount, &params, false,
                    ),
                    hist_min_buckets: historical.map(|(min, _)| min),
                    hist_max_buckets: historical.map(|(_, max)| max),
                }
            })
            .collect()
    };

    let mut from_node = observer;
    for (hop_index, ((hop, estimate), hop_amount_msat)) in
        path.hops.iter().zip(estimates).zip(hop_amounts).enumerate()
    {
        let channel = node
            .network_channels(&from_node)
            .await?
            .into_iter()
            .find(|c| c.short_channel_id == hop.short_channel_id)
            .ok_or_else(|| {
                SimulationError::SimulatedNetworkError(format!(
                    "channel {} not found for {from_node}",
                    hop.short_channel_id
                ))
            })?;

        event_log.log_balance(&ProbeBalanceRecord {
            time,
            probe_hash: Some(probe.payment_hash),
            observer,
            probe_outcome: probe.result.payment_outcome.clone(),
            hop_index,
            scid: hop.short_channel_id,
            from_node,
            to_node: hop.pubkey,
            capacity_msat: channel.capacity_msat,
            hop_amount_msat,
            estimated_min_msat: estimate.live_range.map(|(min, _)| min),
            estimated_max_msat: estimate.live_range.map(|(_, max)| max),
            actual_balance_msat: channel.local_balance_msat,
            actual_sendable_msat: channel.next_outbound_htlc_limit_msat,
            live_success_prob: estimate.live_success_prob,
            hist_success_prob: estimate.hist_success_prob,
            hist_min_buckets: estimate.hist_min_buckets,
            hist_max_buckets: estimate.hist_max_buckets,
            strategy,
        })?;

        from_node = hop.pubkey;
    }

    Ok(())
}

fn fmt_path(path: &Path) -> String {
    path.hops
        .iter()
        .map(|h| format!("{}(scid={})", h.pubkey, h.short_channel_id))
        .collect::<Vec<_>>()
        .join(" -> ")
}

/// Starts background probing on the simulated nodes described in `config`, spawning a [`Prober`] for each on `tasks`.
/// The probers run until `listener` is triggered. If `seed` is provided, probe selection is deterministic.
pub fn start_probing<T: SimNetwork + 'static, C: Clock + 'static>(
    setup: &ProbingSetup,
    nodes: &HashMap<PublicKey, Arc<SimNode<T, C>>>,
    seed: Option<u64>,
    event_log: Option<Arc<EventLog>>,
    tasks: &TaskTracker,
    listener: Listener,
) -> Result<(), SimulationError> {
    setup.validate()?;

    let all_nodes: Vec<PublicKey> = nodes.keys().copied().collect();
    let assignments = setup.assignments(&all_nodes)?;
    let mut counts: std::collections::BTreeMap<&'static str, usize> = Default::default();
    for (_, config) in &assignments {
        *counts.entry(config.strategy.name()).or_default() += 1;
    }
    log::info!(
        "Background probing on {} of {} nodes: {counts:?}.",
        assignments.len(),
        all_nodes.len()
    );

    for (pubkey, config) in assignments {
        let node = &nodes[&pubkey];

        let strategy: Box<dyn ProbingStrategy> = match config.strategy {
            ProbingStrategyConfig::HighDegree { top_node_count } => {
                Box::new(HighDegreeStrategy::new(
                    node.clone(),
                    top_node_count,
                    config.min_amount_msat,
                    config.max_amount_msat,
                    Duration::from_secs(config.cooldown_secs),
                    DEFAULT_LIQUIDITY_LIMIT_MULTIPLIER,
                    config.diversity_penalty_msat,
                    seed,
                ))
            },
            ProbingStrategyConfig::RandomWalk { max_hops } => Box::new(RandomWalkStrategy::new(
                node.clone(),
                max_hops,
                config.min_amount_msat,
                config.max_amount_msat,
                seed,
            )),
            ProbingStrategyConfig::BalanceDiscovery {
                max_hops_to_target,
                precision_msat,
                max_concurrent_searches,
                max_inconclusive,
                incremental,
            } => Box::new(
                BalanceDiscoveryStrategy::new(
                    node.clone(),
                    max_hops_to_target,
                    precision_msat,
                    max_concurrent_searches,
                    max_inconclusive,
                    seed,
                )
                .with_incremental(incremental)
                .with_event_log(event_log.clone()),
            ),
        };

        let interval = config.interval();
        let mut prober = Prober::new(node.clone(), strategy, interval, config.max_locked_msat)
            .with_start_offset(probing_start_offset(seed, &pubkey, interval));
        if let Some(event_log) = &event_log {
            prober = prober.with_event_log(event_log.clone());
        }
        tasks.spawn(prober.run(tasks.clone(), listener.clone()));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::SimulationClock;
    use crate::sim_node::{
        ln_node_from_graph, populate_network_graph, ChannelPolicy, CustomRecords, SimGraph,
        SimulatedChannel,
    };
    use crate::test_utils::get_random_keypair;
    use crate::{PaymentOutcome, ShortChannelID};
    use std::time::UNIX_EPOCH;
    use tokio::sync::Mutex;
    use tokio_util::task::TaskTracker;
    use triggered::{Listener, Trigger};

    type TestNode = Arc<SimNode<SimGraph, SimulationClock>>;

    struct TestNetwork {
        pubkeys: Vec<PublicKey>,
        nodes: HashMap<PublicKey, TestNode>,
        shutdown: (Trigger, Listener),
        tasks: TaskTracker,
    }

    impl TestNetwork {
        /// Creates a simulated network with `node_count` nodes and a channel for each pair of node indices in
        /// `edges`, where the short channel id of each channel is its index in `edges`. Each channel's capacity is
        /// split evenly between its two sides.
        async fn new(node_count: usize, edges: &[(usize, usize)], capacity_msat: u64) -> Self {
            let pubkeys: Vec<PublicKey> = (0..node_count).map(|_| get_random_keypair().1).collect();
            let policy = |pubkey: PublicKey| ChannelPolicy {
                pubkey,
                alias: String::default(),
                max_htlc_count: 483,
                max_in_flight_msat: capacity_msat / 2,
                min_htlc_size_msat: 1,
                max_htlc_size_msat: capacity_msat / 2,
                cltv_expiry_delta: 40,
                base_fee: 1000,
                fee_rate_prop: 100,
            };

            let channels: Vec<SimulatedChannel> = edges
                .iter()
                .enumerate()
                .map(|(scid, (a, b))| {
                    SimulatedChannel::new(
                        capacity_msat,
                        ShortChannelID::from(scid as u64),
                        policy(pubkeys[*a]),
                        policy(pubkeys[*b]),
                        false,
                    )
                })
                .collect();

            let clock = Arc::new(SimulationClock::new(SystemTime::now()));
            let shutdown = triggered::trigger();
            let tasks = TaskTracker::new();
            let routing_graph =
                Arc::new(populate_network_graph(channels.clone(), clock.clone()).unwrap());
            let graph = Arc::new(Mutex::new(
                SimGraph::new(
                    channels,
                    tasks.clone(),
                    vec![],
                    CustomRecords::default(),
                    shutdown.clone(),
                )
                .unwrap(),
            ));
            let nodes = ln_node_from_graph(graph, routing_graph, clock)
                .await
                .unwrap();

            TestNetwork {
                pubkeys,
                nodes,
                shutdown,
                tasks,
            }
        }

        fn node(&self, index: usize) -> TestNode {
            self.nodes[&self.pubkeys[index]].clone()
        }

        async fn shutdown(self) {
            assert!(
                !self.shutdown.1.is_triggered(),
                "simulation was shut down by a critical error"
            );
            self.shutdown.0.trigger();
            self.tasks.close();
            self.tasks.wait().await;
        }
    }

    fn scids(path: &Path) -> Vec<u64> {
        path.hops.iter().map(|h| h.short_channel_id).collect()
    }

    /// Tests that random walks along a chain A -- B -- C -- D build valid paths of 2 or 3 hops that probes can
    /// traverse successfully.
    #[tokio::test]
    async fn test_random_walk_builds_valid_paths() {
        let network = TestNetwork::new(4, &[(0, 1), (1, 2), (2, 3)], 500_000_000).await;
        let node = network.node(0);
        let strategy = RandomWalkStrategy::new(node.clone(), 3, 10_000, 100_000, Some(42));

        for _ in 0..20 {
            let path = strategy.next_probe().await.unwrap();
            let hops = scids(&path);
            assert!(hops == vec![0, 1] || hops == vec![0, 1, 2], "{hops:?}");

            let amount = path.final_value_msat();
            assert!((10_000..=100_000).contains(&amount));

            let outcome = node
                .probe(path, network.shutdown.1.clone())
                .await
                .unwrap()
                .result
                .payment_outcome;
            assert_eq!(outcome, PaymentOutcome::Success);
        }

        network.shutdown().await;
    }

    /// Tests that a random walk around a cycle A -- B -- C -- A never reuses a channel. LDK Node's walk only avoids
    /// the channel it arrived on, which would go around the cycle and add the probe's HTLC to A -- B a second time,
    /// shutting down the simulation.
    #[tokio::test]
    async fn test_random_walk_does_not_reuse_channels() {
        let network = TestNetwork::new(3, &[(0, 1), (1, 2), (2, 0)], 500_000_000).await;
        let node = network.node(0);
        let strategy = RandomWalkStrategy::new(node.clone(), 8, 10_000, 100_000, Some(7));

        for _ in 0..20 {
            let path = strategy.next_probe().await.unwrap();
            let hops = scids(&path);
            let unique: HashSet<u64> = hops.iter().copied().collect();
            assert_eq!(unique.len(), hops.len(), "{hops:?}");

            let outcome = node
                .probe(path, network.shutdown.1.clone())
                .await
                .unwrap()
                .result
                .payment_outcome;
            assert_eq!(outcome, PaymentOutcome::Success);
        }

        network.shutdown().await;
    }

    /// Tests that the same seed produces the same sequence of random walks.
    #[tokio::test]
    async fn test_random_walk_is_reproducible_with_seed() {
        let network = TestNetwork::new(
            5,
            &[(0, 1), (1, 2), (2, 3), (3, 4), (1, 3), (2, 4)],
            500_000_000,
        )
        .await;

        let mut walks = vec![];
        for _ in 0..2 {
            let strategy = RandomWalkStrategy::new(network.node(0), 5, 10_000, 100_000, Some(1));
            let mut paths = vec![];
            for _ in 0..10 {
                paths.push(strategy.next_probe().await.map(|p| p.hops));
            }
            walks.push(paths);
        }
        assert_eq!(walks[0], walks[1]);

        network.shutdown().await;
    }

    /// Tests that the high-degree strategy probes towards the best-connected nodes, rotating through the top nodes
    /// with a cooldown. The network is: A -- B -- H, with H also connected to X, Y and Z.
    #[tokio::test]
    async fn test_high_degree_rotates_through_top_nodes() {
        // Indices: A = 0, B = 1, H = 2, X = 3, Y = 4, Z = 5.
        let network =
            TestNetwork::new(6, &[(0, 1), (1, 2), (2, 3), (2, 4), (2, 5)], 500_000_000).await;
        let node = network.node(0);
        let hub = network.pubkeys[2];
        let strategy = HighDegreeStrategy::new(
            node.clone(),
            2,
            10_000,
            100_000,
            Duration::from_secs(3600),
            DEFAULT_LIQUIDITY_LIMIT_MULTIPLIER,
            None,
            Some(3),
        );

        // The highest-degree node is the hub H, which is two hops away, so we probe A -> B -> H.
        let path = strategy.next_probe().await.unwrap();
        assert_eq!(scids(&path), vec![0, 1]);
        assert_eq!(path.hops.last().unwrap().pubkey, hub);
        let outcome = node
            .probe(path, network.shutdown.1.clone())
            .await
            .unwrap()
            .result
            .payment_outcome;
        assert_eq!(outcome, PaymentOutcome::Success);

        // H is now on cooldown, so the next target is B (degree 2). B is our direct peer, and a single-hop probe tells
        // us nothing, so this tick is skipped.
        assert!(strategy.next_probe().await.is_none());

        // Both top nodes are now on cooldown, so the cycle restarts with H.
        let path = strategy.next_probe().await.unwrap();
        assert_eq!(path.hops.last().unwrap().pubkey, hub);

        network.shutdown().await;
    }

    /// Tests that the high-degree strategy skips probes that would use a large share of the first hop's liquidity.
    #[tokio::test]
    async fn test_high_degree_respects_liquidity_limit() {
        // A -- B -- H, with H also connected to X and Y, so the top node H is two hops from A. A has 2_000_000 msat of
        // outbound liquidity on A -- B.
        let network = TestNetwork::new(5, &[(0, 1), (1, 2), (2, 3), (2, 4)], 4_000_000).await;
        let node = network.node(0);

        // Probing with 1_000_000 msat (plus fees) needs more than 3x that amount on the first hop.
        let strategy = HighDegreeStrategy::new(
            node.clone(),
            1,
            1_000_000,
            1_000_000,
            Duration::from_secs(3600),
            DEFAULT_LIQUIDITY_LIMIT_MULTIPLIER,
            None,
            None,
        );
        assert!(strategy.next_probe().await.is_none());

        // A probe of 100_000 msat fits within the limit.
        let strategy = HighDegreeStrategy::new(
            node.clone(),
            1,
            100_000,
            100_000,
            Duration::from_secs(3600),
            DEFAULT_LIQUIDITY_LIMIT_MULTIPLIER,
            None,
            None,
        );
        let path = strategy.next_probe().await.unwrap();
        assert_eq!(scids(&path), vec![0, 1]);

        network.shutdown().await;
    }

    /// Tests that the prober sends one probe per interval, trains the node's scorer and releases its locked liquidity
    /// once probes resolve. Runs on paused (virtual) time, so the interval elapses instantly.
    #[tokio::test(start_paused = true)]
    async fn test_prober_sends_probes_on_interval() {
        let network = TestNetwork::new(4, &[(0, 1), (1, 2), (2, 3)], 500_000_000).await;
        let node = network.node(0);
        let strategy = RandomWalkStrategy::new(node.clone(), 3, 10_000, 100_000, Some(5));
        let prober = Prober::new(
            node.clone(),
            Box::new(strategy),
            Duration::from_secs(10),
            DEFAULT_MAX_PROBE_LOCKED_MSAT,
        );
        let stats = prober.stats();
        let locked_msat = prober.locked_msat.clone();
        network
            .tasks
            .spawn(prober.run(network.tasks.clone(), network.shutdown.1.clone()));

        // Probes fire at 10s, 20s, ..., 100s.
        tokio::time::sleep(Duration::from_secs(105)).await;
        assert_eq!(stats.sent.load(Ordering::SeqCst), 10);
        assert_eq!(stats.reached_destination.load(Ordering::SeqCst), 10);
        assert_eq!(stats.failed.load(Ordering::SeqCst), 0);
        assert_eq!(locked_msat.load(Ordering::SeqCst), 0);

        // Every probe crosses B -- C, so the scorer should have learned that it has at least the minimum probe amount.
        let (min_liquidity, _) = node
            .scorer
            .read()
            .unwrap()
            .estimated_channel_liquidity_range(1, &NodeId::from_pubkey(&network.pubkeys[2]))
            .unwrap();
        assert!(min_liquidity >= 10_000);

        network.shutdown().await;
    }

    /// Tests that a start offset delays every probe by the offset: probes go out at 13s, 23s, ..., not 10s, 20s, ....
    #[tokio::test(start_paused = true)]
    async fn test_prober_start_offset() {
        let network = TestNetwork::new(4, &[(0, 1), (1, 2), (2, 3)], 500_000_000).await;
        let node = network.node(0);
        let strategy = RandomWalkStrategy::new(node.clone(), 3, 10_000, 100_000, Some(5));
        let prober = Prober::new(
            node,
            Box::new(strategy),
            Duration::from_secs(10),
            DEFAULT_MAX_PROBE_LOCKED_MSAT,
        )
        .with_start_offset(Duration::from_secs(3));
        let stats = prober.stats();
        network
            .tasks
            .spawn(prober.run(network.tasks.clone(), network.shutdown.1.clone()));

        tokio::time::sleep(Duration::from_millis(12_500)).await;
        assert_eq!(stats.sent.load(Ordering::SeqCst), 0);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(stats.sent.load(Ordering::SeqCst), 1);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(stats.sent.load(Ordering::SeqCst), 2);

        network.shutdown().await;
    }

    /// Tests that start offsets fall within the interval, are reproducible for a seed, and spread nodes across the
    /// interval.
    #[test]
    fn test_probing_start_offsets_spread() {
        let interval = Duration::from_secs(10);
        let nodes: Vec<PublicKey> = (0..1000).map(|_| get_random_keypair().1).collect();
        let offsets: Vec<Duration> = nodes
            .iter()
            .map(|pk| probing_start_offset(Some(42), pk, interval))
            .collect();

        assert!(offsets.iter().all(|o| *o < interval));
        for (pk, offset) in nodes.iter().zip(&offsets) {
            assert_eq!(probing_start_offset(Some(42), pk, interval), *offset);
        }
        // Roughly 100 nodes in each second of the interval.
        let mut per_second = [0; 10];
        for o in &offsets {
            per_second[o.as_secs() as usize] += 1;
        }
        assert!(
            per_second.iter().all(|n| (60..140).contains(n)),
            "{per_second:?}"
        );
        assert_eq!(
            probing_start_offset(Some(42), &nodes[0], Duration::ZERO),
            Duration::ZERO
        );
    }

    /// Tests that the prober does not send probes that would exceed its locked-liquidity budget.
    #[tokio::test(start_paused = true)]
    async fn test_prober_respects_locked_budget() {
        let network = TestNetwork::new(4, &[(0, 1), (1, 2), (2, 3)], 500_000_000).await;
        let node = network.node(0);
        let strategy = RandomWalkStrategy::new(node.clone(), 3, 10_000, 100_000, Some(5));
        let prober = Prober::new(node, Box::new(strategy), Duration::from_secs(10), 1_000);
        let stats = prober.stats();
        network
            .tasks
            .spawn(prober.run(network.tasks.clone(), network.shutdown.1.clone()));

        tokio::time::sleep(Duration::from_secs(35)).await;
        assert_eq!(stats.sent.load(Ordering::SeqCst), 0);
        assert_eq!(stats.skipped_over_budget.load(Ordering::SeqCst), 3);

        network.shutdown().await;
    }

    /// Sends a real payment of `amount_msat` from node `from` to node `to`, to move balances.
    async fn pay(network: &TestNetwork, from: usize, to: usize, amount_msat: u64) {
        let node = network.node(from);
        let hash = node
            .send_payment(network.pubkeys[to], amount_msat)
            .await
            .unwrap();
        let result = node
            .track_payment(&hash, network.shutdown.1.clone())
            .await
            .unwrap();
        assert_eq!(result.payment_outcome, PaymentOutcome::Success);
    }

    /// Runs a balance discovery strategy by hand for up to `max_probes` probes, feeding each result back to it.
    async fn run_bda(
        network: &TestNetwork,
        strategy: &BalanceDiscoveryStrategy<SimGraph, SimulationClock>,
        max_probes: usize,
    ) {
        let node = network.node(0);
        for _ in 0..max_probes {
            let Some(path) = strategy.next_probe().await else {
                continue;
            };
            let probe = node
                .probe(path.clone(), network.shutdown.1.clone())
                .await
                .unwrap();
            strategy.on_probe_result(&path, Some(&probe)).await;
        }
    }

    /// Reads the balance discovery log written to `dir`, as one map of column name to value per row.
    fn read_bda_log(event_log: &EventLog, dir: &std::path::Path) -> Vec<HashMap<String, String>> {
        event_log.flush().unwrap();
        let path = dir.join("bda_balances_0.csv");
        if !path.exists() {
            return vec![];
        }
        let mut reader = csv::Reader::from_path(path).unwrap();
        let headers = reader.headers().unwrap().clone();
        reader
            .records()
            .map(|r| {
                headers
                    .iter()
                    .map(String::from)
                    .zip(r.unwrap().iter().map(String::from))
                    .collect()
            })
            .collect()
    }

    fn bda_strategy(
        network: &TestNetwork,
        max_hops_to_target: usize,
        event_log: &Arc<EventLog>,
    ) -> BalanceDiscoveryStrategy<SimGraph, SimulationClock> {
        BalanceDiscoveryStrategy::new(
            network.node(0),
            max_hops_to_target,
            DEFAULT_BDA_PRECISION_MSAT,
            DEFAULT_BDA_MAX_CONCURRENT_SEARCHES,
            DEFAULT_BDA_MAX_INCONCLUSIVE,
            Some(11),
        )
        .with_event_log(Some(event_log.clone()))
    }

    /// Tests that balance discovery measures a channel one hop away to within the precision: on A -- B -- C, A
    /// measures how much B can send to C, after a payment has moved part of B's balance to C.
    #[tokio::test]
    async fn test_bda_measures_balance_one_hop_away() {
        let capacity = 1_000_000_000;
        let network = TestNetwork::new(3, &[(0, 1), (1, 2)], capacity).await;
        pay(&network, 1, 2, 123_456_789).await;
        let expected = capacity / 2 - 123_456_789;

        let dir = tempfile::tempdir().unwrap();
        let event_log = Arc::new(EventLog::new(dir.path().to_path_buf(), 1, UNIX_EPOCH));
        let strategy = bda_strategy(&network, 1, &event_log);

        // A binary search over 500_000 sat to 1 sat takes about 19 probes.
        run_bda(&network, &strategy, 25).await;
        let rows = read_bda_log(&event_log, dir.path());
        let row = &rows[0];
        assert_eq!(row["scid"], "1");
        assert_eq!(row["from_node"], network.pubkeys[1].to_string());
        assert_eq!(row["to_node"], network.pubkeys[2].to_string());
        assert_eq!(row["outcome"], "measured");
        assert_eq!(row["hops_to_target"], "1");
        assert_eq!(row["inconclusive"], "0");
        assert_eq!(row["actual_sendable_msat"], expected.to_string());

        let lower: u64 = row["lower_msat"].parse().unwrap();
        let upper: u64 = row["upper_msat"].parse().unwrap();
        assert!(lower <= expected && expected <= upper, "{lower} {upper}");
        assert!(upper - lower < DEFAULT_BDA_PRECISION_MSAT);
        let probes: u32 = row["probes"].parse().unwrap();
        assert!((15..=25).contains(&probes), "{probes} probes");

        network.shutdown().await;
    }

    /// Tests that balance discovery reaches channels further away when allowed to, and uses the error index to tell a
    /// failure at an earlier hop (inconclusive) from a failure at the target. On A -- B -- C -- D, B can only send
    /// 50_000 sat to C, so probes for C -- D above that fail at B -- C, and that search is abandoned.
    #[tokio::test]
    async fn test_bda_two_hops_and_earlier_failures() {
        let capacity = 1_000_000_000;
        let network = TestNetwork::new(4, &[(0, 1), (1, 2), (2, 3)], capacity).await;
        pay(&network, 1, 2, 450_000_000).await;
        pay(&network, 2, 3, 100_000_000).await;

        let dir = tempfile::tempdir().unwrap();
        let event_log = Arc::new(EventLog::new(dir.path().to_path_buf(), 1, UNIX_EPOCH));

        // With one hop, only B -- C is a target.
        let strategy = bda_strategy(&network, 1, &event_log);
        strategy.next_probe().await.unwrap();
        assert_eq!(strategy.state.lock().unwrap().targets.len(), 1);

        let strategy = bda_strategy(&network, 2, &event_log);
        run_bda(&network, &strategy, 40).await;
        let rows = read_bda_log(&event_log, dir.path());
        let by_scid = |scid: &str| rows.iter().find(|r| r["scid"] == scid).unwrap();

        // B -- C is measured: B has 50_000 sat left.
        let bc = by_scid("1");
        assert_eq!(bc["outcome"], "measured");
        let (lower, upper): (u64, u64) = (
            bc["lower_msat"].parse().unwrap(),
            bc["upper_msat"].parse().unwrap(),
        );
        assert!(lower <= 50_000_000 && 50_000_000 <= upper);

        // C -- D is two hops away. C can send 600_000 sat, but every probe above B's 50_000 sat fails at B -- C,
        // which says nothing about C -- D, so the search gives up.
        let cd = by_scid("2");
        assert_eq!(cd["hops_to_target"], "2");
        assert_eq!(cd["outcome"], "abandoned");
        assert_eq!(cd["inconclusive"], DEFAULT_BDA_MAX_INCONCLUSIVE.to_string());

        network.shutdown().await;
    }

    /// Tests that a search ends as route-limited when the probing node can't send enough to test larger amounts, after
    /// testing the most it can send. On A -- B -- C, B's balance towards C equals A's balance towards B, so the top of
    /// the range can't be reached once B's fee is added.
    #[tokio::test]
    async fn test_bda_route_limited() {
        let network = TestNetwork::new(3, &[(0, 1), (1, 2)], 1_000_000_000).await;
        let dir = tempfile::tempdir().unwrap();
        let event_log = Arc::new(EventLog::new(dir.path().to_path_buf(), 1, UNIX_EPOCH));
        let strategy = bda_strategy(&network, 1, &event_log);

        run_bda(&network, &strategy, 40).await;
        let rows = read_bda_log(&event_log, dir.path());
        assert_eq!(rows[0]["outcome"], "route_limited");
        // A can send 500_000 sat: 499_949_006 msat plus B's fee of 1_000 msat + 100 ppm (49_994 msat, rounded down).
        assert_eq!(rows[0]["lower_msat"], "499949006");
        assert_eq!(rows[0]["actual_sendable_msat"], "500000000");

        network.shutdown().await;
    }

    /// Runs a balance discovery strategy by hand until the log has `rows` rows (or 100 probes were sent).
    async fn run_bda_until(
        network: &TestNetwork,
        strategy: &BalanceDiscoveryStrategy<SimGraph, SimulationClock>,
        event_log: &EventLog,
        dir: &std::path::Path,
        rows: usize,
    ) -> Vec<HashMap<String, String>> {
        for _ in 0..100 {
            let log = read_bda_log(event_log, dir);
            if log.len() >= rows {
                return log;
            }
            run_bda(network, strategy, 1).await;
        }
        panic!("fewer than {rows} results after 100 probes");
    }

    /// Tests incremental re-measurement on A -- B -- C: the first search for B's balance towards C is a full binary
    /// search, the next (with nothing changed) takes two probes, and after a payment moves the balance the checks
    /// fail and the search finds the new balance.
    #[tokio::test]
    async fn test_bda_incremental_remeasurement() {
        let capacity = 1_000_000_000;
        let network = TestNetwork::new(3, &[(0, 1), (1, 2)], capacity).await;
        pay(&network, 1, 2, 123_456_789).await;

        let dir = tempfile::tempdir().unwrap();
        let event_log = Arc::new(EventLog::new(dir.path().to_path_buf(), 1, UNIX_EPOCH));
        let strategy = bda_strategy(&network, 1, &event_log).with_incremental(true);

        let rows = run_bda_until(&network, &strategy, &event_log, dir.path(), 2).await;
        let (first, second) = (&rows[0], &rows[1]);
        assert_eq!(first["from_previous"], "false");
        assert!(first["probes"].parse::<u32>().unwrap() > 10);
        assert_eq!(second["sweep"], "1");
        assert_eq!(second["from_previous"], "true");
        assert_eq!(second["probes"], "2");
        assert_eq!(second["outcome"], "measured");
        assert_eq!(
            (&second["lower_msat"], &second["upper_msat"]),
            (&first["lower_msat"], &first["upper_msat"])
        );

        // Move 1_000_000 msat from B to C: the old lower bound no longer gets through.
        pay(&network, 1, 2, 1_000_000).await;
        let expected = capacity / 2 - 123_456_789 - 1_000_000;
        let rows = run_bda_until(&network, &strategy, &event_log, dir.path(), 3).await;
        let third = &rows[2];
        assert_eq!(third["from_previous"], "true");
        assert_eq!(third["outcome"], "measured");
        assert!(third["probes"].parse::<u32>().unwrap() > 2);
        let (lower, upper): (u64, u64) = (
            third["lower_msat"].parse().unwrap(),
            third["upper_msat"].parse().unwrap(),
        );
        assert!(lower <= expected && expected <= upper, "{lower} {upper}");

        // Without incremental re-measurement, the second search starts from scratch.
        let dir = tempfile::tempdir().unwrap();
        let event_log = Arc::new(EventLog::new(dir.path().to_path_buf(), 1, UNIX_EPOCH));
        let strategy = bda_strategy(&network, 1, &event_log);
        let rows = run_bda_until(&network, &strategy, &event_log, dir.path(), 2).await;
        assert_eq!(rows[1]["from_previous"], "false");
        assert!(rows[1]["probes"].parse::<u32>().unwrap() > 10);

        network.shutdown().await;
    }

    /// Tests that several probes can share the probing node's own channel, while other channels carry one at a time.
    /// On A -- B, with B also connected to C and D, both of B's channels are targets behind A's one channel to B.
    #[tokio::test]
    async fn test_bda_shares_own_channels() {
        let network = TestNetwork::new(4, &[(0, 1), (1, 2), (1, 3)], 1_000_000_000).await;
        let dir = tempfile::tempdir().unwrap();
        let event_log = Arc::new(EventLog::new(dir.path().to_path_buf(), 1, UNIX_EPOCH));
        let strategy = bda_strategy(&network, 1, &event_log);

        // Two probes go out without waiting for results: both over A -- B, to different targets.
        let first = strategy.next_probe().await.unwrap();
        let second = strategy.next_probe().await.unwrap();
        assert_eq!(first.hops[0].short_channel_id, 0);
        assert_eq!(second.hops[0].short_channel_id, 0);
        let targets: HashSet<u64> = [
            first.hops[1].short_channel_id,
            second.hops[1].short_channel_id,
        ]
        .into();
        assert_eq!(targets, HashSet::from([1, 2]));
        {
            let state = strategy.state.lock().unwrap();
            assert_eq!(state.own_in_flight.get(&0), Some(&2));
            assert_eq!(state.busy_scids, HashSet::from([1, 2]));
        }

        // Both targets have a probe in flight, so there is nothing else to send.
        assert!(strategy.next_probe().await.is_none());

        // Results release the channels.
        for path in [first, second] {
            let probe = network
                .node(0)
                .probe(path.clone(), network.shutdown.1.clone())
                .await
                .unwrap();
            strategy.on_probe_result(&path, Some(&probe)).await;
        }
        {
            let state = strategy.state.lock().unwrap();
            assert!(state.own_in_flight.is_empty());
            assert!(state.busy_scids.is_empty());
        }

        network.shutdown().await;
    }

    /// Tests that the prober runs balance discovery on a sub-second interval, feeding results back to the strategy,
    /// and that searches start again from the top of the target list once they are all done.
    #[tokio::test(start_paused = true)]
    async fn test_prober_runs_bda_with_interval_ms() {
        let capacity = 1_000_000_000;
        let network = TestNetwork::new(4, &[(0, 1), (1, 2), (1, 3)], capacity).await;
        pay(&network, 1, 2, 200_000_000).await;
        pay(&network, 1, 3, 300_000_000).await;

        let dir = tempfile::tempdir().unwrap();
        let event_log = Arc::new(EventLog::new(dir.path().to_path_buf(), 1, UNIX_EPOCH));
        let strategy = bda_strategy(&network, 1, &event_log);
        let mut config = ProbingConfig::new(ProbingStrategyConfig::BalanceDiscovery {
            max_hops_to_target: 1,
            precision_msat: DEFAULT_BDA_PRECISION_MSAT,
            max_concurrent_searches: DEFAULT_BDA_MAX_CONCURRENT_SEARCHES,
            max_inconclusive: DEFAULT_BDA_MAX_INCONCLUSIVE,
            incremental: false,
        });
        config.interval_ms = Some(10);
        assert_eq!(config.interval(), Duration::from_millis(10));

        let prober = Prober::new(
            network.node(0),
            Box::new(strategy),
            config.interval(),
            u64::MAX,
        );
        let stats = prober.stats();
        network
            .tasks
            .spawn(prober.run(network.tasks.clone(), network.shutdown.1.clone()));

        // 100 probes in one second: enough for both channels, twice.
        tokio::time::sleep(Duration::from_millis(1005)).await;
        assert_eq!(stats.sent.load(Ordering::SeqCst), 100);

        let rows = read_bda_log(&event_log, dir.path());
        let measured = |scid: &str, sweep: &str| {
            rows.iter()
                .any(|r| r["scid"] == scid && r["sweep"] == sweep && r["outcome"] == "measured")
        };
        assert!(measured("1", "0") && measured("2", "0"), "{rows:?}");
        assert!(measured("1", "1") || measured("2", "1"), "{rows:?}");
        for row in &rows {
            let (lower, upper, actual): (u64, u64, u64) = (
                row["lower_msat"].parse().unwrap(),
                row["upper_msat"].parse().unwrap(),
                row["actual_sendable_msat"].parse().unwrap(),
            );
            assert!(lower <= actual && actual <= upper, "{row:?}");
        }

        network.shutdown().await;
    }

    /// Tests that the default probing interval is still 10 seconds, and that `interval_ms` replaces it when set.
    #[test]
    fn test_probing_interval() {
        let config: ProbingConfig =
            serde_json::from_str(r#"{"strategy": {"random_walk": {"max_hops": 4}}}"#).unwrap();
        assert_eq!(config.interval(), Duration::from_secs(10));

        let config: ProbingConfig = serde_json::from_str(
            r#"{"strategy": {"random_walk": {"max_hops": 4}}, "interval_secs": 30, "interval_ms": 250}"#,
        )
        .unwrap();
        assert_eq!(config.interval(), Duration::from_millis(250));

        let mut config = config;
        config.interval_ms = Some(0);
        assert!(config.validate().is_err());
    }

    /// Tests parsing and validation of the balance discovery strategy's settings.
    #[test]
    fn test_bda_config() {
        let config: ProbingConfig =
            serde_json::from_str(r#"{"strategy": {"balance_discovery": {}}}"#).unwrap();
        assert_eq!(
            config.strategy,
            ProbingStrategyConfig::BalanceDiscovery {
                max_hops_to_target: DEFAULT_BDA_MAX_HOPS_TO_TARGET,
                precision_msat: DEFAULT_BDA_PRECISION_MSAT,
                max_concurrent_searches: DEFAULT_BDA_MAX_CONCURRENT_SEARCHES,
                max_inconclusive: DEFAULT_BDA_MAX_INCONCLUSIVE,
                incremental: false,
            }
        );
        assert_eq!(config.strategy.name(), "balance_discovery");
        assert!(config.validate().is_ok());

        let config: ProbingConfig = serde_json::from_str(
            r#"{"strategy": {"balance_discovery": {"max_hops_to_target": 3, "precision_msat": 10,
                "max_concurrent_searches": 5, "max_inconclusive": 2, "incremental": true}}}"#,
        )
        .unwrap();
        assert_eq!(
            config.strategy,
            ProbingStrategyConfig::BalanceDiscovery {
                max_hops_to_target: 3,
                precision_msat: 10,
                max_concurrent_searches: 5,
                max_inconclusive: 2,
                incremental: true,
            }
        );

        let invalid =
            |strategy: ProbingStrategyConfig| ProbingConfig::new(strategy).validate().is_err();
        let valid = ProbingStrategyConfig::BalanceDiscovery {
            max_hops_to_target: 1,
            precision_msat: 1,
            max_concurrent_searches: 1,
            max_inconclusive: 1,
            incremental: false,
        };
        for field in 0..4 {
            let mut s = valid.clone();
            if let ProbingStrategyConfig::BalanceDiscovery {
                max_hops_to_target,
                precision_msat,
                max_concurrent_searches,
                max_inconclusive,
                ..
            } = &mut s
            {
                match field {
                    0 => *max_hops_to_target = 0,
                    1 => *precision_msat = 0,
                    2 => *max_concurrent_searches = 0,
                    _ => *max_inconclusive = 0,
                }
            }
            assert!(invalid(s), "field {field}");
        }
        assert!(invalid(ProbingStrategyConfig::BalanceDiscovery {
            max_hops_to_target: MAX_PATH_LENGTH_ESTIMATE as usize,
            precision_msat: 1,
            max_concurrent_searches: 1,
            max_inconclusive: 1,
            incremental: false,
        }));
    }

    /// Tests parsing of the probing section of a simulation file, including defaults.
    #[test]
    fn test_probing_config_parsing() {
        let config: ProbingConfig =
            serde_json::from_str(r#"{"strategy": {"random_walk": {"max_hops": 4}}}"#).unwrap();
        assert_eq!(
            config,
            ProbingConfig::new(ProbingStrategyConfig::RandomWalk { max_hops: 4 })
        );
        assert!(config.validate().is_ok());

        let config: ProbingConfig = serde_json::from_str(
            r#"{
                "strategy": {"high_degree": {"top_node_count": 50}},
                "nodes": ["0277622bf4c497475960bf91bd3c673a4cb4e9b589cebfde9700c197b3989cc1b8"],
                "interval_secs": 30,
                "max_locked_msat": 5000000,
                "min_amount_msat": 1000,
                "max_amount_msat": 2000,
                "cooldown_secs": 600,
                "diversity_penalty_msat": 250
            }"#,
        )
        .unwrap();
        assert_eq!(
            config.strategy,
            ProbingStrategyConfig::HighDegree { top_node_count: 50 }
        );
        assert_eq!(config.nodes.len(), 1);
        assert_eq!(config.interval_secs, 30);
        assert_eq!(config.max_locked_msat, 5_000_000);
        assert_eq!(
            (config.min_amount_msat, config.max_amount_msat),
            (1000, 2000)
        );
        assert_eq!(config.cooldown_secs, 600);
        assert_eq!(config.diversity_penalty_msat, Some(250));
        assert!(config.validate().is_ok());

        // A missing strategy is an error.
        assert!(serde_json::from_str::<ProbingConfig>(r#"{"interval_secs": 30}"#).is_err());
    }

    /// Tests that invalid probing configs are rejected.
    #[test]
    fn test_probing_config_validation() {
        let valid = ProbingConfig::new(ProbingStrategyConfig::HighDegree { top_node_count: 10 });

        let mut config = valid.clone();
        config.interval_secs = 0;
        assert!(config.validate().is_err());

        let mut config = valid.clone();
        config.min_amount_msat = 0;
        assert!(config.validate().is_err());

        let mut config = valid.clone();
        config.min_amount_msat = config.max_amount_msat + 1;
        assert!(config.validate().is_err());

        let mut config = valid.clone();
        config.strategy = ProbingStrategyConfig::HighDegree { top_node_count: 0 };
        assert!(config.validate().is_err());
    }

    fn setup(json: &str) -> Result<ProbingSetup, String> {
        serde_json::from_str::<ProbingSetup>(json).map_err(|e| e.to_string())
    }

    /// Tests that the single-strategy form still works: without nodes every node probes, with nodes only they do.
    #[test]
    fn test_probing_setup_single_strategy() {
        let nodes: Vec<PublicKey> = (0..3).map(|_| get_random_keypair().1).collect();

        let all = setup(r#"{"strategy": {"random_walk": {"max_hops": 4}}}"#).unwrap();
        all.validate().unwrap();
        let assigned = all.assignments(&nodes).unwrap();
        assert_eq!(assigned.len(), 3);
        assert!(assigned
            .iter()
            .all(|(_, c)| c.strategy.name() == "random_walk"));

        let some = setup(&format!(
            r#"{{"strategy": {{"high_degree": {{"top_node_count": 5}}}}, "nodes": ["{}"]}}"#,
            nodes[1]
        ))
        .unwrap();
        some.validate().unwrap();
        let assigned = some.assignments(&nodes).unwrap();
        assert_eq!(assigned.len(), 1);
        assert_eq!(assigned[0].0, nodes[1]);
    }

    /// Tests groups with a default: listed nodes use their group's settings, everyone else the default, or nothing.
    #[test]
    fn test_probing_setup_groups() {
        let nodes: Vec<PublicKey> = (0..4).map(|_| get_random_keypair().1).collect();
        let groups = format!(
            r#"[
                {{"nodes": ["{}", "{}"], "strategy": {{"high_degree": {{"top_node_count": 5}}}}}},
                {{"nodes": ["{}"], "strategy": {{"random_walk": {{"max_hops": 6}}}}, "interval_secs": 30}}
            ]"#,
            nodes[0], nodes[1], nodes[2]
        );

        let with_default = setup(&format!(
            r#"{{"default": {{"strategy": {{"random_walk": {{"max_hops": 3}}}}}}, "groups": {groups}}}"#
        ))
        .unwrap();
        with_default.validate().unwrap();
        let assigned: HashMap<PublicKey, &ProbingConfig> = with_default
            .assignments(&nodes)
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(assigned.len(), 4);
        assert_eq!(assigned[&nodes[0]].strategy.name(), "high_degree");
        assert_eq!(assigned[&nodes[1]].strategy.name(), "high_degree");
        assert_eq!(assigned[&nodes[2]].interval_secs, 30);
        assert_eq!(
            assigned[&nodes[3]].strategy,
            ProbingStrategyConfig::RandomWalk { max_hops: 3 }
        );

        let none = setup(&format!(r#"{{"default": "none", "groups": {groups}}}"#)).unwrap();
        none.validate().unwrap();
        let assigned = none.assignments(&nodes).unwrap();
        assert_eq!(assigned.len(), 3);
        assert!(!assigned.iter().any(|(pk, _)| *pk == nodes[3]));

        // A node in a group must be in the network.
        let unknown = setup(&format!(
            r#"{{"default": "none", "groups": [{{"nodes": ["{}"], "strategy": {{"random_walk": {{"max_hops": 3}}}}}}]}}"#,
            get_random_keypair().1
        ))
        .unwrap();
        assert!(unknown.assignments(&nodes).is_err());
    }

    /// Tests the ways that a grouped probing section can be wrong.
    #[test]
    fn test_probing_setup_errors() {
        let pk = get_random_keypair().1;
        let rw = r#"{"random_walk": {"max_hops": 3}}"#;

        // No default.
        assert!(setup(&format!(
            r#"{{"groups": [{{"nodes": ["{pk}"], "strategy": {rw}}}]}}"#
        ))
        .unwrap_err()
        .contains("default"));
        // A default that isn't "none" or a config.
        assert!(setup(r#"{"default": "all", "groups": []}"#).is_err());
        // A default that lists nodes.
        assert!(setup(&format!(
            r#"{{"default": {{"nodes": ["{pk}"], "strategy": {rw}}}, "groups": []}}"#
        ))
        .is_err());
        // Unknown fields.
        assert!(setup(r#"{"default": "none", "group": []}"#).is_err());

        // A group without nodes, and a node in two groups.
        let empty = setup(&format!(
            r#"{{"default": "none", "groups": [{{"strategy": {rw}}}]}}"#
        ))
        .unwrap();
        assert!(empty.validate().is_err());
        let twice = setup(&format!(
            r#"{{"default": "none", "groups": [{{"nodes": ["{pk}"], "strategy": {rw}}}, {{"nodes": ["{pk}"], "strategy": {rw}}}]}}"#
        ))
        .unwrap();
        assert!(twice
            .validate()
            .unwrap_err()
            .to_string()
            .contains("more than one"));
        // Invalid settings in a group.
        let bad = setup(&format!(
            r#"{{"default": "none", "groups": [{{"nodes": ["{pk}"], "strategy": {rw}, "interval_secs": 0}}]}}"#
        ))
        .unwrap();
        assert!(bad.validate().is_err());
    }

    /// Tests that probing can't be started on a node that isn't in the simulated network.
    #[tokio::test]
    async fn test_start_probing_rejects_unknown_node() {
        let network = TestNetwork::new(2, &[(0, 1)], 500_000_000).await;

        let mut config = ProbingConfig::new(ProbingStrategyConfig::RandomWalk { max_hops: 3 });
        config.nodes = vec![get_random_keypair().1];
        let setup = ProbingSetup {
            default: None,
            groups: vec![config],
        };
        assert!(start_probing(
            &setup,
            &network.nodes,
            None,
            None,
            &network.tasks,
            network.shutdown.1.clone()
        )
        .is_err());

        network.shutdown().await;
    }

    /// Tests that a resolved probe is written to the events log, with a balances row for every channel on its path
    /// that pairs the probing node's scorer estimate with the channel's actual state.
    #[tokio::test]
    async fn test_record_probe_logs_estimates_and_actual_balances() {
        let capacity = 500_000_000;
        let network = TestNetwork::new(4, &[(0, 1), (1, 2), (2, 3)], capacity).await;
        let node = network.node(0);
        let dir = tempfile::tempdir().unwrap();
        let event_log = EventLog::new(dir.path().to_path_buf(), 1, UNIX_EPOCH);

        let strategy = RandomWalkStrategy::new(node.clone(), 3, 10_000, 10_000, Some(9));
        let path = loop {
            let path = strategy.next_probe().await.unwrap();
            if path.hops.len() == 3 {
                break path;
            }
        };
        let probe = node
            .probe(path.clone(), network.shutdown.1.clone())
            .await
            .unwrap();
        assert_eq!(probe.result.payment_outcome, PaymentOutcome::Success);
        record_probe(&node, &path, &probe, "random_walk", &event_log)
            .await
            .unwrap();
        event_log.flush().unwrap();

        let mut events = csv::Reader::from_path(dir.path().join("events_0.csv")).unwrap();
        let events: Vec<csv::StringRecord> = events.records().map(|r| r.unwrap()).collect();
        assert_eq!(events.len(), 1);
        assert_eq!(&events[0][0], "probe");
        assert_eq!(&events[0][2], network.pubkeys[3].to_string());
        assert_eq!(&events[0][12], "3");
        assert_eq!(&events[0][13], "random_walk");

        let mut balances = csv::Reader::from_path(dir.path().join("probe_balances_0.csv")).unwrap();
        let headers = balances.headers().unwrap().clone();
        let column = |name: &str| headers.iter().position(|h| h == name).unwrap();
        let rows: Vec<csv::StringRecord> = balances.records().map(|r| r.unwrap()).collect();
        assert_eq!(rows.len(), 3);

        assert!(rows.iter().all(|r| &r[column("strategy")] == "random_walk"));
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row[column("hop_index")], i.to_string());
            assert_eq!(row[column("scid")], i.to_string());
            assert_eq!(row[column("from_node")], network.pubkeys[i].to_string());
            assert_eq!(row[column("to_node")], network.pubkeys[i + 1].to_string());
            assert_eq!(row[column("observer")], network.pubkeys[0].to_string());
            // The probe reached its destination, so every channel is estimated to hold at least the probed amount.
            let estimated_min: u64 = row[column("estimated_min_msat")].parse().unwrap();
            assert!(estimated_min >= 10_000);
            // Probes never move balances, so each channel still has its starting balance of half its capacity.
            assert_eq!(
                row[column("actual_balance_msat")],
                (capacity / 2).to_string()
            );

            // Each hop carries the final amount plus the fees of the hops after it.
            let hop_amount: u64 = path.hops[i..].iter().map(|h| h.fee_msat).sum();
            assert_eq!(row[column("hop_amount_msat")], hop_amount.to_string());

            // The probe succeeded, so the live bounds say the hop amount can be carried.
            let live: f64 = row[column("live_success_prob")].parse().unwrap();
            assert!(live > 0.99, "live success probability {live}");

            // The probe added a data point to each channel's historical model: one bucket weight per bound.
            for buckets in ["hist_min_buckets", "hist_max_buckets"] {
                let weights: Vec<u16> = row[column(buckets)]
                    .split(' ')
                    .map(|w| w.parse().unwrap())
                    .collect();
                assert_eq!(weights.len(), 32);
                assert!(weights.iter().any(|w| *w > 0), "{buckets}: {weights:?}");
            }

            // With a single data point, the historical model already gives a success probability, though it is more
            // cautious than the live bounds.
            let hist: f64 = row[column("hist_success_prob")].parse().unwrap();
            assert!(
                hist > 0.0 && hist <= live,
                "historical success probability {hist}"
            );
        }

        network.shutdown().await;
    }
}

//! Sampled payments: every sender draws its payments from one shared pool of amounts (for example, the amounts of
//! a set of card transactions), sending as a Poisson process so that the whole network sends a fixed number of
//! payments per second on average.
//!
//! Each payment is drawn when it is sent, from the sender's live channel state:
//! 1. The sender picks one of its channels, weighted by how much it could send over it right now.
//! 2. The amount is drawn uniformly from the pool amounts below that channel's sendable limit.
//! 3. The receiver is drawn uniformly from the nodes (other than the sender) with a channel whose capacity is more
//!    than twice the amount.
//!
//! The chosen channel only bounds the amount: the payment is routed as usual, and may not use that channel.

use std::collections::HashMap;
use std::sync::Arc;

use bitcoin::secp256k1::PublicKey;
use rand::Rng;
use rand_distr::{Distribution, Exp, WeightedIndex};
use tokio::time::Duration;

use crate::{MutRng, NodeInfo, PaymentGenerationError};

/// The payments of a sampled run: a pool of amounts, the nodes that send, and the network-wide payment rate.
#[derive(Debug, Clone)]
pub struct SampledWorkload {
    /// The amounts (msat) that payments are drawn from. Every amount must be non-zero.
    pub amounts_msat: Vec<u64>,
    /// The nodes that send payments. When `None`, every node that we control sends.
    pub senders: Option<Vec<PublicKey>>,
    /// The average number of payments per second, summed over all senders.
    pub payments_per_sec: f64,
}

/// The nodes that can receive sampled payments, sorted by the capacity of their largest channel, so that the nodes
/// that can receive an amount are a suffix of the list.
pub(crate) struct ReceiverPool {
    /// `(largest channel capacity in msat, node)`, sorted by capacity and then public key.
    by_capacity: Vec<(u64, NodeInfo)>,
    /// Each node's index in `by_capacity`, used to leave the sender out of its own draws.
    index: HashMap<PublicKey, usize>,
}

impl ReceiverPool {
    /// Builds the pool from each node's largest channel capacity (msat).
    pub(crate) fn new(mut nodes: Vec<(u64, NodeInfo)>) -> Self {
        nodes.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.pubkey.cmp(&b.1.pubkey)));
        let index = nodes
            .iter()
            .enumerate()
            .map(|(i, (_, node))| (node.pubkey, i))
            .collect();
        Self {
            by_capacity: nodes,
            index,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.by_capacity.len()
    }

    /// Draws a node other than `source` with a channel of more than twice `amount_msat`, or `None` if there is none.
    fn draw<R: Rng + ?Sized>(
        &self,
        rng: &mut R,
        source: &PublicKey,
        amount_msat: u64,
    ) -> Option<NodeInfo> {
        let threshold = amount_msat.saturating_mul(2);
        let start = self
            .by_capacity
            .partition_point(|(cap, _)| *cap <= threshold);
        // Skip over the source if it is among the eligible nodes.
        let skip = self.index.get(source).copied().filter(|&i| i >= start);
        let eligible = self.by_capacity.len() - start - usize::from(skip.is_some());
        if eligible == 0 {
            return None;
        }

        let mut i = start + rng.gen_range(0..eligible);
        if skip.is_some_and(|s| i >= s) {
            i += 1;
        }
        Some(self.by_capacity[i].1.clone())
    }
}

/// Why a sampled payment could not be drawn.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DrawFailure {
    /// None of the sender's channels can currently send more than the smallest amount in the pool.
    NoSendableChannel,
    /// No node other than the sender has a channel of more than twice the drawn amount.
    NoReceiver(u64),
}

/// One sender's sampled payments.
pub(crate) struct SampledPayments {
    rng: MutRng,
    /// The time between the sender's payments, in seconds.
    gap: Exp<f64>,
    /// The pool of amounts, sorted.
    amounts: Arc<Vec<u64>>,
    receivers: Arc<ReceiverPool>,
}

impl SampledPayments {
    /// Creates a sender that sends `payments_per_sec` payments per second on average. `amounts` must be sorted and
    /// non-empty.
    pub(crate) fn new(
        rng: MutRng,
        payments_per_sec: f64,
        amounts: Arc<Vec<u64>>,
        receivers: Arc<ReceiverPool>,
    ) -> Result<Self, PaymentGenerationError> {
        if amounts.is_empty() {
            return Err(PaymentGenerationError(
                "the pool of amounts is empty".to_string(),
            ));
        }
        let gap = Exp::new(payments_per_sec).map_err(|e| {
            PaymentGenerationError(format!("invalid rate {payments_per_sec}/s: {e}"))
        })?;
        Ok(Self {
            rng,
            gap,
            amounts,
            receivers,
        })
    }

    /// The wait until the sender's next payment.
    pub(crate) fn next_wait(&self) -> Result<Duration, PaymentGenerationError> {
        let mut rng = self
            .rng
            .0
            .lock()
            .map_err(|e| PaymentGenerationError(format!("rng lock poisoned: {e}")))?;
        Ok(Duration::from_secs_f64(self.gap.sample(&mut *rng)))
    }

    /// Draws a payment from `source`, given what it can currently send over each of its channels (msat). Returns the
    /// receiver and the amount, or why no payment could be drawn.
    pub(crate) fn draw(
        &self,
        source: &PublicKey,
        sendable_msat: &[u64],
    ) -> Result<Result<(NodeInfo, u64), DrawFailure>, PaymentGenerationError> {
        let mut rng = self
            .rng
            .0
            .lock()
            .map_err(|e| PaymentGenerationError(format!("rng lock poisoned: {e}")))?;
        Ok(draw_payment(
            &mut *rng,
            source,
            sendable_msat,
            &self.amounts,
            &self.receivers,
        ))
    }
}

/// See the module documentation. `amounts` must be sorted and non-empty.
fn draw_payment<R: Rng + ?Sized>(
    rng: &mut R,
    source: &PublicKey,
    sendable_msat: &[u64],
    amounts: &[u64],
    receivers: &ReceiverPool,
) -> Result<(NodeInfo, u64), DrawFailure> {
    // Only channels that can send more than the smallest amount have an amount below their limit.
    let channels: Vec<u64> = sendable_msat
        .iter()
        .copied()
        .filter(|&limit| limit > amounts[0])
        .collect();
    if channels.is_empty() {
        return Err(DrawFailure::NoSendableChannel);
    }
    let channel = WeightedIndex::new(&channels)
        .expect("weights are positive")
        .sample(rng);

    let below = amounts.partition_point(|&a| a < channels[channel]);
    let amount = amounts[rng.gen_range(0..below)];

    let receiver = receivers
        .draw(rng, source, amount)
        .ok_or(DrawFailure::NoReceiver(amount))?;
    Ok((receiver, amount))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::create_nodes;
    use rand::SeedableRng;
    use rand_chacha::ChaCha8Rng;

    fn pool(capacities: &[u64]) -> (ReceiverPool, Vec<NodeInfo>) {
        let nodes: Vec<NodeInfo> = create_nodes(capacities.len(), 0)
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        let pool = ReceiverPool::new(capacities.iter().copied().zip(nodes.clone()).collect());
        (pool, nodes)
    }

    #[test]
    fn amounts_stay_below_the_chosen_channel() {
        let (receivers, nodes) = pool(&[1_000_000, 1_000_000]);
        let amounts = [10, 20, 30, 40, 50];
        let mut rng = ChaCha8Rng::seed_from_u64(1);

        for _ in 0..1000 {
            // A single channel that can send 35: only 10, 20 and 30 are below it.
            let (_, amount) =
                draw_payment(&mut rng, &nodes[0].pubkey, &[35], &amounts, &receivers).unwrap();
            assert!(amount < 35, "drew {amount}");
        }
    }

    #[test]
    fn channels_are_weighted_by_sendable_amount() {
        let (receivers, nodes) = pool(&[1_000_000, 1_000_000]);
        // Below 15 there is only 10, and below 1_000 there is only 10 or 500.
        let amounts = [10, 500];
        let mut rng = ChaCha8Rng::seed_from_u64(2);

        // Channels of 15 and 985: the big one is picked ~98.5% of the time, and then 500 half of the time.
        let big = (0..10_000)
            .filter(|_| {
                draw_payment(&mut rng, &nodes[0].pubkey, &[15, 985], &amounts, &receivers)
                    .unwrap()
                    .1
                    == 500
            })
            .count();
        assert!((4_700..5_150).contains(&big), "drew 500 {big} times");
    }

    #[test]
    fn no_channel_can_send_the_smallest_amount() {
        let (receivers, nodes) = pool(&[1_000_000, 1_000_000]);
        let mut rng = ChaCha8Rng::seed_from_u64(3);
        assert_eq!(
            draw_payment(&mut rng, &nodes[0].pubkey, &[0, 10], &[10, 20], &receivers).err(),
            Some(DrawFailure::NoSendableChannel)
        );
        assert_eq!(
            draw_payment(&mut rng, &nodes[0].pubkey, &[], &[10], &receivers).err(),
            Some(DrawFailure::NoSendableChannel)
        );
    }

    #[test]
    fn receivers_need_a_channel_of_twice_the_amount_and_exclude_the_sender() {
        // Node capacities: 100, 200, 201, 300. For an amount of 100, only the 201 and 300 nodes qualify.
        let (receivers, nodes) = pool(&[100, 200, 201, 300]);
        let mut rng = ChaCha8Rng::seed_from_u64(4);

        let mut seen = std::collections::HashSet::new();
        for _ in 0..200 {
            seen.insert(
                receivers
                    .draw(&mut rng, &nodes[0].pubkey, 100)
                    .unwrap()
                    .pubkey,
            );
        }
        assert_eq!(seen, [nodes[2].pubkey, nodes[3].pubkey].into());

        // The 300 node sending: only the 201 node is left.
        for _ in 0..50 {
            assert_eq!(
                receivers
                    .draw(&mut rng, &nodes[3].pubkey, 100)
                    .unwrap()
                    .pubkey,
                nodes[2].pubkey
            );
        }

        // Nobody has a channel of more than 600.
        assert!(receivers.draw(&mut rng, &nodes[0].pubkey, 300).is_none());
        assert_eq!(
            draw_payment(&mut rng, &nodes[0].pubkey, &[1_000], &[300], &receivers).err(),
            Some(DrawFailure::NoReceiver(300))
        );
    }

    #[test]
    fn mean_wait_matches_the_rate() {
        let (receivers, _) = pool(&[1_000]);
        let sender = SampledPayments::new(
            MutRng::new(Some((5, None))),
            0.25,
            Arc::new(vec![1]),
            Arc::new(receivers),
        )
        .unwrap();
        let n = 20_000;
        let mean = (0..n)
            .map(|_| sender.next_wait().unwrap().as_secs_f64())
            .sum::<f64>()
            / n as f64;
        assert!((mean - 4.0).abs() < 0.15, "mean wait {mean}s");
    }
}

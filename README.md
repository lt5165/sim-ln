# SimLN

SimLN is a simulation tool that can be used to generate realistic 
payment activity on any lightning network topology. It is intentionally 
environment-agnostic so that it can be used across many environments - 
from integration tests to public signets. 

This tool is intended to serve developers who are familiar with 
lightning network development. It may be useful to you if you are:
* A protocol developer looking to test proposals. 
* An application developer load-testing your application.
* A signet operator interested in a hands-off way to run an active node. 
* A researcher generating synthetic data for a target topology.

## LN Implementation Support
* LND ✅
* CLN ✅
* Eclair ✅️
* LDK-Server ✅

See our [tracking issue](https://github.com/bitcoin-dev-project/sim-ln/issues/26)
for updates on implementation support (contributions welcome!).

## Pre-Requisites
SimLN requires you to "bring your own network" to generate activity 
on. You will need:
* A [lightning network](#lightning-environments) connected with any 
  topology of channels.
* Access to execute commands on _at least_ one node in the network.
* Rust compiler [installed](https://www.rust-lang.org/tools/install).
* Protoc [installed](https://grpc.io/docs/protoc-installation).

The simulator requires access details for a set of `nodes` that you
have permission to execute commands on. Note that the current version
of the simulator uses keysend to execute payments, which must be enabled as follows:
* LND: `--accept-keysend`
* CLN: enabled by default
* Eclair: `-Declair.features.keysend=optional` (or `--features.keysend=optional` if you're using Polar)
* LDK-Server: enabled by default via `spontaneous_send`

NOTE: for CLN `keysend` to work with eclair, you need to add additional config to eclair:
```
-Declair.channel.min-final-expiry-delta-blocks=N
-Declair.channel.fulfill-safety-before-timeout-blocks=M
```
where N and M are numbers, and N must be larger than M (N must be 22, CLN's default, or more)

## Getting Started

Once you have all the pre-requisites installed, clone the repo:
```
git clone https://github.com/bitcoin-dev-project/sim-ln
cd sim-ln
```

Install the CLI: 
```
make install
```

To run the simulation, create a simulation file `sim.json` in the working directory (see [setup instructions](#simulation-file-setup) for details) and run:

```
sim-cli
```

Run `sim-cli -h` for details on `--data-dir` and `--sim-file` options that allow specifying custom simulation file locations.

Interested in contributing to the project? See [CONTRIBUTING](docs/CONTRIBUTING.md) for more details.

### Simulation File Setup
The required access details will depend on the node implementation.  
* LND:

```
{
  "id": <node_id>,
  "address": <ip:port or domain:port>,
  "macaroon": <path_to_selected_macaroon>,
  "cert": <path_to_tls_cert>
}
```
* CLN:
```
{ 
  "id": <node_id>,
  "address": <ip:port or domain:port>,
  "ca_cert": <path_to_ca_cert>,
  "client_cert": <path_to_client_cert>,
  "client_key": <path_to_client_key>
}
```
* Eclair:
```
{ 
  "id": <node_id>,
  "base_url": <ip:port or domain:port>,
  "api_username": <username_to_authorize>,
  "api_password": <password_to_authorize>
}
```
* LDK-Server:
```
{
  "address": <ip:port or domain:port>,
  "api_key": <hex_encoded_api_key>,
  "cert": <path_to_tls_cert>
}
```
The `api_key` is the raw bytes of `~/.ldk-server/<network>/api_key` hex-encoded.
Unlike other backends, ldk-server does not require an `id` field — the node's
public key and network are fetched automatically on startup.

Note: ldk-server channels are **unannounced by default**. Pass `--announce-channel`
to `open-channel` (and set `announcement_addresses` in the ldk-server config) to
make channels public and visible to other nodes for routing. Also ldk-server enforces a minimum final CLTV expiry delta
of **144 blocks** on inbound keysend payments. Ensure that sending nodes are configured with a sufficiently high final
CLTV delta.

Payment activity can be simulated in two different ways:
* [Random activity](#setup---random-activity): generate random activity on the `nodes` provided, 
  using the graph topology to determine payment frequency and size.
* [Defined activity](#setup---defined-activity): provide descriptions of specific payments that 
  you would like the generator to execute.

### Setup - Random Activity

To run the simulator with random activity generation, you just need to 
provide a set of nodes and the simulator will generate activity based 
on the topology of the underlying graph. Note that payments will only 
be sent between the `nodes` that are provided so that liquidity does 
not "drain" from the simulation. Every node specified will be eligible
to send and receive payments when running with random activity.

```
{
  "nodes": [
    {
      "id": "Alice",
      "address": "127.0.0.1:10011",
      "macaroon": "/path/admin.macaroon",
      "cert": "/path/tls.cert"
    },
    { 
      "id": "0230a16a05c5ca120136b3a770a2adfdad88a68d526e63448a9eef88bddd6a30d8",
      "address": "localhost:10013",
      "ca_cert": "/path/ca.pem",
      "client_cert": "/path/client.pem",
      "client_key": "/path/client-key.pem"
    },
    { 
      "id": "carol",
      "base_url": "127.0.0.1:8286",
      "api_username": "",
      "api_password": "eclairpw"
    },
    {
      "address": "localhost:3536",
      "api_key": "ldk_server_hex_encoded_api_key",
      "cert": "/path/tls.crt"
    }
  ]
}
```

Nodes can be identified by an arbitrary string ("Alice", "CLN1", etc) or
by their node public key. If a valid public key is provided it *must* 
match the public key reported by the node.

There are a few cli flags that can be used to toggle the characteristics 
of the random activity that is generated: 
* `--expected-pmt-amt`: the approximate average amount that 
  will be sent by nodes, randomness will be introduced such that larger
  nodes send a wider variety of payment sizes around this expectation.
* `--min-pmt-amt`: the minimum payment amount in msat (default 1000,
  i.e. 1 sat). Payment amounts below it are redrawn. Without a minimum,
  large nodes produce many tiny payments (the median of the amount
  distribution is `expected^2 / limit`, where `limit` is half the
  smaller node's capacity), and payments below most channels' 1 sat
  minimum HTLC mostly fail to find a route. Set to 0 for no minimum.
  Note that redrawing raises the average payment amount, and so the
  volume each node sends, by a factor of one over the share of draws
  that meet the minimum: if half of draws fall below it, the average
  amount roughly doubles.
* `--capacity-multiplier`: the number of times over that each node in 
  the network sends their capacity in a calendar month, for example:
  * `capacity-multiplier=2` means that each node sends double their 
     capacity in a month.
  * `capacity-multiplier=0.5` means that each node sends half their 
    capacity in a month.
* `--fix-seed`: a `u64` value that allows you to generate random activities 
  deterministically from the provided seed, albeit with some limitations. 
  The simulations are not guaranteed to be perfectly deterministic because 
  tasks complete in slightly different orders on each run of the simulator. 
  With a fixed seed, we can guarantee that the order in which activities are
  dispatched will be deterministic.

### Setup - Defined Activity
If you would like SimLN to generate a specific payments between source 
and destination nodes, you can provide `activity` descriptions of the 
source, destination, frequency and amount for payments that you'd like 
to execute. Note that `source` nodes *must* be contained in `nodes`, 
but destination nodes can be any public node in the network (though 
this may result in liquidity draining over time).

Required fields:
```
"source": the payer
"destination": the payee
"interval_secs": how often the payments should be sent
"amount_msat": the amount of each payment
```

Optional fields:
```
"start_secs": the time to start sending payments
"count": the total number of payments to send
```

> If `start_secs` is not provided the payments will begin as soon as the simulation starts (default=0)

> If `count` is not provided the payments will continue for as long as the simulation runs (default=None)

The example simulation file below sets up the following simulation:
* Connect to `Alice` running LND to generate activity.
* Connect to `Bob` running CLN to generate activity.
* Dispatch 2000 msat payments from `Alice` to `Carol` every 1 seconds.
* Dispatch 140000 msat payments from `Bob` to `Alice` every 50 seconds.
* Dispatch 1000 msat payments from `Bob` to `Dave` every 2 seconds.
* Dispatch 10 payments (5000 msat each) from `Erin` to `Frank` at 2 second intervals, starting 20 seconds into the sim.
```
{
  "nodes": [
    {
      "id": "Alice",
      "address": "localhost:10011",
      "macaroon": "/path/admin.macaroon",
      "cert": "/path/tls.cert"
    },
    {
      "id": "0230a16a05c5ca120136b3a770a2adfdad88a68d526e63448a9eef88bddd6a30d8",
      "address": "127.0.0.1:10013",
      "ca_cert": "/path/ca.pem",
      "client_cert": "/path/client.pem",
      "client_key": "/path/client-key.pem"
    },
    {
      "id": "Erin",
      "address": "localhost:10012",
      "macaroon": "/path/admin.macaroon",
      "cert": "/path/tls.cert"      
    },
    {
      "id": "Frank",
      "address": "localhost:10014",
      "macaroon": "/path/admin.macaroon",
      "cert": "/path/tls.cert"      
    }
  ],
  "activity": [
    {
      "source": "Alice",
      "destination": "02d804ad31429c8cc29e20ec43b4129553eb97623801e534ab5a66cdcd2149dbed",
      "interval_secs": 1,
      "amount_msat": 2000
    },
    {
      "source": "0230a16a05c5ca120136b3a770a2adfdad88a68d526e63448a9eef88bddd6a30d8",
      "destination": "Alice",
      "interval_secs": 50,
      "amount_msat": 140000
    },
    {
      "source": "0230a16a05c5ca120136b3a770a2adfdad88a68d526e63448a9eef88bddd6a30d8",
      "destination": "03232e245059a2e7f6e32d6c4bca97fc4cda935c553ea3693adb3265a19050c3bf",
      "interval_secs": 2,
      "amount_msat": 1000
    },
    {
      "source": "Erin",
      "destination": "Frank",
      "start_secs": 20,
      "count": 10,
      "interval_secs": 2,
      "amount_msat": 5000
    }
  ]
}
```


Activity sources must reference an `id` defined in `nodes`, because the simulator can
only send payments from nodes that it controls. Destinations may reference either an
`id` defined in `nodes` or provide a pubkey or alias of a node in the public network.
If the alias provided is not unique in the public network, a pubkey must be used
to identify the node.

### Simulation Output

A summary of the results will be logged by the simulator. A full list of payments made with their outcomes
is available in `simulation_{timestamp}.csv` within the configured `{data_dir}/results`.

The same directory also contains:
* `events_{timestamp}.csv`: every payment and every probe (see
  [Background Probing](#background-probing)), with the same columns as the
  payment results plus:
  * `kind`: `payment` or `probe`.
  * `failed_scid`, `failure_reason` and `failure_detail`: the channel that
    could not carry a failed HTLC, the kind of failure (e.g.
    `InsufficientBalance`, `ExceedsInFlightTotal`) and the full failure
    message. These are only known on a simulated network.
  * `fee_msat`: the routing fees that the sender paid on top of
    `amount_msat`, for a successful payment on a simulated network. Empty
    for failed payments and probes.
  * `hop_count`: the number of channels in the route, for payments and
    probes that had one on a simulated network.
  * `strategy`: the probing strategy that sent a probe (`high_degree`,
    `random_walk` or `balance_discovery`). Empty for payments.
  * `route_scids` and `route_nodes`: the route of a payment or probe that
    had one on a simulated network, as space-separated lists in order from
    the sender: the short channel id of each channel, and the node at the
    far end of each channel (the last is the destination). For a failed
    payment or probe this is the whole route attempted, and `failed_scid`
    is the channel on it that could not carry the HTLC.

  `payment_outcome` is written in full, e.g. `IndexFailure(2)` for a
  failure at the channel at hop index 2 of the path. For probes, `Success`
  means that the probe reached its final hop.
* `probe_balances_{timestamp}.csv` (only when probing): when a probe
  resolves, one row for each channel on its path, comparing the probing
  node's scorer estimate of the liquidity in the probe's direction
  (`estimated_min_msat`, `estimated_max_msat`, empty if the scorer has no
  estimate) with the sending node's actual balance (`actual_balance_msat`)
  and the largest HTLC it could actually send (`actual_sendable_msat`).
  Rows link to the events log by `probe_hash`, and `strategy` is the
  probing strategy that sent the probe.
* `bda_balances_{timestamp}.csv` (only with the `balance_discovery`
  probing strategy): one row per finished balance search, with the
  measured channel (`scid`, `from_node`, `to_node`, `capacity_msat`), the
  measured bounds on how much `from_node` can send over it (`lower_msat`
  to `upper_msat`), how the search ended (`outcome`: `measured`,
  `at_htlc_max`, `route_limited` or `abandoned`), its start and end times
  (`start_time`, `time`), the number of probes it took (`probes`, of
  which `inconclusive` said nothing about the channel), the hops between
  the probing node and the channel (`hops_to_target`), which pass over
  the target list it belongs to (`sweep`), and whether it started from the
  channel's last measurement (`from_previous`, with `incremental`). For analysis, it also records
  the channel's actual state when the search finished
  (`actual_balance_msat`, `actual_sendable_msat`); the strategy itself
  never reads it.

  LDK's scorer keeps two models of each channel, and the log records
  both:
  * Live bounds (`estimated_min_msat`, `estimated_max_msat`), which decay
    with a 30 minute half-life.
  * A historical model, which LDK's default routing penalties mostly use.
    It is a histogram of where the bounds have been, which only decays
    with time after 14 days without new data. `hist_min_buckets` and
    `hist_max_buckets` are its 32 lower- and upper-bound bucket weights
    (space separated, from the bottom of the channel's capacity to the
    top; bucket widths are uneven and finer near the ends).

  `live_success_prob` and `hist_success_prob` are each model's estimated
  probability that the channel can carry `hop_amount_msat`, the amount
  the probe sent over it (its final amount plus the fees of later hops).

Run `sim-cli -h` for details on data directory (`--data-dir`) and other options including `--print-batch-size`
which affect how simulation outputs are persisted

## Lightning Environments
If you're looking to get started with local lightning development, we
recommend [polar](https://lightningpolar.com/). For larger deployments, 
see the [Scaling Lightning](https://github.com/scaling-lightning/scaling-lightning) 
project.

## Docker
If you want to run the cli in a containerized environment, see the docker set up docs [here](./docker/README.md)

## Advanced Usage - Network Simulation

If you are looking to simulate payments on large lightning networks 
without the resource consumption of setting up a large cluster of nodes,
you may be interested in dispatching payments on a simulated network.

To run on a simulated network, you will need to provide the desired 
topology and channel policies for each edge in the graph. The nodes in 
the network will be inferred from the edges provided. Simulation of 
payments on both a mocked and real lightning network is not supported, 
so the `sim_network` field is mutually exclusive with the `nodes` section 
described above.

The example that follows will execute random payments on a network 
consisting of three nodes and two channels. You may specify defined 
activity to execute on the mocked network, though you must refer to 
nodes by their pubkey (aliases are not yet supported).

```
{
  "sim_network": [
    {
      "scid": 1,
      "capacity_msat": 250000,
      "node_1": {
        "pubkey": "0344f37d544896dcc95a08ddd9bdfc2b756bf3f91b3f65bce588bd9d0228c24977",
        "max_htlc_count": 483,
        "max_in_flight_msat": 250000,
        "min_htlc_size_msat": 1,
        "max_htlc_size_msat": 100000,
        "cltv_expiry_delta": 40,
        "base_fee": 1000,
        "fee_rate_prop": 100
      },
      "node_2": {
        "pubkey": "020a30431ce58843eedf8051214dbfadb65b107cc598b8277f14bb9b33c9cd026f",
        "max_htlc_count": 15,
        "max_in_flight_msat": 100000,
        "min_htlc_size_msat": 1,
        "max_htlc_size_msat": 50000,
        "cltv_expiry_delta": 80,
        "base_fee": 2000,
        "fee_rate_prop": 500
      }
    },
    {
      "scid": 2,
      "capacity_msat": 100000,
      "node_1": {
        "pubkey": "020a30431ce58843eedf8051214dbfadb65b107cc598b8277f14bb9b33c9cd026f",
        "max_htlc_count": 200,
        "max_in_flight_msat": 100000,
        "min_htlc_size_msat": 1,
        "max_htlc_size_msat": 25000,
        "cltv_expiry_delta": 40,
        "base_fee": 1750,
        "fee_rate_prop": 100
      },
      "node_2": {
        "pubkey": "035c0b392725bb7298d56bf1bcb23634fc509d86a39a8141d435f9d4d6cd4b12eb",
        "max_htlc_count": 15,
        "max_in_flight_msat": 50000,
        "min_htlc_size_msat": 1,
        "max_htlc_size_msat": 50000,
        "cltv_expiry_delta": 80,
        "base_fee": 3000,
        "fee_rate_prop": 5
      }
    }
  ]
}
```

Note that you need to provide a policy in each direction, because each
participant in the channel sets their own forwarding policy and
restrictions on their counterparty. Each `node_N` entry is that node's
own policy for the direction it forwards in. The fields split across
the two parties as follows:

* Forwarder-advertised limits (`min_htlc_size_msat`,
  `max_htlc_size_msat`, `cltv_expiry_delta`, `base_fee`, `fee_rate_prop`)
  belong to the node forwarding the HTLC and are enforced against that
  node's own policy. These are the values a sender learns from gossip and
  uses during pathfinding.
* Counterparty-negotiated limits (`max_htlc_count`, `max_in_flight_msat`)
  constrain what may be offered inbound and are enforced against the
  receiving counterparty's policy.


### Random Activity Exclusions

When running with random activity (implied by the absence of `activity`),
every node listed in `sim_network` will be eligible to send and receive
payments. If you'd like to specify nodes in `sim_network` that do not
send/receive payments, you can include them in an `exclude` list:

```
{
  "sim_network": [ ... ],
  "exclude": [
    "020a30431ce58843eedf8051214dbfadb65b107cc598b8277f14bb9b33c9cd026f"
  ]
}
```

This is required for the case where you want to specify a channel that
will be used in the simulated network that is just responsible for 
forwarding payments, but does not send or receive any payments itself.

### Trace Replay

Instead of generating payments, a simulated network can replay a fixed
list of payments, for example one generated from external data. Set
`trace` to the path of a CSV file (relative paths are relative to the
simulation file's folder):

```
{
  "sim_network": [ ... ],
  "trace": "trace.csv"
}
```

The CSV has one row per payment:

```
time_secs,source,destination,amount_msat
12.5,0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798,020a30431ce58843eedf8051214dbfadb65b107cc598b8277f14bb9b33c9cd026f,60000000
13.1,020a30431ce58843eedf8051214dbfadb65b107cc598b8277f14bb9b33c9cd026f,Bob,60000000
```

* `time_secs`: when to send the payment, in seconds from the start of
  the simulation. Fractions are allowed, rounded to the millisecond.
* `source`: the sending node, by public key or alias. It must be a node
  in `sim_network`.
* `destination`: the receiving node, by public key or unique alias.
* `amount_msat`: the amount the destination receives. As for other
  payments, the sender pays routing fees on top (see `fee_msat` in the
  events log).

Each payment is sent once, at its time: rows don't need to be sorted,
and rows with the same time are sent in file order. The simulation ends
once every payment has been sent and resolved, or at `--total-time`,
whichever comes first. A trace can't be combined with `activity` or
`exclude`, but can be combined with `probing`.

### Sampled Payments

A simulated network can also draw its payments from a pool of amounts
(for example, the amounts of a set of card payments), at a fixed rate
across the whole network:

```
{
  "sim_network": [ ... ],
  "sampled": {
    "amounts": "amounts.csv",
    "senders": "senders.csv",
    "payments_per_sec": 2.0
  }
}
```

* `amounts`: a CSV with an `amount_msat` column, one non-zero amount
  per row.
* `senders` (optional): a CSV with a `source` column listing the nodes
  that send, by public key or alias. Every node sends if it is not set.
* `payments_per_sec` (optional, default 2): the average number of
  payments per second, summed over all senders. Each of the `N` senders
  sends as a Poisson process at `payments_per_sec / N`, so the network
  as a whole sends at `payments_per_sec`.

Relative paths are relative to the simulation file's folder. Each
payment is drawn when it is sent, from the sender's channels as they
are at that moment:

1. The sender picks one of its channels, weighted by how much it could
   currently send over it (its balance, capped by the channel's maximum
   HTLC and in-flight limits).
2. The amount is drawn uniformly from the pool amounts below that limit.
3. The receiver is drawn uniformly from the nodes other than the sender
   that have a channel with more than twice the amount in capacity.

If none of the sender's channels can send the smallest amount, or no
node can receive the amount drawn, that payment is skipped (logged at
debug level), so the rate achieved can be a little lower than
`payments_per_sec`. The chosen channel only bounds the amount: the
payment is routed as usual, and may go over another channel. The
simulation runs until `--total-time`. Sampled payments can't be combined
with `trace`, `activity` or `exclude`, but can be combined with
`probing`.

### Graph Snapshots

On a simulated network, `--graph-snapshot-interval <secs>` writes the
state of every channel to `results/graph_snapshots/graph_<time_ms>.json`
at the start of the run and then every `<secs>` of simulation time (it
can't be used with `--no-results`). With
`--graph-snapshot-zstd`, snapshots are compressed with zstd and written
as `graph_<time_ms>.json.zst`, about 10x smaller:

```
{"time_ms": 1795104875986,
 "channels": [
  {"scid": 123, "capacity_msat": 2000000000,
   "node_1": {"pubkey": "02..", "base_fee": 1000, "fee_rate_prop": 1, ...,
              "local_balance_msat": 1500000000, "in_flight_msat": 0},
   "node_2": {"pubkey": "03..", "base_fee": 0, "fee_rate_prop": 500, ...,
              "local_balance_msat": 500000000, "in_flight_msat": 0}}]}
```

* `time_ms`: the simulation clock when the snapshot was taken, in
  milliseconds since the Unix epoch (virtual time with `--virtual-time`).
* `node_1` / `node_2`: each side's full channel policy, with the same
  fields as in `sim_network`, plus `local_balance_msat` (its balance,
  excluding its outgoing HTLCs) and `in_flight_msat` (the total of its
  outgoing HTLCs in flight).

Each snapshot is taken at a single moment: HTLCs are added to and
settled on one channel at a time, under the same lock that the snapshot
holds while copying, so no payment is counted twice or missed, and every
channel's balances and in-flight HTLCs add up to its capacity. A payment
partway along its route shows up as in flight on each hop it has
reached (each forwarding node locks its own liquidity). Without
`--latency-ms`, payments resolve instantly, so snapshots rarely catch
any in flight.

### Converting an LND Graph Snapshot

Instead of writing `sim_network` by hand, you can build it from a
snapshot of a real network's public graph, in the format produced by
LND's `lncli describegraph`:

```
lncli describegraph > graph.json
python3 scripts/describegraph_to_simln.py graph.json sim.json
```

The output is a simulation file with a `sim_network` section, which you
can run as is (with random activity) or extend with `activity`,
`exclude` or `probing` sections. The script prints how many channels and
nodes it kept, and why it skipped any.

A public graph doesn't contain everything a simulated channel needs, so
the script fills in:
* `max_htlc_count`: 483, the protocol maximum.
* `max_in_flight_msat`: the channel capacity.
* `max_htlc_size_msat`: the policy's `max_htlc_msat` when present (older
  snapshots don't have it), otherwise the channel capacity.
* Balances are never public: each channel starts split 50/50.

It skips channels that have no policy for one direction, zero capacity,
the same node at both ends, or a repeated channel id. Aliases shared by
more than one node are cleared, because sim-ln requires unique aliases.

A direction is disabled when its node isn't forwarding over the channel
at the time of the snapshot, usually because the peer is offline. The
simulated network has no "disabled" setting, so `--disabled` chooses how
to treat these directions:
* `keep` (default): treat them as usable.
* `drop` (or `--drop-disabled`): drop any channel with a disabled
  direction.
* `block`: give each disabled direction a `max_htlc_size_msat` of 0, so
  that no payment can use it (pathfinding skips it and forwarding rejects
  any HTLC), while the other direction keeps working. Channels disabled
  in both directions are dropped.

The script needs only the Python standard library. Its tests run with
`python3 -m unittest discover scripts`.

### Background Probing

Simulated nodes can run background probing, which sends probes
(payments that the recipient can't settle) to learn about the liquidity
of channels in the network. Probe results train the node's pathfinding
scorer, in the same way as LDK's background probing. Probes lock
liquidity while they are in flight, but never move balances, and they
are not included in the payment results (they are written to the events
and probe balances logs described in [Simulation Output](#simulation-output)).

Probing is configured with an optional `probing` section:

```
{
  "sim_network": [ ... ],
  "probing": {
    "strategy": { "high_degree": { "top_node_count": 100 } },
    "nodes": [
      "020a30431ce58843eedf8051214dbfadb65b107cc598b8277f14bb9b33c9cd026f"
    ],
    "interval_secs": 10,
    "max_locked_msat": 100000000,
    "min_amount_msat": 1000000,
    "max_amount_msat": 10000000,
    "cooldown_secs": 3600,
    "diversity_penalty_msat": 250
  }
}
```

Three strategies are available. The first two are ported from LDK Node:
* `high_degree` (`top_node_count`): probes towards the most-connected
  nodes in the network, along the route that the node's scorer would
  choose. Each target is skipped for `cooldown_secs` after it is probed.
  `diversity_penalty_msat` penalizes recently probed channels when
  choosing routes. Targets that are a single hop away are skipped.
* `random_walk` (`max_hops`): probes along a random walk of 2 to
  `max_hops` hops from one of the node's channels, which explores
  channels the scorer would not choose.
* `balance_discovery`: the error-message ("oracle") balance discovery
  attack (Herrera-Joancomartí et al. 2019, Kappos et al. 2021), meant to
  be run by a single attacking node. It measures how much the sending end
  of a channel can send over it, by binary search: each probe ends with
  the target channel, and the probe's error says whether it got through
  the channel (it reached the destination) or failed there for lack of
  balance. Failures elsewhere on the path, or for other reasons, are
  inconclusive. Results are written to `bda_balances_{timestamp}.csv`.
  Its settings, all optional:
  * `max_hops_to_target` (default 1): channels whose sending end is at
    most this many hops from the probing node are measured, one direction
    per channel. With 1, every probe is `attacker -> X -> Y`, the setup in
    the literature, so the attacker needs channels to the nodes whose
    channels it measures, with enough outbound liquidity.
  * `precision_msat` (default 1000): a search stops once the balance is
    known to within this many msat.
  * `max_concurrent_searches` (default 100): channels searched at once.
    Each search has at most one probe in flight. No channel other than the
    node's own is on the path of two of its in-flight probes, so its probes
    don't disturb each other's measurements; its own channels can carry
    several probes at once, within their outbound liquidity.
  * `max_inconclusive` (default 3): a search is abandoned after this many
    inconclusive probes.
  * `incremental` (default false): when a channel comes round again, first
    check its last measurement with two probes (its old lower bound should
    still get through, and one more than its old upper bound should still
    fail). If both hold the channel is unchanged and the search ends there;
    otherwise it carries on with a binary search over the remaining range.
    This makes repeat sweeps much cheaper, but it is an extension: the
    published attack searches from scratch each time.

  Channels are measured in a random order that is fixed for the run,
  starting again from the top once all have been measured. Probe amounts
  are chosen by the search, so `min_amount_msat` and `max_amount_msat` do
  not apply, but `max_locked_msat` does: set it high enough for probes of
  up to the targets' capacities. To measure many channels, use a short
  `interval_ms`.

  ```
  "probing": {
    "default": "none",
    "groups": [
      { "nodes": ["02aa..."],
        "strategy": { "balance_discovery": { "max_hops_to_target": 1 } },
        "interval_ms": 10,
        "max_locked_msat": 100000000000000 }
    ]
  }
  ```

Only `strategy` is required. If `nodes` is empty or omitted, every node
in `sim_network` probes. Each node sends at most one probe every
`interval_secs` (10 by default), or every `interval_ms` milliseconds if
that is set, with an amount chosen between `min_amount_msat` and
`max_amount_msat`, and never has more than `max_locked_msat` locked in
in-flight probes. Each node starts probing after a random offset within
its first interval, so that nodes' probes are spread over time rather
than all sent at the same instant. When `--fix-seed` is set,
probing (including these offsets) is deterministic.

Different nodes can probe with different strategies and settings by
giving `probing` a list of `groups`, and a `default` for the nodes that
aren't in any group:

```
"probing": {
  "default": "none",
  "groups": [
    { "nodes": ["02aa...", "03bb..."],
      "strategy": { "high_degree": { "top_node_count": 100 } } },
    { "nodes": ["02cc..."],
      "strategy": { "random_walk": { "max_hops": 6 } },
      "interval_secs": 30 }
  ]
}
```

Each group takes the same fields as the single form above and must list
its `nodes`, and a node can only be in one group. `default` is required:
`"none"` (nodes that aren't in a group don't probe), or a probing config
without `nodes` (they all probe with it). The strategy of every probe is
recorded in the `strategy` column of the events and probe balances logs.

### Inclusions and Limitations

The simulator will execute payments on the mocked out network as it 
would for a network of real nodes. See the inclusions and exclusions 
listed below for a description of the functionality covered by the 
simulated network.

Included: 
* Routing Policy Enforcement: mocked channels enforce fee and CLTV 
  requirements.
* Channel restrictions: mocked channels abide by the in-flight 
  count and value limitations set on channel creation.
* Liquidity checks: HTLCs are only forwarded if the node has sufficient
  liquidity in the mocked channel.
* Scorer decay: what each node's pathfinding scorer learns about channel
  liquidity decays with LDK's default half-lives, measured in simulated
  time (including when running on virtual time).

Not included: 
* Channel reserve: the required minimum reserve balance is not 
  subtracted from a node's available balance.
* On chain fees: the simulation does not subtract on chain fees from 
  available liquidity.
* Dust limits: the simulation node not account for restrictions on dust
  HTLCs.

## Developers 

* [Developer documentation](docs/DEVELOPER.md)
* [Architecture](docs/ARCHITECTURE.md) 

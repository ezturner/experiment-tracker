# Motivation

Keep every step from every rank and make it possible to investigate a failure without exporting a run. The workloads below describe public training projects. Direct interviews would help establish which tasks matter most.

## What Prime Intellect's code shows

From reading [prime-rl](https://github.com/PrimeIntellect-ai/prime-rl), not from talking to anyone:

- **They have already built part of this.** A local file log and a local dashboard are the default.
- **Trainer and orchestrator write to one shared run.** Their writers must remain distinguishable.
- **They log thousands of series** and look at a few: reward, truncation, entropy, gradient norm, step time, and which side is waiting.
- **Rollout traces are the biggest data**, not metrics. They stay in local files.
- **Per-rank and GPU hardware metrics don't appear** in the code we read. We don't know if they'd want them.

## What Marin's runs show

[Marin](https://marin.community) trains large models in public, so its needs are visible. Its 535-billion-parameter run took about 393,000 steps over 11 weeks in 2026. From its [run issue](https://github.com/marin-community/marin/issues/8435), [public log](https://mtracker.oa.dev/hero-run-535b) and [code](https://github.com/marin-community/marin/tree/main/lib/levanter/src/levanter/tracker):

- **One training effort became about ten runs.** New recipes got new runs, so no single chart shows the whole history.
- **Restarts went back a few hundred steps.** Keep both attempts so the same steps can be compared.
- **Only one process reports metrics.** Nothing per host turned up in the code we read.
- **Runs are wide.** The final stretch of that run logged 3,806 metrics in 257 groups, plus 48 histograms every step. Most are per-layer norms, logged every 10 steps. Hardware readings (140) come from one machine.
- **History is heavy.** 18,251 steps of that run take up 1.7 GB in the original log.
- **Projects are huge.** Their main project holds 127,114 runs, and the one for this model 20,587.
- **They do record traces.** Their public projects contain 17 sets of JAX profiles, 4 of PyTorch profiles and 7 of GPU network diagnostics. Newer code sends profiles to object storage and logs a link instead.
- **They built their own event store.** [Finelog](https://github.com/marin-community/marin/tree/main/lib/finelog) keeps typed rows that they query with SQL and chart in Grafana. Its largest RL run takes [11 to 13 seconds](https://github.com/marin-community/marin/blob/main/infra/grafana/README.md) to load a one-hour view, which is a clear bar to beat.
- **They wrote their own alerts.** [The list](https://github.com/marin-community/marin/blob/main/docs/ops/hero-run-health-alerts.md) is a good starting set for ours: metrics stopped arriving, loss jumped, gradient norm too high, steps skipped, throughput low, evaluation got worse, task retried.
- **Bugs were found with detailed norms.** An earlier 8B run was fixed after "extensive norm tracking" showed that one layer was "[exploding](https://marin.readthedocs.io/en/latest/reports/marin-8b-retro/)".
- **Changes are tested by running 200 steps beside the old run,** which is a comparison from a fork point.
- **They built a public run log** from GitHub, Discord and training data, because the story of a run isn't in its charts.

## What we don't know

1. Which screens feel slow, and on how much data.
2. What "clunky" means in practice: which tasks take too many steps.
3. How big a real flight recorder gets: nodes, metrics, steps.
4. What people do after spotting a problem.
5. Whether Prime Intellect needs better scalar analysis or better tools for rollouts.

## How to find out

Talk to about five people, starting with the author of the flight recorder, someone at Prime Intellect and someone at Marin. Ask to see, not to hear opinions:

- "Share your screen and show me how you last investigated an unexpected result."
- "Open your slowest project. How many runs, metrics and charts are in it?"
- "What did you build yourself, and what made you do it?"
- "How many nodes, metrics and steps do you keep? Could we have the shape of the data, without the data?"

The answers replace the assumed sizes in the [reference dashboard](architecture.md#reference-workloads).

# Motivation

Keep every step from every rank and make it possible to investigate a failure without exporting a run. The workloads below describe public training projects. Direct interviews would help establish which tasks matter most.

## What Prime Intellect's code shows

From reading [prime-rl](https://github.com/PrimeIntellect-ai/prime-rl), not from talking to anyone:

- **They have already built part of this.** A local file log and a local dashboard are the default.
- **Trainer and orchestrator write to one shared run.** Their writers must remain distinguishable.
- **They log thousands of series** and look at a few: reward, truncation, entropy, gradient norm, step time, and which side is waiting.
- **Rollout traces are the biggest data**, not metrics. They stay in local files.
- **Per-rank and GPU hardware metrics don't appear** in the code we read. We don't know if they'd want them.

## What we don't know

1. Which screens feel slow, and on how much data.
2. What "clunky" means in practice: which tasks take too many steps.
3. How big a real flight recorder gets: nodes, metrics, steps.
4. What people do after spotting a problem.
5. Whether Prime Intellect needs better scalar analysis or better tools for rollouts.

## How to find out

Talk to about five people, starting with the author of the flight recorder and someone at Prime Intellect. Ask to see, not to hear opinions:

- "Share your screen and show me how you last investigated an unexpected result."
- "Open your slowest project. How many runs, metrics and charts are in it?"
- "What did you build yourself, and what made you do it?"
- "How many nodes, metrics and steps do you keep? Could we have the shape of the data, without the data?"

The answers replace the assumed sizes in the [reference dashboard](architecture.md#reference-dashboard).

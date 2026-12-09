# Local scheduling demo

Install the v0.2.0 wheel from the [GitHub releases page](https://github.com/vardhan1515/queuepilot-llm-inference/releases) using Python 3.12. Run these commands from the directory containing the downloaded wheel.

```console
python -m pip install queuepilot-0.2.0-py3-none-any.whl
python -m queuepilot demo
```

Open the printed localhost URL, usually `http://127.0.0.1:8000/demo/`. Use `python -m queuepilot demo --port 0` if port 8000 is busy, or `--open` to ask the launcher to open the browser. The gateway and its mock workers run in the terminal you started. Press `Ctrl+C` in that terminal to stop them. Once the wheel and Python dependencies are installed, the demo runs offline on Windows or Linux.

## Walkthrough

1. Send **Hello QueuePilot**. The local mock streams `mock: Hello QueuePilot` through the real gateway. The inspector shows when the request entered the scheduler, which worker received it, first streamed text, and the terminal outcome.
2. Click **Send 8 requests** to fill the two worker slots and the bounded queue. Open different entries under **Recent requests** to compare completed, queued, and rejected requests. **Cancel request** lets you interrupt a longer stream. Use **Refresh requests** to see its final gateway outcome.
3. Click **Retry unstarted overload**. The first worker explicitly declines before executing, and the gateway retries once on an alternate. Click **Interrupt after first text** to see a failed stream with one attempt. The inspector shows the difference in the event timeline.
4. Compare FIFO and SlackFair with **High-rate burst**, then with **Lower-rate steady**. Each policy sees the same synthetic arrivals, simulated workers, and service-level objectives. Goodput counts completions meeting both objectives per second. Read rejections beside completed-request P95 and compare within-SLO counts against offered requests for each tenant. [Benchmark protocol](benchmarks.md)
5. Click **Download scenario** and replay the saved file from another terminal or installation. The result contains the same workload digest and a digest of the simulation events under each policy.

```console
python -m queuepilot replay-scenario queuepilot-burst.json
python -m queuepilot replay-scenario queuepilot-burst.json --policy slack-fair
```

The request inspector keeps recent decision metadata in memory. It records no prompt or completion text. The downloaded JSON describes a synthetic simulator workload, including arrival timings, a seed, declared windows, and a versioned mock worker profile. Replay runs locally from the explicit arrivals in the file and accepts supported schema and simulator versions. The CLI prints results to standard output, so you can redirect them to a file if needed.

The mock demo requires a browser and Python dependencies. The [existing gateway](gateway.md), [Compose stack](compose.md), and [pinned CPU-model check](cpu-model.md) provide the other ways to use QueuePilot. To return to the previous release, stop the demo and install the [v0.1.0 wheel](https://github.com/vardhan1515/queuepilot-llm-inference/releases/tag/v0.1.0) in a fresh Python environment.

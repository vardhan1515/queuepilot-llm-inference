# QueuePilot v0.3 scheduling regression

This run used clean QueuePilot commit `4e321a454e382f91ac80b09963d235608880231c`, two single-slot llama.cpp CPU workers, and the frozen v0.3 plan. All 72 trials matched their archived prepared-trace hashes. [Original study](../cpu-reference/README.md) · [Run manifest](manifest.json)

In the burst condition, SlackFair selected 47 predicted-late requests while a dispatchable request from the same tenant had a nonnegative predicted margin. WDRR recorded 32 cases and FIFO 24. Every selected request in those cases missed its SLO. SlackFair had the most burst completions, and both paired goodput intervals crossed zero. A nonnegative E2E prediction margin shows estimated time remained. The alternative's actual E2E and first-text outcomes are unknown. [Full results](report.md)

The replay reconciles all 1,296 offers, including one FIFO client protocol-or-transport failure for which no gateway scheduling observation was collected. Launch timing stayed within the existing 60 ms P95 limit for every trial. [Raw trials](trials.jsonl.gz) · [SHA-256 checksums](checksums.txt)

To regenerate the report and JSON summary offline, copy the run files to a writable directory and pass that directory to `queuepilot cpu-bench --report`. Compare the regenerated report as UTF-8 text using LF line endings for the archived checksum. To repeat the CPU trials, supply the [frozen plan](study-plan.json) and the pinned worker and model using the [CPU study commands](../../docs/cpu-scheduling.md).

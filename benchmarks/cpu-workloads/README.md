# Azure-shaped CPU workloads

The Code and Conversation profiles sample paired input and generated token counts from Microsoft's [Azure LLM inference trace 2024](https://github.com/Azure/AzurePublicDataset/blob/master/AzureLLMInferenceDataset2024.md). The source data is CC BY. See Stojkovic, Zhang, Goiri, Torrellas, and Choukse, [DynamoLLM: Designing LLM Inference Clusters for Performance and Energy Efficiency](https://arxiv.org/abs/2408.00741), HPCA 2025.

Each file uses eight 32 KiB ranges centered in equal byte-length parts of the upstream CSV. We discard each range's first and last lines to keep complete rows. The sample preserves the prompt and output length pairing, and uses two columns from each row. Benchmark arrivals and request text are synthetic. Range sampling gives size profiles for controlled experiments and does not estimate Azure traffic volumes. The [source manifest](source.json) pins the input URLs, range offsets and digests, and each decompressed archive digest.

The mapping uses the same scale and caps in both profiles. It rounds source prompt sizes divided by eight to 64–448 tokens and uses source output sizes divided by four to set a 4–96 token generation cap. Both ranges are clipped to those bounds. The resulting maximum combined budget is 544 tokens. The generator checks the entire templated prompt against llama.cpp's tokenizer, and the smoke records actual completion usage separately from the cap and from any future scheduler prediction.

## Reproduce the source sample

```powershell
uv run --locked python scripts/sample_azure_workloads.py --manifest benchmarks/cpu-workloads/source.json --output benchmarks/runs/azure-source-recheck
```

## Validate with the pinned CPU model

Use the verified local worker and model paths from the [CPU model guide](../../docs/cpu-model.md). The command uses a fresh output directory and reports request sizes and actual generated tokens for 18 seeded cases per profile. The recorded run matched all 36 prompt counts to the backend's reported usage. [Recorded usage](workload-smoke.json)

```powershell
uv run --locked python scripts/check_cpu_workloads.py --server $server --model $model --source benchmarks/cpu-workloads --output benchmarks/runs/azure-workload-smoke
```

For an exploratory capacity measurement, use a separate seed and `--capacity`. The timed window starts after tokenization and warmup. Each worker serves a lane of nine sequential requests, and the elapsed time includes the drain of the slower lane. The command reports candidate open-loop offer rates at 60%, 85%, 100%, and 120% of observed throughput. These rates are inputs to the gateway pilot. [Measured throughput and candidate rates](workload-capacity.json)

```powershell
uv run --locked python scripts/check_cpu_workloads.py --server $server --model $model --source benchmarks/cpu-workloads --seed 24101 --capacity --output benchmarks/runs/azure-capacity
```

## Run the paired gateway pilot

The pilot compares WDRR and DeadlineFair at all four load levels for both workload profiles. Balanced and weighted traffic each send six requests per tenant. The weighted mix gives tenant B three times tenant A's weight. The heavy-hitter mix sends ten requests from tenant A and two from tenant B with equal weights. The weighted and heavy-hitter mixes run at saturation. Two fresh seeds define open-loop offers in each cell, and the scheduler uses only the fixed service model and the request's mapped token targets. The timing and uncertainty samples precede these pilot outcomes.

```powershell
uv run --locked python scripts/run_cpu_load_pilot.py --server $server --model $model --source benchmarks/cpu-workloads --base-plan benchmarks/cpu-deadline-pilot/study-plan.json --output benchmarks/runs/azure-load-pilot
uv run --locked python scripts/run_cpu_load_pilot.py --report benchmarks/runs/azure-load-pilot
```

The first full sweep and tenant-mix comparison are archived with the exact run inputs, raw trials, and regenerated report. [Load pilot results](../cpu-load-pilot/README.md)

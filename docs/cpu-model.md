# CPU-model protocol validation

The real-backend smoke test uses the official [llama.cpp b13098 release](https://github.com/ggml-org/llama.cpp/releases/tag/b13098), licensed under MIT, and [Qwen2.5-0.5B-Instruct GGUF](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF/tree/9217f5db79a29953eb74d5343926648285ec7e67), licensed under Apache-2.0. Keep the redistributable runtime notices with any runtime distribution. QueuePilot keeps the executable archive and model weights outside its source tree.

| Artifact | SHA-256 |
| --- | --- |
| `llama-b13098-bin-win-cpu-x64.zip` | `edb9bea2c1365f09508dbe6e1090e31c20ba4c3af64540494da4bef56b120283` |
| `qwen2.5-0.5b-instruct-q4_k_m.gguf` | `74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db` |

Run the smoke test with the extracted Windows CPU binary and the pinned model file. The script checks the build and the model digest, uses CPU layers only, and launches a temporary worker and gateway on loopback. It validates JSON and SSE completions, early closure of a client stream, subsequent inference, and the error returned after stopping the worker.

```console
uv run --locked python scripts/check_cpu_backend.py --server path/to/llama-server.exe --model path/to/qwen2.5-0.5b-instruct-q4_k_m.gguf
```

For an interactive run, start llama.cpp with its API alias and then configure QueuePilot with the [CPU worker example](../examples/cpu-model.toml).

```console
llama-server --model path/to/qwen2.5-0.5b-instruct-q4_k_m.gguf --alias queuepilot-cpu --host 127.0.0.1 --port 8001 --ctx-size 1024 --gpu-layers 0 --parallel 1
uv run --locked python -m queuepilot --config examples/cpu-model.toml
```

Send chat requests using `model = "queuepilot-cpu"`. The adapter uses the server's `/health` route. The standard gateway uses declared configuration and estimated input work. This smoke test provides evidence about the protocol and cleanup paths. The [real CPU scheduling study](cpu-scheduling.md) and the [synthetic reference sweep](../benchmarks/reference/README.md) provide separate comparisons.

## Python client

```python
from queuepilot.client import QueuePilotClient, QueuePilotError
from queuepilot.protocol import ChatMessage, ChatRequest

request = ChatRequest(
    model="queuepilot-cpu",
    messages=[ChatMessage(role="user", content="Say hello in one sentence.")],
    max_tokens=20,
)

with QueuePilotClient(timeout=20) as client:
    try:
        result = client.complete(request, request_id="cpu-example")
        print(result.choices[0].message.content)
        with client.stream(request) as chunks:
            for chunk in chunks:
                print(chunk.choices[0].delta.content or "", end="", flush=True)
    except QueuePilotError as error:
        print(error.status, error.code, error.request_id)
```

Add the configured tenant key as `QueuePilotClient(key=...)` when authentication is enabled. Leaving the stream context early closes the client connection. Worker sockets are released by the gateway, while the backend controls its own inference cancellation.

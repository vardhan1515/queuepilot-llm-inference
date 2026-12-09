const form = document.querySelector('#stream-form');
const prompt = document.querySelector('#prompt');
const send = document.querySelector('#send');
const cancel = document.querySelector('#cancel');
const burst = document.querySelector('#burst');
const failureButtons = document.querySelectorAll('[data-failure]');
const status = document.querySelector('#stream-status');
const completion = document.querySelector('#completion');
const traceSelect = document.querySelector('#request');
const inspectStatus = document.querySelector('#inspect-status');
const timeline = document.querySelector('#timeline');
const compare = document.querySelector('#compare');
const preset = document.querySelector('#preset');
const download = document.querySelector('#download');
const compareStatus = document.querySelector('#compare-status');
const results = document.querySelector('#results');
let active;
let exported;

function setRequestBusy(busy) {
  for (const button of [send, burst, ...failureButtons]) button.disabled = busy;
}

function requestCompletion(text, signal, model = 'queuepilot-mock') {
  return fetch('/v1/chat/completions', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({model, messages: [{role: 'user', content: text}], stream: true, max_tokens: 32}),
    signal,
  });
}

function row(tbody, values) {
  const tr = tbody.insertRow();
  for (const value of values) tr.insertCell().textContent = value ?? '—';
}

async function readJson(path, options) {
  const response = await fetch(`./api/${path}`, options);
  const payload = await response.json();
  if (!response.ok) throw new Error(typeof payload.detail === 'string' ? payload.detail : 'The demo request failed.');
  return payload;
}

async function refreshTraces(preferred = traceSelect.value) {
  try {
    const entries = await readJson('requests');
    traceSelect.replaceChildren();
    for (const entry of entries) {
      traceSelect.add(new Option(`${entry.id.slice(0, 8)} · ${entry.outcome ?? 'In progress'} · ${entry.attempts} attempt(s)`, entry.id));
    }
    if (entries.some(entry => entry.id === preferred)) traceSelect.value = preferred;
    if (!entries.length) traceSelect.add(new Option('No recent requests', ''));
    await showTrace();
  } catch (error) {
    inspectStatus.textContent = error.message;
  }
}

async function showTrace() {
  const id = traceSelect.value;
  timeline.replaceChildren();
  inspectStatus.textContent = '';
  if (!id) return;
  try {
    const trace = await readJson(`requests/${id}`);
    if (traceSelect.value !== id) return;
    const queued = trace.events.find(event => event.name === 'queue.enter');
    const assigned = trace.events.find(event => event.name === 'queue.acquired');
    const wait = queued && assigned ? `${(assigned.elapsed_ms - queued.elapsed_ms).toFixed(1)} ms to assignment` : 'No assignment recorded';
    inspectStatus.textContent = `${trace.policy.toUpperCase()} · ${wait} · ${trace.outcome ?? 'In progress'}`;
    for (const event of trace.events) {
      row(timeline, [`${event.elapsed_ms.toFixed(1)} ms`, event.name, event.worker, event.reason]);
    }
  } catch (error) {
    inspectStatus.textContent = error.message;
  }
}

async function readStream(response) {
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let pending = '';
  try {
    while (true) {
      const {value, done} = await reader.read();
      if (done) throw new Error('The stream ended before completion.');
      pending += value;
      const frames = pending.split('\n\n');
      pending = frames.pop();
      for (const frame of frames) {
        const data = frame.split('\n').filter(line => line.startsWith('data:')).map(line => line.slice(5).trimStart()).join('\n');
        if (!data) continue;
        if (data === '[DONE]') return;
        const chunk = JSON.parse(data);
        if (chunk.error) throw new Error(chunk.error.message);
        completion.textContent += chunk.choices[0].delta.content ?? '';
      }
    }
  } finally {
    reader.releaseLock();
  }
}

async function stream(model, text) {
  let traceId;
  active = new AbortController();
  setRequestBusy(true);
  cancel.disabled = false;
  completion.textContent = '';
  status.textContent = 'Streaming…';
  try {
    const response = await requestCompletion(text, active.signal, model);
    traceId = response.headers.get('X-QueuePilot-Trace');
    if (!response.ok) throw new Error((await response.json()).error.message);
    await readStream(response);
    status.textContent = 'Completed';
  } catch (error) {
    status.textContent = active.signal.aborted ? 'Cancelled' : error.message;
  } finally {
    active = undefined;
    setRequestBusy(false);
    cancel.disabled = true;
    await refreshTraces(traceId);
  }
}

form.addEventListener('submit', event => {
  event.preventDefault();
  void stream('queuepilot-mock', prompt.value);
});

cancel.addEventListener('click', () => active?.abort());
document.querySelector('#refresh').addEventListener('click', () => void refreshTraces());
traceSelect.addEventListener('change', () => void showTrace());

burst.addEventListener('click', async () => {
  setRequestBusy(true);
  completion.textContent = '';
  status.textContent = 'Sending eight requests…';
  try {
    const replies = await Promise.allSettled(Array.from({length: 8}, async () => {
      const response = await requestCompletion('Queue these synthetic requests across the available workers');
      const body = await response.text();
      return response.ok && body.includes('data: [DONE]');
    }));
    const completed = replies.filter(reply => reply.status === 'fulfilled' && reply.value).length;
    status.textContent = `${completed} of ${replies.length} requests completed. Open a request in the inspector.`;
    await refreshTraces(null);
  } finally {
    setRequestBusy(false);
  }
});

for (const button of failureButtons) {
  button.addEventListener('click', async () => {
    setRequestBusy(true);
    try {
      const {model} = await readJson(`prepare/${button.dataset.failure}`, {method: 'POST'});
      await stream(model, 'Check how QueuePilot handles this worker failure');
    } catch (error) {
      status.textContent = error.message;
    } finally {
      setRequestBusy(false);
    }
  });
}

function renderComparison(policies) {
  const columns = [policies.fifo, policies['slack-fair']];
  const count = (summary, key) => summary.outcomes[key] ?? 0;
  const perTenant = (summary, tenant) => `${summary.tenants[tenant].within_slo ?? 0} / ${summary.tenants[tenant].offered ?? 0}`;
  const fields = [
    ['Offered', summary => summary.offered],
    ['Completed within SLO', summary => summary.slo_successes],
    ['SLO success share of offered', summary => summary.slo_attainment == null ? '—' : `${(100 * summary.slo_attainment).toFixed(1)}%`],
    ['Completed outside SLO', summary => summary.completed - summary.slo_successes],
    ['Rejected', summary => count(summary, 'rejected')],
    ['Expired', summary => count(summary, 'expired')],
    ['Failed or cancelled', summary => count(summary, 'failed') + count(summary, 'cancelled')],
    ['Unfinished', summary => count(summary, 'incomplete')],
    ['Goodput (within SLO / s)', summary => summary.goodput_requests_per_second.toFixed(2)],
    ['Throughput (completed / s)', summary => summary.throughput_requests_per_second.toFixed(2)],
    ['P95 completed latency', summary => summary.e2e_seconds.p95 == null ? '—' : `${(summary.e2e_seconds.p95 * 1000).toFixed(1)} ms (n=${summary.completed})`],
    ['Tenant A (within SLO / offered)', summary => perTenant(summary, 'a')],
    ['Tenant B (within SLO / offered)', summary => perTenant(summary, 'b')],
  ];
  for (const [label, format] of fields) row(results, [label, ...columns.map(format)]);
}

document.querySelector('#compare-form').addEventListener('submit', async event => {
  event.preventDefault();
  compare.disabled = true;
  download.disabled = true;
  exported = undefined;
  results.replaceChildren();
  compareStatus.textContent = 'Running both policies…';
  try {
    const {scenario, result} = await readJson(`compare/${preset.value}`, {method: 'POST'});
    renderComparison(result.policies);
    exported = scenario;
    compareStatus.textContent = `${scenario.preset === 'burst' ? 'High-rate burst' : 'Lower-rate steady'} · trace ${result.workload_sha256.slice(0, 12)} · ${result.simulator_version}`;
    download.disabled = false;
  } catch (error) {
    compareStatus.textContent = error.message;
  } finally {
    compare.disabled = false;
  }
});

download.addEventListener('click', () => {
  if (!exported) return;
  const file = new Blob([JSON.stringify(exported, null, 2) + '\n'], {type: 'application/json'});
  const link = document.createElement('a');
  link.href = URL.createObjectURL(file);
  link.download = `queuepilot-${exported.preset}.json`;
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 1000);
});

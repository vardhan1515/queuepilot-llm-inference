const form = document.querySelector('#stream-form');
const prompt = document.querySelector('#prompt');
const send = document.querySelector('#send');
const cancel = document.querySelector('#cancel');
const status = document.querySelector('#stream-status');
const completion = document.querySelector('#completion');
let active;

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

form.addEventListener('submit', async event => {
  event.preventDefault();
  active = new AbortController();
  send.disabled = true;
  cancel.disabled = false;
  completion.textContent = '';
  status.textContent = 'Streaming…';
  try {
    const response = await fetch('/v1/chat/completions', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({model: 'queuepilot-mock', messages: [{role: 'user', content: prompt.value}], stream: true, max_tokens: 32}),
      signal: active.signal,
    });
    if (!response.ok) throw new Error((await response.json()).error.message);
    await readStream(response);
    status.textContent = 'Completed';
  } catch (error) {
    status.textContent = active.signal.aborted ? 'Cancelled' : error.message;
  } finally {
    active = undefined;
    send.disabled = false;
    cancel.disabled = true;
  }
});

cancel.addEventListener('click', () => active?.abort());

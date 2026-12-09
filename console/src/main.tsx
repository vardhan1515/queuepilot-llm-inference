import { useState } from 'react'
import type { FormEvent } from 'react'
import { createRoot } from 'react-dom/client'
import { call, download } from './api'
import type { Gateway, Metrics, Run, Worker } from './api'
import './styles.css'

const sections = ['Overview', 'Workers', 'Experiment Builder', 'Experiment Results'] as const
type Section = typeof sections[number]
const policies = ['fifo', 'round-robin', 'least-inflight', 'least-estimated-work', 'weighted-drr', 'request-count-drr', 'slack-fair', 'background-shedding', 'bounded-no-slo', 'capped-unbounded']
const workloads = ['steady', 'bursty', 'step', 'skew', 'worker-loss']

function number(value: number | null) {
  return value === null ? 'Unavailable' : new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 }).format(value)
}

function percent(value: number | null) {
  return value === null ? 'Unavailable' : `${number(value * 100)}%`
}

function errorText(reason: unknown) {
  return reason instanceof Error ? reason.message : 'The request failed'
}

function Cards({ items }: { items: [string, string | number][] }) {
  return <dl className="cards">{items.map(([term, value]) => <div className="card" key={term}>
    <dt>{term}</dt><dd>{value}</dd>
  </div>)}</dl>
}

function Latency({ metrics }: { metrics: Metrics }) {
  const values = [
    ['Time to first content', metrics.ttft_seconds],
    ['Time per output unit', metrics.tpot_seconds],
    ['End to end', metrics.e2e_seconds],
  ] as const
  const max = Math.max(.001, ...values.map(([, item]) => item.p99 ?? 0))
  return <section className="panel"><h2>Latency</h2>
    <table><thead><tr><th scope="col">Measurement</th><th scope="col">P50 (ms)</th><th scope="col">P95 (ms)</th><th scope="col">P99 (ms)</th></tr></thead>
      <tbody>{values.map(([label, item]) => <tr key={label}>
        <th scope="row">{label}</th>
        {[item.p50, item.p95, item.p99].map((point, index) => <td key={index}>
          {number(point === null ? null : point * 1000)}
          {index === 2 && point !== null && <meter aria-label={`${label} P99 relative to the largest P99`} min={0} max={max} value={point} />}
        </td>)}
      </tr>)}</tbody>
    </table>
  </section>
}

function Builder({ busy, submit }: { busy: boolean; submit: (settings: object) => Promise<void> }) {
  function submitForm(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const form = new FormData(event.currentTarget)
    void submit({ profile: form.get('profile'), workload: form.get('workload'), seed: Number(form.get('seed')), requests: Number(form.get('requests')), rate: Number(form.get('rate')) })
  }
  return <form className="panel experiment-form" onSubmit={submitForm}>
    <h2>Simulation settings</h2>
    <div className="field-grid">
      <label>Policy<select name="profile" defaultValue="slack-fair">{policies.map(item => <option key={item}>{item}</option>)}</select></label>
      <label>Workload<select name="workload" defaultValue="bursty">{workloads.map(item => <option key={item}>{item}</option>)}</select></label>
      <label>Seed<input name="seed" type="number" defaultValue="11" required /></label>
      <label>Requests<input name="requests" type="number" defaultValue="96" min="1" max="512" required /></label>
      <label>Offered requests per second<input name="rate" type="number" defaultValue="24" min="1" max="500" required /></label>
    </div>
    <button type="submit" className="primary" disabled={busy}>{busy ? 'Running simulation…' : 'Run simulation'}</button>
  </form>
}

function Results({ runs, selected, choose }: { runs: Run[]; selected: string; choose: (id: string) => void }) {
  const run = runs.find(item => item.id === selected)
  const metrics = run?.summary
  const exportCsv = () => {
    if (!metrics || !run) return
    const rows = [['offered', metrics.offered], ['completed', metrics.completed], ['slo_successes', metrics.slo_successes],
      ['slo_attainment', metrics.slo_attainment], ['goodput_requests_per_second', metrics.goodput_requests_per_second], ['rejection_rate', metrics.rejection_rate]]
    download(`queuepilot-${run.id}.csv`, 'text/csv', ['metric,value', ...rows.map(row => row.join(','))].join('\n') + '\n')
  }
  if (!runs.length) return <p className="panel empty">No experiment runs have been saved.</p>
  return <>
    <div className="panel result-top">
      <label>Experiment run<select value={selected} onChange={event => choose(event.target.value)}>
        {runs.map(item => <option key={item.id} value={item.id}>{`${item.manifest.profile ?? item.manifest.mode ?? 'Experiment'} · ${item.status} · ${item.id.slice(0, 8)}`}</option>)}
      </select>{run?.manifest.mode === 'simulation' && <span className="run-mode">Synthetic simulation</span>}</label>
      <div className="actions">
        <button disabled={!run} onClick={() => run && download(`queuepilot-${run.id}.json`, 'application/json', JSON.stringify(run, null, 2))}>Download JSON</button>
        <button disabled={!metrics} onClick={exportCsv}>Download CSV</button>
      </div>
    </div>
    {metrics ? <>
      <Cards items={[
        ['Offered', metrics.offered], ['Completed', metrics.completed], ['SLO attainment', percent(metrics.slo_attainment)],
        ['Goodput (req/s)', number(metrics.goodput_requests_per_second)],
      ]} />
      <Latency metrics={metrics} />
      <section className="panel"><h2>Outcomes</h2><dl className="outcomes">
        {Object.entries(metrics.outcomes).map(([name, count]) => <div key={name}><dt>{name}</dt><dd>{count}</dd></div>)}
      </dl></section>
    </> : <p className="panel empty">This run has no completed summary.</p>}
  </>
}

function App() {
  const [section, setSection] = useState<Section>('Overview')
  const [secret, setSecret] = useState('')
  const [key, setKey] = useState('')
  const [gateway, setGateway] = useState<Gateway | null>(null)
  const [runs, setRuns] = useState<Run[]>([])
  const [selected, setSelected] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)

  async function refresh(credential = key) {
    setError('')
    try {
      const status = await call<Gateway>(credential, '/status')
      setGateway(status)
      setKey(credential)
      setSecret('')
      const result = await call<{ runs: Run[] }>(credential, '/experiments?limit=100')
      const current = result.runs.sort((a, b) => b.created_at.localeCompare(a.created_at))
      setRuns(current)
      setSelected(id => current.some(item => item.id === id) ? id : (current[0]?.id ?? ''))
    } catch (reason) {
      setError(errorText(reason))
    }
  }

  async function toggle(worker: Worker) {
    setError('')
    try {
      await call(key, `/workers/${encodeURIComponent(worker.id)}/drain`, 'PATCH', { draining: !worker.draining })
      await refresh()
    } catch (reason) { setError(errorText(reason)) }
  }

  async function simulate(settings: object) {
    setBusy(true)
    setError('')
    try {
      const run = await call<Run>(key, `/experiments/${crypto.randomUUID()}/simulate`, 'POST', settings)
      setRuns(items => [run, ...items.filter(item => item.id !== run.id)])
      setSelected(run.id)
      setSection('Experiment Results')
    } catch (reason) {
      setError(errorText(reason))
    } finally { setBusy(false) }
  }

  const readyWorkers = gateway?.workers.filter(worker => worker.healthy && !worker.draining && worker.circuit !== 'open').length ?? 0
  return <div className="shell">
    <aside><div className="brand">QueuePilot</div><nav aria-label="Console sections">{sections.map(item =>
      <button key={item} aria-current={section === item ? 'page' : undefined} onClick={() => setSection(item)}>{item}</button>,
    )}</nav></aside>
    <main id="main">
      <header className="page-header"><div><p className="location">Local gateway</p><h1>{section}</h1></div>
        {key && <button onClick={() => void refresh()}>Refresh</button>}
      </header>
      {error && <p role="alert" className="alert">{error}</p>}
      {!key ? <form className="panel connect" onSubmit={event => { event.preventDefault(); void refresh(secret.trim()) }}>
        <label>Admin key<input type="password" autoComplete="off" value={secret} onChange={event => setSecret(event.target.value)} required /></label>
        <button className="primary">Connect</button>
      </form> : <>
        {section === 'Overview' && gateway && <>
          <Cards items={[
            ['Ready workers', `${readyWorkers} / ${gateway.workers.length}`], ['Queue depth', gateway.queue_depth],
            ['Admitted work', gateway.estimated_work], ['Worker attempts', gateway.attempts],
          ]} />
          <section className="panel"><h2>Completion outcomes</h2>
            {Object.keys(gateway.outcomes).length ? <dl className="outcomes">{Object.entries(gateway.outcomes).map(([name, count]) => <div key={name}><dt>{name}</dt><dd>{count}</dd></div>)}</dl>
            : <p className="empty">No completion requests recorded.</p>}
          </section>
        </>}
        {section === 'Workers' && gateway && <section className="panel table-panel"><table>
          <thead><tr><th scope="col">Worker</th><th scope="col">Status</th><th scope="col">Circuit</th><th scope="col">In flight</th><th scope="col">Action</th></tr></thead>
          <tbody>{gateway.workers.map(worker => <tr key={worker.id}>
            <th scope="row">{worker.id}</th><td>{worker.draining ? 'Draining' : worker.healthy ? 'Healthy' : 'Unavailable'}</td>
            <td>{worker.circuit}</td><td>{worker.inflight}</td><td><button aria-label={`${worker.draining ? 'Resume' : 'Drain'} ${worker.id}`} onClick={() => void toggle(worker)}>{worker.draining ? 'Resume' : 'Drain'}</button></td>
          </tr>)}</tbody>
        </table></section>}
        {section === 'Experiment Builder' && <Builder busy={busy} submit={simulate} />}
        {section === 'Experiment Results' && <Results runs={runs} selected={selected} choose={setSelected} />}
      </>}
    </main>
  </div>
}

const root = document.getElementById('root')
if (!root) throw new Error('Missing console root')
createRoot(root).render(<App />)

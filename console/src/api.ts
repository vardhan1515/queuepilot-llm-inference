export type Worker = { id: string; healthy: boolean; draining: boolean; circuit: string; inflight: number }
export type Gateway = {
  admitted: number; queue_depth: number; estimated_work: number; requests: number; attempts: number;
  outcomes: Record<string, number>; workers: Worker[]
}
type Percentiles = { p50: number | null; p95: number | null; p99: number | null }
export type Metrics = {
  offered: number; completed: number; slo_successes: number; slo_attainment: number | null;
  goodput_requests_per_second: number | null; rejection_rate: number | null;
  e2e_seconds: Percentiles; ttft_seconds: Percentiles; tpot_seconds: Percentiles;
  outcomes: Record<string, number>
}
export type Run = {
  id: string; status: string; manifest: Record<string, unknown>; summary: Metrics | null; created_at: string
}

export async function call<T>(key: string, path: string, method = 'GET', body?: object): Promise<T> {
  const reply = await fetch(`/api/v1/admin${path}`, {
    method,
    headers: { Authorization: `Bearer ${key}`, ...(body ? { 'Content-Type': 'application/json' } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  })
  const value = await reply.json()
  if (!reply.ok) throw new Error(value.error?.message ?? `Gateway returned HTTP ${reply.status}`)
  return value as T
}

export function download(name: string, type: string, text: string) {
  const target = URL.createObjectURL(new Blob([text], { type }))
  const anchor = document.createElement('a')
  anchor.href = target
  anchor.download = name
  anchor.click()
  setTimeout(() => URL.revokeObjectURL(target), 1000)
}

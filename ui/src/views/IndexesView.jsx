import React, { useEffect, useState } from 'react'
import { Link } from 'react-router-dom'
import { Database, Plus, RefreshCcw } from 'lucide-react'
import { Button } from '../components/ui/button'
import { Input } from '../components/ui/input'
import { Notice } from '../components/Notice'
import { IndexMetrics, IndexState } from '../components/IndexInventoryParts'
import SearchRoutingPanel from '../components/SearchRoutingPanel'
import { fetchJson, formatCompactDateTime } from '../lib/pipelineUi'
import { useAuth } from '../auth/AuthProvider'

export default function IndexesView() {
  const [data, setData] = useState(null)
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(true)
  const [refresh, setRefresh] = useState(0)
  const [filter, setFilter] = useState('')
  const { hasPermission } = useAuth()

  useEffect(() => {
    const controller = new AbortController()
    setLoading(true)
    setError('')
    setData(null)
    fetchJson('/indexes', { signal: controller.signal })
      .then(value => {
        if (!value || !Array.isArray(value.indexes) || typeof value.backend!=='string') throw new Error('Index inventory response could not be verified. Refresh and retry.')
        if (!controller.signal.aborted) setData(value)
      })
      .catch(err => { if (!controller.signal.aborted) setError(err.message) })
      .finally(() => { if (!controller.signal.aborted) setLoading(false) })
    return () => controller.abort()
  }, [refresh])

  const rows = (data?.indexes || []).filter(row => JSON.stringify([
    row.physical_index, row.aliases, row.registrations, row.usage,
    row.live_state, row.ownership, data.backend,
  ]).toLowerCase().includes(filter.toLowerCase()))

  return <div className="p-6 max-w-7xl mx-auto space-y-4">
    <div className="flex flex-wrap items-center justify-between gap-3">
      <div>
        <h1 className="text-2xl font-serif font-semibold">Indexes</h1>
        <p className="text-sm text-muted-foreground mt-1">Collections on the configured pipeline connection</p>
      </div>
      <div className="flex flex-wrap gap-2">
      {hasPermission('pipeline') && <Button asChild><Link to="/indexes/new"><Plus className="h-4 w-4 mr-2" />Add index</Link></Button>}
      <Button variant="outline" disabled={loading} onClick={() => setRefresh(v => v + 1)}>
        <RefreshCcw className="h-4 w-4 mr-2" />Refresh
      </Button>
      </div>
    </div>
    <SearchRoutingPanel onChanged={()=>setRefresh(v=>v+1)} />
    {error && <Notice tone="error">{error}</Notice>}
    {loading && <p role="status">Loading index inventory…</p>}
    {data && <>
      <div className="text-sm text-muted-foreground space-y-1">
        <p>{data.backend.toUpperCase()} · {data.connection} · Checked {formatCompactDateTime(data.checked_at)}</p>
        <p>{data.scope_note}</p>
        <p>{data.usage_note}</p>
        <p>Live records count backend entries, not PDF files. SQL counts include demo and disabled records and do not prove live content coverage.</p>
      </div>
      {data.discovery_error && <Notice>{data.discovery_error}</Notice>}
      <Input aria-label="Filter indexes" placeholder="Filter by collection, tenant, alias, status or usage…" value={filter} onChange={e => setFilter(e.target.value)} />
      <p className="text-xs text-muted-foreground">Showing {rows.length} of {data.indexes.length} index entries</p>
      <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
        {rows.map(row => <article className="panel p-4 space-y-4 min-w-0" key={row.physical_index}>
          <div className="flex flex-wrap items-start justify-between gap-2">
            <h2 className="font-mono text-sm font-semibold break-all flex items-start gap-2">
              <Database className="h-4 w-4 shrink-0 mt-0.5" />
              <Link className="text-primary hover:underline" to={`/indexes/detail?name=${encodeURIComponent(row.physical_index)}`}>{row.registrations.find(r => r.display_name)?.display_name || row.physical_index}</Link>
            </h2>
            <IndexState row={row} />
          </div>
          <IndexMetrics row={row} />
          <div className="text-xs text-muted-foreground space-y-1 break-words">
            <p className="font-mono break-all">Collection: {row.physical_index}</p>
            <p>Registered targets: {row.registrations.map(r => `${r.instance} / ${r.name}`).join(', ') || 'None'}</p>
            {row.registrations.filter(r => r.display_name || r.purpose).map(r => <p key={`${r.instance}/${r.name}`}>{r.display_name || r.name}{r.purpose ? `: ${r.purpose}` : ''}</p>)}
            <p>Stored pipeline names: {row.aliases.join(', ') || 'None'}</p>
            <p>Known usage: {row.usage.join('; ') || 'No configured usage found in this pipeline'}</p>
            {row.ownership === 'unregistered' && <p>Unregistered collection — ownership and purpose unresolved.</p>}
            {row.ownership === 'history_only' && <p>Historical pipeline records only — no current registration.</p>}
            {row.live_scope === 'withheld' && <p>Whole-collection counts withheld: exclusive ownership is not established.</p>}
          </div>
          {row.live_error && !data.discovery_error && <Notice>{row.live_error}</Notice>}
          <Link className="text-sm text-primary hover:underline" to={`/indexes/detail?name=${encodeURIComponent(row.physical_index)}`}>Inspect collection →</Link>
        </article>)}
      </div>
      {!rows.length && <div className="panel p-8 text-center">{filter ? 'No visible collections match this filter.' : 'No registered indexes or index history in your scope.'}</div>}
      {hasPermission('pipeline') && <p className="text-xs text-muted-foreground">
        <Link className="text-primary hover:underline" to="/indexes/history">Existing reindex controls</Link> use SQL history names. Open collection details for supported editing and removal actions.
      </p>}
    </>}
  </div>
}

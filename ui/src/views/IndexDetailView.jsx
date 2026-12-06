import React, { useEffect, useRef, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { Button } from '../components/ui/button'
import { Input } from '../components/ui/input'
import { Notice } from '../components/Notice'
import { IndexMetrics, IndexState } from '../components/IndexInventoryParts'
import IndexManagementPanel from '../components/IndexManagementPanel'
import { fetchJson, formatCompactDateTime, getSearchResultSnippet, getSearchResultTitle } from '../lib/pipelineUi'

const PAGE_SIZE = 25
const targetKey = registration => `${registration.instance}/${registration.name}`

export default function IndexDetailView() {
  const [params, setParams] = useSearchParams()
  const name = params.get('name') || ''
  const offset = Math.max(0, Number.parseInt(params.get('offset'), 10) || 0)
  const q = params.get('q') || ''
  const [filter, setFilter] = useState(q)
  const [data, setData] = useState(null)
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(true)
  const [refresh, setRefresh] = useState(0)
  const [removed,setRemoved] = useState('')
  const [actionMessage,setActionMessage] = useState('')
  const [question, setQuestion] = useState('')
  const [binding, setBinding] = useState('')
  const [searching, setSearching] = useState(false)
  const [search, setSearch] = useState(null)
  const [searchError, setSearchError] = useState('')
  const request = useRef(null)

  useEffect(() => {
    request.current?.abort()
    setQuestion('')
    setBinding('')
    setSearch(null)
    setSearchError('')
    setSearching(false)
    return () => request.current?.abort()
  }, [name, refresh])

  useEffect(()=>{setRemoved('');setActionMessage('')},[name])

  useEffect(() => {
    const controller = new AbortController()
    setData(null)
    setLoading(true)
    setError('')
    setFilter(q)
    const query = new URLSearchParams({ name, offset: String(offset), limit: String(PAGE_SIZE), q })
    fetchJson(`/indexes/detail?${query}`, { signal: controller.signal })
      .then(value => {
        if (!value?.index || !Array.isArray(value.index.registrations) || !Array.isArray(value.index.documents) || typeof value.backend!=='string') throw new Error('Index detail response could not be verified. Refresh and retry.')
        if (!controller.signal.aborted) setData(value)
      })
      .catch(err => { if (!controller.signal.aborted) setError(err.message) })
      .finally(() => { if (!controller.signal.aborted) setLoading(false) })
    return () => controller.abort()
  }, [name, offset, q, refresh])

  function navigate(nextOffset, nextQuery = q) {
    setParams({ name, offset: String(nextOffset), ...(nextQuery ? { q: nextQuery } : {}) })
  }

  async function runSearch(event) {
    event.preventDefault()
    const row = data?.index
    if (!question.trim() || !row || !row.registrations.length) return
    request.current?.abort()
    const controller = new AbortController()
    request.current = controller
    const selected = row.registrations.find(r => targetKey(r) === binding) || row.registrations[0]
    setSearching(true)
    setSearch(null)
    setSearchError('')
    try {
      // Explicit logical target avoids ambiguous reverse lookup when several
      // registered names resolve to one physical collection. Existing search
      // validation and tenant filters remain authoritative on the server.
      const result = await fetchJson('/marqo/search', {
        method: 'POST', signal: controller.signal,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ query: question, instance: selected.instance, index: selected.name, expected_physical_index: row.physical_index, top_k: 10 }),
      })
      if (!controller.signal.aborted) setSearch(result)
    } catch (err) {
      if (!controller.signal.aborted) setSearchError(err.message)
    } finally {
      if (!controller.signal.aborted) setSearching(false)
    }
  }

  const row = data?.index
  const selectedTarget = row?.registrations.find(r => targetKey(r) === binding) || row?.registrations[0]
  return <div className="p-6 max-w-6xl mx-auto space-y-5">
    <Link to="/indexes" className="text-sm text-primary hover:underline">← All indexes</Link>
    <div className="flex flex-wrap items-center justify-between gap-3">
      <h1 className="text-2xl font-serif font-semibold break-all">{row?.registrations.find(r => r.display_name)?.display_name || name || 'Index details'}</h1>
      <Button variant="outline" disabled={loading} onClick={() => setRefresh(v => v + 1)}>Refresh details</Button>
    </div>
    {error && <Notice tone="error">{error}</Notice>}
    {actionMessage && <Notice tone="success">{actionMessage}</Notice>}
    {removed && <Notice tone="success">{removed==='delete'?'Collection deletion was verified. SQL source documents/chunks were retained.':'Registration removed. Backend collection and data were retained.'} <Link to="/indexes" className="underline">Return to index inventory</Link></Notice>}
    {loading && <p role="status">Loading collection details…</p>}
    {row && !removed && <>
      <section className="panel p-4 space-y-4">
        <p className="text-xs text-muted-foreground font-mono break-all">Collection: {row.physical_index}</p>
        <div className="flex flex-wrap gap-3 items-center"><IndexState row={row} /><span className="text-sm text-muted-foreground">{data.backend.toUpperCase()} · {data.connection} · Checked {formatCompactDateTime(data.checked_at)}</span></div>
        <IndexMetrics row={row} />
        {row.live_error && <Notice>{row.live_error}</Notice>}
        <p className="text-xs text-muted-foreground">Live records count backend entries, not unique files. Pipeline totals include demo and disabled documents. SQL records and receipts are not proof that every chunk is present in the live collection.</p>
        {row.live_scope === 'withheld' && <Notice>Whole-collection counts and settings are withheld because exclusive ownership is not established.</Notice>}
        <dl className="text-sm space-y-2 break-words">
          <div><dt className="font-medium">Stored pipeline names</dt><dd>{row.aliases.join(', ') || 'None'}</dd></div>
          <div><dt className="font-medium">Known usage</dt><dd>{row.usage.join('; ') || 'No configured usage found in this pipeline'}</dd></div>
          <div><dt className="font-medium">External consumers</dt><dd>{data.usage_note}</dd></div>
          <div><dt className="font-medium">Pipeline receipts</dt><dd>{row.pipeline.documents_with_receipts} documents; {row.pipeline.recorded_chunks} cached indexed chunks. Latest receipt: {formatCompactDateTime(row.pipeline.last_indexed_at)}. Duplicate workflow receipts across aliases count once.</dd></div>
          <div><dt className="font-medium">Current assignments</dt><dd>{row.pipeline.assigned_documents} documents; {row.pipeline.excluded_chunks} SQL chunks excluded.</dd></div>
        </dl>
        <h2 className="font-semibold">Registered targets</h2>
        {row.registrations.length ? <ul className="space-y-1 text-sm">{row.registrations.map(r => <li key={`${r.instance}/${r.name}`}>
          {r.instance} / {r.name} {r.is_default ? '· default' : ''} · {r.status} · Stored name: {r.stored_index} · Registered model: {r.embedding_model || 'Not recorded'}
          {(r.display_name || r.purpose) && <p className="text-muted-foreground">{r.display_name || r.name}{r.purpose ? `: ${r.purpose}` : ''}</p>}
        </li>)}</ul> : <p className="text-sm">{row.ownership === 'history_only' ? 'Historical pipeline records only; no current registration.' : 'Unregistered collection; ownership and purpose unresolved.'}</p>}
        <details><summary className="cursor-pointer text-sm font-medium">Live schema settings (read only)</summary>
          <p className="text-xs text-muted-foreground mt-2">Schema values reported by the backend. Registered model labels do not independently verify which model produced existing vectors.</p>
          {row.settings ? <pre className="mt-2 p-3 bg-muted text-xs rounded overflow-auto max-h-80">{JSON.stringify(row.settings, null, 2)}</pre> : <p className="text-sm mt-2">Live settings unavailable or not authorised.</p>}
        </details>
      </section>
      {row.registrations.length>0 && <IndexManagementPanel registrations={row.registrations} settings={row.settings}
        onChanged={message=>{setActionMessage(message);setRefresh(v=>v+1)}} onRemoved={setRemoved} />}
      <section className="panel p-4 space-y-3">
        <h2 className="font-semibold">Pipeline documents</h2>
        <p className="text-xs text-muted-foreground">Current assignments and historical receipts for this collection. Open a document to inspect its stored chunks. These records do not enumerate backend-only content.</p>
        <form className="flex gap-2" onSubmit={event => { event.preventDefault(); navigate(0, filter) }}>
          <Input aria-label="Find pipeline document" value={filter} maxLength={200} placeholder="Filename, title or workflow ID" onChange={e => setFilter(e.target.value)} />
          <Button variant="outline" type="submit">Filter documents</Button>
        </form>
        <div className="overflow-auto"><table className="w-full text-sm text-left">
          <thead><tr className="border-b"><th className="p-2">Document</th><th className="p-2">Relationship</th><th className="p-2">Current SQL chunks</th><th className="p-2">Latest receipt</th></tr></thead>
          <tbody>{row.documents.map(d => <tr className="border-b" key={d.workflow_id}>
            <td className="p-2"><Link className="text-primary hover:underline" to={`/documents/${encodeURIComponent(d.workflow_id)}?tab=chunks`}>{d.display_name || d.filename}</Link><p className="text-xs text-muted-foreground">{d.stage}{d.is_demo ? ' · demo' : ''}{d.is_disabled ? ' · disabled' : ''}{!d.query_enabled ? ' · search disabled' : ''}</p></td>
            <td className="p-2">{d.assigned ? 'Assigned here' : 'Historical receipt only'}{d.reindex_required ? ' · stale SQL flag' : ''}</td>
            <td className="p-2">{d.sql_chunks} ({d.excluded_chunks} excluded)</td>
            <td className="p-2">{d.index_status}: {d.recorded_chunks ?? '—'} chunks<p className="text-xs text-muted-foreground">{formatCompactDateTime(d.last_indexed_at)}</p></td>
          </tr>)}</tbody>
        </table></div>
        {!row.documents.length && <p className="text-sm">No matching pipeline records. Backend content has not been inferred from this result.</p>}
        <div className="flex gap-3 items-center text-sm">
          <Button variant="outline" disabled={offset === 0} onClick={() => navigate(Math.max(0, offset - PAGE_SIZE))}>Previous</Button>
          <span>{row.documents.length ? `${offset + 1}–${offset + row.documents.length} of ${row.document_total}` : `0 shown of ${row.document_total}`}</span>
          <Button variant="outline" disabled={offset + PAGE_SIZE >= row.document_total} onClick={() => navigate(offset + PAGE_SIZE)}>Next</Button>
        </div>
      </section>
      <section className="panel p-4 space-y-3">
        <h2 className="font-semibold">Test retrieval from this collection</h2>
        <p className="text-xs text-muted-foreground">Uses the existing search settings and tenant filters. Scores are ranking signals, not answer-correctness percentages. No documents or settings are changed.</p>
        {row.registrations.length ? <form onSubmit={runSearch} className="space-y-3">
          <label className="block text-sm">Registered search target
            <select aria-label="Registered search target" className="block w-full bg-background border border-border rounded p-2 mt-1" value={targetKey(selectedTarget)} onChange={e => { request.current?.abort(); setSearching(false); setBinding(e.target.value); setSearch(null); setSearchError('') }}>
              {row.registrations.map(r => <option key={targetKey(r)} value={targetKey(r)}>{r.instance} / {r.name}</option>)}
            </select>
          </label>
          <div className="flex gap-2"><Input aria-label="Test question" placeholder="Ask a question…" value={question} onChange={e => setQuestion(e.target.value)} /><Button type="submit" disabled={searching || !question.trim() || row.live_state !== 'present'}>{searching ? 'Searching…' : 'Test search'}</Button></div>
        </form> : <p className="text-sm">Search requires a current tenant registration. Historical or unregistered entries cannot be used as an arbitrary search target.</p>}
        {searchError && <Notice tone="error">{searchError}</Notice>}
        {search?.effective_config?.tenant_scope_reason && <Notice>{search.effective_config.tenant_scope_reason}</Notice>}
        {search && <>
          <p className="text-sm">{search.hits?.length || 0} retrieved chunks</p>
          {(search.hits || []).map((hit, i) => <article className="border border-border rounded p-3 space-y-2" key={hit._id || i}>
            <p className="font-medium text-sm">{i + 1}. {getSearchResultTitle(hit)} · <span title={String(hit._score ?? '')}>Score {Number.isFinite(hit._score) ? Number(hit._score.toPrecision(5)) : 'Unknown'}</span></p>
            <p className="text-sm whitespace-pre-wrap break-words">{getSearchResultSnippet(hit)}</p>
          </article>)}
        </>}
      </section>
    </>}
  </div>
}

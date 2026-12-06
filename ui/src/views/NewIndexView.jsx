import React, { useEffect, useRef, useState } from 'react'
import { Link } from 'react-router-dom'
import { useAuth } from '../auth/AuthProvider'
import { Notice } from '../components/Notice'
import { Button } from '../components/ui/button'
import { Input } from '../components/ui/input'
import { Textarea } from '../components/ui/textarea'
import { fetchJson, formatCompactDateTime } from '../lib/pipelineUi'

const statusLabel = status => ({
  pending: 'Saved, not yet confirmed', creating: 'Creation in progress',
  needs_retry: 'Needs verification / retry', blocked: 'Blocked — review required',
  completed: 'Created and registered',
}[status] || 'Unknown')

function confirmedReceipt(value) {
  return value && typeof value.id === 'string' && typeof value.physical_index === 'string'
    && ['pending', 'creating', 'needs_retry', 'blocked', 'completed'].includes(value.status)
}

export default function NewIndexView() {
  const { hasPermission } = useAuth()
  const allowed = hasPermission('pipeline')
  const [options, setOptions] = useState(null)
  const [requests, setRequests] = useState([])
  const [error, setError] = useState('')
  const [historyError, setHistoryError] = useState('')
  const [tenant, setTenant] = useState('')
  const [name, setName] = useState('')
  const [displayName, setDisplayName] = useState('')
  const [purpose, setPurpose] = useState('')
  const [onDisk, setOnDisk] = useState(true)
  const [busy, setBusy] = useState(false)
  const [receipt, setReceipt] = useState(null)
  const requestKey = useRef(crypto.randomUUID())
  const alive = useRef(false)

  async function refreshRequests(signal) {
    try {
      const rows = await fetchJson('/indexes/creations', { signal })
      if (!Array.isArray(rows) || !rows.every(confirmedReceipt)) throw new Error('Saved creation requests could not be verified. Refresh and retry.')
      if (alive.current && !signal?.aborted) { setRequests(rows); setHistoryError('') }
    } catch (err) {
      if (alive.current && !signal?.aborted) setHistoryError(err.message)
    }
  }

  useEffect(() => {
    alive.current = true
    const controller = new AbortController()
    if (allowed) {
      fetchJson('/indexes/create-options', { signal: controller.signal })
        .then(value => {
          if (!controller.signal.aborted) {
            if (!value || typeof value.enabled!=='boolean' || !Array.isArray(value.tenants)) throw new Error('Creation options could not be loaded. Refresh and retry.')
            setOptions(value)
            setTenant(value.tenants[0]?.instance || '')
          }
        })
        .catch(err => { if (!controller.signal.aborted) setError(err.message) })
      refreshRequests(controller.signal)
    }
    return () => { alive.current = false; controller.abort() }
  }, [allowed])

  async function submit(event) {
    event.preventDefault()
    if (busy || receipt || !tenant) return
    setBusy(true)
    setError('')
    try {
      const result = await fetchJson('/indexes', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ instance: tenant, name, display_name: displayName, purpose,
          on_disk_payload: onDisk, request_key: requestKey.current }),
      })
      if (!confirmedReceipt(result) || result.instance !== tenant || result.name !== name) {
        throw new Error('The creation response could not be confirmed.')
      }
      if (alive.current) setReceipt(result)
    } catch (err) {
      if (alive.current) setError(`${err.message} If creation may have started, check the saved requests below before submitting again.`)
    } finally {
      if (alive.current) { setBusy(false); refreshRequests() }
    }
  }

  async function retry(record) {
    if (busy) return
    setBusy(true)
    setError('')
    try {
      const result = await fetchJson(`/indexes/creations/${encodeURIComponent(record.id)}/retry`, { method: 'POST' })
      if (!confirmedReceipt(result) || result.id !== record.id) throw new Error('The saved request outcome could not be confirmed. Refresh requests before retrying.')
      if (alive.current) setReceipt(result)
    } catch (err) {
      if (alive.current) setError(err.message)
    } finally {
      if (alive.current) { setBusy(false); refreshRequests() }
    }
  }

  function startAnother() {
    requestKey.current = crypto.randomUUID()
    setReceipt(null); setName(''); setDisplayName(''); setPurpose(''); setOnDisk(true); setError('')
  }

  return <div className="p-6 max-w-4xl mx-auto space-y-5">
    <Link to="/indexes" className="text-sm text-primary hover:underline">← All indexes</Link>
    <div><h1 className="text-2xl font-serif font-semibold">Add index</h1>
      <p className="text-sm text-muted-foreground mt-1">Create an empty additional index. Existing documents and defaults stay unchanged.</p>
    </div>
    {!allowed ? <Notice>You need pipeline permission in a tenant to create its indexes.</Notice> : <>
      {error && <Notice tone="error">{error}</Notice>}
      {!options && !error && <p role="status">Loading creation options…</p>}
      {options && !options.enabled && <Notice>Managed creation is available for Qdrant. This connection uses {options.backend}.</Notice>}
      {options?.enabled && !options.tenants.length && <Notice>No active tenant is available where you can create indexes.</Notice>}
      {options?.enabled && options.tenants.length > 0 && <form className="panel p-4 space-y-4" onSubmit={submit}>
        <fieldset disabled={busy || Boolean(receipt)} className="space-y-4">
          <label className="block text-sm font-medium">Tenant
            <select aria-label="Index tenant" className="block mt-1 w-full border border-border rounded p-2 bg-background" value={tenant} onChange={e => setTenant(e.target.value)}>
              {options.tenants.map(row => <option key={row.instance} value={row.instance}>{row.display_name} ({row.instance})</option>)}
            </select>
          </label>
          <label className="block text-sm font-medium">Index name
            <Input required aria-label="Index name" pattern="[a-z0-9_]{1,40}" maxLength={40} placeholder="e.g. retrieval_tests" value={name} onChange={e => setName(e.target.value.toLowerCase())} className="mt-1" />
            <span className="block text-xs text-muted-foreground mt-1">1–40 letters, digits or underscores. Unique within this tenant.</span>
          </label>
          <label className="block text-sm font-medium">Display name (optional)
            <Input aria-label="Index display name" maxLength={120} value={displayName} onChange={e => setDisplayName(e.target.value)} className="mt-1" />
          </label>
          <label className="block text-sm font-medium">Purpose (optional)
            <Textarea aria-label="Index purpose" maxLength={1000} rows={3} placeholder="What will this index be used for?" value={purpose} onChange={e => setPurpose(e.target.value)} className="mt-1" />
          </label>
          <p className="text-sm text-muted-foreground">Embedding model: {options.embedding_model}. Uses the pipeline’s configured search schema.</p>
          <label className="flex gap-2 items-start text-sm">
            <input type="checkbox" checked={onDisk} onChange={e => setOnDisk(e.target.checked)} className="mt-1" />
            Store document metadata on disk to reduce memory use
          </label>
          <Button type="submit" disabled={!name || !tenant || busy || Boolean(receipt)}>{busy ? 'Creating and verifying…' : 'Create index'}</Button>
        </fieldset>
      </form>}
      {receipt && <section aria-label="Index creation result" className="panel p-4 space-y-3">
        <Notice tone={receipt.status === 'completed' && receipt.registration_active!==false ? 'success' : 'warning'}>{receipt.status==='completed' && receipt.registration_active===false?'Created earlier; registration now unavailable':statusLabel(receipt.status)}: {receipt.instance} / {receipt.name}</Notice>
        {receipt.error_message && <p className="text-sm">{receipt.error_message}</p>}
        <p className="text-xs text-muted-foreground break-all">Collection: {receipt.physical_index}</p>
        {receipt.status === 'completed' ? <div className="flex flex-wrap gap-3 items-center">
          {receipt.registration_active!==false?<Link className="text-primary text-sm hover:underline" to={`/indexes/detail?name=${encodeURIComponent(receipt.physical_index)}`}>Inspect new collection →</Link>:<p className="text-sm">This registration was removed or is being retired. The original creation receipt does not recreate it.</p>}
          <Button variant="outline" onClick={startAnother}>Add another index</Button>
        </div> : <>
          <p className="text-xs text-muted-foreground">Registration has not been confirmed. A collection may already exist for this saved request. Retry checks ownership and finishes verification; it does not create a replacement or delete data.</p>
          <Button variant="outline" disabled={busy} onClick={() => retry(receipt)}>{busy ? 'Checking…' : 'Retry saved request'}</Button>
        </>}
      </section>}
      <section className="panel p-4 space-y-3">
        <div className="flex gap-3 justify-between items-center"><h2 className="font-semibold">Recent creation requests</h2>
          <Button type="button" variant="outline" disabled={busy} onClick={() => refreshRequests()}>Refresh requests</Button>
        </div>
        <p className="text-xs text-muted-foreground">Saved across page reloads. Recover an interrupted request here rather than submitting a replacement. Up to 50 recent requests for tenants you can manage.</p>
        {historyError && <Notice tone="error">{historyError}</Notice>}
        {!requests.length && !historyError && <p className="text-sm">No saved requests.</p>}
        <ul className="space-y-3">{requests.map(record => <li key={record.id} className="border border-border p-3 rounded space-y-2 text-sm">
          <p className="font-medium">{record.display_name || record.name} · {record.instance} / {record.name}</p>
          <p>{statusLabel(record.status)} · {formatCompactDateTime(record.updated_at)}</p>
          {record.status === 'completed' ? record.registration_active===false?<p className="text-muted-foreground">Registration removed or unavailable</p>:<Link className="text-primary hover:underline" to={`/indexes/detail?name=${encodeURIComponent(record.physical_index)}`}>Inspect collection →</Link>
            : <Button type="button" variant="outline" disabled={busy} onClick={() => retry(record)}>Check / retry {record.name}</Button>}
        </li>)}</ul>
      </section>
    </>}
  </div>
}

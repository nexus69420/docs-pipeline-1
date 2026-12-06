import React, { useEffect, useRef, useState } from 'react'
import { Link } from 'react-router-dom'
import { Button } from './ui/button'
import { Input } from './ui/input'
import { Textarea } from './ui/textarea'
import { Notice } from './Notice'
import { fetchJson, formatCompactDateTime } from '../lib/pipelineUi'

const label = action => ({ edit:'Edit metadata / storage',set_default:'Make tenant default',unregister:'Unregister — keep backend data',delete:'Delete collection and its indexed data' }[action] || action)
const validReceipt = value => value && typeof value.id === 'string' && typeof value.action === 'string'
  && typeof value.physical_index === 'string' && ['checking','preview','blocked','running','needs_retry','completed'].includes(value.status)

export default function IndexManagementPanel({ registrations, settings, onChanged, onRemoved }) {
  const [selected,setSelected] = useState('')
  const binding = registrations.find(r => `${r.instance}/${r.name}` === selected) || registrations[0]
  const identity = binding ? `${binding.instance}/${binding.name}` : ''
  const [controls,setControls] = useState(null)
  const [action,setAction] = useState('edit')
  const [display,setDisplay] = useState('')
  const [purpose,setPurpose] = useState('')
  const [onDisk,setOnDisk] = useState(false)
  const [receipt,setReceipt] = useState(null)
  const [confirmation,setConfirmation] = useState('')
  const [external,setExternal] = useState(false)
  const [busy,setBusy] = useState(false)
  const [error,setError] = useState('')
  const [reload,setReload] = useState(0)
  const alive=useRef(false)
  const currentIdentity=useRef(identity)
  currentIdentity.current=identity

  useEffect(() => {
    const controller = new AbortController()
    alive.current=true
    setControls(null);setReceipt(null);setError('');setConfirmation('');setExternal(false);setAction('edit');setBusy(false)
    setDisplay(binding?.display_name || '');setPurpose(binding?.purpose || '')
    setOnDisk(settings?.on_disk_payload ?? false)
    if (binding) fetchJson(`/tenants/${encodeURIComponent(binding.instance)}/indexes/${encodeURIComponent(binding.name)}/management`,{signal:controller.signal})
      .then(value => {
        if(!value || typeof value.can_edit!=='boolean' || !Array.isArray(value.operations)) throw new Error('Management permissions could not be confirmed.')
        if(!controller.signal.aborted) setControls(value)
      })
      .catch(err => { if(!controller.signal.aborted) setError(err.message) })
    return () => {alive.current=false;controller.abort()}
  },[identity,reload,settings?.on_disk_payload])

  async function preview(event) {
    event.preventDefault()
    if(busy || !binding) return
    setBusy(true);setError('');setReceipt(null);setConfirmation('');setExternal(false)
    const operationScope=identity
    try {
      const body={action}
      if(action==='edit') {
        if(display!==(binding.display_name||'')) body.display_name=display
        if(purpose!==(binding.purpose||'')) body.purpose=purpose
        if(typeof settings?.on_disk_payload==='boolean' && onDisk!==settings.on_disk_payload) body.on_disk_payload=onDisk
      }
      const result=await fetchJson(`/tenants/${encodeURIComponent(binding.instance)}/indexes/${encodeURIComponent(binding.name)}/management/preview`,{
        method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body),
      })
      if(!alive.current || currentIdentity.current!==operationScope) return
      if(!validReceipt(result)) throw new Error('The preview could not be confirmed. Refresh saved operations before continuing.')
      setReceipt(result)
    } catch(err) { if(alive.current && currentIdentity.current===operationScope) setError(err.message) }
    finally { if(alive.current && currentIdentity.current===operationScope) setBusy(false) }
  }

  async function apply(saved=receipt) {
    if(busy || !saved) return
    setBusy(true);setError('')
    const operationScope=identity
    try {
      const result=await fetchJson(`/indexes/operations/${encodeURIComponent(saved.id)}/confirm`,{
        method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({confirmation,external_usage_checked:external}),
      })
      if(!alive.current || currentIdentity.current!==operationScope) return
      if(!validReceipt(result) || result.id!==saved.id) throw new Error('The operation outcome could not be confirmed. Refresh saved operations; do not submit a replacement.')
      setReceipt(result)
      if(result.status==='completed') {
        if(['unregister','delete'].includes(result.action)) onRemoved(result.action)
        else onChanged(result.action==='set_default'?'Tenant default updated after destination verification.':'Index changes verified and saved.')
      }
    } catch(err) { if(alive.current && currentIdentity.current===operationScope) setError(err.message) }
    finally { if(alive.current && currentIdentity.current===operationScope) setBusy(false) }
  }

  function restore(saved) {
    setReceipt(saved);setConfirmation('');setExternal(false);setError('')
  }

  async function recheck() {
    if(busy || !receipt) return
    const operationScope=identity
    setBusy(true);setError('');setConfirmation('');setExternal(false)
    try {
      const result=await fetchJson(`/indexes/operations/${encodeURIComponent(receipt.id)}/refresh-preview`,{method:'POST'})
      if(!alive.current || currentIdentity.current!==operationScope) return
      if(!validReceipt(result)) throw new Error('The refreshed preview was not confirmed.')
      setReceipt(result)
    } catch(err) {if(alive.current && currentIdentity.current===operationScope) setError(err.message)}
    finally {if(alive.current && currentIdentity.current===operationScope) setBusy(false)}
  }

  const impact=receipt?.impact
  const required=receipt?.action==='delete'?receipt?.physical_index:receipt?.name
  const removing=['unregister','delete'].includes(receipt?.action)
  const confirmed=receipt?.action==='edit' || confirmation===required
  const canApply=receipt && ['preview','running','needs_retry'].includes(receipt.status) && confirmed && (!removing || external)
  if(!binding) return null
  return <section className="panel p-4 space-y-4" aria-label="Index management">
    <h2 className="font-semibold">Manage registered index</h2>
    {registrations.length>1 && <label className="block text-sm">Registration to manage
      <select aria-label="Registration to manage" disabled={busy} className="block mt-1 w-full border border-border rounded p-2 bg-background" value={identity} onChange={e=>setSelected(e.target.value)}>
        {registrations.map(r=><option key={`${r.instance}/${r.name}`} value={`${r.instance}/${r.name}`}>{r.instance} / {r.name}</option>)}
      </select>
    </label>}
    <p className="text-xs text-muted-foreground">Embedding model is read-only. A different model requires a separately rebuilt and verified collection.</p>
    {error && <Notice tone="error">{error}</Notice>}
    {!controls && !error && <p role="status">Loading management permissions…</p>}
    {controls && !controls.enabled && <Notice>These management controls currently require Qdrant.</Notice>}
    {controls?.enabled && !controls.can_edit && <p className="text-sm">Read-only access. Editing requires pipeline permission in this tenant.</p>}
    {controls?.enabled && controls.can_edit && <>
      <form onSubmit={preview} className="space-y-3">
        <fieldset disabled={busy || binding.status!=='active'} className="space-y-3">
          <label className="block text-sm font-medium">Action
            <select aria-label="Index action" className="block mt-1 w-full border border-border rounded p-2 bg-background" value={action} onChange={e=>{setAction(e.target.value);setReceipt(null);setError('')}}>
              <option value="edit">{label('edit')}</option>
              {controls.can_admin && ['set_default','unregister','delete'].map(value=><option key={value} value={value}>{label(value)}</option>)}
            </select>
          </label>
          {action==='edit' && <>
            <label className="block text-sm">Display name<Input aria-label="Edit index display name" value={display} maxLength={120} onChange={e=>setDisplay(e.target.value)} className="mt-1" /></label>
            <label className="block text-sm">Purpose<Textarea aria-label="Edit index purpose" value={purpose} maxLength={1000} onChange={e=>setPurpose(e.target.value)} className="mt-1" /></label>
            <label className="flex gap-2 items-start text-sm"><input type="checkbox" checked={onDisk} disabled={typeof settings?.on_disk_payload!=='boolean'} onChange={e=>setOnDisk(e.target.checked)} className="mt-1" />Store document metadata on disk to reduce memory use</label>
            <p className="text-xs text-muted-foreground">Display metadata is stored per registration. Storage changes require exclusive, verified ownership of the physical collection.</p>
          </>}
          {action==='set_default' && <p className="text-sm text-muted-foreground">The destination must already contain every current default document’s exact chunks and visibility. Documents with no index selected are included. This does not copy data or change external chat/voice routes.</p>}
          {action==='unregister' && <p className="text-sm text-muted-foreground">Remove this logical registration while retaining the backend collection and all indexed data. Active destinations and assigned documents must be reconciled first.</p>}
          {action==='delete' && <Notice>Delete the physical collection and its indexed contents. Active/shared/unowned collections are protected. SQL source documents and chunks are retained.</Notice>}
          <Button type="submit">{busy?'Verifying…':'Preview change'}</Button>
        </fieldset>
      </form>
      {binding.status!=='active' && <Notice>This registration has an unresolved operation. Recover its saved operation below before making another change.</Notice>}
      {receipt && <div className="border border-border rounded p-4 space-y-3" aria-label="Index operation preview">
        <h3 className="font-semibold">{label(receipt.action)} · {receipt.status}</h3>
        <p className="text-xs font-mono break-all">Collection: {receipt.physical_index}</p>
        {receipt.error_message && <Notice>{receipt.error_message}</Notice>}
        {impact && <>
          {impact.backend_already_deleted && <Notice>Backend deletion is already confirmed. Applying this refreshed preview finishes the registration/audit cleanup; it does not delete another collection.</Notice>}
          <dl className="grid grid-cols-2 gap-3 text-sm">
            <div><dt className="text-muted-foreground">Assigned documents</dt><dd>{impact.documents_assigned}</dd></div>
            <div><dt className="text-muted-foreground">Affected documents</dt><dd>{impact.affected_documents}</dd></div>
            <div><dt className="text-muted-foreground">Documents with unset index</dt><dd>{impact.unset_index_documents}</dd></div>
            <div><dt className="text-muted-foreground">Live indexed records</dt><dd>{impact.live_records??'Not checked / unavailable'}</dd></div>
          </dl>
          <p className="text-sm">Known consumers: {impact.known_consumers.join('; ')||'None found in this pipeline'}.</p>
          {Object.keys(impact.changes).length>0 && <pre className="text-xs bg-muted p-2 rounded overflow-auto">{JSON.stringify(impact.changes,null,2)}</pre>}
          {impact.documents.length>0 && <details><summary className="cursor-pointer text-sm">Affected document sample ({impact.documents.length} shown)</summary><ul className="text-xs space-y-1 mt-2">{impact.documents.map(d=><li key={d.workflow_id}><Link className="text-primary hover:underline" to={`/documents/${encodeURIComponent(d.workflow_id)}?tab=chunks`}>{d.filename}</Link></li>)}</ul></details>}
          {impact.blockers.length>0 && <Notice><ul className="list-disc pl-4 space-y-1">{impact.blockers.map(reason=><li key={reason}>{reason}</li>)}</ul></Notice>}
        </>}
        {receipt.status==='checking' && <Notice>The preview was not confirmed. Create a new preview; no backend changes were requested.</Notice>}
        {['blocked','running','needs_retry','checking','preview'].includes(receipt.status) && <Button type="button" variant="outline" disabled={busy} onClick={recheck}>Recheck and refresh preview</Button>}
        {['preview','running','needs_retry'].includes(receipt.status) && <>
          {receipt.action!=='edit' && <label className="block text-sm">Type {receipt.action==='delete'?'the exact collection name':'the logical index name'} to confirm
            <Input aria-label="Confirm index target" value={confirmation} onChange={e=>setConfirmation(e.target.value)} className="mt-1" />
            <code className="block text-xs break-all mt-1">{required}</code>
          </label>}
          {removing && <label className="flex gap-2 items-start text-sm"><input type="checkbox" checked={external} onChange={e=>setExternal(e.target.checked)} className="mt-1" />I checked external users/services; they no longer need this {receipt.action==='unregister'?'registration':'collection'}.</label>}
          <Button type="button" disabled={busy || !canApply} onClick={()=>apply()}>{busy?'Applying / verifying…':receipt.status==='preview'?'Apply previewed change':'Retry saved operation'}</Button>
        </>}
      </div>}
      <details>
        <summary className="cursor-pointer text-sm font-medium">Saved operations and audit receipts</summary>
        <Button type="button" variant="outline" size="sm" disabled={busy} className="my-2" onClick={()=>setReload(v=>v+1)}>Refresh saved operations</Button>
        <ul className="space-y-2">{controls.operations.map(saved=><li key={saved.id} className="border border-border rounded p-2 text-xs space-y-1">
          <p>{label(saved.action)} · {saved.status} · {formatCompactDateTime(saved.updated_at)}</p>
          {saved.error_message && <p>{saved.error_message}</p>}
          {['preview','running','needs_retry','checking','blocked'].includes(saved.status) && <Button variant="outline" size="sm" type="button" disabled={busy} onClick={()=>restore(saved)}>Open saved operation</Button>}
        </li>)}</ul>
      </details>
    </>}
  </section>
}

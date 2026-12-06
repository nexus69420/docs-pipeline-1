import React, { useEffect, useRef, useState } from 'react'
import { Button } from './ui/button'
import { Input } from './ui/input'
import { Notice } from './Notice'
import { fetchJson, formatCompactDateTime } from '../lib/pipelineUi'

const validOperation = value => value && typeof value.id==='string' && typeof value.consumer_id==='string'
  && typeof value.physical_index==='string' && ['preview','verifying','needs_retry','completed'].includes(value.status)

export default function SearchRoutingPanel({ onChanged }) {
  const [data,setData]=useState(null)
  const [error,setError]=useState('')
  const [reload,setReload]=useState(0)
  const [choices,setChoices]=useState({})
  const [operation,setOperation]=useState(null)
  const [confirmation,setConfirmation]=useState('')
  const [busy,setBusy]=useState(false)
  const alive=useRef(false)

  useEffect(()=>{
    alive.current=true
    const controller=new AbortController()
    setError('');setData(null)
    fetchJson('/indexes/search-services',{signal:controller.signal}).then(value=>{
      if(!value || !Array.isArray(value.services) || !value.services.every(s=>s && typeof s.id==='string'
        && ['dev','prod'].includes(s.environment) && typeof s.can_switch==='boolean' && !(s.environment==='prod' && s.can_switch)
        && Array.isArray(s.choices) && Array.isArray(s.operations) && s.operations.every(validOperation))) throw new Error('Search-service targets could not be verified.')
      if(!controller.signal.aborted) setData(value)
    }).catch(err=>{if(!controller.signal.aborted) setError(err.message)})
    return ()=>{alive.current=false;controller.abort()}
  },[reload])

  async function preview(service) {
    const index=choices[service.id] || service.choices[0]?.index
    if(busy || !index) return
    setBusy(true);setError('');setOperation(null);setConfirmation('')
    try {
      const result=await fetchJson(`/indexes/search-services/${encodeURIComponent(service.id)}/preview`,{
        method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({index}),
      })
      if(!validOperation(result) || result.consumer_id!==service.id) throw new Error('Routing preview could not be confirmed. Refresh saved operations.')
      if(alive.current) setOperation(result)
    } catch(err) {if(alive.current) setError(err.message)}
    finally {if(alive.current) setBusy(false)}
  }

  async function apply() {
    if(busy || !operation) return
    setBusy(true);setError('')
    try {
      const result=await fetchJson(`/indexes/search-routing/${encodeURIComponent(operation.id)}/confirm`,{
        method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({confirmation}),
      })
      if(!validOperation(result) || result.id!==operation.id) throw new Error('Routing outcome could not be confirmed. Refresh and recover the saved operation.')
      if(!alive.current) return
      setOperation(result);setReload(v=>v+1)
      if(result.status==='completed') onChanged?.()
    } catch(err) {if(alive.current) setError(err.message)}
    finally {if(alive.current) setBusy(false)}
  }

  function restore(saved) {setOperation(saved);setConfirmation('');setError('')}

  return <section className="panel p-4 space-y-4" aria-label="Application search targets">
    <div className="flex flex-wrap gap-3 items-center justify-between">
      <h2 className="font-semibold">DEV / PROD search targets</h2>
      <Button type="button" variant="outline" disabled={busy} onClick={()=>setReload(v=>v+1)}>Refresh search targets</Button>
    </div>
    <p className="text-sm text-muted-foreground">Targets are shown per configured service/persona. DEV retrieval can be switched through a managed gateway. PROD routing is read-only. Ingestion defaults are managed separately.</p>
    {error && <Notice tone="error">{error}</Notice>}
    {!data && !error && <p role="status">Checking search services…</p>}
    {data && <>
      <p className="text-xs text-muted-foreground">Checked {formatCompactDateTime(data.checked_at)}. Unconfigured services are not proof of a missing index.</p>
      <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
        {['dev','prod'].map(environment=><div key={environment} className="space-y-3 min-w-0">
          <h3 className="font-semibold text-sm">{environment.toUpperCase()}{environment==='prod'?' · Read-only':''}</h3>
          {!data.services.some(s=>s.environment===environment) && <p className="text-sm text-muted-foreground">No {environment.toUpperCase()} search service configured for your scope. An operator must register its endpoint server-side.</p>}
          {data.services.filter(s=>s.environment===environment).map(service=><article key={service.id} className="border border-border rounded p-3 space-y-3 min-w-0" aria-label={`Search service ${service.id}`}>
            <p className="font-medium">{service.label} <span className="text-xs text-muted-foreground">({service.instance})</span></p>
            <dl className="text-sm space-y-2 break-all">
              <div><dt className="text-muted-foreground">Configured target</dt><dd>{service.configured_target || 'Not configured'}</dd></div>
              <div><dt className="text-muted-foreground">Observed target</dt><dd>{service.observed_target || 'Unverified / unavailable'}</dd></div>
              <div><dt className="text-muted-foreground">Verification</dt><dd>{service.state}</dd></div>
            </dl>
            <p className="text-xs text-muted-foreground">{service.source}</p>
            {service.reason && <Notice>{service.reason}</Notice>}
            {service.recovery_required && <Notice>Complete the saved DEV routing operation below before selecting another target.</Notice>}
            {service.can_switch ? <div className="space-y-2">
              <label className="block text-sm">DEV destination
                <select aria-label={`DEV destination ${service.id}`} className="block w-full mt-1 p-2 rounded border border-border bg-background" disabled={busy} value={choices[service.id] || service.choices[0]?.index || ''} onChange={e=>{setChoices(v=>({...v,[service.id]:e.target.value}));setOperation(null)}}>
                  {!service.choices.length && <option value="">No active registered destination</option>}
                  {service.choices.map(c=><option key={c.index} value={c.index}>{c.label}</option>)}
                </select>
              </label>
              <Button type="button" variant="outline" disabled={busy || service.recovery_required || !service.choices.length} onClick={()=>preview(service)}>Preview DEV switch</Button>
            </div> : <p className="text-xs text-muted-foreground">{environment==='prod'?'PROD cannot be switched from this interface.':'Switching requires a managed DEV gateway and tenant-admin permission.'}</p>}
            {service.operations.length>0 && <details><summary className="cursor-pointer text-sm">Saved DEV routing operations</summary><ul className="space-y-2 mt-2">{service.operations.map(saved=><li key={saved.id} className="text-xs space-y-1 break-all">
              <p>{saved.physical_index} · {saved.status} · {formatCompactDateTime(saved.updated_at)}</p>
              {['preview','verifying','needs_retry'].includes(saved.status) && <Button type="button" size="sm" variant="outline" disabled={busy} onClick={()=>restore(saved)}>Open saved DEV switch</Button>}
            </li>)}</ul></details>}
          </article>)}
        </div>)}
      </div>
    </>}
    {operation && <div className="border border-border rounded p-4 space-y-3" aria-label="DEV routing preview">
      <h3 className="font-semibold">DEV switch · {operation.status}</h3>
      <p className="text-sm break-all">{operation.previous_target || 'Not configured'} → {operation.physical_index}</p>
      <p className="text-sm">Destination indexed records: {operation.target_records}. This changes which evidence DEV retrieves; it does not copy documents.</p>
      {operation.error_message && <Notice>{operation.error_message}</Notice>}
      {operation.status==='completed' ? <Notice tone="success">DEV target saved and gateway readback verified.</Notice> : <>
        <label className="block text-sm">Type the exact destination collection to confirm
          <Input aria-label="Confirm DEV destination" value={confirmation} onChange={e=>setConfirmation(e.target.value)} className="mt-1" />
        </label>
        <Button type="button" disabled={busy || !data || confirmation!==operation.physical_index} onClick={apply}>{busy?'Applying / verifying…':operation.status==='preview'?'Apply DEV switch':'Retry saved DEV switch'}</Button>
      </>}
    </div>}
  </section>
}

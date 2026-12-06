import React from 'react'
import { Badge } from './ui/badge'
import { formatCount } from '../lib/pipelineUi'

export function IndexState({ row }) {
  return <Badge variant={row.live_state === 'present' ? 'info' : 'warning'}>
    {({ present: 'Present in backend', missing: 'Missing in backend', unavailable: 'Backend unavailable', unknown: 'Not checked' })[row.live_state] || 'Unknown'}
  </Badge>
}

export function IndexMetrics({ row }) {
  return <dl className="grid grid-cols-2 lg:grid-cols-4 gap-4">
    {[
      ['Live records / chunks', row.live_records],
      ['Pipeline documents', row.pipeline.documents],
      ['Current SQL chunks', row.pipeline.sql_chunks],
      ['Stale SQL flags', row.pipeline.stale_documents],
    ].map(([label, value]) => <div key={label}>
      <dt className="text-xs text-muted-foreground">{label}</dt>
      <dd className="text-xl font-semibold mt-1">{value == null ? 'Unknown' : formatCount(value)}</dd>
    </div>)}
  </dl>
}

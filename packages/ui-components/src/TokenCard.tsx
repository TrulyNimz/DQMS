import React from 'react'
import { PriorityBadge } from './PriorityBadge'

export interface Token {
  id: string
  tokenNumber: string
  channel: string
  status: string
  priorityScore: number
  estimatedWaitMinutes?: number
}

interface Props {
  token: Token
  onCallNext?: () => void
  onNoShow?: () => void
  onTransfer?: () => void
}

export function TokenCard({ token, onCallNext, onNoShow, onTransfer }: Props) {
  return (
    <div className="bg-white border border-gray-200 rounded-lg p-4 flex items-center justify-between gap-4">
      <div className="flex items-center gap-3">
        <span className="text-2xl font-bold text-gray-900">{token.tokenNumber}</span>
        <PriorityBadge score={token.priorityScore} />
        <span className="text-xs text-gray-500 capitalize">{token.channel.toLowerCase()}</span>
        {token.estimatedWaitMinutes !== undefined && (
          <span className="text-xs text-gray-400">~{token.estimatedWaitMinutes}m</span>
        )}
      </div>
      <div className="flex gap-2">
        {onCallNext && (
          <button onClick={onCallNext}
            className="px-3 py-1 bg-blue-600 text-white text-sm rounded hover:bg-blue-700">
            Call
          </button>
        )}
        {onNoShow && (
          <button onClick={onNoShow}
            className="px-3 py-1 bg-amber-500 text-white text-sm rounded hover:bg-amber-600">
            No Show
          </button>
        )}
        {onTransfer && (
          <button onClick={onTransfer}
            className="px-3 py-1 bg-gray-500 text-white text-sm rounded hover:bg-gray-600">
            Transfer
          </button>
        )}
      </div>
    </div>
  )
}

import React from 'react'

interface Props { isOpen: boolean; depth: number }

export function QueueStatusBadge({ isOpen, depth }: Props) {
  return (
    <div className="flex items-center gap-2">
      <span className={`w-2 h-2 rounded-full ${isOpen ? 'bg-green-500' : 'bg-red-500'}`} />
      <span className="text-sm text-gray-600">{isOpen ? `${depth} waiting` : 'Closed'}</span>
    </div>
  )
}

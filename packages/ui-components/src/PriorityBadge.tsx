import React from 'react'

interface Props { score: number }

export function PriorityBadge({ score }: Props) {
  const colour =
    score >= 5000 ? 'bg-red-600 text-white' :
    score >= 1000 ? 'bg-amber-500 text-white' :
                    'bg-green-600 text-white'
  return (
    <span className={`inline-flex items-center px-2 py-0.5 rounded text-xs font-medium ${colour}`}>
      {score.toFixed(0)}
    </span>
  )
}

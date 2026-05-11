import React, { useEffect, useState } from 'react'

interface Props { initialMinutes: number }

export function EWTCountdown({ initialMinutes }: Props) {
  const [minutes, setMinutes] = useState(initialMinutes)

  useEffect(() => {
    setMinutes(initialMinutes)
    const id = setInterval(() => setMinutes(m => Math.max(0, m - 1)), 60000)
    return () => clearInterval(id)
  }, [initialMinutes])

  return (
    <span className="text-2xl font-bold text-blue-600">
      {minutes === 0 ? 'Any moment now' : `~${minutes} min`}
    </span>
  )
}

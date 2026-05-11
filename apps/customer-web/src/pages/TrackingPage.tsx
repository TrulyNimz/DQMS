import { useEffect, useState } from 'react'
import { useParams, useNavigate } from 'react-router-dom'
import { tokens, type Token } from '@dqms/api-client'
import { createCustomerWS, type WSMessage } from '@dqms/api-client/ws'
import { EWTCountdown } from '@dqms/ui-components'
import { useAuthStore } from '../stores/useAuthStore'
import { useTokenStore } from '../stores/useTokenStore'

export function TrackingPage() {
  const { tokenId } = useParams<{ tokenId: string }>()
  const navigate = useNavigate()
  const { jwt } = useAuthStore()
  const { clearToken } = useTokenStore()
  const [token, setToken] = useState<Token | null>(null)
  const [offline, setOffline] = useState(false)
  const [cancelPending, setCancelPending] = useState(false)

  useEffect(() => {
    if (!tokenId) return
    tokens.get(tokenId).then(setToken).catch(() => setOffline(true))
  }, [tokenId])

  useEffect(() => {
    if (!tokenId) return

    const params = jwt ? { jwt } : { tokenId }
    const disconnect = createCustomerWS(params, (msg: WSMessage) => {
      if (msg.type === 'TOKEN_CALLED') {
        setToken(prev => prev ? { ...prev, status: 'CALLED' } : prev)
      }
      if (msg.type === 'TOKEN_POSITION') {
        setToken(prev => prev
          ? { ...prev, position: msg.payload.position as number, estimatedWaitMinutes: msg.payload.ewt as number }
          : prev)
      }
      if (msg.type === 'TOKEN_ALMOST_READY') {
        setToken(prev => prev ? { ...prev, position: 2 } : prev)
      }
    })

    return disconnect
  }, [tokenId, jwt])

  const handleCancel = async () => {
    if (!tokenId || !window.confirm('Cancel your place in the queue?')) return
    setCancelPending(true)
    await tokens.cancel(tokenId)
    clearToken()
    navigate('/cancelled')
  }

  if (!token) {
    return (
      <div className="p-8 text-center text-gray-400">
        {offline ? 'Offline — showing last known status' : 'Loading...'}
      </div>
    )
  }

  const isCalled = token.status === 'CALLED'

  return (
    <div className="min-h-screen flex flex-col items-center justify-center p-6 bg-gray-50">
      {offline && (
        <div className="mb-4 px-4 py-2 bg-amber-100 text-amber-700 rounded-lg text-sm">
          Offline — showing last known status
        </div>
      )}

      <div className="bg-white rounded-2xl shadow p-8 w-full max-w-sm text-center">
        {isCalled ? (
          <>
            <div className="text-5xl mb-2">🔔</div>
            <h2 className="text-2xl font-bold text-green-600 mb-2">Your turn!</h2>
            <p className="text-gray-600">Please proceed to the service counter.</p>
          </>
        ) : (
          <>
            <p className="text-sm text-gray-500 mb-1">Your token</p>
            <h1 className="text-6xl font-bold text-gray-900 mb-4">{token.tokenNumber}</h1>
            <p className="text-sm text-gray-500 mb-2">Position in queue</p>
            <p className="text-4xl font-semibold text-blue-600 mb-4">{token.position ?? '—'}</p>
            <p className="text-sm text-gray-500 mb-2">Estimated wait</p>
            <EWTCountdown initialMinutes={token.estimatedWaitMinutes ?? 0} />
          </>
        )}

        <div className="mt-6 pt-4 border-t border-gray-100">
          <p className="text-xs text-gray-400">Share this page</p>
          <p className="text-xs text-gray-400 mt-1 break-all">{window.location.href}</p>
        </div>

        {token.status === 'WAITING' && (
          <button
            onClick={handleCancel}
            disabled={cancelPending}
            className="mt-6 text-sm text-red-500 hover:text-red-700"
          >
            Cancel my place
          </button>
        )}
      </div>
    </div>
  )
}

import { useEffect } from 'react'
import { useNavigate } from 'react-router-dom'
import { useTokenStore } from '../stores/useTokenStore'

export function HomePage() {
  const navigate = useNavigate()
  const { token } = useTokenStore()

  useEffect(() => {
    if (token && (token.status === 'WAITING' || token.status === 'CALLED')) {
      navigate(`/token/${token.id}`)
    }
  }, [token, navigate])

  return (
    <div className="min-h-screen flex flex-col items-center justify-center p-6 bg-gray-50">
      <h1 className="text-3xl font-bold text-gray-900 mb-2">Queue Tracker</h1>
      <p className="text-gray-500 mb-8">Join a queue or check your token status</p>
      {token ? (
        <button
          onClick={() => navigate(`/token/${token.id}`)}
          className="px-6 py-3 bg-blue-600 text-white rounded-xl font-semibold"
        >
          View My Token — {token.tokenNumber}
        </button>
      ) : (
        <p className="text-gray-400">No active token. Scan a QR code or visit a service point.</p>
      )}
    </div>
  )
}

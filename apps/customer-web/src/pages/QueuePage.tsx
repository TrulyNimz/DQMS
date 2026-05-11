import { useState } from 'react'
import { useParams, useNavigate } from 'react-router-dom'
import { queues, auth } from '@dqms/api-client'
import { useTokenStore } from '../stores/useTokenStore'

export function QueuePage() {
  const { queueId } = useParams<{ queueId: string }>()
  const navigate = useNavigate()
  const { setToken } = useTokenStore()
  const [phone, setPhone] = useState('')
  const [useOTP, setUseOTP] = useState(false)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')

  const joinAnonymous = async () => {
    if (!queueId) return
    setLoading(true)
    try {
      const token = await queues.join(queueId, 'WEB')
      setToken(token)
      navigate(`/token/${token.id}`)
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : 'Failed to join queue')
    } finally {
      setLoading(false)
    }
  }

  const startOTP = async () => {
    if (!phone) return
    setLoading(true)
    try {
      await auth.sendOTP(phone)
      navigate('/verify', { state: { queueId, phone } })
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : 'Failed to send OTP')
    } finally {
      setLoading(false)
    }
  }

  return (
    <div className="min-h-screen flex flex-col items-center justify-center p-6 bg-gray-50">
      <div className="bg-white rounded-2xl shadow p-8 w-full max-w-sm">
        <h2 className="text-xl font-bold mb-6 text-center">Join Queue</h2>

        {error && <p className="text-red-600 text-sm mb-4">{error}</p>}

        {!useOTP ? (
          <>
            <button
              onClick={joinAnonymous}
              disabled={loading}
              className="w-full py-3 bg-blue-600 text-white rounded-xl font-semibold mb-3 disabled:opacity-50"
            >
              {loading ? 'Joining...' : 'Join Now (Anonymous)'}
            </button>
            <button
              onClick={() => setUseOTP(true)}
              className="w-full py-3 border border-gray-300 rounded-xl text-gray-700"
            >
              Join with Phone (get SMS updates)
            </button>
          </>
        ) : (
          <>
            <input
              type="tel"
              placeholder="+254712345678"
              value={phone}
              onChange={e => setPhone(e.target.value)}
              className="w-full border border-gray-300 rounded-lg px-4 py-2 mb-3 text-sm"
            />
            <button
              onClick={startOTP}
              disabled={loading || !phone}
              className="w-full py-3 bg-blue-600 text-white rounded-xl font-semibold disabled:opacity-50"
            >
              {loading ? 'Sending...' : 'Send OTP'}
            </button>
            <button onClick={() => setUseOTP(false)} className="w-full mt-2 text-sm text-gray-500">
              Back
            </button>
          </>
        )}
      </div>
    </div>
  )
}

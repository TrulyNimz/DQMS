import { useState } from 'react'
import { useNavigate, useLocation } from 'react-router-dom'
import { auth, queues } from '@dqms/api-client'
import { useTokenStore } from '../stores/useTokenStore'
import { useAuthStore } from '../stores/useAuthStore'

export function VerifyPage() {
  const navigate = useNavigate()
  const location = useLocation()
  const { queueId, phone } = location.state as { queueId: string; phone: string }
  const { setToken } = useTokenStore()
  const { setJWT } = useAuthStore()
  const [code, setCode] = useState('')
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(false)

  const verify = async () => {
    setLoading(true)
    try {
      const loginResp = await auth.verifyOTP(phone, code)
      setJWT(loginResp.accessToken)
      localStorage.setItem('accessToken', loginResp.accessToken)
      localStorage.setItem('refreshToken', loginResp.refreshToken)

      const token = await queues.join(queueId, 'WEB')
      setToken(token)
      navigate(`/token/${token.id}`)
    } catch (e: unknown) {
      const msg = e instanceof Error ? e.message : ''
      setError(msg === 'OTP_EXPIRED' ? 'Code expired. Please request a new one.' : 'Invalid code.')
    } finally {
      setLoading(false)
    }
  }

  return (
    <div className="min-h-screen flex flex-col items-center justify-center p-6 bg-gray-50">
      <div className="bg-white rounded-2xl shadow p-8 w-full max-w-sm">
        <h2 className="text-xl font-bold mb-2 text-center">Verify Phone</h2>
        <p className="text-sm text-gray-500 mb-6 text-center">Enter the code sent to {phone}</p>
        {error && <p className="text-red-600 text-sm mb-3">{error}</p>}
        <input
          type="text"
          placeholder="123456"
          maxLength={6}
          value={code}
          onChange={e => setCode(e.target.value)}
          className="w-full border border-gray-300 rounded-lg px-4 py-2 mb-4 text-center text-2xl tracking-widest"
        />
        <button
          onClick={verify}
          disabled={loading || code.length < 4}
          className="w-full py-3 bg-blue-600 text-white rounded-xl font-semibold disabled:opacity-50"
        >
          {loading ? 'Verifying...' : 'Verify & Join'}
        </button>
      </div>
    </div>
  )
}

import { useNavigate } from 'react-router-dom'

export function CancelledPage() {
  const navigate = useNavigate()
  return (
    <div className="min-h-screen flex flex-col items-center justify-center p-6 bg-gray-50">
      <div className="text-5xl mb-4">✓</div>
      <h1 className="text-2xl font-bold text-gray-900 mb-2">Token Cancelled</h1>
      <p className="text-gray-500 mb-8">You've been removed from the queue.</p>
      <button onClick={() => navigate('/')} className="px-6 py-3 bg-blue-600 text-white rounded-xl">
        Done
      </button>
    </div>
  )
}

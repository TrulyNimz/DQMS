import { BrowserRouter, Routes, Route } from 'react-router-dom'
import { HomePage } from './pages/HomePage'
import { QueuePage } from './pages/QueuePage'
import { TrackingPage } from './pages/TrackingPage'
import { VerifyPage } from './pages/VerifyPage'
import { CancelledPage } from './pages/CancelledPage'

export function App() {
  return (
    <BrowserRouter>
      <Routes>
        <Route path="/" element={<HomePage />} />
        <Route path="/queue/:queueId" element={<QueuePage />} />
        <Route path="/token/:tokenId" element={<TrackingPage />} />
        <Route path="/verify" element={<VerifyPage />} />
        <Route path="/cancelled" element={<CancelledPage />} />
      </Routes>
    </BrowserRouter>
  )
}

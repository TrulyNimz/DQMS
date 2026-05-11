import { create } from 'zustand'
import { persist } from 'zustand/middleware'
import type { Token } from '@dqms/api-client'

interface TokenState {
  token: Token | null
  setToken: (t: Token | null) => void
  clearToken: () => void
}

export const useTokenStore = create<TokenState>()(
  persist(
    (set) => ({
      token: null,
      setToken: (token) => set({ token }),
      clearToken: () => set({ token: null }),
    }),
    { name: 'dqms-token' }
  )
)

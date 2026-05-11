import { create } from 'zustand'
import { persist } from 'zustand/middleware'
import type { Token } from '@dqms/api-client'

interface CounterState {
  counterId: string | null
  servingToken: Token | null
  isOpen: boolean
  setCounterId: (id: string) => void
  setServingToken: (token: Token | null) => void
  setOpen: (open: boolean) => void
}

export const useCounterStore = create<CounterState>()(
  persist(
    (set) => ({
      counterId: null,
      servingToken: null,
      isOpen: false,
      setCounterId: (counterId) => set({ counterId }),
      setServingToken: (servingToken) => set({ servingToken }),
      setOpen: (isOpen) => set({ isOpen }),
    }),
    { name: 'dqms-counter' }
  )
)

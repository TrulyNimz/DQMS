import { create } from 'zustand'

interface AuthState {
  phone: string | null
  jwt: string | null
  otpSent: boolean
  setPhone: (phone: string) => void
  setOTPSent: (sent: boolean) => void
  setJWT: (jwt: string) => void
  clear: () => void
}

export const useAuthStore = create<AuthState>((set) => ({
  phone: null,
  jwt: null,
  otpSent: false,
  setPhone: (phone) => set({ phone }),
  setOTPSent: (otpSent) => set({ otpSent }),
  setJWT: (jwt) => { localStorage.setItem('customerToken', jwt); set({ jwt }) },
  clear: () => { localStorage.removeItem('customerToken'); set({ phone: null, jwt: null, otpSent: false }) },
}))

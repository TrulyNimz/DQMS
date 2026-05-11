import { create } from "zustand";
import { persist } from "zustand/middleware";
import type { AuthClaims, TokenPair, User } from "@dqms/shared-types";

interface AuthState {
  isAuthenticated: boolean;
  tokens: TokenPair | null;
  user: User | null;
  claims: AuthClaims | null;
  login: (tokens: TokenPair, user: User, claims: AuthClaims) => void;
  logout: () => void;
  setTokens: (tokens: TokenPair) => void;
}

export const useAuthStore = create<AuthState>()(
  persist(
    (set) => ({
      isAuthenticated: false,
      tokens: null,
      user: null,
      claims: null,

      login: (tokens, user, claims) => {
        // Persist to localStorage for @dqms/api-client
        localStorage.setItem('accessToken', tokens.accessToken)
        localStorage.setItem('refreshToken', tokens.refreshToken)
        if (claims.tenantId) localStorage.setItem('tenantId', claims.tenantId)
        if (claims.branchId) localStorage.setItem('branchId', claims.branchId)
        set({ isAuthenticated: true, tokens, user, claims })
      },

      logout: () =>
        set({ isAuthenticated: false, tokens: null, user: null, claims: null }),

      setTokens: (tokens) => set({ tokens }),
    }),
    {
      name: "dqms-auth",
      partialize: (state) => ({
        isAuthenticated: state.isAuthenticated,
        tokens: state.tokens,
        user: state.user,
        claims: state.claims,
      }),
    }
  )
);

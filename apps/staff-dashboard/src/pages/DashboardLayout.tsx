import { Outlet, NavLink } from "react-router-dom";
import { LayoutDashboard, BarChart2, LogOut } from "lucide-react";
import { useAuthStore } from "../hooks/useAuthStore";
import clsx from "clsx";

export default function DashboardLayout() {
  const { user, logout } = useAuthStore();

  return (
    <div className="flex h-screen bg-gray-50">
      {/* Sidebar */}
      <aside className="w-56 bg-white border-r border-gray-200 flex flex-col">
        <div className="px-4 py-5 border-b border-gray-100">
          <p className="font-semibold text-gray-900 text-sm">DQMS</p>
          <p className="text-xs text-gray-500">{user?.displayName ?? "Staff"}</p>
        </div>

        <nav className="flex-1 p-2 space-y-1">
          <NavLink
            to="/"
            end
            className={({ isActive }) =>
              clsx(
                "flex items-center gap-2 px-3 py-2 rounded-lg text-sm transition-colors",
                isActive
                  ? "bg-blue-50 text-blue-700 font-medium"
                  : "text-gray-600 hover:bg-gray-50"
              )
            }
          >
            <LayoutDashboard size={16} />
            Queue
          </NavLink>

          <NavLink
            to="/analytics"
            className={({ isActive }) =>
              clsx(
                "flex items-center gap-2 px-3 py-2 rounded-lg text-sm transition-colors",
                isActive
                  ? "bg-blue-50 text-blue-700 font-medium"
                  : "text-gray-600 hover:bg-gray-50"
              )
            }
          >
            <BarChart2 size={16} />
            Analytics
          </NavLink>
        </nav>

        <div className="p-2 border-t border-gray-100">
          <button
            onClick={logout}
            className="flex items-center gap-2 px-3 py-2 w-full rounded-lg text-sm text-gray-600 hover:bg-gray-50 transition-colors"
          >
            <LogOut size={16} />
            Sign out
          </button>
        </div>
      </aside>

      {/* Main */}
      <main className="flex-1 overflow-auto">
        <Outlet />
      </main>
    </div>
  );
}

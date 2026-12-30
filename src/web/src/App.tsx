import { createBrowserRouter, Navigate, Outlet, redirect, RouterProvider } from 'react-router'

import DashboardPage from './Dashboard.tsx'
import LoginPage from './Login.tsx'
import SearchPage from './Search.tsx'

async function requireAuth() {
  const token = localStorage.getItem('token') // base64(username:password hash)

  if (!token) throw redirect('/login')

  // const res = await fetch('/api/me', { headers: { Authorization: `Bearer ${token}` } })
  // if (!res.ok) throw redirect('/login')

  return null
}

function Layout() {
  return (
    <div>
      <main>
        <Outlet />
      </main>
    </div>
  )
}

const router = createBrowserRouter([
  {
    path: '/',
    element: <Layout />,
    children: [
      { index: true, element: <Navigate to={'/dashboard'} replace /> },
      { path: 'login', element: <LoginPage /> },
      { path: 'dashboard', loader: requireAuth, element: <DashboardPage /> },
      { path: 'search', loader: requireAuth, element: <SearchPage /> },
    ],
  },
])

function App() {
  return <RouterProvider router={router} />
}

export default App
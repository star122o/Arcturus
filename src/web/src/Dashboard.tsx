import { ArrowDownFromLine, ArrowUpFromLine, ChartColumnStacked, FolderOpen, Magnifier } from '@gravity-ui/icons'
import { ListBox } from '@heroui/react'
import { useLocation, useNavigate } from 'react-router'

type Icon = React.ComponentType<React.SVGProps<SVGSVGElement>>

interface NavItem {
  id: string
  label: string
  icon?: Icon
  count?: number
}

const navItems: NavItem[] = [
  {
    id: 'dashboard',
    label: 'Dashboard',
    icon: ChartColumnStacked,
  },
  {
    id: 'search',
    label: 'Search',
    icon: Magnifier,
  },
  {
    id: 'browse',
    label: 'Browse',
    icon: FolderOpen,
  },
  {
    id: 'upload',
    label: 'Upload',
    icon: ArrowUpFromLine,
  },
  {
    id: 'download',
    label: 'Download',
    icon: ArrowDownFromLine,
  },
]

export function Sidebar() {
  const location = useLocation()
  const navigate = useNavigate()

  const activePage = location.pathname.split('/')[1] || 'dashboard'

  return (
    <aside className={`flex w-60 shrink-0 flex-col border-r border-zinc-800 bg-zinc-900 px-3 py-4`}>
      <nav aria-label={'Main'} className={'flex flex-col gap-4'}>
        <text className={'text-white font-bold text-2xl'}>Arcturus</text>
        <ListBox
          aria-label={'Pages'}
          selectionMode={`single`}
          disallowEmptySelection
          selectedKeys={[activePage]}
          onSelectionChange={(keys) => {
            const [first] = keys
            if (first) navigate(`/${String(first)}`)
          }}
          className={'gap-1 p-0'}
        >
          {navItems.map(({ id, label, icon: Icon }) => (
            <ListBox.Item
              key={id}
              id={id}
              textValue={label}
              className={
                'flex cursor-pointer items-center gap-3 rounded-lg px-3 py-2 text-sm font-medium text-zinc-400 transition-colors hover:bg-zinc-800/60 hover:text-zinc-100 data-[selected=true]:bg-zinc-800 data-[selected=true]:text-white'
              }
            >
              {Icon && <Icon className={'size-4 shrink-0'} />}
              <span>{label}</span>
            </ListBox.Item>
          ))}
        </ListBox>
      </nav>
    </aside>
  )
}

export default function DashboardPage() {
  return (
    <div className={`dark flex bg-zinc-900 p-4 min-h-screen`}>
      <Sidebar />

      <main className={'flex-1 p-8'}>
        <h1 className={'text-white'}>Dashboard</h1>
      </main>
    </div>
  )
}
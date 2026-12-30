import { SearchField } from '@heroui/react'

import { Sidebar } from './Dashboard.tsx'

export default function SearchPage() {
  return (
    <div className={'dark flex bg-zinc-900 p-4 min-h-screen'}>
      <Sidebar />

      <main className={'flex flex-1 justify-center gap-3'}>
        <SearchField name={'search'} className={'w-full max-w-xl'}>
          <SearchField.Group>
            <SearchField.SearchIcon />
            <SearchField.Input className={'w-70'} placeholder={'Search...'} />
            <SearchField.ClearButton />
          </SearchField.Group>
        </SearchField>
      </main>
    </div>
  )
}
import { Button, FieldError, Form, Input, Label, TextField } from '@heroui/react'

export default function LoginPage() {
  const onSubmit = (e: React.SyntheticEvent<HTMLFormElement>) => {
    e.preventDefault()
    const data = Object.fromEntries(new FormData(e.currentTarget))
  }

  return (
    <main className="dark flex min-h-screen items-center justify-center bg-zinc-950 p-4">
      <Form
        className="flex w-full max-w-sm flex-col gap-5 rounded-2xl border border-zinc-800 bg-zinc-900 p-8"
        onSubmit={onSubmit}
      >
        <TextField
          isRequired
          name="username"
          validate={(value) => (/^[a-z0-9]{3,}$/i.test(value) ? null : 'Please use a valid username')}
        >
          <Label>Username</Label>
          <Input variant="secondary" autoComplete="username" />
          <FieldError />
        </TextField>

        <TextField isRequired name="password" type="password">
          <Label>Password</Label>
          <Input variant="secondary" autoComplete="current-password" />
          <FieldError />
        </TextField>

        <Button type="submit" fullWidth className="mt-2">
          Log in
        </Button>
      </Form>
    </main>
  )
}
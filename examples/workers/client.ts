import { createClient } from 'wayux/client'
import type app from './src/index.ts'

const api = createClient<typeof app>(process.env.API_URL ?? 'http://localhost:8787')
const { data, error } = await api['GET /hello/:name']({ params: { name: 'mali' } })

if (error) {
  console.error(error.code)
  process.exitCode = 1
} else {
  console.log(data.message)
}

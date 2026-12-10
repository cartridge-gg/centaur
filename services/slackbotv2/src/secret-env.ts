// Secrets from mounted files, by the rules every service follows.
//
// A secret read from environment variable `X` may instead be given as
// `X_FILE`, the path of a file whose content is the value. A database URL in
// `NAME_URL` takes its password from the file named by `NAME_PASSWORD_FILE`,
// so the URL itself carries none. Plain environment values keep working.
//
// - The file's content is the value, with trailing line breaks removed.
// - `X` and `X_FILE` both set is an error. An empty `X` counts as unset.
// - A file that is missing, unreadable, empty or not text is an error.
// - A password file beside a URL that is unset, cannot take a password or
//   already has one is an error.
// - An error names the variable and the path, never any content.
//
// Variables not listed here can be named at deploy time in
// CENTAUR_SECRET_FILE_VARS, separated by commas or white space.

import { readFileSync } from 'node:fs'

export const EXTRA_VARS = 'CENTAUR_SECRET_FILE_VARS'

export interface DatabaseUrl {
  url: string
  passwordFile: string
}

export interface SecretEnvSpec {
  /** Variables `X` that accept `X_FILE`. */
  secrets: readonly string[]
  /** Database URLs that accept a password file. */
  databaseUrls: readonly DatabaseUrl[]
}

/** What the Slack bot reads from mounted files. */
export const SLACKBOT_FILE_SECRETS: SecretEnvSpec = {
  secrets: [
    'SLACK_BOT_TOKEN',
    'SLACK_SIGNING_SECRET',
    'SLACKBOT_API_KEY',
    'OPENAI_API_KEY',
    'SLACKBOTV2_MESSAGE_OVERRIDES_OPENAI_API_KEY',
    'SLACKBOTV2_PROACTIVITY_OPENAI_API_KEY',
    'PGPASSWORD'
  ],
  databaseUrls: [
    { url: 'SLACKBOTV2_DATABASE_URL', passwordFile: 'SLACKBOTV2_DATABASE_PASSWORD_FILE' },
    { url: 'DATABASE_URL', passwordFile: 'DATABASE_PASSWORD_FILE' },
    { url: 'POSTGRES_URL', passwordFile: 'POSTGRES_PASSWORD_FILE' }
  ]
}

export class SecretEnvError extends Error {
  override name = 'SecretEnvError'
}

type Env = Record<string, string | undefined>

/**
 * The variables to set for `spec`: `X` for each `X_FILE`, and each database
 * URL with its password. Nothing for a variable that has no file.
 */
export function resolveSecretEnv(spec: SecretEnvSpec, env: Env): Record<string, string> {
  const names = new Set<string>()
  const extra = (env[EXTRA_VARS] ?? '').split(/[,\s]+/).filter(name => name !== '')
  for (const name of [...spec.secrets, ...extra]) {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) {
      throw new SecretEnvError(
        `${EXTRA_VARS} lists ${JSON.stringify(name)}, which is not a variable name`
      )
    }
    names.add(name)
  }

  const resolved: Record<string, string> = {}
  for (const name of names) {
    const value = readFileVar(`${name}_FILE`, env)
    if (value === undefined) continue
    if (env[name]) {
      throw new SecretEnvError(`${name} and ${name}_FILE are both set; set only one of them`)
    }
    resolved[name] = value
  }
  for (const { url: urlVar, passwordFile } of spec.databaseUrls) {
    const password = readFileVar(passwordFile, env)
    if (password === undefined) continue
    const url = env[urlVar]
    if (!url) {
      throw new SecretEnvError(`${passwordFile} is set but ${urlVar} is not`)
    }
    resolved[urlVar] = addPassword(url, password, urlVar, passwordFile)
  }
  return resolved
}

/**
 * Resolve `spec` against `env` and write the results back into it. Call it
 * before anything reads the configuration.
 */
export function installSecretEnv(spec: SecretEnvSpec, env: Env = process.env): void {
  Object.assign(env, resolveSecretEnv(spec, env))
}

function addPassword(url: string, password: string, urlVar: string, fileVar: string): string {
  const invalid = () =>
    new SecretEnvError(`${urlVar} is not a URL that can take the password from ${fileVar}`)
  let parsed: URL
  try {
    parsed = new URL(url)
  } catch {
    throw invalid()
  }
  if (parsed.password !== '' || parsed.searchParams.has('password')) {
    throw new SecretEnvError(
      `${urlVar} already contains a password and ${fileVar} is set; remove the password from the URL`
    )
  }
  // Every byte outside the unreserved set is escaped here, `%` included: the
  // URL setter leaves a `%` as it is, and the client would then decode a
  // password such as `a%41` to something else.
  parsed.password = encodeURIComponent(password).replace(
    /[!'()*]/g,
    c => `%${c.charCodeAt(0).toString(16).toUpperCase()}`
  )
  // The setter does nothing on a URL that cannot hold credentials.
  if (parsed.password === '') {
    throw invalid()
  }
  return parsed.href
}

/** The content of the file `fileVar` names, or undefined when it is unset. */
function readFileVar(fileVar: string, env: Env): string | undefined {
  const path = env[fileVar]
  if (path === undefined) return undefined
  if (path === '') {
    throw new SecretEnvError(`${fileVar} is set but empty; it must name a file`)
  }
  let bytes: Uint8Array
  try {
    bytes = readFileSync(path)
  } catch (error) {
    const code = (error as { code?: unknown }).code
    throw new SecretEnvError(
      `${fileVar} names a file that cannot be read (${typeof code === 'string' ? code : 'error'}): ${path}`
    )
  }
  const notText = () =>
    new SecretEnvError(
      `${fileVar} names a file whose content is not text without NUL bytes: ${path}`
    )
  let content: string
  try {
    content = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes)
  } catch {
    throw notText()
  }
  const value = content.replace(/[\r\n]+$/, '')
  if (value === '') {
    throw new SecretEnvError(`${fileVar} names an empty file: ${path}`)
  }
  if (value.includes('\0')) {
    throw notText()
  }
  return value
}

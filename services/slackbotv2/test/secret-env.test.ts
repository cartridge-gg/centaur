import { afterAll, describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import {
  EXTRA_VARS,
  installSecretEnv,
  resolveSecretEnv,
  SLACKBOT_FILE_SECRETS,
  type SecretEnvSpec
} from '../src/secret-env'

const FAKE = 'fake-value-for-tests'
const dir = mkdtempSync(join(tmpdir(), 'secret-env-test-'))
afterAll(() => rmSync(dir, { recursive: true, force: true }))

let files = 0
function file(content: string | Uint8Array): string {
  const path = join(dir, `file-${files++}`)
  writeFileSync(path, content)
  return path
}

const SPEC: SecretEnvSpec = {
  secrets: ['API_KEY', 'PGPASSWORD'],
  databaseUrls: [{ url: 'DATABASE_URL', passwordFile: 'DATABASE_PASSWORD_FILE' }]
}

type TestEnv = Record<string, string | undefined>

function resolve(env: TestEnv): Record<string, string> {
  return resolveSecretEnv(SPEC, env)
}

function failure(env: TestEnv): string {
  try {
    resolve(env)
  } catch (error) {
    return String(error)
  }
  throw new Error('expected a refusal')
}

describe('secrets from mounted files', () => {
  test('a file supplies the value without its trailing line break', () => {
    for (const content of [FAKE, `${FAKE}\n`, `${FAKE}\r\n`, `${FAKE}\n\n`]) {
      expect(resolve({ API_KEY_FILE: file(content) })).toEqual({ API_KEY: FAKE })
    }
  })

  test('only trailing line breaks are removed', () => {
    expect(resolve({ API_KEY_FILE: file(' a\nb \n') })).toEqual({ API_KEY: ' a\nb ' })
  })

  test('a plain value is left alone, and nothing set resolves to nothing', () => {
    expect(resolve({ API_KEY: FAKE })).toEqual({})
    expect(resolve({})).toEqual({})
  })

  test('a value and a file together are refused', () => {
    expect(failure({ API_KEY: 'plain-fake', API_KEY_FILE: file(FAKE) })).toContain(
      'API_KEY and API_KEY_FILE are both set'
    )
  })

  test('an empty plain value counts as unset', () => {
    expect(resolve({ API_KEY: '', API_KEY_FILE: file(FAKE) })).toEqual({ API_KEY: FAKE })
  })

  test('a missing file is refused', () => {
    const message = failure({ API_KEY_FILE: join(dir, 'absent') })
    expect(message).toContain('API_KEY_FILE names a file that cannot be read (ENOENT)')
  })

  test('an unreadable file is refused', () => {
    // A directory cannot be read as a file, whoever runs the test.
    expect(failure({ API_KEY_FILE: dir })).toContain(
      'API_KEY_FILE names a file that cannot be read'
    )
  })

  test('an empty file is refused', () => {
    for (const content of ['', '\n', '\r\n\n']) {
      expect(failure({ API_KEY_FILE: file(content) })).toContain(
        'API_KEY_FILE names an empty file'
      )
    }
  })

  test('an empty file variable is refused', () => {
    expect(failure({ API_KEY_FILE: '' })).toContain('API_KEY_FILE is set but empty')
  })

  test('content that is not text is refused', () => {
    for (const content of [new Uint8Array([0xff, 0xfe]), 'fake\0value']) {
      expect(failure({ API_KEY_FILE: file(content) })).toContain(
        'API_KEY_FILE names a file whose content is not text'
      )
    }
  })

  test('errors name the variable and never the content', () => {
    const cases: [TestEnv, string][] = [
      [{ API_KEY: 'plain-fake-content', API_KEY_FILE: file('file-fake-content') }, 'API_KEY'],
      [
        {
          DATABASE_URL: 'postgres://app:url-fake-content@db.invalid/app',
          DATABASE_PASSWORD_FILE: file('file-fake-content')
        },
        'DATABASE_PASSWORD_FILE'
      ],
      [
        { DATABASE_URL: 'url-fake-content', DATABASE_PASSWORD_FILE: file('file-fake-content') },
        'DATABASE_URL'
      ],
      [{ API_KEY_FILE: file('fake-content\0') }, 'API_KEY_FILE']
    ]
    for (const [env, variable] of cases) {
      const message = failure(env)
      expect(message).toContain(variable)
      expect(message).not.toContain('fake-content')
    }
  })
})

describe('a database password from a mounted file', () => {
  test('a password file completes a database URL', () => {
    expect(
      resolve({
        DATABASE_URL: 'postgres://app@db.invalid:5432/app?sslmode=verify-full',
        DATABASE_PASSWORD_FILE: file('fake-pw\n')
      })
    ).toEqual({
      DATABASE_URL: 'postgres://app:fake-pw@db.invalid:5432/app?sslmode=verify-full'
    })
  })

  test('a password is percent-encoded and decodes to itself', () => {
    const password = "f@ke:p/w?#%&= +é%41!'()*"
    const resolved = resolve({
      DATABASE_URL: 'postgres://app@db.invalid/app',
      DATABASE_PASSWORD_FILE: file(password)
    })
    const url = new URL(resolved.DATABASE_URL!)
    expect(url.username).toBe('app')
    expect(url.hostname).toBe('db.invalid')
    expect(url.pathname).toBe('/app')
    expect(url.password).toMatch(/^[A-Za-z0-9._~%-]+$/)
    expect(decodeURIComponent(url.password)).toBe(password)
  })

  test('a database URL without a password file is left alone', () => {
    expect(resolve({ DATABASE_URL: 'postgres://app:fake-pw@db.invalid/app' })).toEqual({})
  })

  test('a password in the URL and a password file are refused', () => {
    for (const url of [
      'postgres://app:fake-pw@db.invalid/app',
      'postgres://app@db.invalid/app?password=fake-pw'
    ]) {
      expect(failure({ DATABASE_URL: url, DATABASE_PASSWORD_FILE: file('fake-pw') })).toContain(
        'DATABASE_URL already contains a password and DATABASE_PASSWORD_FILE is set'
      )
    }
  })

  test('a password file without its URL is refused', () => {
    for (const env of [{}, { DATABASE_URL: '' }]) {
      expect(failure({ ...env, DATABASE_PASSWORD_FILE: file('fake-pw') })).toContain(
        'DATABASE_PASSWORD_FILE is set but DATABASE_URL is not'
      )
    }
  })

  test('a URL that cannot take a password is refused', () => {
    for (const url of ['host=db.invalid user=app', 'not a url', 'mailto:app']) {
      expect(failure({ DATABASE_URL: url, DATABASE_PASSWORD_FILE: file('fake-pw') })).toContain(
        'DATABASE_URL is not a URL that can take the password from DATABASE_PASSWORD_FILE'
      )
    }
  })

  test('a bad password file is refused like any other file', () => {
    const DATABASE_URL = 'postgres://app@db.invalid/app'
    expect(failure({ DATABASE_URL, DATABASE_PASSWORD_FILE: file('\n') })).toContain(
      'DATABASE_PASSWORD_FILE names an empty file'
    )
    expect(failure({ DATABASE_URL, DATABASE_PASSWORD_FILE: join(dir, 'absent') })).toContain(
      'DATABASE_PASSWORD_FILE names a file that cannot be read'
    )
  })

  test('a URL password file and a general password file work together', () => {
    expect(
      resolve({
        DATABASE_URL: 'postgres://app@db.invalid/app',
        DATABASE_PASSWORD_FILE: file('fake-pw'),
        PGPASSWORD_FILE: file('fake-pw')
      })
    ).toEqual({
      PGPASSWORD: 'fake-pw',
      DATABASE_URL: 'postgres://app:fake-pw@db.invalid/app'
    })
  })
})

describe('variables named at deploy time', () => {
  test('an extra variable accepts a file, an unlisted one does not', () => {
    expect(
      resolve({
        [EXTRA_VARS]: 'HOOK_SECRET, OTHER_TOKEN\nAPI_KEY',
        HOOK_SECRET_FILE: file(FAKE),
        UNLISTED_FILE: file(FAKE)
      })
    ).toEqual({ HOOK_SECRET: FAKE })
  })

  test('an extra variable follows the same rules', () => {
    expect(
      failure({
        [EXTRA_VARS]: 'HOOK_SECRET',
        HOOK_SECRET: 'plain-fake',
        HOOK_SECRET_FILE: file(FAKE)
      })
    ).toContain('HOOK_SECRET and HOOK_SECRET_FILE are both set')
  })

  test('an extra name that is not a variable name is refused', () => {
    for (const name of ['1ST', 'A=B', 'A-B']) {
      expect(failure({ [EXTRA_VARS]: name })).toContain('is not a variable name')
    }
  })
})

describe('the Slack bot', () => {
  test('reads every secret and its database password from files', () => {
    const env: TestEnv = {
      SLACK_BOT_TOKEN_FILE: file('fake-bot-token\n'),
      SLACK_SIGNING_SECRET_FILE: file('fake-signing-secret\n'),
      SLACKBOT_API_KEY_FILE: file('fake-api-key\n'),
      OPENAI_API_KEY_FILE: file('fake-model-key\n'),
      SLACKBOTV2_DATABASE_URL: 'postgres://bot@db.invalid:5432/app',
      SLACKBOTV2_DATABASE_PASSWORD_FILE: file('fake-pw\n'),
      PORT: '3001'
    }
    installSecretEnv(SLACKBOT_FILE_SECRETS, env)
    expect(env.SLACK_BOT_TOKEN).toBe('fake-bot-token')
    expect(env.SLACK_SIGNING_SECRET).toBe('fake-signing-secret')
    expect(env.SLACKBOT_API_KEY).toBe('fake-api-key')
    expect(env.OPENAI_API_KEY).toBe('fake-model-key')
    expect(env.SLACKBOTV2_DATABASE_URL).toBe('postgres://bot:fake-pw@db.invalid:5432/app')
    expect(env.PORT).toBe('3001')
  })

  test('plain environment values keep working', () => {
    const env: TestEnv = {
      SLACK_BOT_TOKEN: 'fake-bot-token',
      SLACKBOTV2_DATABASE_URL: 'postgres://bot:fake-pw@db.invalid:5432/app'
    }
    const before = { ...env }
    installSecretEnv(SLACKBOT_FILE_SECRETS, env)
    expect(env).toEqual(before)
  })
})

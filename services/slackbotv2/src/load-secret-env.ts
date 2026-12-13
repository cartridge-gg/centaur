// Imported for its effect, first, by the server entry point: the secrets
// given as mounted files are in the environment before any other module
// reads its configuration.
import { installSecretEnv, SLACKBOT_FILE_SECRETS } from './secret-env'

installSecretEnv(SLACKBOT_FILE_SECRETS)

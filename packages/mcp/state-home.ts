import { homedir } from 'node:os'
import { join } from 'node:path'
import { Config, Option } from 'effect'

/**
 * The XDG state-home base, read from the ambient ConfigProvider at the boot
 * edge. `XDG_STATE_HOME` is the base; an unset or empty value falls back to
 * `<home>/.local/state`.
 */
const stateBaseConfig: Config.Config<string> = Config.option(Config.String('XDG_STATE_HOME')).pipe(
  Config.map((base) =>
    base.pipe(
      Option.filter((value) => value.length > 0),
      Option.getOrElse(() => join(homedir(), '.local', 'state')),
    ),
  ),
)

/** `<state-home>/commy/<name>`, the plugin's own directory for one kind of state. */
export const commyStateDirConfig = (name: string): Config.Config<string> =>
  stateBaseConfig.pipe(Config.map((base) => join(base, 'commy', name)))

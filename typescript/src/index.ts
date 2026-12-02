/**
 * kosa8 Cloud microVM sandboxes for Strands Agents.
 *
 * `Kosa8Sandbox` implements the Strands `Sandbox` interface on kosa8 Cloud: pass it to
 * `new Agent({ sandbox })` and the agent's `sandbox_shell` and `sandbox_file_editor` tools run in a
 * sealed kosa8 microVM instead of on your machine.
 */

export { Kosa8Sandbox, PLAIN_FILE_LIMIT, type Kosa8SandboxOptions, type OnClose } from './sandbox.js'
export const VERSION = '0.1.0'

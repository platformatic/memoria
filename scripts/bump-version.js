import { execFileSync } from 'node:child_process'
import { readFile, writeFile } from 'node:fs/promises'
import { inc, valid } from 'semver'

const manifestPaths = [
  'package.json',
  'packages/memoria/package.json',
  'packages/memoria-providers-valkey/package.json'
]
const manifests = []
for (const path of manifestPaths) {
  manifests.push(JSON.parse(await readFile(path, 'utf8')))
}

const [, , input, actor = process.env.GITHUB_ACTOR] = process.argv
const currentVersion = manifests[0].version
const version = ['patch', 'minor', 'major'].includes(input) ? inc(currentVersion, input) : valid(input)
if (!version) {
  throw new Error('Supply a valid release version or one of patch, minor, or major.')
}

for (const [index, path] of manifestPaths.entries()) {
  const manifest = manifests[index]
  manifest.version = version
  await writeFile(path, `${JSON.stringify(manifest, null, 2)}\n`)
}

// Refresh the lockfile and verify the packages before recording the version change.
execFileSync('pnpm', ['install', '--lockfile-only', '--no-frozen-lockfile'], { stdio: 'inherit' })
execFileSync('pnpm', ['run', 'build'], { stdio: 'inherit' })
execFileSync('pnpm', ['-r', 'run', '--if-present', 'prepublishOnly'], { stdio: 'inherit' })

const users = new Map([
  ['mcollina', ['Matteo Collina', 'hello@matteocollina.com']],
  ['shogunpanda', ['Paolo Insogna', 'paolo@cowtech.it']]
])
const [name, email] = users.get(actor?.toLowerCase()) ?? [
  'github-actions[bot]',
  '41898282+github-actions[bot]@users.noreply.github.com'
]

// Scope the release commit to the manifests and lockfile, even if other changes are staged.
const identity = ['-c', `user.name=${name}`, '-c', `user.email=${email}`]
const files = [...manifestPaths, 'pnpm-lock.yaml']
const args = ['commit', '--only', '--signoff', '-m', `chore: Bumped v${version}.`, '--', ...files]
execFileSync('git', [...identity, ...args], { stdio: 'inherit' })

// Copyright ScyllaDB, Inc. SPDX-License-Identifier: Apache-2.0
const assert = require('node:assert/strict');
const {readFileSync, mkdtempSync, writeFileSync, chmodSync, rmSync} = require('node:fs');
const {tmpdir} = require('node:os');
const {spawnSync} = require('node:child_process');
const {join, resolve} = require('node:path');
const {test} = require('node:test');
const yaml = require('js-yaml');
const root = resolve(__dirname, '../..');
const load = path => yaml.load(readFileSync(join(root, path), 'utf8'));
const production = load('.github/workflows/release.yml');
const validation = load('.github/workflows/release-pr.yml');
const dry = load('.github/workflows/release-dry-run.yml');
const validate = load('.github/actions/release-validate/action.yml');
const prepare = load('.github/actions/release-prepare/action.yml');

test('production publishes merged release PRs and never runs pull request code', () => {
  assert.deepEqual(Object.keys(production.on).sort(), ['push', 'workflow_dispatch']);
  assert.deepEqual(production.on.push, {branches: ['main'],
    paths: ['alternator/_version.py', 'native/pyproject.toml']});
  assert.deepEqual(Object.keys(production.on.workflow_dispatch.inputs), ['pr']);
  assert.equal(production.on.workflow_dispatch.inputs.pr.required, true);
  assert.equal(production.concurrency, undefined);
  const {handoff, release} = production.jobs;
  assert.deepEqual(Object.keys(production.jobs), ['handoff', 'release']);
  assert.equal(handoff.environment, undefined);
  assert.deepEqual(handoff.permissions, {actions: 'read', contents: 'read', 'pull-requests': 'read'});
  assert.ok(!JSON.stringify(handoff).includes('secrets.'));
  assert.ok(handoff.if.includes("github.ref == 'refs/heads/main'"));
  assert.equal(release.needs, 'handoff');
  assert.equal(release.if, "needs.handoff.outputs.release == 'true'");
  assert.equal(release.environment, 'release');
  assert.equal(release['timeout-minutes'], 30);
  assert.deepEqual(release.concurrency, {group: 'repository-release', 'cancel-in-progress': false});
  assert.equal(release.permissions['id-token'], 'write');
  assert.equal(release.env.RELEASE_VERSION, '${{ needs.handoff.outputs.version }}');
  assert.equal(release.env.RELEASE_BASE_COMMIT, '${{ needs.handoff.outputs.base }}');
  const names = release.steps.map(step => step.name);
  const order = ['Reverify the merged PR and its validation', 'Start from the parent of the merged commit',
    'Recheck blockers after approval', 'Prepare signed release',
    'Require the prepared tag to match the merged PR', 'Publish to PyPI'].map(name => names.indexOf(name));
  assert.ok(!order.includes(-1));
  assert.deepEqual(order, [...order].sort((a, b) => a - b));
  // Nothing in the release path may write to main.
  assert.ok(!JSON.stringify(production).includes('HEAD:refs/heads'));
});

test('release PR validation runs every release check without credentials', () => {
  assert.deepEqual(Object.keys(validation.on), ['pull_request']);
  const {candidate, checks, validation: gate} = validation.jobs;
  assert.equal(candidate.steps[0].with.ref, '${{ github.event.pull_request.base.sha }}');
  assert.equal(checks.steps[0].with.ref, '${{ needs.candidate.outputs.target }}');
  assert.equal(checks.env.RELEASE_BASE_COMMIT, '${{ needs.candidate.outputs.target }}');
  assert.equal(checks.env.RELEASE_PRODUCTION_FLAG, '--production');
  assert.ok(checks.steps.some(step => step.uses === './.github/actions/release-validate'));
  assert.equal(gate.name, 'Release PR validation');
  assert.deepEqual(gate.needs, ['candidate', 'checks']);
  for (const forbidden of ['secrets.', 'id-token', 'environment', '"write"', 'continue-on-error', 'skip-tests']) {
    assert.ok(!JSON.stringify(validation).includes(forbidden), forbidden);
  }
  const helper = validate.runs.steps.find(step => step.name === 'Test release automation');
  assert.ok(helper.run.includes('make test-release-signing'));
  assert.ok(helper.run.includes('node --test'));
  assert.ok(validate.runs.steps.every(step => step.if === undefined));
});

test('dry run keeps the optional version input', () => {
  assert.deepEqual(dry.on.workflow_dispatch.inputs, {'release-version': {
    description: 'Version to preview, e.g. v1.1.0; leave empty for the next patch',
    required: false, type: 'string', default: ''}});
  assert.deepEqual(dry.concurrency, {group: 'repository-release', 'cancel-in-progress': false});
  assert.ok(dry.jobs.preview.if.includes("github.ref == 'refs/heads/main'"));
  assert.equal(dry.jobs.preview['timeout-minutes'], 30);
});

test('preparation requires the recorded source on main and rejects reruns', () => {
  const gate = prepare.runs.steps[0];
  assert.equal(gate.name, 'Verify release source after approval');
  const dir = mkdtempSync(join(tmpdir(), 'release-source-'));
  try {
    writeFileSync(join(dir, 'git'), '#!/bin/sh\n[ "$1" = rev-parse ] && printf "base\\n"\n');
    chmodSync(join(dir, 'git'), 0o755);
    const good = {GITHUB_REF: 'refs/heads/main', GITHUB_SHA: 'merged', GITHUB_RUN_ATTEMPT: '1',
      RELEASE_BASE_COMMIT: 'base'};
    for (const change of [{}, {RELEASE_BASE_COMMIT: 'other'}, {GITHUB_REF: 'refs/heads/other'},
      {GITHUB_RUN_ATTEMPT: '2'}]) {
      const result = spawnSync('bash', ['-e', '-o', 'pipefail', '-c', gate.run], {
        cwd: root, encoding: 'utf8', env: {...process.env, PATH: `${dir}:${process.env.PATH}`, ...good, ...change}});
      assert.equal(result.status === 0, Object.keys(change).length === 0, result.stderr);
    }
  } finally { rmSync(dir, {recursive: true}); }
  const steps = production.jobs.release.steps;
  const upload = steps.findIndex(step => step.id === 'registry');
  assert.match(steps[upload - 1].run, /pipeline.py checkpoint/);
});

test('release write credentials are confined to publication and blocker steps', () => {
  const release = production.jobs.release;
  assert.equal(release.env.GH_TOKEN, undefined);
  assert.equal(release.steps[0].with['persist-credentials'], false);
  const secretSteps = release.steps.filter(step => step.env?.GH_TOKEN);
  assert.deepEqual(secretSteps.map(step => step.name), ['Reverify the merged PR and its validation',
    'Recheck blockers after approval',
    'Final checks before registry upload', 'Push signed release tag',
    'Publish immutable GitHub release']);
  assert.equal(prepare.runs.steps.find(step => step.name === 'Verify history and build distributions').env, undefined);
});

test('publication preserves ordering, credentials scope and recovery retention', () => {
  const steps = production.jobs.release.steps;
  const index = name => steps.findIndex(step => step.name === name);
  const names = ['Prepare signed release', 'Save verified recovery artifacts before publication',
    'Final checks before registry upload', 'Publish to PyPI',
    'Push signed release tag', 'Publish immutable GitHub release'];
  for (let i = 1; i < names.length; i++) assert.ok(index(names[i - 1]) < index(names[i]));
  for (const step of steps.slice(index(names[0]), index(names.at(-1)) + 1)) {
    assert.equal(step.if, undefined);
    assert.equal(step['continue-on-error'], undefined);
  }
  assert.equal(steps[index('Publish to PyPI')].with['packages-dir'], 'packages/');
  for (const step of prepare.runs.steps) {
    if (step.name.includes('build')) {
      assert.equal(step.env, undefined);
      assert.ok(!step.run.includes('inputs.passphrase'));
    }
  }
  for (const workflow of [production, validation, dry]) {
    for (const [job, config] of Object.entries(workflow.jobs)) {
      for (const step of config.steps.filter(step => step.uses?.startsWith('actions/upload-artifact'))) {
        assert.equal(step.with['retention-days'], step.with.name.includes('logs') || step.with.name === 'release-preview' ? 7 : 30);
        assert.equal(step.with.overwrite, undefined);
      }
    }
  }
});

test('production checks blockers around approval; dry run has no remote writes or blockers', () => {
  for (const [job, expected] of [[validation.jobs.checks, ['Check blockers before validation', 'Recheck blockers after validation']],
    [production.jobs.release, ['Recheck blockers after approval']]]) {
    for (const name of expected) assert.equal(job.steps.find(s => s.name === name).run,
      'python3 scripts/release/capture.py command python3 scripts/release/pipeline.py blockers');
  }
  const preview = dry.jobs.preview;
  assert.equal(preview.environment, undefined);
  assert.equal(preview.permissions, undefined);
  assert.equal(dry.permissions.contents, 'read');
  assert.equal(preview.steps[0].with['persist-credentials'], false);
  for (const forbidden of ['secrets.', 'id-token', 'release-prepare', 'pypi-publish', 'pipeline.py push',
    'pipeline.py github', 'pipeline.py blockers', '--production', 'skip-tests']) {
    assert.ok(!JSON.stringify(dry).includes(forbidden), forbidden);
  }
  assert.ok(preview.steps.some(step => step.run?.includes('pipeline.py preview')));
  assert.ok(preview.steps.some(step => step.with?.path === 'dist/'));

});

test('Jira caller filters only exact logical omission-marker add/remove events', () => {
  const jira = yaml.load(readFileSync(join(root, '.github/workflows/call_jira_sync.yml'), 'utf8'));
  const job = jira.jobs['jira-sync'];
  assert.equal(job.if.replace(/\s+/g, ' ').trim(),
    "${{ !((github.event.action == 'labeled' || github.event.action == 'unlabeled') && github.event.label.name == 'omit-from-release-notes') }}");
  // GitHub expression == is case-insensitive. Normalize strings only in this
  // surrogate so mixed-case logical names have the runtime's equality semantics.
  const expression = job.if.replace(/^\$\{\{\s*|\s*\}\}$/g, '');
  const evaluate = new Function('github', `return ${expression}`);
  for (const action of jira.on.pull_request_target.types) {
    for (const name of ['omit-from-release-notes', 'OMIT-FROM-RELEASE-NOTES',
      'omit-from-release-notes-extra', 'prefix-omit-from-release-notes', 'bug', '']) {
      const skip = ['labeled', 'unlabeled'].includes(action) && name.toLowerCase() === 'omit-from-release-notes';
      assert.equal(evaluate({event: {action, label: {name: name.toLowerCase()}}}), !skip);
    }
  }
  assert.match(job.uses, /^scylladb\/github-automation\/\.github\/workflows\/main_pr_events_jira_sync\.yml@[0-9a-f]{40}$/);
  assert.equal(job.with.caller_action, '${{ github.event.action }}');
  assert.equal(job.secrets.caller_jira_auth, '${{ secrets.USER_AND_KEY_FOR_JIRA_AUTOMATION }}');
});

test('release-note configuration excludes only the omission marker', () => {
  const config = yaml.load(readFileSync(join(root, '.github/release.yml'), 'utf8'));
  assert.deepEqual(config.changelog.exclude, {labels: ['omit-from-release-notes']});
  assert.ok(config.changelog.categories.some(category => category.labels.includes('*')));
});

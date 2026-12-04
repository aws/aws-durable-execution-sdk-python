# Python LMI lifecycle conformance

This suite adapts the Python SDK to the seven shared lifecycle requirements in
the [conformance repository](https://github.com/aws/aws-durable-execution-conformance-tests).
The exact dependency is pinned in `shared_contract.py` and the workflow. Each
shared requirement declares one scalar `scenario`; the shared driver reads the
shared matrix directly rather than a second Python requirement catalog.
`binding.json` is the data-only `FixtureBinding` that maps each catalog scenario
and role onto a Python fixture entry point.

| Requirement | Scenario | Target | Invocation roles |
| --- | --- | --- | --- |
| `lmi-lifecycle-1` | `native-overlap` | c2 | victim, peer |
| `lmi-lifecycle-2` | `normal-return` | c1 | victim |
| `lmi-lifecycle-3` | `deadline-during-step` | c1 | victim |
| `lmi-lifecycle-4` | `peer-recovery` | c2 | victim, peer, recovery |
| `lmi-lifecycle-5` | `suspension-retry` | c1 | victim, resume |
| `lmi-lifecycle-6` | `warm-reuse` | c1 | victim, warm |
| `lmi-lifecycle-7` | `normal-failure` | c1 | victim |

The shared package owns assertions, AWS transport, persistent deployment, scenario
choreography, source normalization, strict reports, scheduling and retirement.
This repository owns the real Python SDK handlers, observation hooks, ZIP build,
the fixture binding and the runtime definition. The workflow definition also lives in the shared
repository; `.github/workflows/lmi-e2e-tests.yml` calls its pinned
`lmi-lifecycle.yml`, using `.github/scripts/lmi-ci.sh` for Python stage commands.
OTel/exporter tests and the previous Python-specific matrix are deferred.
There is no local conformance profile or validator that replaces a shared rule.

## Local validation

Install Hatch and Python 3.14. Clone the shared repository into `.conformance`
and check out the exact `CONFORMANCE_REVISION` from `shared_contract.py`:

```bash
git clone https://github.com/aws/aws-durable-execution-conformance-tests.git .conformance
git -C .conformance checkout --detach db296f5bc6b8b7d5b05071b3a34f453897fdb96d
hatch run lmi:shared-setup
hatch run lmi:lint
hatch run lmi:shared-tests
hatch run lmi:build
```

`shared-setup` verifies the commit and rejects edited shared package sources.
It installs only the shared core runner. The LMI environment contains the checked
out core SDK and testing library; the Lambda bundle contains the core SDK and
its dependencies plus fixture/observation modules. It does not include the OTel
SDK, an OTel plugin, local catalogs, validators or the shared runner itself.

Python unit tests cover pinned workflow delegation, the Python artifact/manifest
identity, the fixture binding, fixture observations and bootstrap. The local e2e
tests drive internal shared APIs (the scenario driver, evidence builder and
validator) at the pinned revision, so a repin can require updating them. Shared driver regression tests now
live in the conformance repository and cover case ownership, cancellation, source
normalization, driver ordering and cleanup.

A local plan preview defaults to `lmi_tests/artifacts/preview` and requires a
new output directory. Run and cleanup use `lmi_tests/artifacts/shared` by default.

Local e2e tests use the actual public
SDK and its in-process test service, replacing only AWS transport and evidence
storage. They verify checkpoint/replay and preserve genuine admission failures.
These controls do not establish real LMI placement or deployed acceptance.

## Cloud execution

Use a dedicated test account with the configured LMI capacity provider and Lambda
execution role. The workflow validates the account before deployment. The
persistent functions use Python 3.14, arm64, 2048 MiB and native concurrency 1 and
2, with one environment each. SDK artifact and configuration digests are retained
in every manifest and checked before invoking either target.

Run cloud tests through the workflow's `workflow_dispatch` action or a trusted
same-repository PR. Its fixed `lmi-e2e-shared-capacity-provider` concurrency group
serializes cloud jobs across PRs and refs from deployment through final cleanup,
with `cancel-in-progress: false`. Direct CLI runs are not serialized with CI, but
the shared retirement fences described below still reject a fenced target.

`shared plan` writes the seven-case manifest without invoking functions. `shared
run` writes under `lmi_tests/artifacts/shared/standard/`: the manifest, coverage,
JSON/JUnit reports, launch journal and retained case evidence. Each invocation
uses a case-owned control/evidence prefix derived from `runId` and `caseId`.
The case hash uses only `caseId` within the run prefix. Plans, payloads and evidence
have no additional cohort identifier. Generate new run artifacts with this pinned
revision; inspect or clean up older artifacts with their original conformance revision. A service resume is journaled under
the same durable execution; it is not another driver Invoke.

Trusted same-repository pull requests and manual workflow runs exercise the cloud
suite. Fork and Dependabot pull requests run only the unprivileged local harness.
The shared driver also holds a persistent S3 retirement fence on each target
while it deploys and while it runs that target's cases. A retirement it cannot
prove leaves the fence in place, and later deployments and runs reject the fenced
target until it is reconciled. The test role therefore needs `s3:GetObject`,
`s3:PutObject` and `s3:DeleteObject` on the deployment bucket's `quarantine/*`
prefix and `s3:ListBucket` on the bucket. The shared repository's `REUSE.md`
describes the fence objects and their manual recovery.

## Actual observations and failure handling

`fixture.py` uses public durable APIs for the scenarios. Its instrumentation
observer captures actual operation IDs, parents, stored outcomes and user-task
lifetimes. The service-client wrapper forwards every SDK request and response;
it never supplies synthetic checkpoints or changes SDK cancellation flags.
The instrumentation observer is a measurement tool, not a plugin conformance test.

For normal return/failure, the fixture records the actual durable wrapper boundary
and probes the original context after that boundary. The operation probe uses
`DurableContext.step`; the checkpoint probe calls the SDK's
`context.state.create_checkpoint(is_sync=False)` admission path without issuing a
raw Lambda request. SDK closure/revocation errors are recorded as rejection only when no user code
or new SDK request ran. Probes run after both wrapper return and wrapper raise. An accepted checkpoint, another error, or a still-pending operation
remains visible. Probe tasks are tracked separately; a timeout cannot make them
quiescent. Current SDK gaps are failures, not expected passes or exclusions.

The deadline fixture holds real I/O across the runtime deadline and cooperatively
exits after it. A runtime clock alone never supplies a `platform_timeout` event:
that event requires the original request's service `InvocationCompleted` history.
The recovery victim first waits in a checkpointed preparation step. The driver
starts the peer halfway through the victim's native timeout, verifies the original
cohort and the peer's remaining recovery window, then releases preparation to
admit the fault. Preparation checkpoints the original native request ID, so
service retries keep the same durable sequence without reinjecting the victim's
fault or admission probes. Recovery overlap excludes expired original requests
and their retries. The original peer remains held until recovery completes. A still-running
durable execution is collected as such; terminal-state waiting and stops belong
to retirement after assertions. Releasing a victim fault cannot establish the
preceding cleanup or recovery assertion.

The warm fixture creates invocation-owned late work inside a step. A later
invocation must find it in the same process; it observes the old callback using
the original request identity. Failure to reuse that process is a placement or
collection failure, not permission to select a replacement victim.

The wrapper durably publishes `WRAPPER_ENTER` before the durable wrapper runs
(only SDK input parsing precedes it), because the shared driver can settle a
request without any ledger row as one the service rejected before dispatch. If
that write fails, or the execution input is not on the initial page, the
invocation fails without running the SDK. Its evidence is
then incomplete, and its target stays fenced until it is reconciled. That the
service puts the input on the initial page for this fixture's small histories is
unverified: the SDK allows an empty initial page under payload limits.

`binding.json` names the failure error type, the process identity field, the
callback suspension and payload encoding, and the expected replay effects. The
shared source-evidence normalizer derives Python's expected outcomes from it.
Service payload wrappers are decoded consistently with checkpoint snapshots;
truncated results are rejected. Replay compares a real resume's initial
checkpoints to the final service history and counts actual user-function entries.
Missing observations are never filled from expected answers.
Each native request writes a final protocol 2 seal after its wrapper and
registered work finish and all captured observations reach S3. A warm owner
can seal after its wrapper returns, while its callback finishes in the reused
process. Lost records, live probes, and a publisher killed at the native
deadline leave the request unsealed. If work still publishes after a seal,
its later sequence invalidates the seal when the driver reads it.

The fixture stops pre-seal publication once retry and read-back work reaches
five cumulative seconds, after the in-flight write and its read-back finish.
Successful first-attempt uploads do not use that budget. Slow successful
uploads can still consume the 60-second native invocation window. Exhausting
the retry budget leaves collection incomplete without replacing the SDK result.
Late writes after a seal still run so they can invalidate it. The pinned
revision enforces terminal seals and counts replay effects per logical map input,
as the binding's `replayEffects` declare.

The shared behavior schema asks for one scenario-owned `task_exit`. Other user
and probe tasks remain in the same evidence as `observed_task_start/exit`, with
their original `sourceKind`. The independent retirement snapshot restores all
original task kinds, so a pending task cannot disappear from the audit.
Coordination barriers retain their complete `controlRecords` journal separately
from injected victim `faultsCreated`; releasing a healthy peer is not victim
fault recovery.

Run `hatch run lmi:shared-cleanup` for manual cleanup of the case manifests.
Cleanup finds a custom case output directory through the `case-output.json`
pointer that `shared run` writes. When recovering an interrupted deployment, set
`LMI_SHARED_RUN_ID` to the run ID recorded in
`lmi_tests/artifacts/deployment-update.json`. Keep the journal in its original
artifact directory until reconciliation completes.
Cleanup releases only the current run's controls and requests stops only for its
identified executions. It validates run, case and function identity before those
requests. It records `NO_CASES`, `CLEANUP_REQUESTED` or `FAILED` in `cleanup.json`;
completed cleanup requests do not claim that every task retired. Assertion and
retirement failures remain in the shared reports. An unretired target keeps its
retirement fence, which blocks later runs until it is reconciled.

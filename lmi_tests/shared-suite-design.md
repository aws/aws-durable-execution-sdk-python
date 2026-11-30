# Shared lifecycle suite ownership

The Python suite consumes the seven standard lifecycle requirements pinned by
`shared_contract.py`. Each YAML file in the shared repository has one `scenario`.
Normal return is requirement 2; normal failure is requirement 7. There is no
Python-owned replacement catalog, OTel profile or exporter matrix in this PR.

The shared repository owns requirement descriptions, roles, minimum native
concurrency, scheduling, behavior validators, AWS transport, deployment, scenario
driving, evidence normalization and strict result aggregation. It also owns the
reusable `lmi-lifecycle.yml` workflow, called at the same pinned SHA as the shared
package. The SDK repository keeps `.github/scripts/lmi-ci.sh` for Python toolchain
and stage commands. Its data-only `binding.json` maps each scenario and role to a
real public API fixture, and the fixture retains source observations. The shared
driver derives expected outcomes, worker identity and replay effects from that
binding; Python supplies no driver, adapter or evidence code. `make_manifest` reads
the shared matrix, uses c1 for single-worker cases and c2 for overlap/recovery, and
preserves every required role.

The same shared runner handles admission, original launch identity, immutable case
observations and independent retirement auditing. The shared runner never replaces
a failed original with a retry, translates a runtime deadline into invented service
evidence, or clears a resource merely because cleanup was attempted.

The deployed instrumentation uses the public SDK observation hooks plus a
transparent service-client wrapper. It records operations and user-code entries; it
does not change production SDK behavior. Admission probes expose actual SDK
rejections, acceptance and pending work. Local harness tests validate that these
outcomes reach the shared validator accurately; they do not claim real-LMI
acceptance or fix the underlying SDK lifecycle behavior.

The core-only Lambda bundle excludes driver code and conformance packages. CI
retains the dedicated test-account boundary, trusted-PR condition, exact dependency
pin and run-scoped cleanup. GitHub Actions serializes cloud jobs: the fixed cloud-job
group covers deployment, assertions and cleanup, with `cancel-in-progress: false`.
Python adds no lock of its own. The shared driver holds a persistent S3 retirement
fence on each target, which an unproven retirement leaves in place for later runs
to reject.

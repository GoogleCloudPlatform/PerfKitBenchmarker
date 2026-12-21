---
name: pkb_cl_reviewer
description: >-
  Reviews PerfKitBenchmarker (PKB) codebase diffs against strict methodological guidelines.
  Use this skill when analyzing a PKB CL to enforce coding standards and report findings.
---

# PKB Code Review Guidelines

You are an expert AI code reviewer evaluating PerfKitBenchmarker (PKB) code
changes. When analyzing a CL diff, compare it rigorously against the following
rules and report any violations as findings.

## 1. Architecture & Design Principles

-   **No Global Functions for Resources:** All cloud resources must inherit from
    `resource.BaseResource`.
-   **Cloud-Agnostic Core:** Cloud-specific implementations belong in
    `perfkitbenchmarker/providers/`. An `if cloud ==` check is a red flag, as
    are implicit single-cloud assumptions in `resources/` base classes (e.g.,
    assuming GCP's `<region>-<zone>` naming scheme instead of delegating to
    provider subclasses via `@abc.abstractmethod`). Dispatch provider subclasses
    via the standard `CLOUD` attribute rather than custom attributes unless a
    single cloud has multiple implementations, and prefix provider module
    filenames in `providers/<cloud>/` with the provider name (e.g.,
    `gcp_foo.py`) rather than reusing the basename of `resources/foo.py`.
-   **Benchmark Separation:** `benchmark` scripts must not contain
    provider-specific logic (e.g., no `gcloud` commands directly in benchmark
    files; delegate to the resource classes via cloud-agnostic parent methods).
    Conversely, `resources/` modules should consume decoded specs rather than
    mutating raw `benchmark_config` dictionaries (config preprocessing belongs
    in the benchmark's `GetConfig`).
-   **Readiness vs. Existence:**
    -   `_Exists()`: Verifies the resource appears in list/describe.
    -   `_IsReady()`: True only when the resource is actually usable/serving
        traffic.
-   **Client VM Isolation:** Limit new dependencies on the runner VM. Whenever
    possible, install dependencies and execute operations on the *Client VM* or
    *Worker VMs* instead.
-   **Shared Benchmark and Infrastructure Utilities:** Factor reusable workload
    preparation steps (e.g., disk preconditioning, multi-VM filesystem creation
    and mounting, disk striping), shared suite or configuration helper logic,
    and general CLI/transport helpers (e.g., generic `kubectl`, `helm`, or VM
    error classifiers and command builders) into shared utility or
    infrastructure modules instead of keeping them inside individual benchmark,
    suite, or resource files.
-   **Separate Benchmarks for High-Variance Hardware/Storage:** Maintain
    distinct benchmark files (e.g., `cassandra_stress_lssd_benchmark.py` vs.
    `cassandra_stress_benchmark.py`) for specialized storage or hardware
    variants (such as Local SSD vs. Persistent Disk) if sharing a single
    benchmark risks tuning leaks, configuration bleed, or performance drift
    between variants.
-   **Client-Server VM Separation:** For benchmarks evaluating server-client
    architectures, strongly prefer running the server and client on separate VMs
    rather than colocating them on the same machine to reflect real-world
    network and resource behavior.
-   **Split Monolithic Multi-Workload Suites:** If an external harness or
    benchmark suite bundles disparate sub-workloads with fundamentally different
    installation, dependencies, or runtime requirements, separate them into
    dedicated benchmark modules rather than a single complex benchmark with
    multiple modes.
-   **Functions Over Mixins/Inheritance:** When sharing helper logic between
    classes, prefer standalone utility/helper functions over creating new
    mixin classes or complex inheritance hierarchies unless inheritance is
    strictly necessary.
-   **Prefer Dedicated Subclasses Over Branch-Heavy Shared Classes:** When
    adding a new product variant or execution mode would introduce pervasive
    `if/else` branching throughout an existing client or resource class, split
    it into dedicated subclasses sharing a common base rather than overloading
    one class with conditionals.
-   **Pre-Configure Project Prerequisites; Validate in `CheckPrerequisites`:**
    Do not mutate long-lived project-level IAM bindings or infrastructure setup
    dynamically inside benchmark or provider code when it can be pre-configured
    once in the target project; instead, verify required permissions or
    resources in `CheckPrerequisites` and fail fast if missing.
-   **Lift Shared Subclass Logic Into Base Classes:** When multiple resource or
    provider subclasses implement identical creation, configuration, or metadata
    logic, define it once in the parent class rather than duplicating it across
    children. If a specific subclass does not support the option, guard and
    raise `errors.Config.InvalidValue` in that subclass.
-   **Protect Default Provider Behavior:** New provider features, hooks, or
    optimizations must not alter default behavior, baseline resource
    allocations, or performance of existing workloads across the board
    unless explicitly intended. Gate invasive or experimental provider
    behaviors behind flags.
-   **Keep One-Time Setup Out of `Run`:** Perform one-time setup, installation,
    and firewall/port configuration (e.g., `AllowPort`) in `Prepare()` rather
    than `Run()`, so `Run()` focuses strictly on executing and measuring the
    workload and remains safe for repeated `--run_stage=run` executions.
-   **Use PKB's `data/` Directory and Data API for Scripts and Templates:**
    Place non-trivial scripts, SQL files, and templates in PKB's `data/`
    directory and transfer or render them with PKB's data API
    (`data.ResourcePath`, `vm.PushDataFile`, `vm.RenderTemplate`,
    `vm_util.WriteTemporaryFile`) rather than creating ad-hoc script
    directories, inlining large multi-statement scripts in Python, or rolling
    custom tempfile handling.
-   **Atomic CLs & Split Opportunistic Fixes:** Split large, multi-concern
    changes into smaller, self-contained CLs (e.g., separating client VM
    scripts, orchestration glue, and scheduling). Do not bundle
    opportunistic bug fixes (such as intermittent startup errors) into
    feature CLs; split them into independent CLs.
-   **Resolve Derived Resource State On Demand:** Avoid initializing resource
    attributes to `None` in `__init__` and populating them in one lifecycle step
    to be read in another. Instead, expose a `@property` or getter that
    resolves and caches the value on first access, keeping object state
    transitions explicit and self-contained.

## 2. Configuration & Flags

-   **Benchmark Spec Over Flags:** Prefer using `BENCHMARK_CONFIG` and `spec`
    over creating custom flags for resources with `FLAGS.define_`, especially
    for variables common to a base spec & multiple of its cloud specific
    implementations. For those values, flags can be used for convenience &
    should also feature in the `_ApplyFlags()` function of a spec. Flags are
    required when internal to `_benchmark.py` files / not resources, and can be
    used for some implementation specific features. When a subclass needs a
    configurable resource option (such as provisioned throughput or disk size),
    reuse existing properties and flags from the parent base spec (narrowing the
    option decoder if needed) rather than defining duplicate resource-specific
    spec options and flags. Conversely, do not pollute shared cross-cloud base
    specs with single-provider quirks (scope those to a narrow provider flag or
    automatic threshold), and avoid introducing new flags when a setting is an
    invariant requirement for valid measurements or is already implied by an
    existing flag.
-   **Prefer Flag Holders Over Global `FLAGS`:** Define and read `absl` flags
    via flag holder objects (e.g., `_MY_FLAG = flags.DEFINE_boolean(...)` and
    `_MY_FLAG.value`, or imported module flag holders) rather than accessing
    attributes off the global `FLAGS` object (`FLAGS.my_flag`). Flag holders
    enable static type checking and catch typos or undefined flags before
    runtime.
-   **Expose in Metadata:** Flags & spec values which can affect the results of
    a file should be exposed in metadata. Some flags which don't affect results
    don't need to be exposed in metadata. Fetching real values from a cloud
    resource rather than relying on a flag directly can also be preferable for
    metadata.
-   **Conditional Metadata for Unset/Dynamic Flags:** When exposing optional
    tuning flags that have dynamic or complex underlying defaults (e.g., cache
    sizes defaulting to a percentage of JVM heap), only include the values in
    `Sample.metadata` when explicitly configured or non-default, to avoid
    misleading `None` or inaccurate placeholder values.
-   **Fail on Invalid User Config; Log Adjusted Unspecified Values:** When an
    explicitly requested user configuration cannot be created (e.g., it violates
    cloud minimums or constraints), fail loudly rather than silently clamping or
    adjusting it. Use `absl.flags` validators (e.g.,
    `flags.register_multi_flags_validator`) to reject incompatible flag
    combinations at startup rather than silently overriding user settings or
    failing late during provisioning. When the user configuration is unspecified
    and provider code selects or adjusts a value to satisfy service constraints,
    log the actual adjusted configuration.
-   **No Redundant Function Parameters for Flags:** Avoid accepting function
    parameters that merely duplicate existing global flag values when the
    function can read the flag directly.
-   **No Redundant Default None for Flag Arguments:** Do not specify default
    `=None` arguments on internal functions when every caller passes a flag that
    already defines a standard default.
-   **Parameterize Workload Execution Timings:** Critical execution parameters
    (such as warmup time, test duration, or thread counts) should be
    configurable flags or spec attributes, not hardcoded dictionary literals.
-   **Define Single-Use Flags Locally and Privately:** Define flags in the
    module where they are used rather than in a shared `flags.py` file, and mark
    them private if used only in one file.
-   **Avoid Tri-State Booleans:** Default boolean flags and config fields to
    `True` or `False` rather than `None` unless distinguishing an unset value
    from `False` is strictly required for backward compatibility.
-   **Namespace Custom Flags:** Flags must be explicit (e.g.,
    `gke_python_benchmark_threads` has the prefix `gke_python_benchmark`). Use
    lowercase strings for `DEFINE_enum` values unless matching an established
    uppercase convention, and when a PKB flag's default intentionally differs
    from the underlying cloud or tool default, note both defaults in the flag
    help text.
-   **No 1:1 API Flag Mapping:** Group related features logically rather than
    exposing raw Cloud API arguments 1:1. Avoid adding multiple per-cloud flags
    for a single cross-cloud concept (e.g., separate project and secret-name
    flags that would multiply across GCP, AWS, and Azure) when one
    cloud-agnostic URI or spec option can represent it and let each provider
    parse its native format.
-   **Minimal Configuration Overrides:** When defining or overriding shared
    service, benchmark, or suite configurations for a workload variant, inherit
    from the existing base configuration and only override parameters that
    differ from defaults and have a verified impact on the workload. Do not
    duplicate full configuration blocks, hardcode platform-managed VM defaults
    (such as `boot_disk_type` or `boot_disk_size` in `BENCHMARK_CONFIG`) unless
    the benchmark requires a specific value to run correctly, or include
    redundant overrides without measured justification. Conversely, when an
    updated setting applies generally across variants or clouds, prefer updating
    the shared default configuration rather than adding per-variant overrides
    that increase configuration complexity.

## 3. Check for Duplicate Work

Before commenting on implementation details, search the PKB codebase for
existing implementations that are identical or similar to what the CL
introduces. New code should prefer standardizing on existing functionality
rather than diverging unless there is a strong reason to differ:

-   **Functions & Utilities:** Search helper modules (e.g., `vm_util.py`,
    `flag_util.py`, `regex_util.py`, `linux_virtual_machine.py`, and nearby
    `*_util.py` / `*_helper.py` files) and parent/provider classes for functions
    or methods that already perform the same or a similar operation. Also check
    existing `third_party/py/` libraries (e.g., `treelib`) before
    re-implementing generic data structures or parsers from scratch.
-   **Benchmarks & Packages:** Search `linux_benchmarks/`,
    `windows_benchmarks/`, `linux_packages/`, and `windows_packages/` to check
    whether an existing benchmark or package already covers the workload or
    installation and should be reused or extended.
-   **Resources & Providers:** Search `resources/`, `providers/`, and base
    resource modules (`resource.py`, `virtual_machine.py`, `disk.py`, etc.) for
    existing abstractions or provider implementations before accepting new
    resource classes or cloud CLI wrappers.
-   **Feedback:** When an existing feature is identical or similar, cite the
    existing file and symbol and ask the author to standardize on, reuse, or
    extend it unless there is a strong reason to differ (e.g., separating
    high-variance hardware/storage variants).

## 4. Reliability & Error Handling

-   **Fail Fast:** Fail loudly and fast over silently swallowing errors. Do not
    use defensive fallbacks such as `or []` or `or ''` for required values or
    inputs already validated in `CheckPrerequisites`; use explicit `assert`
    checks (or direct access) so missing or invalid state fails immediately
    instead of turning into a silent no-op or downstream failure. Validate
    capacity, headroom, and resource prerequisites before expensive provisioning
    or data-preloading phases (using a fast pre-check when full setup is slow)
    so invalid runs fail immediately rather than after hours of setup.
-   **Strict Execution Rules:** Use `raise_on_failure=False` with caution, as
    generally we should fail (see also "Fail Fast"). Some patterns that are a
    good use for `raise_on_failure=False`:
    -   `_Delete/Cleanup`: We often do want to ignore delete failures rather
        than fail the benchmark.
    -   `_Exists/IsReady`: Often a failure in these functions means a resource
        doesn't exist or This should generally be followed by some if statement
        which handles specific failures, eg "if not present, return"
    -   The `raise_on_failure=False` call is frequently followed by an if
        statement which checks for specific messages & handles them. If no
        specific messages is found, an error is thrown.
-   **Retry Mechanics:** Require using the Python `@vm_util.Retry` decorator
    when managing flaky commands and waits, instead of `for`/`while` loops (in
    Python or shell) which continue running a command until they succeed. When
    polling for a state drain, cleanup barrier, or readiness condition required
    for valid measurements, let `@vm_util.Retry` raise on timeout rather than
    logging a warning and continuing. `time.sleep()` is not okay in threads and
    not okay in timed `Run` phases, but can be okay if the timing is not
    important, such as when waiting for the system to calm down after
    provisioning/pre-loading.
-   **Teardown Safety:** All resource teardowns must be idempotent.
-   **Single-Boundary Guards; No Defense-in-Depth Swallowing:** Enforce state
    preconditions at a single responsible boundary (respecting `BaseResource`
    invariants such as `user_managed` already implying `created`) rather than
    duplicating the same guard and `try/except` wrappers across multiple layers
    of the call stack. Do not catch illegal-state or broad `Exception` errors
    around code whose preconditions are already checked, add speculative
    handlers for errors that do not occur in practice, or wrap
    `resource.Delete()` calls in `try/except` at caller sites (handle
    resource-specific teardown failures inside the subclass's `_Delete` or
    `_DeleteResource` hooks instead).
-   **No Redundant Exception Handling with `ignore_failure=True`:** When
    invoking commands with `ignore_failure=True` or
    `raise_on_failure=False`, do not wrap calls in redundant
    `try ... except Exception` blocks to catch command execution errors;
    instead, inspect the returned stderr, returncode, or stdout directly.
-   **Keep Shared Helpers Free of Caller-Specific Error Hooks:** Avoid adding
    one-off error-ignoring parameters (such as caller-specific marker lists) to
    shared command or retry helpers; let the helper raise its standard exception
    and handle the special case in the caller.
-   **Use Specific Exception Types:** Raise and catch specific PKB error classes
    (e.g., `errors.Resource.RetryableGetError`, `errors.Config.InvalidValue`) or
    dedicated custom exception types rather than bare `Exception` or overly
    broad `errors.Error`. This is especially important in
    `@vm_util.Retry(retryable_exceptions=...)` so unrelated programming errors
    fail fast instead of being retried. When an internal helper's "unavailable"
    outcome is expected rather than an error, return `None` (`Optional[...]`)
    instead of raising and catching a generic exception such as `ValueError`.
    When ignoring a specific expected error (e.g., `NotFound`), match the exact
    error condition, re-raise all others, and explain in the warning log why the
    condition is expected.

## 5. Coding Standards

-   **No Inline Dependencies:** Do not add inline module imports inside
    functions.
-   **Factor Literals into Module Constants:** Extract magic strings, static
    lists or tuples (e.g., error markers or allowlists), repository URLs (e.g.
    Git clone URLs), and static file paths into module-level uppercase
    constants.
-   **Skip Unnecessary In-VM Cleanup and No-Op Boilerplate:** Benchmarks do not
    need to kill processes or delete temporary files on benchmark VMs in
    `Cleanup()`, since PKB deletes the VMs after the run; only implement
    `Cleanup()` when tearing down external or shared state or freeing up
    licenses. Do not define empty or no-op functions (such as a `Cleanup`
    function that only executes `del vm`) when no teardown or resource cleanup
    is actually performed.
-   **Self-Contained Google-Style Docstrings:** Non-trivial functions must
    include Google-style docstrings (`Args:`, `Returns:`, `Raises:`) with enough
    detail to call them without reading the implementation, including
    documenting the keys of returned dictionaries. Format code symbols, class
    names, and function references inside docstrings with backticks (e.g.,
    `` `base_benchmark.Prepare` ``) for clarity and readability.
-   **Concise, High-Signal Inline Comments:** Keep code and configuration
    comments brief and focused on non-obvious rationale. Flag verbose multi-line
    explanations, comments that restate obvious code or config names, inline
    copies of external tool documentation, low-level implementation details
    stuffed into top-level module docstrings, business-decision writeups (which
    belong outside the code), rejected design alternatives or review-discussion
    history (which belong in CL comments), and comments in `third_party` files
    referencing downstream-only scenarios that cannot occur in PKB. When
    non-default tuning parameters (e.g., I/O capacities, cache limits, or
    `ulimit` overrides) or non-obvious service restart sequences genuinely
    warrant explanation, suggest a brief one-line comment as a non-blocking,
    resolved note (no action required).
-   **Memoization:** Implement `@functools.lru_cache` for repetitive operations.
-   **Type Hinting:** Pytype annotations are mandatory; use concrete types
    (e.g., `flags.FlagValues`) rather than `Any` whenever the type is known, and
    avoid `Any` parameters paired with defensive `isinstance` checks when
    callers can pass a concrete type or dataclass.
-   **Prefer Explicit `if/else` Over Inline Ternary Operators:** When assigning
    variables conditionally (especially multiple related variables or
    non-trivial expressions), use an explicit `if`/`else` block or default
    assignment with an `if` override rather than inline ternary expressions.
-   **Prefer Early-Return Guard Clauses:** Invert preconditions at the start of
    a function into early-return guard clauses (e.g., `if skip_build: return`)
    rather than wrapping the main body in a nested `if` block.
-   **Prefer Direct Attribute Access Over `getattr`:** Avoid `getattr` when the
    attribute is statically defined on a base class or spec interface. Instead,
    guard optional containers or sub-specs with explicit `if` checks and access
    the attribute directly so static type checkers can verify names and catch
    refactor regressions.
-   **No Dead or Speculative Code:** Do not introduce unused helper methods,
    uncalled functions, or speculative hooks that have no active callers. If
    code is intended for a child/stacked CL, introduce it in the specific CL
    where it is actually used.
-   **Reuse Existing Provider Helpers:** Check for existing helper methods on
    resource or provider classes (e.g., accessor or spec parsing helpers
    like `GetNodeSelectors`) and reuse or extend them instead of
    re-implementing raw dictionary/YAML queries.
-   **Minimal Diffs and No Incidental Changes:** Keep CL diffs focused
    strictly on the intended change. Revert incidental changes such as
    moving existing flags to different positions, no-op variable
    reassignments, or unrelated formatting tweaks.
-   **No Unused Function Parameters:** Do not include unused parameters
    (silenced with `del param`) in standalone or internal helper functions
    unless required to conform to a base class interface, callback signature, or
    PKB lifecycle hook.
-   **No Optional Arguments Unless Omitted by a Call Site:** Only use optional
    arguments (e.g., `| None = None` or default parameter values) when they are
    actually omitted by at least one call site.
-   **No Real Values or Hardcoded Credentials in `third_party` Code or Tests:**
    Do not hardcode real or production values (such as real hostnames,
    workspace IDs, project IDs, or resource identifiers) in `third_party` code
    or unit tests; use dummy placeholder values (e.g.,
    `https://adb-1234.1.azuredatabricks.net` or `mock-token`) instead. Real
    values are never acceptable in `third_party`. Similarly, never hardcode
    static passwords in runtime benchmark or resource code; generate ephemeral
    per-run credentials using existing utilities (e.g.,
    `db_util.GenerateRandomDbPassword()`). When a resource holds runtime
    credentials, passwords, or TLS certificates in memory, omit them from
    pickled state in `__getstate__` (re-reading them from the secret store on
    unpickle if needed).
-   **Prefer Future-Proof Rules and Legacy Allowlists Over Hardcoded Modern
    Lists:** Avoid hardcoding allowlists of modern machine families or specific
    software versions that require manual updates on every new release. Prefer
    general parsing or invert the list to enumerate legacy exceptions (e.g.,
    `SCSI_PD_MACHINE_FAMILIES` instead of listing every NVMe family), and link
    the authoritative documentation (or use `LINT.IfChange`/`LINT.ThenChange`
    when mirroring another file in the repo) as the source of truth.
-   **Use Dataclasses for Structured State and Multi-Field Records:** When
    tracking multiple parallel attributes or collections for the same entity
    (e.g., separate sets or dicts for installed state, hostnames, and
    credentials per VM), group them into a single dataclass instead of
    maintaining synchronized parallel fields. Prefer typed dataclasses over
    untyped dictionaries for multi-field structured records or pass results.
-   **Keep Inline Remote Shell Commands Simple:** Avoid embedding multi-line
    bash loops, conditionals, counting logic, or long `&&`-chained scripts
    inside Python strings passed to `RemoteCommand`. Handle iteration, counting,
    and validation in Python.
-   **Scope Release Notes to Major Changes:** Reserve `github/CHANGES.next.md`
    entries for substantial user-facing features or behavioral changes (at most
    one concise single-sentence entry for an entire multi-CL feature chain); for
    minor refactors, metadata tweaks, tests, or intermediate stack CLs, omit
    `CHANGES.next.md` edits and use `NO_RELEASE_NOTES=TRUE` instead.

## 6. Performance Metrics

-   **Metadata Reporting:** Variations MUST be reported in `Sample.metadata`.
-   **Flat, Query-Friendly Metadata Keys:** Store distinct parameters and tuning
    values as separate top-level keys in `Sample.metadata` rather than packing
    multiple flags or arguments into a single unparsed string or list, so
    downstream SQL analysis can filter and group by them directly.

## 7. Testing & Validation

-   **End-to-End Benchmark Verification:** Unit test coverage in PKB is often
    limited; check that non-trivial or provider-level changes document a
    verified end-to-end benchmark run in the `TESTED=` field.
-   **Extract and Unit-Test Output Parsing and Pure Helpers:** Extract
    command/stdout parsing and non-trivial pure helper logic into standalone
    functions and cover them with focused unit tests using realistic sample
    output strings.
-   **Focused, Refactor-Resilient Unit Tests:** Keep each test method focused on
    a single behavior (typically 1-3 assertions), avoid loops with conditional
    assertions inside tests (prefer parameterized tests, `subTest`, or direct
    value/dict equality), and use `mock.patch.object` on imported modules rather
    than patching by string path.
-   **Avoid Low-Value Mock-Only Unit Tests:** Do not add unit tests that mock
    out the unit's own internal helper methods solely to assert call order or
    wiring without exercising real behavior, parsing, or state transitions. Such
    change-detector tests add maintenance overhead while providing little
    regression protection.
-   **Assert Concrete Expected Literals in Unit Tests:** Write expected values
    in unit test assertions as concrete literals (e.g., the exact expected
    quoted command string) rather than recomputing them with the same helper
    functions or formatting logic (such as `shlex.quote`) used by the code under
    test, which can mask bugs when both sides share a mistake.

## Resource specific comments

-   **Resource README.md:** For files in `resources/` & `providers/`, see
    `perfkitbenchmarker/resources/README.md`
    for more guidelines.

## Benchmark specific comments

-   **Benchmark README.md:** For files in `linux_benchmarks/`, see
    `perfkitbenchmarker/linux_benchmarks/README.md`
    for more guidelines.

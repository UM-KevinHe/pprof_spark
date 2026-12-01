# Handoff

## Session handoff: performance phase begins, Phase 4 paused (2026-11-13)

This section stands on its own for a new session. The round log below it is the detailed history.

### 1. The project

pprof_spark ([UM-KevinHe/pprof_spark](https://github.com/UM-KevinHe/pprof_spark), public, MIT, maintainer
Kevin He) reimplements the validated statistical methods of pprof_py, pinned at v0.7.0, commit `9320766`
(D-05), as distributed Spark algorithms that keep their statistical definitions and validated behavior.
Stack: Spark 4.1.0, Scala 2.13.16 (PLAT-3), Java 17 bytecode; CI on JDK 17 and 21, under Classic Spark and
Spark Connect (T8), plus the Python wrappers in PySpark 4.1.0. The authoritative context is
`docs/PROJECT_CONTEXT.md` v2.9; recorded decisions in `DECISIONS.md` take precedence over it.

### 2. Where things stand

| Phase or work | Status |
|---|---|
| Phase 1, Cox (1a to 1d) | Closed at parity-verified (D-22, D-24, D-26, D-29) |
| Phase 2, logistic fixed effects and the three-stage model (2a to 2f) | Closed at parity-verified on 2026-10-09 (D-32 to D-44; `docs/gates/phase-2.md`) |
| Phase 3, linear fixed effects (3a to 3c) | Closed at parity-verified on 2026-10-11 (D-45 to D-48; `docs/gates/phase-3.md`) |
| Rounds 76 to 81 | Cox and logistic tutorials; PROJECT_CONTEXT v2.7; distributed-correctness tests (OI-67, OI-71); the scale-test plan's draft; Databricks notebooks |
| Reported issues, rounds 82 to 88 | Ten issues reported against round 81's build, diagnosed in round 82 (`docs/reviews/issues-2026-10.md`), approved as D-49, delivered in rounds 83 to 87, their fixtures in round 88 |
| Roadmap after Phase 3 (D-50) | P0, inference parity on the four models; P1, random-effect models; P2, survival extensions; P3, penalized models and enhancements; milestones M1 to M6; amended in round 94: M4 before M2 |
| Phase 4, random-effect models (M4) | Plan approved (D-51, 2026-10-21, with X-037; `docs/spec/random-effects/plan.md`): parts 4a (linear), 4b (logistic), 4c (fixed effects with random clusters), 4d (cluster terms); slice 4a-1's specification approved (D-52); its fixtures and calibration in round 96 (D-53, approved); its numerics kernel, engine, Python wrapper and distributed search in rounds 97 to 100; slice 4a-2's specification (D-54) and fixtures (D-55) approved, its engine in round 103 (`d3b233e`) and Python in round 104; slice 4a-3 complete (D-56; rounds 106 and 107); part 4a's S1 smoke prepared (round 108) and waiting for the maintainer's run, with the gate review (OI-97); slice 4b-1 complete (D-57, D-58, D-59; rounds 109 to 114, CI green); slice 4b-2 complete (D-60, D-61; rounds 115 to 118); slice 4b-3 complete (D-62; rounds 119 to 121); part 4b's S1 smoke prepared (round 122) and waiting for the maintainer's run, with its gate review (OI-100); slice 4c-1 complete (D-63, D-64; rounds 123 to 126); slice 4c-2 complete (D-65, D-66; rounds 127 to 129); slice 4c-3 complete (D-67; rounds 131 to 133); part 4d's plan approved (D-68), slice 4d-1 complete (D-69, D-70; rounds 135 to 139); slice 4d-2 complete (D-71, D-72; rounds 139 to 144), on the driver path (OI-102); slice 4d-3's specification approved (D-74), its persistence, jobs and Python in rounds 146 to 148. **Paused on 2026-11-13 after round 148**, at a clean point (plan §8) |
| Performance phase, Cox and logistic fixed effects | Plan approved (D-75, 2026-11-13; round 149, `docs/spec/performance/plan.md`), from the algorithmic feasibility study (`docs/reviews/algorithmic-feasibility-2026-11.md`). Steps 0 to 6: harness and baseline of `main`; executor-side reduction in fixed groups; chunked compensated accumulation; the Cox weighted-Gram information; Cox per-time aggregates; logistic profile-likelihood Newton; internal scaling. The 2026-11-13 scale runs used round 81's build, whose fixed 4 MB blocks explain each `DriverLimitExceededException` (OI-103). Step 0's harness in round 150 (`bench.perf`, `docs/parity/scale/perf-runbook.md`); `00_build` packages bench and `03_perf` runs the points from the workspace (round 151); points 1 and 2 first measured on a small test cluster, and the harness fixed after them (round 152); D-76, approved 2026-11-16: measure on the production cluster as it is, and support Spark 4.0 (rounds 153 and 154); `GoldenRunsSuite`, NUM-2's golden runs (round 155); operation tags on every action (round 156); points 1 to 4 measured by operation, both 20M points failing in the build, and validation's distinct counts moved out of the counts (round 157); step 1's design, groups and partition keys (round 158); Cox reduced in groups (round 159); the logistic fit reduced in groups (round 160); measured at 20M (fits) and 50M (executor memory, OI-118) (round 161); disk-only carries 50M and Cox at 100M, and D-77 is proposed (round 162); D-77 on hold pending a storage-level comparison by size (round 163); off-heap added to that comparison (round 164); off-heap the leading candidate, falling back to disk where off-heap memory is off (round 165); S1 to S8 under off-heap (round 166); `03_perf` prints every level's report (round 167); storage levels paired, and D-77 revised to off-heap (round 168); D-77 approved and implemented, `OFF_HEAP` the default storage level (round 169); `DISK_ONLY` where the session has no off-heap memory (round 170); the AUC pinned in the golden runs (round 171); the AUC pass leaner, same bits (round 173) |
| Scale test (D-28, D-50) | Four phases: S0, architecture checks, now; S1 with each feature; S2 and S3 (the plan's Stages A and B) after D-50's P0 and P1, needing the plan's §12 decisions |

The maintainer reported ten issues against round 81's build. Delivered: logistic `blocks`, with blocks that grow until
their partials fit the driver budget (L5); a stratum byte budget, `maxStratumBytes` = 4 GiB (C3); baseline reference
points `raw`, `mean_offset` and `means`, with `reference_point()` (C1, a convention difference, not an estimator
bug); for `test_standardized`, the fixed null, `interval`, `bounds` and `null_value` = mean, median, a number or a
callable (L2 to L4); `add_providers()` (L1); composite row keys, `row_id=[...]` hashed with `xxhash64` (C2). L6
needed no change, as pprof_py refuses that option too; C4, performance, is left to the scale test; the empirical
null remains (OI-78). The maintainer is testing round 87's build: expect new issue reports.

Every feature stays `Experimental` until the package-level scale test, which the maintainer runs on his Databricks
workspace (D-28). AI assistants never access his Databricks environment (D-14 as clarified). CI is green through
round 100 as the maintainer reported (rounds 83 and 84 failed and were fixed by 83.1 and 84.1), and his
`fixtures.yml` run on round 88's tree regenerated every family on CI's runner within T-part (OI-62 closed).

### 3. What exists

| Area | Content |
|---|---|
| `numerics` | Summation, `Normal`, `Cholesky`, `Newton`, `Gamma`, `Poisson`, `Brent`, `PoissonTests`; `Serbin`, `PoissonBinomial` (smaller-tail recursion, X-024), `TaylorBins` (X-026), `GaussHermite`, `SparseSymmetric`, `BoundedQuasiNewton`, `ClusteredPoissonBinomial`; kernels `CoxStratum`, `CoxResiduals`, `CoxMeasures`, `ThreeStageKernel` (stage 3), `ThreeStageGlmm` (stage 2, profile); `StudentT` and kernels `LinearFE` and `LinearRE` (round 97) |
| `engine.cox` | `CoxPH` (fit under a stratum byte budget, baseline at a reference point, `referencePoint`, residuals, robust), composite row keys (`CoxSpec.rowKey`), `CoxFitIO` v5, `CoxPrediction`, `CoxMeasures`, `CoxProviderTests` |
| `engine.logistic` | `LogisticSpec` (`withProviders`), `LogisticFE`, `LogisticBlocks` (block options and growth), `LogisticFitIO` v4, `LogisticProviderView`, `LogisticProviderTests`, `LogisticStandardization` (null values, the fixed null, intervals, bounds); `ThreeStage`, `ThreeStagePipeline`, `ThreeStageFitIO` v1 |
| `engine.linear` | `LinearSpec`, `LinearValidation`, `LinearBlocks`, `LinearFE`, `LinearFitIO` v1, `LinearProviderTests`, `LinearStandardization`; `LinearRE` (round 98), `LinearREInference` (round 103), `LinearREFitIO` v1 (round 106) |
| `app` | `CoxJob`, `LogisticJob`, `ThreeStageJob`, `LinearJob` and their run specifications (version 1); `python.PythonApi` |
| `bench` | `DeterminismCost` (S-05); `synthetic`, the scale tests' data generators (round 92, M1) |
| `python/` | The `pprof_spark` package (Cox, logistic, three-stage, linear and linear random-effect wrappers, ADR-0009) and its pytest suite |
| `databricks/` | `00_build` (builds a commit on the driver into workspace files), `01_parity` (fixtures and R0 on the cluster), `02_scale` (a first look at scale); guide `docs/guide/databricks.md` |
| Fixtures | `fixtures/cox` (6 cases), `fixtures/logistic` (6), `fixtures/three-stage` (4), `fixtures/linear` (6), `fixtures/linear-re` (9), `fixtures/logistic-re` (10), `fixtures/fe-random-cluster` (5), `fixtures/linear-re-clusters` (7), `fixtures/logistic-re-clusters` (6), made by `reference/fixtures/generate.py`; byte-identical regeneration; `calibrate.py`; `fixtures.yml` (manual dispatch) regenerates and compares on CI's runner |
| Documents | Specifications in `docs/spec/` (cox, logistic, linear, random-effects, scale), the job, Python and Databricks guides, tutorials (`docs/tutorials/cox`, `logistic`), the issue review (`docs/reviews/`), `docs/parity/`; `DECISIONS.md` (to D-74), `DISCREPANCIES.md` (to X-050), `OPEN_ITEMS.md` (to OI-102), `STATUS.md` |

### 4. How the work runs

- Rounds. Each round is one commit delivered as a patch (`git format-patch -1`) with a brief one-line commit
  message, rehearsed by applying it to a fresh clone of `main` (identical tree, scalafmt clean), with an evidence
  log and the updated `HANDOFF.md`. The maintainer applies, pushes and reports CI; CI is never recorded as green
  without his report (NN-8).
- Specification first (NN-2) for anything that changes statistical behaviour: spec, then fixtures and calibration,
  then code. Decisions need his approval (`DECISIONS.md`); discrepancies (classes A to E) are proposed, never
  assumed (`DISCREPANCIES.md`); follow-ups go to `OPEN_ITEMS.md`, and every round to this log and `STATUS.md`.
- Replies: one question per reply where possible; he often answers "continue".
- Parity: against pprof_py v0.7.0 and R (survival 3.5-8 in the fixtures), function-level, lockstep and end-to-end,
  under the tolerance classes of §8.4 (T-opt, D-42, for optimizer-limited estimates). Run pprof_py and R before
  stating how they behave.
- Reproducibility: R0 bitwise per layout, R1 within T-part across layouts, R2 across JDKs and APIs.
- The repository is public: no internal paths or production details in commits.
- His environment: a personal dedicated Databricks cluster on Runtime 18 (Spark 4.1), installing from workspace
  files or `s3://` addresses (no Unity Catalog volumes, no DBFS); GitHub Actions on standard runners only; CI's
  Python job installs only `pyspark` and `pytest`; no local Scala or sbt.

### 5. Verifying in the sandbox

sbt cannot run in the sandbox (no Maven Central). `sandbox-tools.zip` (outside the repository, rebuilt in rounds 88
and 89, `bench` added in round 92; `SETUP.md` inside) emulates the build:

- `setup.sh`: a CI-like Python environment (`pyspark==4.1.0`, `pytest==8.4.2`), whose jars supply Spark 4.1.0 and
  Scala 2.13.17, the compiler included; the reference environment (pprof_py at `9320766` with the fixtures' pinned
  requirements; R 4.3.3, survival 3.5-8, Rcpp, RcppArmadillo, RcppParallel, sandwich, lme4 and poibin 1.6, as
  `fixtures.yml` installs them); JDK 17; scalafmt 3.11.5.
- `build.sh`: scalac 2.13.17 with the build's flags, module by module; a munit 1.2.0 stand-in (its `Compare` rule,
  timeouts enforced); a `BuildInfo` stub; the Spark Connect client stubbed, so layer T8 cannot run here.
- `test.sh`: CI's forked test JVM, one line per test with time and heap; `-t` filters by a word, `-gc` measures
  retained heap, and `FIXTURES=` points at a perturbed copy for negative controls.
- `pytest.sh`: the Python tests as CI's python job runs them, with JARs packaged from the compiled classes.
- `regen_check.sh` regenerates the Cox and logistic fixtures, then compares and calibrates; `probe_check.sh`
  compiles the tutorial probes. Rehearsals also run `scripts/check-engine-api.sh`, CI's first check (round 99.1).
- Not rebuilt: the harness that runs the Databricks notebooks with stand-ins for `dbutils` and `display`.
- Round 122 found the sandbox reset, and `sandbox-tools.zip` gone with it. It rebuilt a minimal kit
  (`sandbox-tools-r122.zip`, delivered with the round):
  - JDK 17 from Ubuntu's packages;
  - `pyspark==4.1.0` and `pytest==8.4.2` in `venv-ci`;
  - scalafmt 3.11.5's native binary from its GitHub release;
  - a munit stand-in, without the `Compare` rule or enforced timeouts;
  - a suite runner, `build.sh` (with the `BuildInfo` stub) and `test.sh`.
  Round 123 restored the reference environment: R 4.3.3 with lme4 1.1-35.1, survival, Rcpp, RcppArmadillo,
  sandwich and jsonlite from Ubuntu's packages, and pprof_py at `9320766` installed editable in `venv-ref` with
  `reference/fixtures/requirements.txt`.
  Round 126 rebuilt `pytest.sh`: it packages numerics, engine and app as JARs with JDK 17's `jar` and runs pytest
  from `python/` with `PPROF_SPARK_JARS`, as CI's python job does.
  Still to rebuild when a round needs them: R's poibin (not packaged by Ubuntu), the regeneration and probe checks,
  and the Connect stub.

Limits: a tool call ends after about five minutes and a turn allows about twenty calls; about 3 GB of memory, so one
JVM at a time; `/bin/sh` is dash; start background work with `setsid nohup`; the GitHub API is rate-limited, but
`git clone` works.

### 6. Lessons that cost a round

- Spark Connect rejects an aggregate with two identically named columns; alias every column (OI-39).
- munit fails a test over 30 seconds by default; `SparkSuite` allows two minutes, and suites that run a whole
  pipeline twice (`ThreeStageJobSuite`) allow four (OI-44).
- `/bin/sh` is dash: put bash syntax in script files. scalafmt reformats code, so scripted edits must
  anchor on the formatted text (several rounds lost a call to this).
- Editing a file Spark saved needs its Hadoop `.crc` file deleted too.
- Jackson 2.20 deprecates `JsonNode.fields()`; with `-Werror` that fails the build.
- Spark resolves relative `spark.jars` entries against the JVM's working directory: rehearse CI steps
  verbatim (round 57.1).
- `app41.sh` does not run scalafmt, unlike the engine and testkit scripts: run `scalafmt --non-interactive app` before
  committing app sources, and check every module with `scalafmt --test` in the rehearsal (round 72).
- A suite of many small Spark jobs can run past a call's time under Spark Connect (round 70: 286 s); split it by
  case into a `MoreSuite` with a shared base class.
- R's `pt.c` still contains a normal approximation above 4·10⁵ degrees of freedom, compiled only under
  `#ifdef R_version_le_260`: current R's `pt` is exact. Check R's source and output before following it (round 64).
- Reference tails: pprof_py's upper and near-one tails lose accuracy (X-024); compare only where they are
  reliable. lme4 treats fractional binomial outcomes differently (informational only, spec 2f-3 §9).
- Format versions: when one changes, search the tests broadly for the old number, including split strings such as
  "versions 1 to 3" (rounds 83.1 and 86).
- CI's Python job installs only `pyspark` and `pytest`: no `toPandas()` in `python/tests` (round 84.1).
- About 350 suites share one test JVM, now 3 GB, whose heap grows with Spark's own bookkeeping (round 83.1); since
  round 89 each suite's end clears the session's cache (OI-83).
- Run the reference before stating how it behaves: reading pprof_py misled round 82 on L6, and a sandbox cross-check
  against pprof_py caught a bug before round 86 shipped.
- Floating-point thresholds: α = 1 − level is not exactly 0.05, so tests compute critical values as the engine does.
- Outputs pinned by tests (`LogisticFE.ProviderColumns`, messages) break when outputs change: search widely before
  the run.
- Actions logs need a GitHub sign-in and the API is rate-limited from the sandbox: ask the maintainer for the log or
  the test-report artifact.
- A round that changes a fixture generator regenerates that family in the same round: `compare_outputs.py` fails a
  file whose set of quantities changed, and `FixturesSuite` checks every file against the manifest's checksums
  (round 84 changed `cox_survival.R` alone; round 88 regenerated).
- The sandbox has about 3 GB of memory: run one test JVM at a time, with nothing heavy beside it (round 88).
- Negative controls: the tolerance classes scale a vector by its largest element (D-09), so perturb a value that is
  large against the vector's maximum, or by an absolute amount; a relative change to a tiny element passes (round 88).
- Negative controls must break the link between generation and the truth: flipping β in a design flips the truth
  the test checks too (round 92).
- The scale-test plan's Zipf exponent contradicts its "about 1%" (OI-92); the exponent is the maintainer's decision
  before S2.
- Grid-point names: S0 to S3 name the test phases; the grid's skew points are K1 and K2 (round 92).
- `cut -c` counts bytes and can split a UTF-8 character, and the tool then returns nothing for the whole call: write
  long output to a file and print it decoded with replacement (round 94).
- Run `scripts/check-engine-api.sh` (and its `--self-test`) in every rehearsal: CI's first job enforces `StrictMath`
  for transcendental functions in numerics and engine main code (§8.1, §13) and the Spark Connect API rules, and
  stops the job before scalafmt and linkage run. Round 97's kernel used `scala.math.log` (round 99.1).
- grep given an empty file list reads standard input and holds the call until its time limit: guard the variable
  or close standard input (`< /dev/null`) in lookups (round 95).
- A new tolerance class needs three entries: `tolerances.conf`, `Tolerances.Classes` (`TolerancesSuite` checks the
  file against it) and PROJECT_CONTEXT §8.4. When a round changes a module's main code or resources, the rehearsal
  runs all of that module's suites, not only the ones the change targets. Round 112 added T-est to the file alone
  and ran only `FixturesSuite`, and CI failed rounds 112 and 113 (round 114).

### 7. Open items to carry

- Performance phase (D-75): OI-103 (the 2026-11-13 runs were round 81), OI-104 (the Breslow buffer), OI-105 (`withGamma`), OI-106 (the unexplained slow Cox run), OI-107 (golden runs), OI-108 (operation tags), OI-109 (the validation aggregate); and, for its steps, OI-02, OI-03, OI-30, OI-38, OI-61, OI-66.
- Inference parity (D-50, P0): OI-87 (null models on provider tests), OI-88 (funnel limits), OI-89 (the logistic
  fixed-effect model's intervals), OI-90 (`interval`, VIF), with OI-78 and OI-58; OI-91 (the Python facade's tests).
- Statistics: OI-78 (the empirical null, under its own specification), OI-65 and OI-66 (Cox addenda: monotone
  likelihood; per-stratum shift, scaling and a condition estimate), OI-58 (external standard populations), OI-03
  (TimeRange), OI-61 (TSQR).
- Scale and costs, for the scale kit to measure: OI-02 and OI-38 (large p, the Breslow kernel), OI-29, OI-30,
  OI-43, OI-45, OI-46, OI-50, OI-57, OI-59 (the dense Schur complement of stage 2), OI-68, OI-70 and OI-76;
  OI-92 (the plan's Zipf exponent).
- Random-effect models (Phase 4, D-51): OI-93 (cluster terms, part 4d), OI-94 (stage 3's `he2013`, slice 4c-2);
  X-037 to X-040 approved; D-53 (slice 4a-1's tolerance classes) approved; X-041 and X-042 approved (D-54), X-042 as corrected (D-55); OI-96; OI-97 (part 4a's S1 smoke and gate); X-043 approved (D-57); X-044 approved (D-58); OI-98 and OI-99 (round 112); X-045 to X-048 approved (D-60).
- Interfaces: OI-86 (added providers in the job runner), OI-53 (Databricks access modes), OI-55 (a wheel), OI-56
  (PySpark CSV pushdown with a literal provider column).
- Process: OI-40 (a CI check of the parity matrix), OI-41 (per-release model fixtures), OI-33 and OI-42 (reports
  to pprof_py, with X-005's σ = 0 crash and X-024's tails as candidates); whether to rewrite
  the history that still holds round 93's removed text (the maintainer's decision).

### 8. Next

**The performance phase comes first** (D-75, approved 2026-11-13, `docs/spec/performance/plan.md`). Step 0's harness, runbook and results page are in round 150 (`bench.perf`, `docs/parity/scale/perf-runbook.md`, `perf-results.md`); round 151 makes `00_build` package bench and adds `03_perf`, which runs each point from the workspace (the maintainer has no local Scala build), so the maintainer runs the thirteen points on `main` with it. Round 152 adds `GoldenRunsSuite` with its manifest, the operation tags on the passes of both models (whose form the recorder's `operationTag` must then be checked against), and the sample export with a comparison script for pprof_py. Steps 1 to 6 follow, each closed by its exit measurement, with step 0b inserted first if step 0 finds more than a quarter of a fit's wall time outside the Newton and SerBIN passes.

**Phase 4 is paused** after round 148. To resume, in order: slice 4d-3's stage 2 from a `LogisticREClusterFit` (spec 4d-3 §4, fixture case frc-stages-re); OI-102; the S1 runs and the gate reviews (OI-97, OI-100). The list below is Phase 4's sequence as it stood.

D-50, as amended in round 94, sets the sequence. Issues the maintainer reports come first when they arrive, handled
as round 82 did:
- diagnose each against the source, running pprof_py and R before stating how they behave;
- propose fixes with files, risks and compatibility;
- record them in the review document and as open items.

1. M4, Phase 4 (`docs/spec/random-effects/plan.md`, D-51):
   - 4a, linear random effects: 4a-1 is complete (D-52, D-53; rounds 97 to 100, the distributed search
     included); 4a-2 is complete (D-54, D-55; rounds 103 and 104); 4a-3 is complete (D-56; rounds 106 and 107). The S1
     smoke is prepared (round 108, `docs/parity/scale/s1-linear-re.md`) and waits for the maintainer's
     `spark-submit` run; the gate review (`docs/gates/phase-4a.md`) follows it (OI-97).
   - 4b, logistic random effects: 4b-1 is complete (D-57, D-58, D-59; rounds 109 to 114); 4b-2 is
     complete (D-60, D-61; rounds 115 to 118); 4b-3 is complete (D-62; rounds 119 to 121). Part 4b's S1 smoke
     is prepared (round 122, `docs/parity/scale/s1-logistic-re.md`) and waits for the maintainer's run with
     4a's (OI-97, OI-100); then the two gate reviews.
   - 4c, fixed provider effects with random clusters: 4c-1 is complete (D-63, D-64; rounds 123 to 126); 4c-2 (`he2013`)
     is complete (D-65, D-66; rounds 127 to 129), and its CI runs fit their limits again (round 130); 4c-3 is
     complete (D-67; rounds 131 to 133), and with it part 4c's code.
   - 4d, cluster terms (OI-93): the plan is approved (D-68): 4d-1 the linear model's cluster factors (estimation
     only), 4d-2 the logistic model's (with `exact`), 4d-3 persistence, jobs, Python and 4c's stage 2. 4d-1 is
     complete (D-69, D-70; rounds 135 to 139), its Python with 4d-3. 4d-2's specification (the logistic model's
     cluster factors) and fixtures are approved (D-71, D-72), and its kernel, fit, tests, measures, intervals and
     profiles are in (rounds 141 to 144). 4d-3's specification is approved (D-74), and its persistence, jobs and Python are in (rounds 146
     to 148); next 4c's stage 2 from a logistic cluster fit, with its fixture case, which completes 4d-3. OI-98 (the nAGQ = 0 step on the driver)
     and OI-99 (Spark jobs per fit) wait for S1.
   - Then 4b (logistic), 4c (fixed effects with random clusters) and 4d (cluster terms).
2. M1, alongside: `ScaleJob`'s measurements with Python access, the three-stage generator, S0's plan file and a
   local dry run (`docs/spec/scale/plan.md` §9.1 and §11); the specifications for the empirical null (OI-78) and
   funnel limits (OI-88). The maintainer runs his own scale tests meanwhile.
3. M2 and M3: P0's inference parity (OI-87 to OI-90, OI-78, OI-58) on every model, Phase 4's included, and fixes
   for S0's complexity problems.
4. M5: S2 and S3 on the essential set, needing the plan's §12 decisions (round 90's memo recommends each), and a
   first release with a wheel (OI-55).
5. M6: the survival extensions, then penalized models and the P3 enhancements.

Smaller items alongside: OI-86, the OI-65 and OI-66 addenda, OI-91.

## Round log

## Round 209 (2026-12-01): step 6's specification, internal scaling; D-87 proposed

- Round 208 is on `main` as `1d692cb`, with the delivered tree. The maintainer asked to continue, with step 6 next.
- **The specification** (`docs/spec/performance/step6-scaling.md`), OI-66's remedy and PROJECT_CONTEXT §8.3's
  protections:
  - **Cox:** each stratum's η shifted by its largest offset, once per fit, which OI-66's offsets of 710, −745 and
    −800 need; the covariates centred as now and divided by their standard deviations inside the kernels.
  - **Logistic:** the features divided by their standard deviations, for SerBIN and the profile method.
  - **Both:** results transformed back; stopping tests and line searches on quantities the scaling leaves alone, so
    the iterates are today's in exact arithmetic; aliasing on the scaled information; its 1-norm condition number
    reported and persisted (Cox format 8, logistic 7).
  - **Parity:** the same estimates and iterations; every Cox and logistic golden run re-baselined.
  - **For review:** always scaled rather than when poorly conditioned; the shift per stratum once per fit; standard
    deviations; aliasing on the scaled information.
- **The build** in two rounds, Cox then logistic. OI-61 and OI-125 stay deferred. The sparse Gram and the wide-model
  mode are put to the maintainer after D-87 (§8).
- **Records.** D-87 (DECISIONS, Proposed); plan §4; OI-66; STATUS.

Evidence (assistant sandbox): documentation only. The patch applies to a fresh clone of `main` with an identical tree;
scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next.** The maintainer's review of D-87; then its first round, the Cox fit.

## Round 208 (2026-11-30): D-86 approved and built, each trial's window re-centred

- Round 207 is on `main` as `8154669`, with the delivered tree. The maintainer approved D-86 ("approve D-86") and
  uploaded `sandbox-tools-r176.zip`; the sandbox was rebuilt with `setup.sh --no-r`.
- **The specification first** (NN-2): profile-newton.md §3 (the window's centre), §6 (the first pass's column sums) and
  §7's table; §16 as built. D-86 accepted in DECISIONS; plan §4; OI-128 closed.
- **The code.** `kernels.LogisticFE.profile` takes the window's centre and, with `means`, returns the block's column
  sums. `ProfilePasses.solve` takes the centre and `means`, and `ProfilePass` carries the sums and the row count.
  `ProfileNewton.fit` asks the first pass for them and centres each trial's window at m − v·x̄ᵀΔβ. `SparkProfilePasses`
  folds the sums with pass A's partials in reduction groups (`ProfileSum`) and reduces them in block order.
- **The golden runs.** Six changed, the expected ones: the profile method's on `lfe-shifted`, `lfe-degenerate` and
  `lfe-zero-events`, at both tolerances; the other 61 kept their bits. `lfe-shifted`: 7 → 5 iterations at the default
  tolerance and 8 → 5 at the tight one, against SerBIN's 5 and 6. Values moved by at most 3.0·10⁻¹² (the intercepts).
- **Tests.** `ProfileNewtonSuite`: the first pass's sums and row count; a shift of the features by +50 and −30 keeps the
  iterations and passes at both tolerances and moves only the intercepts. `LogisticProfileSuite`: on `lfe-shifted`, no
  more iterations than SerBIN at either tolerance.

Evidence (assistant sandbox): by `run-all.sh`, all passing: every numerics suite (127 tests); every engine suite (650 tests, in 7 batches); app (38 tests); bench (32 tests); testkit (28 tests); the Python tests (49 tests). The patch applies to a fresh clone of `main` with an identical tree;
scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next.** Step 6 (plan §4): internal scaling (OI-66), a sparse Gram if the covariates warrant it, and whether a
wide-model mode is wanted. It starts with a specification.

## Round 207 (2026-11-30): D-85 approved; D-86 proposed, each trial's window re-centred

- Round 206 is on `main` as `440d1ff`, with the delivered tree. The maintainer approved D-85 ("I approve D85", taken as
  D-85) and left the next step open between OI-128's remedy and step 6. This round takes OI-128: a small change to the
  profile method alone, with the evidence in hand, before step 6 changes both models.
- **D-85 accepted** (DECISIONS; profile-newton.md §14; plan §4). Step 5 is complete.
- **D-86** (profile-newton.md §16; DECISIONS, Proposed). A trial at β + vΔβ solves the intercepts within c ∓ B,
  c = m − v·x̄ᵀΔβ, x̄ the features' mean over the fit's rows, computed with the first pass. Everything else in §3 stays.
- **The probe** (`docs/spec/logistic/probes/profile_window.py`) gains copies of `lfe-degenerate` and `lfe-zero-events`
  with features shifted by +50 and −30. With §3's window they take 24 and 17 iterations (51 and 40 passes); re-centred,
  6 (7 passes). SerBIN takes 10 and 9 on the unshifted cases, and its iterates do not depend on the shift. A guard keeps
  a provider with no information from dividing by zero in the probe's Schur term; the table is unchanged.
- **Records.** OI-128; STATUS.

Evidence (assistant sandbox): documentation and the probe, whose table is in the round's evidence and which runs
without a warning. The patch applies to a fresh clone of `main` with an identical tree; scalafmt is clean, and
`check-engine-api.sh` passes with its self-test.

**Next.** The maintainer's review of D-86. Its build needs the sandbox tools (`sandbox-tools-r176.zip`) in that session.
Then step 6 (plan §4).

## Round 206 (2026-11-30): step 5's exit on the held cluster; D-85 proposed

- Round 205 is on `main` as `2c3cdcb`, with the delivered tree. The maintainer ran N1 to N4 on its build, widget 6
  `serbin,profile,profile,serbin` and widget 7 `10`.
- **The reports.** The first upload, the notebook's printed lines saved as files, had lost the middle of each point's
  output: a cell keeps only the start and the end of its output, about 51 KB. The second, one file the maintainer
  collected from the points' `reports/` folders, held all 16 lines. No cluster detail is recorded.
- **The comparison** (`perf-results.md`, 2026-11-30). `compare_newton.py`: T-coef checked at 4 of 4 points, all pass.
  - **The same fit.** ℓ identical to the bit; T-coef worst ratio 2.9·10⁻⁶ and |Δβ|/SE at most 2.1·10⁻¹²; T-var at
    most 1.7·10⁻⁷; each method's two fits identical.
  - **Passes and CPU.** 5 passes against 8, or 10 at 5M. Newton CPU 1.42 times less at 5M and 1.14 to 1.17 at 20M to
    100M, as D-84 predicted; its final pass 4.6 to 4.9 µs per row. Fit CPU 22% less at 5M and 8% at 20M to 100M.
  - **Fit time,** where every fit held 10 executors: 8% shorter at 50M (7% on fresh executors, 9% on warm ones), and
    31% at 5M by the medians, where SerBIN's first fit ran on freshly added executors. Not compared at 20M and 100M.
- **D-85** (DECISIONS, Proposed; profile-newton.md §14). The maintainer chose "keeping SerBIN as the default",
  answering what D-85 should propose; it is written so and awaits his approval as written. No code changes.
- **OI-128,** found reading the golden runs' iteration counts. The profile method takes 7 iterations on `lfe-shifted`
  against SerBIN's 5, and both take 5 on `lfe-base`. Its window, the accepted pass's median ∓ 10, lags intercepts that
  move with β by −x̄ᵀΔβ. A NumPy probe of §3, `docs/spec/logistic/probes/profile_window.py`, shows it, and a re-centred
  window removes it (profile-newton.md §15).
- **Also.** `perf-runbook.md`: the report collection cell, and what the hold showed. Plan §4; profile-newton.md §12
  and §13 (D-84 measured); OI-123 (100M); STATUS.

Evidence (assistant sandbox): documentation and a probe, with no change to code the build compiles. The probe's table
and `compare_newton.py` on the 16 lines are in the round's evidence. The patch applies to a fresh clone of `main` with
an identical tree; scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next.** The maintainer's approval of D-85. Then OI-128's remedy as a proposal amending §3, or step 6 (plan §4).

## Round 205 (2026-11-26): D-84 approved and built

- Round 204 is on `main` as `52f3b63`. The maintainer approved D-84 ("approve D-84").
- **The code** is round 204's prototype, unchanged: the uncommitted diff matched the saved
  `/home/claude/r204-prototype.diff` byte for byte.
  - **The kernel.** `kernels.LogisticFE.schur(rows, gamma, beta, moments)` runs the same provider loop and skips
    `centeredInto` without moments, so ℓ and the score term are the same to the bit. `profile(…, moments)` passes the
    flag on.
  - **The loop.** `ProfileNewton.fit` asks for a pass without moments when a trial's change in β, computed as its
    criterion, is below `tol` (at most `tol` without backtracking). It requires S and r at the start of every
    iteration.
  - **The engine.** `ProfileSum(p, moments)` adds ℓ and the score term per block in `SchurSum`'s order.
    `SparkProfilePasses` tags such passes `logistic.profile-final` and skips the reduction of S and r.
- **Tests.**
  - `ProfileNewtonSuite`'s test: the same bits with and without the light pass, under three option sets.
  - A `PerfJobSuite` test: a small profile fit's report shows one `logistic.profile-final` pass, as many
    `logistic.profile` passes as iterations, and no pass A or B.
  - `compare_newton.py` counts `profile-final`, and its self-test includes one.
- **Golden runs.** `GoldenRunsSuite` passes against `main`'s manifest, unchanged, 4 of 4. All 67 runs, the 15 of the profile
  method among them, keep their bits with D-84 built.
- **Specifications.** fixed-effect-estimation.md §11; profile-newton.md §6 and §13 (accepted, as built).
- **Records.** DECISIONS (D-84 accepted); OI-127 closed; plan §4; STATUS.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- **numerics** 125 tests, the bitwise test among them;
- **engine** 661 tests in seven batches, and **app** 38;
- **bench** 32, the final-pass tag test among them, and **testkit** 28;
- **Python** 49 on PySpark 4.1.0;
- **`GoldenRunsSuite`** 4 of 4 against the unchanged manifest;
- **`compare_newton.py --self-test`**: OK.

scalafmt is clean, and `check-engine-api.sh` passes with its self-test. The patch applies to a fresh clone of
`main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, Spark 4.0.0's jars, and a cluster.

**Next: the held cluster comparison.** N1 to N4 on round 205's build, with widget 6 `serbin,profile,profile,serbin`
and widget 7 `10`, sending back every report line, as text files if possible.

## Round 204 (2026-11-26): D-84 proposed, the profile method's last pass without S and r

- Round 203 is on `main` as `759ea70`. The maintainer asked for D-84 to be proposed before the held cluster rerun, so
  that one session measures the improved method.
- **D-84** (profile-newton.md §13, DECISIONS, Proposed).
  - **The rule.** A trial whose change in β, computed as the loop's criterion, is below `tol` (at most `tol` without
    backtracking) ends the loop when accepted. Its pass solves the intercepts and forms ℓ and the score term from the
    same provider sums in the same order as pass A, without S and r. It is tagged `logistic.profile-final`.
  - **The guard.** The loop requires S and r at the start of every iteration.
  - **The same bits.** Every output is the same to the bit.
- **The prototype** (sandbox; not committed; saved as `/home/claude/r204-prototype.diff`, 5 files, 124 lines added and
  34 removed).
  - **Changes.** `kernels.LogisticFE.schur(…, moments)` and `profile(…, moments)`; `ProfilePasses.solve(…, moments)`
    and the loop's final-trial test and guard; `InMemoryProfilePasses`; the engine's `ProfileSum(p, moments)` and
    `SparkProfilePasses`.
  - **A numerics test.** Fits honouring the request against fits forced to form S and r: the same bits in β,
    intercepts, trace, iterations and inner steps, under the default, 10⁻¹² and no backtracking, with at least one
    light pass each.
  - **Results.** `GoldenRunsSuite` against `main`'s manifest: 4 of 4, so all 67 runs, the 15 of the profile method
    among them, kept their bits. `LogisticProfileSuite`: 9 of 9.
  - **The sandbox measurement:** see §13. At 200,000 × 180, Newton CPU 1.47 times less than SerBIN's (1.32 without
    D-84), the final pass about a fifth of a full pass. At 1M × 20, 1.37 times less (1.34 without).
- **To build after approval.** The prototype's code and test, and `compare_newton.py` counting
  `logistic.profile-final` among the Newton passes. On the prototype's reports it counted the profile method's passes
  as 4.
- **A note on the sandbox.** `compare_newton.py` given a point's folder also reads archived report folders beneath
  it. The sandbox's comparisons therefore name the `reports` folder itself.
- **Records.** profile-newton.md §13; DECISIONS (D-84); OI-127; plan §4; STATUS.

Evidence (assistant sandbox): documentation only in the commit. The patch applies to a fresh clone of `main` with an
identical tree; scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next: the maintainer's review of D-84.** Then its build, and the held cluster comparison (N1 to N4, widget 6
`serbin,profile,profile,serbin`, widget 7 `10`).

## Round 203 (2026-11-26): the cluster held before each timed fit

- Rounds 201 and 202 are on `main` (`e8de432`, `11659c3`). The maintainer cannot change the cluster's workers, so round
  202's fixed cluster cannot be had. The same problem arose in statcompute (taoxu2016/statcompute).
- **statcompute's answer, read and followed.**
  - `statcompute/bench/environment.py`'s `hold_at` submits rounds of sleeping tasks, eight per executor wanted, until
    the autoscaler has attached the target.
  - Its D-22 asks again just before a timed fit, because fits ran on six after the count said ten.
  - Its runner flags fits whose executor count moved.
- **PerfJob.**
  - `--hold-executors n`, with `--hold-timeout` (default 900 s) and `--hold-task-seconds` (default 15), holds the
    cluster just before the timed window. It asks once more if the count fell short, and writes `hold`: target,
    reached, `asked_again`, rounds, seconds and `before_fit`.
  - The count is the lower of the block managers' and the status tracker's, less the driver.
  - The hold restores a job description the caller had set, and is skipped in local mode.
- **`03_perf`.** Widget 7 adds `--hold-executors` to every run; giving it both ways is refused. The summary shows the
  executors held before each fit.
- **`compare_newton.py`.** A column of each fit's executors. Fit times still compare only on one unchanged count.
- **`perf-runbook.md`.** "Holding the cluster" replaces round 202's "A fixed cluster". CPU per row per pass, passes,
  bytes read and estimates remain the comparison's basis (D-76).
- **Tests.** `PerfJobSuite` gains a test: the report's `hold` in local mode (skipped, target, `before_fit` 0), a zero
  target refused, the new arguments accepted, and the loop run locally until its timeout.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode): the bench suites pass, 31 tests, `PerfJobSuite`'s 12 among them. `compare_newton.py --self-test` passes, and the
notebook parses. scalafmt is clean, and `check-engine-api.sh` passes with its self-test. The patch applies to a fresh
clone of `main` with an identical tree. Not run here: a hold on a cluster, since local mode has no executors to
attach.

**Next.** On the cluster, rerun N1 to N4 with widget 6 `serbin,profile,profile,serbin` and widget 7 `10`, sending back
every report line. OI-127's remedy is still to propose as D-84.

## Round 202 (2026-11-26): round 201 corrected for autoscaling

- Round 201 (`e2dad55`) is not yet on `main`. This round applies after it.
- **The finding.** The maintainer found that the cluster's autoscaling took most of the first fits' time: scaling the
  workers from 1 to 10.
  - The reports agree. At 5M SerBIN, run first, started on 1 executor and fitted with 3 to 4, against the profile
    method's 8. Its data check took 432 s, against 9. At 20M to 100M it started with 6 executors, against 9 or 10.
  - At 100M its cache spilled 22.8 GB to disk.
- **What is withdrawn.** Round 201's GC (30% to 48% less) and task-time (2% to 16% less) savings: they depend on the
  executors a run had. The fit times were already not compared.
- **What stands.**
  - The pass counts, the bytes read and the estimates are fixed by the algorithm and the data.
  - CPU per row per pass is steady across executor counts: pass A 36.5 µs per row on 3 to 4 executors, 37.2 at step
    2's exit; the profile pass 36.9 on 8.
  - So the CPU finding, equal at 4 iterations, and OI-127 stand.
- **`docs/parity/scale/perf-runbook.md`.**
  - A fixed cluster for the comparison: minimum workers = maximum, or autoscaling off, starting once the workers are
    up.
  - Widget 6 set to `serbin,profile,profile,serbin`.
  - Points 2 and 4 can rerun as `custom` without `--check-partitions`, since R0 held in round 201.
  - Up to about 80 minutes at 100M.
- **`scripts/compare_newton.py`** compares fit times only when every compared fit ran on one fixed executor count, the
  same for all. Otherwise it names the ranges. The self-test gains that case. On round 201's reports it declines at
  all four points.
- **Also changed.** `databricks/03_perf.py`'s hint and header; perf-results.md's round 201 entry; plan §4; STATUS.

Evidence (assistant sandbox): the script's self-test passes and the notebook parses. Round 201's and this round's
patches apply in order to a fresh clone of `main` with an identical tree; scalafmt is clean, and `check-engine-api.sh`
passes with its self-test.

**Next.** On a fixed cluster, rerun N1 to N4 with `serbin,profile,profile,serbin` for the fit times. OI-127's remedy,
the trial passes without S and r once the Newton step is below `tol`, is still to propose as D-84.

## Round 201 (2026-11-26): step 5's exit measured

- Round 200 is on `main` as `91012fa`. The maintainer sent eight reports, built from `91012fa`: points 2, 4, 8 and 10,
  each fitted by SerBIN and then by the profile method.
- **How the figures were made.** The report lines came pasted as text, not as files. Each report's fields were
  transcribed into the sandbox: the point, method, time, iterations, ℓ, the 180 estimates and standard errors, and every
  site's executions and times. `scripts/compare_newton.py` and a breakdown script then computed the figures.
  - The copies were checked: 180 values each; the estimates differ by uniform amounts (2·10⁻¹⁵ to 3.7·10⁻¹⁴ relative
    within each point), with no outlier.
  - No cluster detail is recorded.
- **The same fit.**
  - ℓ is identical to the bit at all four points.
  - T-coef worst ratios are 1.4·10⁻⁷, 2.9·10⁻⁶, 2.1·10⁻⁶ and 1.9·10⁻⁶; the largest |Δβ|/SE is 2.1·10⁻¹². Standard
    errors are within T-var, at most 1.7·10⁻⁷.
  - R0 holds at 5M and 20M for both methods, and the truth checks pass.
- **Passes and reading.** Passes: 10 to 5 at 5M, 8 to 5 elsewhere. The Newton passes read 37% to 50% less, GC 30% to
  48% less, and their task time is 2% to 16% less.
- **CPU.**
  - Newton CPU is 1.19 times less at 5M, where SerBIN took 5 iterations, and within ±3% at 20M, 50M and 100M, where
    both took 4.
  - Per row, a profile pass costs 32.0 to 37.2 µs, about pass A's 31.9 to 37.8; pass B costs 7.2 to 8.2. So five
    profile passes cost about four pass A and four pass B.
  - The fifth pass, at the converged β, forms S and r that nothing uses: OI-127.
- **Wall time is not compared.** SerBIN ran first in each pair, while the cluster scaled up (3 to 4 executors against
  8 at 5M), and at 100M SerBIN's cache spilled 22.8 GB to disk.
- **Records.** `perf-results.md` (cluster, 2026-11-26); OI-127; plan §4; profile-newton.md §12; STATUS.

Evidence (assistant sandbox): documentation only. The patch applies to a fresh clone of `main` with an identical
tree; scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next.** OI-127's remedy for the maintainer: an iteration whose Newton step is already below `tol` makes its trial
passes without S and r. That gives the same results to the bit, and should make the profile method's Newton CPU about
15% less than SerBIN's at 4 iterations. Then the default.

## Round 200 (2026-11-25): step 5's exit prepared

- Round 199 is on `main` as `ab26641`. The maintainer asked for the runbook commands and a comparison script for
  step 5's cluster exit.
- **`docs/parity/scale/perf-runbook.md`, "Comparing the logistic Newton methods".**
  - Points 2, 4, 8 and 10, step 2's exit points (5M to 100M rows at 180 features), with widget 6 set to
    `serbin,profile`.
  - Step 2's figures for each point; what to expect, from the sandbox; what to send back.
- **`databricks/03_perf.py`.**
  - Widget 6 fits a point once by each listed method. Giving both it and `--newton` is refused.
  - The summary gains a `newton` column. Where both methods ran, a line gives the profile estimates' largest shift
    in SerBIN's standard errors.
- **`scripts/compare_newton.py`.**
  - It reads report lines from text files, the notebook's pasted output included, or PerfJob report folders, plus
    step 2's reports after `--baseline`.
  - For each point it prints the fits, passes, pass CPU and fit time.
  - It checks the profile estimates against SerBIN's by T-coef and the standard errors by T-var, with the D-09 rule
    and `tolerances.conf`'s values.
  - `--self-test` checks the arithmetic.
- **Checked in the sandbox.** Two PerfJob fits at 100,000 × 20 × 200 providers, one by each method, on round 199's
  build:
  - passes 8 and 5;
  - log-likelihoods identical;
  - T-coef worst ratio 7.3·10⁻⁸, largest |Δβ|/SE 9.9·10⁻¹⁵; T-var 1.7·10⁻⁸.
- **Records.** profile-newton.md §12; plan §4; STATUS.

Evidence (assistant sandbox): the script's self-test passes, and the notebook parses as Python. The patch applies to a
fresh clone of `main` with an identical tree; scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next: the maintainer's cluster runs N1 to N4**, then the comparison against step 2's exit reports (round 185).

## Round 199 (2026-11-25): X-051 approved; step 5's build, the profile-likelihood Newton (D-83)

- Round 198 is on `main` as `1ae77cf`. The maintainer signed off X-051 as proposed, and then confirmed an addendum
  found in the build: the variances computed at the reported effects differ too. On `lfe-zero-events`, pprof_py's
  default against its tight fit differs by 6.1·10⁻⁶ in Var(β̂), 1.7·10⁻⁶ in the standard errors, and up to 75% in the
  held providers' Var(γ̂ⱼ).
- **Specifications (NN-2).** fixed-effect-estimation.md §6, §11 and §14; profile-newton.md §5 and §12.
- **Numerics.**
  - `kernels.LogisticFE.profile` solves the intercepts by safeguarded scalar Newton, then calls pass A's `schur` at
    them, so its sums are pass A's to the bit.
  - `ProfileNewton.fit` uses SerBIN's Armijo test, noise level and stopping rule.
  - `InMemoryProfilePasses` serves the tests.
- **Two choices made in the build** (profile-newton.md §12).
  - **The settle.** The bound's held intercepts are set to the final median ∓ the bound after the last pass. A pass
    uses the previous pass's median, so they would otherwise sit 10⁻⁹ to 6·10⁻⁹ from it.
  - **The shrink cap.** At most 60 shrinks per trial.
- **Engine.**
  - `LogisticOptions.newton` (`"serbin"` by default, or `"profile"`).
  - `SparkProfilePasses`, the `logistic.profile` pass, its group partials carrying pass A's sums and the intercepts.
  - `LogisticFit.innerSteps` and `cappedSolves`. `LogisticFitIO` writes format 6; versions 1 to 5 read as SerBIN.
  - `fit.newton` in the run specification and Python's API, Python's `newton`, and PerfJob's `--newton`.
- **Tests.**
  - `ProfileNewtonSuite` (4): SerBIN's fixed point at 10⁻¹²; pass A's sums to the bit; interior scores within
    10⁻¹⁰·hⱼ; the bound at the default tolerance; fewer passes.
  - `LogisticProfileSuite` (9): every logistic case at 10⁻¹³ against pprof_py's tight fit, and at the default against
    its default fit with X-051's handling; R0 and DIST-6 to the bit; persistence; validation.
  - The Python option test.
- **A test fixed, failing on `main` since round 197.** `LogisticProviderTestsMoreSuite` assumed that an exact-test z
  beyond X-024's reliable tail (|z| > 5.2) is extreme (> 37).
  - On `lfe-zero-events`, provider 446 has z of 5.53 to 5.90, and ours, pprof_py's and R's agree to six digits or
    more. The assertion now asks for |z| > 37 only where R's z is infinite, and otherwise for z beyond the reliable
    tail with R's sign.
  - Round 197 ran twelve logistic suites and not this one, so its records' claim that every logistic suite passed the
    case was wrong. It is corrected in profile-newton.md §12.
- **Golden runs.** Against `main`'s manifest, every recorded run kept its bits, and the only differences were the 15 new profile
  runs: `profile-default` and `profile-tight` for the 7 logistic cases, and `synthetic-a-profile` at 1 and 7
  partitions (R0). Written with `PPROF_GOLDEN_WRITE`, the manifest goes from 52 to 67 runs, with no existing
  value changed, and the suite passes against it.
- **Measured in the sandbox** (`perf-results.md`, "Round 199"): One core, medians of two runs each.
  - **200,000 × 180.** SerBIN takes 5 iterations, 10 passes and 16.6 s of iteration CPU; the profile method 4,
    5 and 12.5 s, 1.32 times less. Fits are 92.4 and 79.7 s.
  - **1M × 20.** SerBIN takes 4 iterations, 8 passes and 5.3 s; the profile method 4, 5 and 3.9 s, 1.34 times
    less. Fits are 42.3 and 39.0 s.
  - **The same fit.** Log-likelihoods are identical to the bit.
  - **For the cluster.** PerfJob's reports now carry the estimates and standard errors, so the exit can compare
    the methods within T-coef.
- **Records.** `DISCREPANCIES.md` (X-051 approved, with its addendum); the specifications; plan §4; STATUS.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- **numerics** 124 tests;
- **engine** 661 tests in seven batches;
- **app** 38, **bench** 30 (rerun after the report change), **testkit** 28;
- **Python** 49 on PySpark 4.1.0;
- **GoldenRunsSuite** 4 of 4 against the new manifest.

scalafmt is clean, and `check-engine-api.sh` passes with its self-test. The patch applies to a fresh clone of
`main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21 and Spark 4.0.0's jars.

**Next: step 5's exit on the cluster** (plan §4): passes and CPU per fit against step 2, and converged estimates
within T-coef of SerBIN's, with `--newton profile` against SerBIN on the same points.

## Round 198 (2026-11-25): X-051 proposed, step 5's discrepancy

- Round 197 is on `main` as `6e8dce7`.
- **pprof_py's `at_bound`** (`pprof_py/inference/standardized.py`, at `9320766`).
  - It flags every provider without events or with only events, and any within 0.1 of the clamp (its C35).
  - SerBIN's code already does the same (`LogisticFE`, `degenerate || |γ − med| ≥ bound − 0.1`). That is why all 22
    providers are flagged at the default tolerance although they are short of the bound.
  - fixed-effect-estimation.md §5 described only the second clause and is corrected, as is profile-newton.md §3.
- **X-051**, in `DISCREPANCIES.md`, class C, proposed. At the default tolerance, the references' SerBIN can stop before
  providers without events reach the bound, and the profile method reports the bound.
  - **Measured on `lfe-zero-events`.** Both references stop after 9 iterations: pprof_py's 0.61 to 1.40 short, R
    pprof's up to 1.3988. Their tight fits reach the bound in 13.
  - **Between pprof_py's default and tight fits.** ℓ differs by 0.0064 (8·10⁻⁷ relative), AIC and BIC by 0.013, β by
    4.8·10⁻¹⁰, and the other providers' effects by 1.2·10⁻⁹.
  - **Proposed handling.** With `newton = "profile"`, the default-tolerance tests take the degenerate providers'
    effects, ℓ, AIC and BIC from the tight references, compare the rest with the default references, and skip
    iteration counts. SerBIN keeps the references' default behaviour.
- **Records.** `DISCREPANCIES.md`; fixed-effect-estimation.md §5; profile-newton.md §3, §5, §9 and §12; plan §4;
  STATUS.

Evidence (assistant sandbox): documentation only. The patch applies to a fresh clone of `main` with an identical
tree; scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next: the maintainer's sign-off on X-051.** Then step 5's build.

## Round 197 (2026-11-25): D-83 approved; step 5's fixture, `lfe-zero-events`

- Round 196 is on `main` as `dd6b96b`. The maintainer approved step 5's specification; the message read "D-8", taken
  as D-83, the decision asked about.
- **The fixture** (`profile-newton.md` §9 and §12).
  - **The case.** `lfe-zero-events` follows the study's probe: 500 providers of 55 rows and 100 of 25, 30,000 rows,
    with intercepts around −3.5. 22 providers have no events by chance.
  - **The generator.** `logistic_fixtures.py` gained `intercept`, whose default leaves every other case's bits
    unchanged, and `natural_degenerate`.
  - **The environment.** `poibin` 1.6 was installed from its pinned commit. The 25 files of the existing logistic
    cases regenerated byte for byte.
- **X-051 shows in it.** pprof_py's default stops after 9 iterations with the 22 providers 0.61 to 1.40 short of the
  bound; its tight fit reaches the bound in 13. β agrees between the two within 4.8·10⁻¹⁰.
- **Earlier designs that failed.** Designating 73 providers without events, as the study's count suggested, did not
  show X-051. The study's low event rates do.
- **For the discrepancy round.** pprof_py flags the 22 providers `at_bound` although they are short of the bound.
- **Calibration.** 36 rows, all within class.
- **Suites.** The logistic suites take cases from the manifest. All 12 fixed-effect suites pass with SerBIN, 105
  tests.
- **Golden runs.** The logistic golden runs take cases from the manifest, so two runs were added: the new case
  at default and tight options. Written with `PPROF_GOLDEN_WRITE`, the manifest goes from 50 to 52 runs, with no
  existing value changed, and the suite passes against it.
- **Records.** D-83; `profile-newton.md`'s status and §12; plan §4; STATUS.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- The engine's tests compile with the build's flags. scalafmt is clean, and `check-engine-api.sh` passes with its
  self-test.
- The 12 logistic fixed-effect suites pass, 105 tests. `GoldenRunsSuite` passes in write mode and against the new
  manifest, 4 tests each, and the testkit suites pass, 28, `FixturesSuite`'s manifest checksums among them.
- No module's main code changed, so the other suites were not rerun.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, Spark
  4.0.0's jars, and the Python tests.

**Next: the discrepancy round** (D-83 §10). Read pprof_py's `at_bound` rule, then register X-051 with this fixture's
evidence.

## Round 196 (2026-11-25): step 5's specification, logistic profile-likelihood Newton (D-83 proposed)

- Round 195 is on `main` as `c3883fa`. The maintainer asked for step 5's specification next.
- **`docs/spec/logistic/profile-newton.md`** (Draft), for approval as D-83, following study §4.3.
  - **The pass.** Each provider's intercept is solved in its task, by scalar Newton with halving, within the previous
    pass's median ∓ `bound`. Providers without events, or with only events, are held at the bound. The pass returns
    SerBIN's pass A sums (S, r, ℓ) and the solved γ.
  - **The driver.** Δβ = S⁻¹r, SerBIN's reduced right-hand side, not the plain profile score: bounded providers make
    them differ, and the study found the plain score converging outside T-coef. SerBIN's line search and convergence
    run on ℓₚ.
  - **Passes.** One per iteration, plus one per rejected trial, against SerBIN's two plus one per eight rejected step
    lengths.
  - **The fixed point is SerBIN's,** so converged parity holds. Lockstep parity does not apply, as the maintainer
    accepted on 2026-11-13.
  - **X-051, to register.** At the default tolerance, providers without events report the bound, where SerBIN can
    stop up to 2.4 short of it.
  - **An option**, `LogisticOptions.newton = "profile"`. SerBIN stays the default until step 5's exit.
  - **Rounds.** The fixture `lfe-zero-events` (30,000 rows, 600 providers, about 12% without events, from the pinned
    environment); the discrepancy; the build; the cluster's measurement.
- **What was read:**
  - plan §4's step 5 and §6.3, on comparing changed iterates at convergence;
  - study §4.3;
  - fixed-effect-estimation.md §2, §5, §6, §9 and §11;
  - the logistic fixtures, which carry pprof_py references at the default and a tight tolerance;
  - `LogisticOptions`;
  - the discrepancy register, which ends at X-050.
- **Records.** D-83 (Proposed); plan §4; STATUS.

Evidence (assistant sandbox): documentation only. The patch applies to a fresh clone of `main` with an identical
tree; scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next: the maintainer's review of D-83.** Then step 5's fixture round.

## Round 195 (2026-11-25): D-82 approved and built, a threshold for Cox aggregation

- Round 194 is on `main` as `3a6c921`. The maintainer approved D-82 as written.
- **`CoxOptions.aggregateAboveBytes`.** It defaults to 256 MiB and must not be negative. Planning counts a stratum as
  a candidate for per-time aggregates only when its rows exceed one block and rows · 8(p + 4) exceeds the option.
  Smaller strata keep one block, as before step 4.
- **Where it is set.**
  - `CoxFitIO` writes format version 7, and versions 1 to 6 read the default.
  - `RunSpec` reads `fit.aggregateAboveBytes`, Python's `CoxPH` takes `aggregate_above_bytes`, and PerfJob takes
    `--aggregate-above-bytes`.
- **Tests.**
  - `CoxAggregationSuite`, the golden runs' aggregated pairs and `CoxLayoutSuite`'s many-block tests force aggregation
    with small blocks, so they set the option to 0. Their bits and coverage stay.
  - New tests: the default keeps `lt-unstratified` in one block, with the default fit's bits; aggregation starts
    exactly above the threshold; a negative value is refused; with the default, the skewed-strata test's 400-row
    stratum keeps one block (15 blocks); and the Python option reaches the fit options.
- **Records.** D-82 (Accepted); `per-time-aggregates.md` §2a and §11; plan §4; OI-126; STATUS.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- Every module compiles with the build's flags. scalafmt is clean, and `check-engine-api.sh` passes with its
  self-test.
- Every suite passes:
  - numerics, 120 tests;
  - engine, 645 tests in seven batches;
  - app 38, bench 30 and testkit 28;
  - the Python tests on PySpark 4.1.0, 48.
- `GoldenRunsSuite` passes against the existing manifest, 4 tests: the aggregated pairs now set the threshold to 0, so
  their bits stay.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, Spark
  4.0.0's jars, and the Python tests on PySpark 4.0.0.

**Next: step 5** (plan §4): logistic profile-likelihood Newton stepping through SerBIN's reduced system, specified
first (NN-2).

## Round 194 (2026-11-25): a threshold for aggregation (D-82 proposed)

- Round 193 is on `main` as `3daa2a5`. The maintainer left the next step to the assistant. This refinement comes
  before step 5: it removes the mid-size slowdown step 4 introduced, and it is small.
- **`per-time-aggregates.md` §2a** (proposed as D-82). A stratum is aggregated only when its covariates, rows ·
  8(p + 4) bytes, exceed `CoxOptions.aggregateAboveBytes`, default 256 MiB, in addition to D-81 §2's conditions.
  Smaller strata keep one block and are swept, as before step 4.
- **The evidence: step 4's exit, on one executor.**
  - At 192 MB and 368 MB, aggregation cost 4.9 and 3.1 times the sweep's CPU per row, and the fits took 48% and 21%
    longer.
  - The sweep's heap reached 1.13 and 1.73 GB of 2.2.
  - At 29 GB only aggregation runs.
  - The default keeps whole blocks near 1.3 to 1.6 GB of heap. It is about 182,000 rows at 180 features and 1.4M at
    20.
- **The option**, when built:
  - persisted by `CoxFitIO` as a nullable field, defaulted for older fits;
  - PerfJob's `--aggregate-above-bytes`;
  - tests and golden runs that force aggregation set it to 0, so their bits stay.
- **Records.** D-82 (Proposed); plan §4; OI-126; STATUS.

Evidence (assistant sandbox): documentation only. The patch applies to a fresh clone of `main` with an identical
tree; scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next: the maintainer's review of D-82**, then its build (one round), then step 5.

## Round 193 (2026-11-25): step 4's exit complete, agreement with the sweep

- Round 192 is on `main` as `6da406d`. The maintainer ran the agreement points on round 191's build: two
  unstratified points, each aggregated and in one block.
- **The budget.** The first one-block runs used `--budget-bytes 1000`, as the previous reply advised, and stopped at
  once: the budget also bounds each reduction group's partial (1,856 bytes at 20 features, 131,776 at 180). The
  budgets were then checked in the sandbox and rerun:
  - 100,000 bytes at 20 features;
  - 1,000,000 at 180.
- **Agreement.** The log-likelihoods print identically, and max |z| agrees within 2·10⁻¹⁴:
  - 1M × 20: 46 blocks against 1;
  - 250,000 × 180: 88 blocks against 1.
- **Step 4's exit is complete.** It took this and round 192's unstratified 20M-row fit on every executor.
- **The cost at these sizes (OI-126).** On one executor, the aggregated evaluation needed 4.9 and 3.1 times the
  sweep's CPU per row, and the fits took 48% and 21% longer. Each reduction group shuffles a stratum's whole per-time
  totals, whatever its size, so D-81 §2's rule is generous for strata an executor could sweep. A refinement would be
  the maintainer's change to D-81.
- **Records.** `perf-results.md`; plan §4; `per-time-aggregates.md` §11; OI-126; STATUS. Every figure was computed
  from the reports' JSON, and no cluster-identifying detail was recorded.

Evidence (assistant sandbox): documentation only, apart from four sandbox PerfJob fits that checked the budgets. The
patch applies to a fresh clone of `main` with an identical tree; scalafmt is clean, and `check-engine-api.sh` passes
with its self-test.

**Next: step 5** (plan §4): logistic profile-likelihood Newton stepping through SerBIN's reduced system, specified
first (NN-2). Alternatively, OI-126's refinement of D-81 §2.

## Round 192 (2026-11-25): step 4's exit, the unstratified fit

- Round 191 is on `main` as `0814d9a`. The maintainer ran step 4's exit fit on it: `--model cox --rows 2e7 --features
  180 --providers 8000 --strata none`, off-heap, on Spark 4.0.
- **The fit.** 704.7 s, 3 iterations, converged, max |z| 2.73. Its one stratum spread over 7,021 blocks in 502 groups,
  on up to ten executors (utilization 0.48). Before step 4 that stratum was one 29 GB block and could not run.
- **Per row per evaluation.** 42.0 µs of CPU: 6.7 in pass 1 and 35.3 in pass 2, 1.24 times the stratified sweep at
  20M rows.
  - Pass 1's shuffle was 1.24 GiB per evaluation, as the specification estimated.
  - Peak task memory was 256 MiB; executor heaps reached 1.79 GiB of 2.2.
- **Where the time went.** Pass 2 took 41% of the fit, the build 35% and pass 1 15%.
- **OI-126.** Pass 1 is 16% of the evaluation on the cluster, so its sandbox cost matters less.
- **Still to run** for step 4's exit: agreement with the stratum sweep on the cluster, at a size both can run. That is
  the same point twice, once as it is and once with `--budget-bytes 1000`, which keeps the stratum in one block and
  sweeps it.
- **Records.** `perf-results.md` ("2026-11-25"); plan §4; `per-time-aggregates.md` §11; OI-03 and OI-126; STATUS.
  Every figure was computed from the report's JSON, and no cluster-identifying detail was recorded.

Evidence (assistant sandbox): documentation only. The patch applies to a fresh clone of `main` with an identical
tree; scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next: the two agreement runs on the cluster.** Then step 5, per plan §4.

## Round 191 (2026-11-23): the baseline, residuals and robust variance of aggregated strata (step 4, D-81)

- Round 190 is on `main` as `c74247a`.
- **Specifications first (NN-2).** These record it:
  - the baseline's §6 and the residuals' §4;
  - first-slice §6, and ADR-0004's amendment, which no longer keeps robust fits whole;
  - `per-time-aggregates.md` §11, as built.
- **Numerics** (`CoxAggregates`). From per-time totals:
  - `baseline`, the increments of `CoxStratum.baseline`, at centre zero;
  - `residualTables`, the per-time tables of `CoxResiduals`, with H and G as running Neumaier totals;
  - `residuals`, `CoxResiduals`' per-row arithmetic on those tables.
- **Engine.**
  - **`CoxAggregation.totals`** gathers the aggregated strata's per-time totals at any β and centre, through pass 1's
    shuffle.
  - **The baseline** joins driver rows for those strata, which their blocks skip.
  - **The residuals and robust meat** take the strata's residual tables, through `CoxKernel`'s `residualsOfGroup`.
  - **Robust and clustered fits** now aggregate. For them and for residuals, the budget counts the residual tables:
    4p + 5 numbers per event time.
  - **Unchanged.** The reference point and the measures build their working sets as before.
- **Tests.**
  - **`CoxAggregatesSuite`** (5): the baseline and the residuals from parts match the whole-stratum kernels within
    10⁻¹².
  - **`CoxAggregationSuite`** (18): on many blocks, the baseline and residuals match the whole stratum's within
    10⁻¹², and robust fits within 10⁻⁹.
  - **`CoxLayoutSuite`.** The skewed test's robust fit now aggregates (24 blocks). Its bitwise test of robust fits
    and baselines across partitions passes through the aggregated paths.
- **Not measured** in the sandbox this round. These outputs are not part of step 4's exit.
- **Records.** The specifications, ADR-0004, plan §4, OI-03, STATUS.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- Every module compiles with the build's flags. scalafmt is clean, and `check-engine-api.sh` passes with its
  self-test.
- Every suite passes:
  - numerics, 120 tests;
  - engine, 643 tests in seven batches;
  - app 38, bench 30 and testkit 28;
  - the Python tests on PySpark 4.1.0, 47.
- `GoldenRunsSuite` passes against the existing manifest, 4 tests, with no re-baselining.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, Spark
  4.0.0's jars, and the Python tests on PySpark 4.0.0.

**Next: step 4's exit on the cluster** (plan §4): an unstratified 20M-row fit using every worker, and agreement with
the stratum sweep within T-fn at a size both can run. Then step 5, per the plan.

## Round 190 (2026-11-23): Cox per-time aggregates, the evaluation (step 4's build, D-81)

- Round 189 is on `main` as `b89f0d2`.
- **The build is split in two.**
  - This round: strata larger than a block in the fit and in function-level evaluation.
  - Round 191: their baseline, residuals and robust variance.
- **Specifications first (NN-2).** These record it: first-slice §6, an amendment to ADR-0004, and
  `per-time-aggregates.md` §11 as built. PROJECT_CONTEXT §6.6's "until TimeRange exists" is noted on OI-30, for its
  next revision.
- **Numerics.** `CoxTimeTotals` holds a stratum's per-time Δ₀, Δ₁, D, d, T₀ and T₁, as Neumaier sums per element, and
  its events' Σwη and Σwx. `CoxAggregates.evaluate` is the driver's step: suffix sums, ℓ, U, M, hazards, and cumulative
  hazards with sums and compensations apart. `CoxAggregates.gram` is pass 2.
- **Planning and layout.**
  - **The grids.** For each stratum with more rows than a block, one job counts distinct exit and entry times. Strata
    are taken in key order while their totals fit `driverBudgetBytes`, and a second job collects their grids.
  - **The plan.** `LayoutPlan.create` takes a `split` set, empty by default; a split stratum takes ⌈rows / target⌉
    blocks ahead of the shared ones.
  - **Placement.** A split stratum's rows reach those blocks by `xxhash64` of their content and identifier, because
    identifiers are 0 without `rowId` or `rowKey`.
  - **Unchanged.** Every other plan and every fit without a split stratum is as before, bit for bit.
- **The evaluation** (`CoxAggregation`).
  - Pass 1 (`cox.evaluate`) emits each reduction group's swept partial, and per-time totals in records of 256 grid
    times. A shuffle folds those by stratum and record, in group order.
  - The driver evaluates each stratum, and pass 2 (`cox.gram`) forms G.
  - The sum takes swept partials in group order, then aggregated strata.
  - The summary counts a split stratum once among strata without events.
- **Until round 191.** A robust or clustered fit, and the baseline, residuals, reference point and measures, keep
  whole strata, so nothing that works today refuses.
- **Tests.**
  - **Numerics.** `CoxAggregatesSuite` (3): split into 1, 3 or 7 parts, it matches the sweep within 10⁻¹².
  - **`CoxAggregationSuite` (10).**
    - The unstratified cases on 2 KB blocks, spread over up to 139 blocks, match pprof_py and R at their classes.
    - Aggregated and swept evaluations agree within 10⁻¹².
    - Fits are identical to the bit across partitions and reversed input.
    - The budget's fallback is identical to the default fit.
  - **`LayoutPlanSuite`.** One new test for split plans.
  - **`CoxLayoutSuite`.** Its skewed-strata test now expects D-81's layout: 24 blocks, with a robust fit keeping 15.
- **Golden runs.** Against round 189's manifest every existing run matched to the bit, and the only differences were
  the two new aggregated runs: `lt-unstratified` under Efron and `rc-unstratified` under Breslow, on 2 KB blocks at 1
  and 7 partitions. The manifest goes from 48 to 50 runs, with no existing value changed. The suite passes against it.
- **Measured in the sandbox** (`perf-results.md`, "Round 190"): one stratum of 200,000 rows at 20 features,
  Breslow and Efron, and 50,000 rows at 180 features, against round 189's one-block sweep.
  - The log-likelihood's bits match.
  - On one core the two passes cost 2.2 to 2.4 times the sweep's CPU, fits take 45% to 60% longer, and planning adds
    about 2 s. The gain, every block's task instead of one, needs the cluster: step 4's exit.
  - Pass 1 costs about as much as the whole sweep at 180 features. It uses Neumaier sums per element where §5
    describes plain per-block sums, and it subtracts entries at time 0 needlessly: OI-126, new.
- **Records.** The specifications, ADR-0004, plan §4, OI-03, OI-30 and OI-126 (new), STATUS.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- Every module compiles with the build's flags. scalafmt is clean, and `check-engine-api.sh` passes with its
  self-test.
- Every suite passes:
  - numerics, 118 tests;
  - engine, 635 tests in seven batches;
  - app 38, bench 30 and testkit 28;
  - the Python tests on PySpark 4.1.0, 47.
- `GoldenRunsSuite`: against round 189's manifest, the only differences were the two new runs. Then the write and the
  check against the new manifest, 4 tests each.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, Spark
  4.0.0's jars, and the Python tests on PySpark 4.0.0.

**Next: round 191**, the baseline, residuals and robust variance of aggregated strata (D-81 §6). Then step 4's exit on
the cluster: an unstratified 20M-row fit.

## Round 189 (2026-11-23): D-81 approved; step 4's fixture, `lt-unstratified`

- Round 188 is on `main` as `64c8247`. The maintainer approved step 4's specification. His message read "D-8", taken
  as D-81, the decision asked about. D-81 is accepted, and the specification is marked approved.
- **The fixture** (`per-time-aggregates.md` §8 and §11).
  - **Generation.** `lt-unstratified` (seed 8) holds 5,000 rows, one stratum, times 1 to 60, weights, offsets and
    truncation. It was generated with the pinned environment.
  - **Reproducibility.** In the same run, the 28 files of the seven existing Cox cases matched the manifest byte for
    byte. Only the new case's four files and its manifest entries were added.
  - **What it holds.** A grid of 60 times; 56 event times and 3,675 events, the largest tie 401; 1,914 late entries.
- **Calibration.** The case adds 22 rows to `docs/parity/cox-calibration.md`, all within class, and every family
  passes.
- **Suites.** The case joins `CoxFixtures.Cases`, the lists of the baseline, measures, provider-test, residual and
  robust suites, and the weighted-with-offsets lists of the measures, layout and baseline-reference suites. Every Cox suite passes with it: 11 suites, 280
  tests.
- **Golden runs.** Four new runs: two tie methods at default and tight options. The manifest was written with `PPROF_GOLDEN_WRITE`: every value of the 44
  recorded runs is unchanged, and the suite passes against it.
- **Mistakes caught in the sandbox, not in the patch.**
  - A first edit of the suite lists failed, because `CoxFixtures` holds the same pattern twice.
  - A scalafmt call without file arguments reformatted seven probe files under `docs`. They were reverted, so the patch
    leaves them unchanged.
  - The test chain was stopped and restarted, so its results come from the final files.
- **Records.** D-81; the specification's status and §11; plan §4; the parity matrix; STATUS.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- The engine's tests compile with the build's flags. scalafmt is clean, and `check-engine-api.sh` passes with its
  self-test.
- Every Cox suite passes: 11 suites, 280 tests. `GoldenRunsSuite` passes in write mode and against the new manifest,
  4 tests each, and the testkit suites pass, 28.
- No module's main code changed, so the other modules' suites were not rerun.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, Spark
  4.0.0's jars, and the Python tests.

**Next: step 4's build round** (D-81 §9). The specification amendments come first, then the planner's time counts and
stratum splitting, the two passes, the driver's per-time evaluation, the outputs, the tests and new golden runs.

## Round 188 (2026-11-23): step 4's specification, Cox per-time aggregates (D-81 proposed)

- Round 187 is on `main` as `1ba99f6`.
- **OI-125.** The maintainer deferred it to step 6 (2026-11-23). Step 4 goes ahead.
- **`docs/spec/cox/per-time-aggregates.md`** (Draft), for approval as D-81. It follows study §4.2:
  - **The rule.** A stratum larger than a block is aggregated when its per-time totals fit the driver's budget, at
    p + 3 numbers per time under Breslow and 2p + 4 under Efron. The events' Σwη and Σwx are summed once per stratum,
    not per time.
  - **The layout.** Its rows split over blocks by row identifier, with no sort.
  - **The evaluation.** Pass 1 sums net exits minus entries, and the events, by time. The totals fold in groups, then
    by a shuffle keyed by stratum and time. The driver takes the suffix sums, ℓ, U, the hazards and M. Pass 2 forms
    the weighted Gram from the broadcast cumulative hazards (D-80).
  - **Outputs.** The baseline, residuals and robust variance are built in step 4. Anything else needing a whole
    stratum refuses aggregated strata.
  - **Validation.** Function-level agreement with the sweep within T-fn; every Cox fixture with aggregation forced; a
    new unstratified, gridded, truncated fixture; new golden runs, the existing ones keeping their bits. The exit is
    an unstratified 20M-row fit on the cluster.
- **Records.** D-81 (Proposed); plan §4; OI-03, OI-30 and OI-125; STATUS.

Evidence (assistant sandbox): documentation only. The patch applies to a fresh clone of `main` with an identical
tree; scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next: the maintainer's review of D-81.** Then step 4's fixture round.

## Round 187 (2026-11-23): step 3's exit on the cluster

- Round 186 is on `main` as `c3bbc66`. The maintainer ran step 3's exit on it: S5, S6 and points 7 and 9 (Cox, 5M to
  100M rows, 180 features), off-heap, on Spark 4.0. Every truth check passed, and the log-likelihoods print exactly as
  on round 184's build.
- **Cox evaluation's CPU per row.**
  - 55.5 → 31.6 µs at 5M, 50.1 → 33.8 at 20M, 42.5 → 33.4 at 50M, and 48.4 → 32.2 at 100M: 1.27 to 1.76 times less.
  - The sandbox measured 1.28 times on data with few ties and no entry times.
- **Fits.** Cox at 100M took 745.3 s against 986.0, and 438.6 against 467.4 at 50M. S5 ran on one executor and S6 on
  one to five, so their wall times do not compare.
- **Rebuilt partitions (OI-123).** At 100M the evaluations read 5.78 GiB of shuffle, against 22.96 before.
- **Step 3's exit.**
  - The plan asks for Cox CPU per row, now measured, and parity at the three levels. Those levels are function-level,
    lockstep and end-to-end (PROJECT_CONTEXT §9.2), and they hold in the Cox fixture suites and the golden runs.
  - The plan's step 3 also lists the ℓ-only evaluation of halved steps, at low priority. It is not built, and no
    profile has shown a halving: OI-125, new.
- **Records.** `perf-results.md` ("2026-11-23"); plan §4; `weighted-gram.md` §13; OI-123 and OI-125; STATUS. Every
  figure was computed from the reports' JSON, and no cluster-identifying detail was recorded.

Evidence (assistant sandbox): documentation only. The patch applies to a fresh clone of `main` with an identical
tree; scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next: the maintainer's choice on OI-125**, then step 4, per-time aggregates (plan §4).

## Round 186 (2026-11-22): the Cox weighted-Gram information (step 3's kernel, D-80)

- Round 185 is on `main` as `f18e528`.
- **Specifications first (NN-2).** These now state the weighted-Gram information:
  - first-slice §6 (with its summation-order discrepancy row);
  - efron-weights-offsets §5, which needs no D₂;
  - counting-process-baseline, where removals touch only S₀ and S₁;
  - ADR-0006, in a new amendment.
- **`CoxStratum.add`** (`weighted-gram.md` §4 and §13).
  - **Pass 1** keeps the operations behind ℓ and U. It keeps no S₂ or D₂, adds each step's rank-one term a·m̄m̄ᵀ to
    a chunked sum M, and records each event time's hazard and Efron correction, computed as the residuals do.
  - **The hazards.** Cumulative hazards keep their Neumaier sums and compensations apart.
  - **Pass 2** takes each row's Λᵢ as a compensated difference and adds ωᵢxᵢxᵢᵀ to a chunked sum G; I = G − M.
  - **Zero hazards.** A row whose hazard is exactly zero adds nothing, so an overflowed risk score in an event-free
    stratum cannot turn 0 × ∞ into NaN.
- **Tests.**
  - Round 182's kernel stays in the test tree as `CoxStratumS2`. `CoxGramSuite` (3 tests) finds ℓ and U identical to
    it to the bit, and the information within 10⁻¹³ scaled, over ten configurations.
  - Against exact BigDecimal references, Breslow and Efron with late entries, including short late intervals in a
    long stratum, the information is within 10⁻¹³.
  - The existing Cox kernel tests pass unchanged: finite differences, truncation, centring, records.
- **D-78's comparison** with round 185's manifest: every fixed-point log-likelihood and
  score of the 30 Cox runs is identical to the bit, and their information within 1.5·10⁻¹⁵ scaled, against 10⁻¹³.
  Converged values are within 1.2·10⁻¹⁵, the converged log-likelihood identical in all 44 runs; counts and flags are
  identical; every logistic quantity is identical. The new manifest is in this commit.
- **Measured in the sandbox** (`perf-results.md`, "Round 186"): evaluation's CPU per row fell 1.28 times with
  Breslow ties (16.4 to 12.9 µs) and 1.38 times with Efron (19.7 to 14.3 µs) at 180 features, with identical
  log-likelihood bits; at 20 features it did not change beyond noise. PerfJob's data have few ties and no entry times;
  the probe's larger gains for heavy ties and truncation (up to 2.4 times) are not exercised here.
- **Records.** The specifications and ADR-0006; `weighted-gram.md` §13; plan §4; STATUS.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- Every module compiles with the build's flags. scalafmt is clean, and `check-engine-api.sh` passes with its
  self-test.
- Every suite passes:
  - numerics, 115 tests, among them `CoxGramSuite`;
  - engine, 62 suites and 593 tests;
  - app 38, bench 30 and testkit 28;
  - the Python tests on PySpark 4.1.0, 47.
- `GoldenRunsSuite` passes its D-78 comparison with round 185's manifest, its write, and its check against the new
  manifest, 4 tests each.
- On Spark 4.0.0's jars, `GoldenRunsSuite` and `CoxGramSuite` pass, 7 tests.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, and
  the Python tests on PySpark 4.0.0.

**Next: step 3's exit on the cluster** (plan §4): Cox evaluation's CPU per row, and parity at all three levels. Then
step 4, per-time aggregates.

## Round 185 (2026-11-22): step 2's exit on the cluster

- Round 184 is on `main` as `2f084b5`. The maintainer ran step 2's exit on it: S2–S8 and points 7 and 9, off-heap, on
  Spark 4.0. Every truth check passed, with max |z| 3.15 or less.
- **CPU per row of the heaviest pass, at 180 features.**
  - Logistic pass A: 86.7 → 37.2 µs at 5M, 85.9 → 36.5 at 20M, 83.3 → 31.3 at 50M, and 81.0 → 30.4 at 100M (2.33 to
    2.66 times less).
  - Cox evaluation: 127.6 → 55.5 at 5M and 112.5 → 50.1 at 20M (round 163's off-heap runs), then 103.6 → 42.5 at 50M
    and 101.7 → 48.4 at 100M (round 161's disk-only runs).
  - At 20 features: 2.6 → 1.6.
  - The sandbox predicted 2.5 to 2.75.
- **Fits.** From 20M rows up, fits take 11% to 70% less time:
  - logistic at 100M: 3,934.9 → 1,195.4 s;
  - Cox at 100M: 1,677.5 → 986.0 s, so OI-118 is closed.

  At 5M rows wall times do not compare: S2 started on one executor (utilization 0.43), and S3 is small.
- **At 100M rows, against S8 on round 177's build.**
  - Shuffle reads fell from 83.9 to 21.3 GiB, and pass A's time outside CPU and GC from 24.9% to 9.2%.
  - The cache's peak fell from 170.0 to 64.4 GiB.
  - Partitions are still rebuilt: Cox's evaluations read 23.0 GiB of shuffle (OI-123, open).
- **Time shares at 100M.** Cox: evaluation 71%, build 21%. Logistic: pass A 37%, build 17%, pass B 14%, variance
  12%, summaries 10%.
- **Records.** `perf-results.md` ("2026-11-22"); plan §4; the note's §11; OI-118 (closed) and OI-123; STATUS. Every
  figure was computed from the reports' JSON, and no cluster-identifying detail was recorded.

Evidence (assistant sandbox): documentation only. The patch applies to a fresh clone of `main` with an identical
tree; scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next: step 3's kernel round** (D-80 §10). The Cox evaluation is now 71% of a 100M fit.

## Round 184 (2026-11-22): D-80 approved; step 3's fixture, `lt-heavy-ties`

- Round 183 is on `main` as `44b9201`. The maintainer approved step 3's specification as written: D-80 is accepted,
  and the specification is marked approved.
- **The fixture** (`docs/spec/cox/weighted-gram.md` §9 and §13).
  - **Generation.** `lt-heavy-ties` (seed 7) is Efron ties with truncation: 600 rows, 3 features, 10 strata, times 1
    to 8, weights and offsets. `reference/fixtures/generate.py` generated it with the pinned environment: R 4.3.3 with
    survival 3.5-8, pprof_py `9320766`, and the requirements file.
  - **Reproducibility.** In the same run, the 24 files of the six existing Cox cases regenerated byte for byte against
    the committed manifest. Only the new case's four files, and its manifest entries, were added.
  - **What it holds.** Of its 54 event times, 38 tie two or more events, the largest 38. 86 rows enter after time 0,
    77 of them at an event time of their stratum. The specification said half the rows enter late; the "As built"
    note gives these figures.
- **Calibration.** `docs/parity/cox-calibration.md`, regenerated by `calibrate.py`, gains the case's 22 rows, all
  within class. pprof_py against R agrees at ratios of 0.003 or less, and the negative controls fail by at least 4,650
  times their tolerance. Every other calibration table regenerated unchanged.
- **Suites.** The case joins `CoxFixtures.Cases`, so `CoxPHSuite` and the golden runs pick it up. It also joins the
  lists of the baseline, measures, provider-test, residual, robust, baseline-reference and layout suites. Every Cox suite passes with it: 11 suites, 249
  tests.
- **Golden runs.** Four new runs, two tie methods at default and tight options. The manifest was written with `PPROF_GOLDEN_WRITE`: every value of the 40 recorded runs is
  unchanged, it gains 80 lines and changes none, and the suite passes against it.
- **Records.** D-80; the specification's status and §13; plan §4; the parity matrix; STATUS.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- The engine's tests compile with the build's flags. scalafmt is clean, and `check-engine-api.sh` passes with its
  self-test.
- Every Cox suite passes: 11 suites, 249 tests. `GoldenRunsSuite` passes in write mode and against the new manifest,
  4 tests each, and the testkit suites pass, 28. The first check after installing the manifest ran against the build's
  stale copy and reported the four new runs as not recorded; rebuilt, it passed.
- No module's main code changed, so the other modules' suites were not rerun.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, Spark
  4.0.0's jars, and the Python tests.

**Next: step 3's kernel round.** The specifications come first (NN-2), then `CoxStratum.add` in the weighted-Gram form
and the numerics tests, re-baselined under D-78. Step 2's exit results from the cluster are awaited.

## Round 183 (2026-11-22): step 3's specification, the Cox weighted-Gram information (D-80 proposed)

- Round 182 is on `main` as `2138485`. The maintainer runs step 2's exit measurement on the cluster next. The runs
  were clarified in chat: S2–S8 and points 7 and 9 on round 182's build, with off-heap storage, compared with the
  earlier off-heap runs.
- **`docs/spec/cox/weighted-gram.md`** (Draft), for approval as D-80.
  - **The identity.** I(β) = Σᵢ ωᵢxᵢxᵢᵀ − Σₜ Σₛ aₜm̄ₜₛm̄ₜₛᵀ, with ωᵢ = rᵢ(Λᵢ − ψᵢ): Λᵢ the cumulative hazard over row
    i's at-risk interval, and ψᵢ the Efron correction of tied events. Both are exactly what `CoxResiduals` computes.
  - **The algorithm.** The sweep keeps S₀ and S₁ but no S₂, and puts the rank-one terms in a chunked sum M. A second,
    in-memory pass puts ωᵢxᵢxᵢᵀ in a chunked sum G, and I = G − M. Removals cost O(p).
  - **Late entries.** Λᵢ is a compensated difference of the cumulative hazard's sum and compensation (Sterbenz), so
    they keep relative accuracy.
  - **The fixture.** A new case, `lt-heavy-ties`, gives the Efron ties with truncation that plan §4 asks for; the
    present truncated cases seldom tie two deaths in a stratum.
  - **Rounds.** The fixture, then the kernel with the specification amendments under D-78, then the cluster's
    measurement.
- **A probe** (`docs/spec/cox/weighted-gram-probe/GramProbe.scala`) compared the weighted-Gram information with round
  182's kernel on one stratum of 20,000 rows at 180 features, in the sandbox:
  - Breslow: 1.11 times faster;
  - Efron: 2.13 times;
  - with 40% of the rows truncated: 1.49 (Breslow) and 2.43 (Efron).

  Agreement was 3.0·10⁻¹⁶ to 4.5·10⁻¹⁶, scaled, which also checks the Efron and truncation derivation.
- **Records.** D-80 (Proposed); plan §4's step 3; STATUS.

Evidence (assistant sandbox, JDK 17):
- The round adds documentation and a probe outside every module, so no suite was run.
- The probe was compiled against round 182's numerics classes. Its output is in the evidence log.
- The patch applies to a fresh clone of `main` with an identical tree. scalafmt is clean, and `check-engine-api.sh`
  passes with its self-test.

**Next: the maintainer's review of D-80.** Then the fixture round, which needs the reference environment, and step 2's
exit results when they come.

## Round 182 (2026-11-21): chunked compensated sums, re-baselined under D-78 (step 2, round D)

- Round 181 is on `main` as `cb6f8c1`.
- **Amendments first (NN-2).** The Cox specifications (`first-slice.md` §6, `counting-process-baseline.md`,
  `efron-weights-offsets.md` §5), the logistic one (`fixed-effect-estimation.md` §11) and ADR-0006 state the chunked
  sums. Their discrepancy rows stay in class D.
- **The sums** (`step2-chunks.md` §5).
  - `Summation.ChunkedVector` adds terms in plain arithmetic to a pending chunk, folded into Neumaier totals every
    `ChunkLength` = 256 terms.
  - It covers the logistic Schur complement of pass A, the variance pass and the score test (one term per row, across
    the block's providers), the co-moments, and Cox's S₂ (one term per row added or removed; reads add the pending
    chunk) and information (one term per event time or Efron step).
  - The inner loops index as the probe vectorized. Each term's arithmetic, and every other sum, is unchanged.
- **Re-baselining under D-78 and D-79.**
  - **The comparison.** `GoldenRunsSuite` compares with a previous manifest named by `PPROF_GOLDEN_BASELINE`,
    evaluating each run's estimates point at that manifest's estimates, and checks each quantity's bound. A negative
    control checks that it flags differences beyond the bounds. Against round 181's manifest:
    - every fixed-point log-likelihood, score, right-hand side and score term, the AUC, and every count and flag
      matched to the bit;
    - the fixed points' information, Schur complements and co-moments moved by at most 9.0·10⁻¹⁶ scaled, against
      10⁻¹³;
    - converged values moved by at most 1.7·10⁻¹⁵ (estimates 1.7·10⁻¹⁵, log-likelihood 1.7·10⁻¹⁶), against T-part.
  - **The new manifest.** It was written with `PPROF_GOLDEN_WRITE` in this commit, and is bit-identical at 1 and 7
    partitions.
- **Tests.** Numerics' `ChunkedSumsSuite` (5 tests) checks folds and reads, and sums over many chunks against exact
  references: co-moments of 1,000 rows, a 1,200-row logistic block, and a truncated Cox stratum of 700 rows.
- **Measured in the sandbox** (`perf-results.md`, "Round 182"): the log-likelihood's bits and iteration counts match
  at all four points. At 180 features, logistic pass A's CPU fell 2.75 times (36.5 to 13.3 µs per row per pass), the
  variance pass and summaries about 2.7 to 2.8 times, and Cox evaluation 2.5 times (46.9 to 18.9 µs); fits ran 22% to
  26% faster. At 20 features these passes fell by about a third, and fits by about 5%.
- **Records.** The note's §11 and plan §4 mark step 2's rounds done; OI-38 is closed.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- Every module compiles with the build's flags. scalafmt is clean, and `check-engine-api.sh` passes with its
  self-test.
- The D-78 comparison, the manifest's writing, and `GoldenRunsSuite` against the new manifest (4 tests) pass.
- Every suite passes:
  - numerics, 112 tests;
  - engine, 62 suites and 560 tests;
  - app 38, bench 30 and testkit 28;
  - the Python tests on PySpark 4.1.0, 47.
- On Spark 4.0.0's jars, `GoldenRunsSuite` matches the new manifest, 4 tests.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, and
  the Python tests on PySpark 4.0.0.

**Next: step 2's exit on the cluster** (plan §4, D-76): CPU per row per pass against step 0's runs, with peak task
memory and GC at 50M and 100M rows. Then step 3, the Cox weighted-Gram information, starting with its specification.

## Round 181 (2026-11-21): the golden runs' fixed points (step 2, round C; D-79)

- Round 180 is on `main` as `200e7e3`. The maintainer will run Cox at 100M rows on it later (OI-118).
- **Fixed points** (D-79, `step2-chunks.md` §6). Each golden run also records the values step 2's chunked sums will
  touch, at two fixed points: the fit's start (Cox: β = 0; logistic: SerBIN's start, every γ at logit(ȳ) and β = 0,
  as `fit` starts) and the fit's estimates.
  - **Cox** (26 runs): the log-likelihood, score and information of one evaluation. `CoxPH.evaluate` is now visible
    in its package, and the test helper `CoxGoldenPoints` evaluates both points on one working set.
  - **Logistic** (14 runs): pass A's Schur complement, right-hand side, log-likelihood and score term, and the
    variance pass's Schur complement and log-likelihood, through the new `LogisticFE.fixedPoints`, with the merged
    co-moments.
- **Shared code.** `fixedPoints` lays out and summarizes the working set as `fit` does. `fit`'s summaries and variance
  pass became `summariesOf` and `variancePass`, which both share, with the same operations.
- **The manifest.** It was rewritten with `PPROF_GOLDEN_WRITE`. Compared value by value, every recorded value of the 40
  runs is unchanged; the file gains 338 lines and changes none. The new values are bit-identical at 1 and 7 partitions.
- **Records.** The plan's §6.1, the note's §11 and D-79 say the fixed points are pinned.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- Every module compiles with the build's flags. scalafmt is clean, and `check-engine-api.sh` passes with its
  self-test.
- `GoldenRunsSuite` passes against the rewritten manifest, 3 tests. Every other suite of the modules that depend on
  the engine passes:
  - engine, 62 suites and 559 tests;
  - app 38, bench 30 and testkit 28;
  - the Python tests on PySpark 4.1.0, 47.
- Numerics code did not change.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, Spark
  4.0.0's jars, and the Python tests on PySpark 4.0.0.

**Next: round D**, the chunked compensated sums (§5). It amends the Cox and logistic specifications and ADR-0006
first (NN-2), and adds `GoldenRunsSuite`'s comparison under D-78's bounds against the previous manifest. Then it
re-baselines the manifest under D-78 and D-79.

## Round 180 (2026-11-21): Cox rows stored in records; the Breslow buffer (step 2, round B)

- Round 179 is on `main` as `86a7d9f`.
- **Records** (`step2-chunks.md` §3). The Cox working set is persisted as `CoxChunk` records of at most
  C = max(1, ⌊256 KiB / 8p⌋) rows, each with its rows' positions of each stratum's entry order. Every pass reads a
  block back through `CoxBlocks.assemble`, which checks record order and count, as a `CoxBlock` view whose methods keep
  the old field names. The passes are `CoxPH`'s summaries, evaluation, baseline, residuals and robust passes,
  `CoxMeasures`' three, and `CoxReference`'s.
- **Kernels.** `CoxStratum`, `CoxResiduals` and `CoxMeasures` read rows through `CoxRowsView`: `CoxRows` stores them
  flat, `ChunkedCoxRows` in records. The arithmetic and its order are unchanged, and the flat-array signatures remain
  as wrappers. `Moments.columnSumsRows` gives the column sums the same way.
- **§5.3's bit-preserving pieces.**
  - Breslow fits no longer zero the Efron buffers at each distinct time; OI-104 is closed.
  - The Breslow term's means S₁/S₀ are computed once per time, instead of p² divisions per time.
- **Same bits.**
  - The 40 golden runs are unchanged.
  - `CoxRecordsSuite` (4 tests) shows that records of 7 rows give, to the bit:
    - every output of the fit, under both tie methods at two block sizes, with ties, left truncation, zero weights,
      offsets and clusters;
    - the baseline, raw and at the means;
    - the residuals, the reference point, both standardizations and the provider tests.
  - Numerics' `CoxRowsSuite` shows every Cox kernel gives the same bits from records of 1 to 69 rows as from flat
    rows.
- **Docs.**
  - The Cox tutorials described the working set as it was before step 1. Chapters 04, 05, 06 and 08 now say so at
    their head, and their probes' code is current; OI-124, new, records the refresh.
  - The note gains round B in §11.
- **Measured in the sandbox** (`perf-results.md`, "Round 180"): at both points the log-likelihood's bits and the
  iteration counts match across builds. The evaluation's CPU fell by about 10%, and its GC by between a third and a
  half; fit times did not change beyond noise.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- Every module compiles with the build's flags. scalafmt is clean, and `check-engine-api.sh` passes with its
  self-test.
- Every suite passes:
  - numerics, 107 tests;
  - engine, 62 suites and 559 tests, among them the unchanged golden runs and `CoxRecordsSuite`;
  - app 38, bench 30 and testkit 28;
  - the Python tests on PySpark 4.1.0, 47.
- On Spark 4.0.0's jars, `GoldenRunsSuite` and `CoxRecordsSuite` pass, 7 tests. The Cox tutorial probes compile.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, and
  the Python tests on PySpark 4.0.0.

**Next: round C**, the fixed-point pins in the golden runs (D-79), then round D, the chunked sums. A Cox run at 100M rows
on this build or later closes OI-118; S8 on round 178's build or later informs OI-123.

## Round 179 (2026-11-21): S8 fits the logistic model at 100M rows

- Round 178 is on `main` as `8a0cea3`. The maintainer reports CI green for rounds 176 to 178.
- **S8 on round 177's build** (`b92919c`, off-heap, Spark 4.0, reported 2026-11-21): the logistic model with 100M
  rows, 180 features and 8,000 providers fit in 3,934.9 s. It took 4 iterations, max |z| was 2.86, and the 8,000 blocks
  formed 500 groups of 16. The earlier S8 failed in the AUC pass after 5,690.5 s, while round 173's AUC pass took 55.4 s
  here. OI-119 is closed.
- **Readings** (`perf-results.md`, "2026-11-21"):
  - **Pass A** is 38.7% of the fit, at 81.0 µs of CPU per row per pass (S7: 83.3). It is the target of step 2's
    round D.
  - **Recomputation.** The passes read shuffle output, rebuilding cached partitions: 37.35 GiB in pass A's four runs,
    33.42 GiB in pass B's, and about 6 GiB each in the summaries and the provider variances. 24.9% of pass A's executor
    time was outside CPU and GC (S7: 11.1%). Executors went from 1 to 10 during the fit, and 36.5 GiB of the 170.0 GiB
    cache was on disk. OI-123 is new.
  - **GC** was 14.5% of pass A's CPU, about half of pass B's and the build's, and 87.5% of the AUC pass's. Round 178's
    build no longer joins γ to the blocks in any pass.
- **Records.** `perf-results.md`, OI-118, OI-119 (closed), OI-123 (new) and STATUS.

Evidence (assistant sandbox): documentation only. Every figure was computed from the report's JSON, and no
cluster-identifying detail was recorded. The patch applies to a fresh clone of `main` with an identical tree; scalafmt
is clean, and `check-engine-api.sh` passes with its self-test.

**Next: round B**, Cox's records with the Breslow buffer (OI-104), then round C's fixed-point pins (D-79). A 100M run on
round 178's build or later would show round A's effect and inform OI-123; it is not required.

## Round 178 (2026-11-21): logistic rows stored in records (step 2, round A); D-79 approved

- Round 177 is on `main` as `b92919c`. The maintainer approved step 2's design note and D-79 as written on
  2026-11-21. D-79 is marked accepted, and the note records the approval.
- **Records** (`step2-chunks.md` §3).
  - The logistic working set is persisted as `LogisticChunk` records of at most C = max(1, ⌊256 KiB / 8p⌋) rows
    (`RowRecords`; 182 rows at 180 features).
  - Every pass reads a block back through `LogisticBlocks.assemble`, which checks record order and count, as a
    `LogisticBlock` view.
  - The kernels read rows through `LogisticFE.RowsView`: `Rows` stores them flat, `ChunkedRows` in records. The
    arithmetic and its order are unchanged, and `Moments.centredRows` gives the co-moments the same way.
- **Effects in the task.** Every logistic pass takes each block's effects in the task, as the AUC pass has since round
  173, so no pass joins γ to the cached blocks any more (OI-105 closed). The values and their order are unchanged. A
  pass's function carries m doubles (OI-122, new).
- **Layouts** (§4).
  - The covariate tests, the provider tests and the standardized measures plan as their fit does: one shared
    `layout`, with no growth.
  - The score test's per-block terms and the exact direct standardization's per-block sums, which §4 missed (all m
    effects per block), now fold in groups.
  - The data check hashes rows, one value per block, instead of building block summaries with p×p co-moments.
- **Same bits.** The 40 golden runs are unchanged. `LogisticRecordsSuite` (5 tests) shows that records of 7 rows
  give, to the bit:
  - every output of the fit, robust and AUC included, at two block sizes;
  - the covariate tests, the provider tests, and the measures by both methods.

  It also checks the records' shape, the adapter's refusals, and the fit's layout beyond the budget. Numerics'
  `LogisticFESuite` shows that every kernel gives the same bits from records of 1 to 47 rows as from flat rows.
- **Docs.** The logistic tutorials (02, 04, 06) and their probe describe records and the effects in the task. The
  note gains "As built" (§11), and the plan marks the design approved. `InMemorySerbinPasses` takes any rows view.
- **Measured in the sandbox** (`perf-results.md`, "Round 178"): the log-likelihood's bits match across builds at
  200,000 rows by 180 features and at 1M by 20. Without the γ join, the passes' GC fell by about three quarters at 180
  features and by half or more at 20, and pass A's CPU fell by about 15% at 20 features. At 180 features, pass A's CPU
  and the fit times did not change beyond noise.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- Every module compiles with the build's flags. scalafmt is clean, and `check-engine-api.sh` passes with its
  self-test.
- Every suite passes:
  - numerics, 105 tests;
  - engine, 61 suites and 555 tests, among them the unchanged golden runs and `LogisticRecordsSuite`;
  - app 38, bench 30 and testkit 28;
  - the Python tests on PySpark 4.1.0, 47.
- On Spark 4.0.0's jars, `GoldenRunsSuite` and `LogisticRecordsSuite` pass, 8 tests. The tutorial probe compiles.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, and
  the Python tests on PySpark 4.0.0.

**Next: round B**, Cox's records with the Breslow buffer (OI-104), then round C's fixed-point pins (D-79). OI-122 is
open. Still awaited: the CI runs of rounds 176 to 178, and S8 on round 173's build or later.

## Round 177 (2026-11-21): D-78 recorded; step 2's design note

- Round 176 is on `main` as `5db844e`. The maintainer reported CI green through round 175; round 176's run is not
  yet reported.
- **D-78** (Accepted: approved by the maintainer, 2026-11-21): plan §6.3's re-baselining rule for changes of
  summation order, in force from step 2 onward.
  - It was approved before its text existed. It is recorded as §6.3's four conditions, word for word, and §6.3 no
    longer says "proposed".
  - D-75 had approved the plan with the rule. §6.3's paragraph on changes of iterates is outside D-78.
- **D-79** (Proposed): how D-78 applies to the golden runs. Values are pinned at two fixed points before the change.
  It also covers the converged outputs D-78 does not name, `at_bound` and the AUC.
- **`docs/spec/performance/step2-chunks.md`**, for the maintainer's review. Nothing is implemented.
  - **Chunked row storage.** Blocks keep whole providers or strata and their fold order. Their rows are stored as
    records of at most 256 KiB of features, read through a view, which changes no bit. Spark 4.0 and 4.1 close a
    cached batch at 4 MiB, so today each 9 to 18 MB block is a batch of its own.
  - **The tests' and measures' layouts.** The covariate tests, provider tests and standardized measures still grow
    blocks (`BudgetedLayout`). Since round 160, beyond the budget, their layout therefore differs from their fit's.
    They will plan as the fit does, and the score test will fold in groups. `predict` builds no blocks: round 176's
    "predictions" are these callers.
  - **Chunked compensated sums, L = 256.** They apply only where p(p+1)/2 terms per row or per event time carry the
    cost:
    - the logistic Schur complement (pass A, the variance pass, the score test);
    - the co-moments;
    - Cox's S₂, whose reads add the pending chunk;
    - Cox's per-time information.

    Log-likelihoods and scores at fixed parameters keep their bits.
  - **Rounds A to D.** Logistic storage and layouts; Cox storage with OI-104; fixed-point values in the golden runs;
    then the chunked sums under D-78, with the specification and ADR amendments.
- **A probe** (`docs/spec/performance/step2-probe/Probe.scala`) of the packed S₂ update at 180 features, in the
  sandbox:
  - Neumaier per term: 26 to 31 µs per row;
  - a branch-free TwoSum with the same bits: 19 to 24;
  - chunks of 256: 7.9 without reads, and 10.0 with a read every 6 rows when reads add the pending chunk;
  - plain sums: 7.5 to 10.6.

  After 95% of the rows are removed again, chunked sums stay within 5·10⁻¹⁵ of today's, scaled. Plain sums reach
  8.3·10⁻¹⁴, and 2.4·10⁻¹³ at 50 features.
- **Records.** The plan's status, §4, §6.3 and §10; OI-38, OI-104, OI-116, OI-118 and OI-119.

Evidence (assistant sandbox, JDK 17):
- The round adds documentation and a probe outside every module, so no suite was run.
- The 4 MiB limit was read with `javap` from Spark 4.0.0's and 4.1.0's jars. The probe's output is in the evidence log.
- The patch applies to a fresh clone of `main` with an identical tree. scalafmt is clean, and `check-engine-api.sh`
  passes with its self-test.

**Next: the maintainer's review** of the note and of D-79; round A follows his approval. S8 on round 173's build or
later is still awaited.

## Round 176 (2026-11-21): the Cox reference point folded in reduction groups (OI-116)

- Rounds 174 and 175 are on `main` as `9bed0e5` and `f87f2c9`.
- **Sizes of the passes that still collected per block**, at 8,000 blocks, 8,000 providers and 180 features, against
  the 64 MB driver budget:

  | Pass | Values sent to the driver | At that scale |
  |---|---|---|
  | Cox reference point (`referencePoint`, a non-raw baseline) | 3 + 3p per block | about 35 MB |
  | Logistic pass B | the block's Δγ and one log-likelihood per block | under 1 MB |
  | Logistic provider variances | two values per provider, per block | under 1 MB |
  | Cox measures | one maximum per block; per-time totals capped by `maxGroupsOnDriver` | under 1 MB |
  | Cox baseline and residuals | none: tables kept on the executors | none |

- **The change.** The reference point grows with the features, so it now folds its block sums in the working set's
  groups (`GroupFold`, with a `ReferenceSum` of Neumaier sums). Its two callers pass `workingSet.groups`. With one
  block per group, as in every golden run, the sums are the same to the bit. Beyond the budget, at most R partials
  reach the driver.
- **Left for step 2.** The covariate tests and predictions of the logistic model still plan with growth
  (`BudgetedLayout`), so their blocks grow with the data. That is a block-size problem, for step 2's design note with
  OI-118.
- **Tests.** `CoxLayoutSuite`'s grouped-reduction test now also computes the reference point at G > 1. It must give
  the same bits under two partitionings and come within 1e-12 of the block-by-block point. The reference and
  baseline suites cover G = 1 against R and pprof_py, unchanged.
- **Records.** OI-116 closed; the step 1 note lists the passes after a fit.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- Every module compiles with the build's flags; scalafmt is clean and `check-engine-api.sh` passes.
- All 60 engine suites pass, 544 tests, the extended grouped test and the golden runs among them. The app and bench
  suites pass (38 and 30 tests), and the Python tests on PySpark 4.1.0 (47).
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21.

**Next: step 2's design note** (`docs/spec/performance/step2-*.md`): chunked row storage, with the covariate tests'
and predictions' growing blocks, and the re-baselining decision proposed as D-78.

## Round 175 (2026-11-20): distinct row identifiers counted apart in every model (OI-114)

- Round 174 is not yet on `main`; this patch applies on top of it.
- **The change.** The shared `Validation` (block moments), `LinearInput` (linear fixed effects), `LinearRE` and
  `LogisticRE` counted distinct row identifiers with `countDistinct` inside their counts' aggregate. Spark then
  groups every count by the identifier, a shuffle of every row. Each now counts them in a job of its own through
  `Validation.distinctValues`, as Cox and logistic fixed effects have since round 157 (OI-109). The other counts
  stay one aggregate. Each job carries an operation tag: `input.validate`, `linear.validate`,
  `linear.re.validate`, `logistic.re.validate`. No `countDistinct` is left in engine code.
- **Same counts.** `DuplicateRowsSuite` adds the three model families to Cox's and logistic's case: three duplicate
  and two missing identifiers, counted exactly. `ValidationSuite` covers the shared validator. Round 157 measured the
  effect for Cox and logistic; this round does not measure the other models.
- **Records.** OI-114 closed.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- Every module compiles with the build's flags; scalafmt is clean and `check-engine-api.sh` passes.
- All 60 engine suites pass, 544 tests, the three new ones among them. The app and bench suites pass (38 and 30
  tests), and the Python tests on PySpark 4.1.0 (47).
- Rounds 174 and 175 apply in order to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark
  Connect, JDK 21.

**Next: OI-116**, the passes that still collect per block.

## Round 174 (2026-11-20): G and R recorded with a fit (OI-117)

- Round 173 is on `main` as `5d71c58`. The maintainer will send its CI run and S8 (logistic, 100M rows) when he has
  them.
- **The record.** `LayoutSummary` gains `blocksPerGroup`, G, with default 1, and `reductionGroups`, R, derived from
  the block count and G. `LayoutSummary.of(plan, groups)` takes them from the `ReductionGroups` a fit's passes use.
  Cox and the logistic fixed-effect fit record them. The linear and random-effect models and the block moments
  reduce block by block and keep G = 1.
- **Files.** `CoxFitIO` (format 6) and `LogisticFitIO` (format 5) write both values and read G back. Files of
  earlier formats lack them and read as G = 1, the single-level fold.
- **The harness.** `PerfJob` reports the fit's recorded G and R in `fit.reduction` instead of recomputing them with
  the engine's rule.
- **Tests.** The grouped-reduction tests of `CoxLayoutSuite` and `LogisticLayoutSuite` now check G and R against
  `ReductionGroups.plan`. They also save the fit and load it back with the same layout, and load a file rewritten as
  the previous format with G = 1. The editing helper is `FitFiles`, in the engine tests.
- **Records.** OI-117 closed; step 1's note and the runbook say the values are recorded.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- Every module compiles with the build's flags; scalafmt is clean and `check-engine-api.sh` passes.
- All 60 engine suites pass, 541 tests; the extended layout tests are among them, and the golden runs are unchanged.
  The app and bench suites pass (38 and 30 tests), and the Python tests on PySpark 4.1.0 (47).
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21.

**Next: OI-114**, the `countDistinct` pattern in the other validators; then OI-116.

## Round 173 (2026-11-20): a leaner AUC pass with the same bits (OI-119)

- Round 172 is on `main` as `5adcc31`, and the maintainer reported its CI green.
- **The pass** (`LogisticFE.areaUnderCurve`). Two changes, and the same exact sort-and-count as before:
  - each task takes its blocks' effects from the γ vector and `providersOfBlock`, captured in the task. The
    broadcast join of `withGamma` (OI-105) copied every cached block into rows and back.
  - the scores (π, outcome) are computed once and kept at the fit's storage level for the sort, then released.
    The sort reads its input twice, once to sample its range boundaries and once to shuffle, so before this round
    every block was read and every π computed twice.
- **Same bits.** The π values come from the same kernel on the same inputs, so the order, the tie groups and the
  integer counts are unchanged. The golden runs pin the AUC (round 171). The new `LogisticAucSuite` fits data whose
  binary features leave π with few distinct values, across several blocks and seven input partitions. It compares the
  AUC bit for bit with an exact Mann–Whitney computed on the driver from the fit's γ and β with the same kernel. It
  passes on `main`'s build as on this one.
- **Measured in the sandbox** (`perf-results.md`, "Round 173"): at 200,000 rows and 180 features the pass reads
  301 MB instead of 595 MB, its GC fell from 0.43–0.87 s to 0.15 s, and its wall time by about 8%. At 1M rows and
  20 features its GC fell by two thirds, and its time did not change.
- **Records.** OI-119 and OI-105; the runbook asks for S8 on this build; `perf-results.md`.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode):
- Every module compiles with the build's flags; scalafmt is clean and `check-engine-api.sh` passes.
- All 60 engine suites pass, 541 tests: the golden runs, with the pinned AUC bits, and `LogisticAucSuite` among them.
  The app and bench suites pass (38 and 30 tests), and the Python tests on PySpark 4.1.0 (47).
- On Spark 4.0.0's jars, `GoldenRunsSuite` and `LogisticAucSuite` pass.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21, the
  Python tests on PySpark 4.0.0.

What to send back: the CI run; and S8 (logistic, 100M rows, 180 features) on this build, failed or not (runbook).

**Next: step 2's chunked row storage** (OI-118, OI-119), whose re-baselining decision is still to be proposed.

## Round 172 (2026-11-20): CI's dependencies fetched once and cached

- Rounds 170 and 171 are on `main` as `882941a` and `f513712`.
- **The failure.** From round 166, each CI run failed in one job, a different one each time: the Python job on
  PySpark 4.0.0 (rounds 166 and 169), on 4.1.0 (167 and 171), and the tests on JDK 21 (168). Each time,
  `testkit / update` could not download the POMs of `scala-library`, `scala-reflect` and `scala-compiler` 2.13.17
  from Maven Central. Round 168's annotation shows the cause: HTTP 429, Maven Central's rate limit on GitHub's
  runners. The others report "not found" for the same POMs, which exist on Maven Central. The other jobs passed.
- **Why only those artifacts** (inferred: a cache's contents cannot be seen without signing in). Every job could
  write the shared cache of `setup-java`, under one key, and the first to finish won. The linkage check, fastest,
  forces Scala 2.13.16, so a cache it wrote would lack the 2.13.17 artifacts that Spark 4.1 brings, and every other
  job would download them on every run. The failures begin with round 166.
- **The fix.** A first job, `dependencies`, restores the cache and, unless the key matched, runs
  `scripts/ci-resolve.sh`. The script fetches every artifact: `update` for all modules and configurations, the
  compiler bridge (`numerics/compile`), the linkage check's resolution and scalafmt. It retries each command up to
  four times after pauses of 1, 2 and 3 minutes. The job then saves the cache. The other jobs wait for it, restore
  the cache and never write it. The key is new (`sbt-deps-…`), so the first run fetches everything once.
- **Records.** PROJECT_CONTEXT v2.12 §11.4 (which also now names the Python job's two PySpark versions); D-12 lists
  the cache action; STATUS marks rounds 170 and 171 merged.

Evidence (assistant sandbox; sbt and GitHub's runners are not available here):
- The run pages of rounds 165 to 171, read without signing in, show the failures above. Round 165's page shows
  test counts for every job and no error annotation.
- `scripts/ci-resolve.sh` was run against a stand-in `sbt` that fails a set number of times. Commands that
  succeed run once; commands that fail twice succeed on the third attempt; a command that always fails is tried
  four times, stops the script, and fails the step through `tee`.
- `actionlint` passes on the new `ci.yml`, as on the old one. The tags `actions/cache/restore@v6` and
  `actions/cache/save@v6` exist.
- The patch applies to a fresh clone of `main` with an identical tree, and scalafmt is clean. Not run here: the
  workflow itself.

What to send back: the CI run. The first run on this key fetches everything in the dependencies job; later runs
should restore the cache there in seconds. `bench.yml` keeps setup-java's cache and can still meet the rate limit
on a cache miss.

**Next: the leaner AUC pass** (OI-119), as round 171 planned.

## Round 171 (2026-11-20): the AUC pinned in the golden runs (OI-119, first step)

- Round 170 is not yet on `main`; this patch applies on top of it.
- **The pin.** `GoldenRunsSuite` records the AUC with each logistic run. Eleven runs have one: the five binary
  fixture cases at default and tight options, and `synthetic-b`, whose 1- and 7-partition fits must also agree (R0).
  Fits with trials (`lfe-binomial`, `synthetic-a`) have no AUC and record an empty list.
- **The manifest** was regenerated with `PPROF_GOLDEN_WRITE` on round 170's build. A comparison of the old and new
  manifests shows every recorded value unchanged and only the 14 `auc` entries added. Against the old manifest the
  suite reports exactly those 14 as present on one side only.
- **Records.** Plan §6.1 lists the AUC; OI-119's next step is updated.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0): `GoldenRunsSuite` passes against the new manifest, 3 of 3, its
R0 test now covering `synthetic-b`'s AUC. Only test code and the manifest change, so no other suite is affected. The
patch applies to round 170's tree with an identical result, and scalafmt is clean.

**Next: the leaner AUC pass.** It must keep the pinned bits. It will be checked against the present pass on data with
exact ties across partitions, which the golden cases barely have.

## Round 170 (2026-11-20): `DISK_ONLY` where the session has no off-heap memory (D-77 amended; OI-121)

- Round 169 is on `main` as `195885b`. The maintainer chose OI-121's third option: the engine itself uses `DISK_ONLY`
  where off-heap memory is off.
- **The rule.** `BlockOptions.storageLevelIn(spark)` resolves the level to persist at: the level named, except that
  an off-heap level becomes `DISK_ONLY` where the session has no off-heap memory. Every table a fit persists goes
  through `Storage.persistAt`, and the four working-set builders take the block options instead of a level.
  `resolvedStorageLevel` is gone, so the compiler found every call site; it is `namedStorageLevel` now.
- **What counts as off-heap memory.** A probe on Spark 4.0.0 and 4.1.0 found that Spark sizes off-heap storage by
  `spark.memory.offHeap.size`, whatever `spark.memory.offHeap.enabled` says: with the flag off and a size of 64 MB, an
  off-heap cache stayed in memory. So the engine counts it as present when the flag is on or the size is positive,
  as `spark.conf` shows them, under Classic and Connect alike. A size that does not parse counts as present.
- **Records.** A fit records the level asked for, as before. `PerfJob`'s report adds `fit.storage_level_used`, and
  `03_perf` shows it. On the production cluster it should read `OFF_HEAP`; `DISK_ONLY` there would mean the engine
  did not see the cluster's off-heap memory (runbook). D-77 carries the amendment; OI-121 is closed; the Python guide
  and the runbook say so.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode, where off-heap memory is off):
- Every module compiles with the build's flags; scalafmt is clean and `check-engine-api.sh` passes.
- `GoldenRunsSuite` passes under CI's log settings, all 40 runs bit-identical, with none of Spark's fallback warnings:
  11 warning lines, as before round 169 (684 more in round 169).
- All 59 engine suites pass, 540 tests, among them the new checks of the rule and of a default cache on disk only.
  The app, bench and testkit suites pass (38, 30 and 28 tests).
- The Python tests pass on PySpark 4.1.0 and 4.0.0 (47 each). `BlocksSuite`, `BackendShapeSuite`, `GoldenRunsSuite`
  and `PerfJobSuite` pass on Spark 4.0.0's jars.
- `03_perf` in the notebook harness shows a default run as `OFF_HEAP` asked for and `DISK_ONLY` used.
- The patch applies to a fresh clone of `main` with an identical tree. Not run here: sbt, Spark Connect, JDK 21.

What to send back: the CI run; and, from the next `03_perf` on the production cluster, `fit.storage_level_used`,
which should read `OFF_HEAP`.

**Next: OI-119.** Round 171 pins the AUC bit for bit, which the golden runs do not record, before the pass changes.

## Round 169 (2026-11-19): D-77 approved and implemented, off-heap storage by default

- Rounds 167 and 168 are on `main` as `f50687c` and `2ac2519`. The maintainer approved D-77 on 2026-11-19.
- **The default.** `BlockOptions.storageLevel` is `OFF_HEAP` (`BlockOptions.DefaultStorageLevel`) for every model.
  The working set, and the other tables a fit persists at its level, stay in off-heap memory where it is enabled
  and go to disk where it is off; they never take the JVM heap.
  - The job specifications, `PythonApi` and the Python wrappers take their default from `BlockOptions()`, so they
    follow it unchanged.
  - Fits saved by earlier builds keep the level they recorded, `MEMORY_AND_DISK`, for their later passes.
- **The harness.** `PerfJob`'s report records the level each fit used (`fit.storage_level`), and `03_perf` shows it.
  Before, a default run was labelled only "default", whatever the build's default. Widget 5's example is
  `OFF_HEAP,DISK_ONLY`.
- **Tests.** `BlocksSuite` checks the default and its resolution. `PerfJobSuite`'s fallback test now runs the default
  rather than an explicit `OFF_HEAP`, and both storage tests check `fit.storage_level`.
- **Not foreseen.** Where off-heap memory is off, as in local mode and CI, Spark logs three warnings for each cached
  partition as it falls back to disk: 684 lines in `GoldenRunsSuite` under CI's log settings, against none before.
  Results are unaffected. OI-121 lists the options for the maintainer.
- **Records.** D-77 accepted, with its implementation; PROJECT_CONTEXT v2.11 (§10.3); the Python guide; the runbook,
  where points of 50M rows or more no longer need a storage argument; the Cox tutorials 4, 5 and 8; OI-118 updated,
  OI-120 closed, OI-121 opened; `perf-results.md` notes the decision; STATUS marks rounds 164, 167 and 168 merged.

Evidence (assistant sandbox, JDK 17, Spark 4.1.0 in local mode, where off-heap memory is off):
- Every module compiles with the build's flags.
- All 59 engine suites pass, 537 tests, the golden runs included and bit-identical. `SoftwareInfoSuite`'s git-hash
  check failed once on the sandbox's build-information stand-in, which reported "sandbox"; it passes with one that
  reports no hash, as an sbt build without git does.
- The app, bench and testkit suites pass (38, 30 and 28 tests), and the Python tests on PySpark 4.1.0 and 4.0.0 (47
  each). `BlocksSuite`, `GoldenRunsSuite` and `PerfJobSuite` pass on Spark 4.0.0's jars.
- `03_perf` runs in the notebook harness and names `OFF_HEAP` for a default run. The plan of an off-heap cache reads
  `StorageLevel(disk, memory, offheap, 1 replicas)`, as tutorial 5 now says.
- The patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh`
  passes with its self-test. Not run here: sbt, Spark Connect, JDK 21.

**Next: OI-119**, a leaner AUC pass that stays exact. The golden runs do not record the AUC, so the first step pins it
bit for bit before the pass changes.

## Round 168 (2026-11-19): storage levels paired; D-77 revised to off-heap

- The maintainer sent the `MEMORY_AND_DISK` and `DISK_ONLY` reports of S1 to S6, beside the off-heap ones of round
  166.
- **Fit seconds** (memory-and-disk, disk-only, off-heap):

  | Point | Memory-and-disk | Disk only | Off-heap |
  |---|---|---|---|
  | Logistic, 1M rows | 117.5 | 81.6 | 81.8 |
  | Logistic, 5M | 263.4 | 212.4 | 209.8 |
  | Logistic, 5M, 20 features | 20.6 | 18.4 | 18.7 |
  | Logistic, 20M | 449.6 | 399.6 | 393.2 |
  | Cox, 5M | 148.1 | 153.0 | 146.2 |
  | Cox, 20M | 374.2 | 330.5 | 314.4 |

  Results are bit-identical across levels. Memory-and-disk had 2.7 to 3.1 times the GC at 20M rows, from a heap cache
  about 3.7 times the serialized size.
- **D-77 revised:** an `OFF_HEAP` default, which falls back to disk where off-heap memory is off. It awaits the
  maintainer's approval.
- **Records.** `perf-results.md`, `DECISIONS.md`, OI-120, STATUS and HANDOFF.

Evidence: documents only. The patch applies, after round 167's, to a fresh clone of `main` with an identical tree,
scalafmt is clean, and `check-engine-api.sh` passes.

## Round 167 (2026-11-19): `03_perf` reports every storage level

- **The maintainer found the cause of round 166's "off-heap only" results.** The notebook's last cell printed only
  `reports[-1]`, the last storage level in widget 5. The sweep had run all three levels, and their reports are in the
  run cell's output and the point's `reports/` folders.
- **The last cell now shows:**
  - a table with one row per fit: storage level, success, fit seconds, executors, utilization, cache in memory and
    on disk, CPU per row, the heaviest operation and its share outside CPU and GC, and max |z|;
  - each fit's operations, with `other_ms` and `input_bytes`;
  - every report line, once.

  The run cell no longer prints report lines.
- **The runbook** says to send back every line.

Evidence (assistant sandbox): the notebook ran cell by cell with a two-level sweep (round 151's harness). The patch
applies to a fresh clone of `main` with an identical tree.

## Round 166 (2026-11-19): S1 to S8 under off-heap

- The maintainer ran S1 to S8 on round 163's build, each with `OFF_HEAP` alone (no three-level sweep).
- **Up to 50M rows.** Every working set, from 0.23 GiB (S3) to 18.51 GiB (S7), stayed wholly in off-heap memory.
  The heaviest pass spent 7.8% to 11.1% of its executor time outside CPU and GC on wide points, and 14.2% on the
  narrow S3. Against earlier unpaired runs: Cox at 20M had 10.5% with memory-and-disk, and logistic at 50M 13.2% with
  disk only. The CPU per row was unchanged.
- **Logistic at 100M (S8)** failed after 95 minutes. The recorder names `logistic.auc`: an executor lost to
  out-of-memory, with the cluster down to no executors at one point and lost partitions recomputed (OI-119).
- **Remaining for D-77:** S1 and S3 paired across the three levels.
- **Records.** `perf-results.md`, D-77's note, OI-119, OI-120, STATUS and HANDOFF.

Evidence: documents only. The patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean,
and `check-engine-api.sh` passes with its self-test.

## Round 165 (2026-11-19): off-heap storage measured; it falls back to disk

- The maintainer ran point 5 (Cox, 20M rows, 100 features) with `OFF_HEAP` on round 163's build.
  - The whole working set stayed in off-heap memory: 4.27 GiB, none on disk.
  - Evaluation spent 8.9% of its run time outside CPU and GC, against 12.9% with the default.
  - The executor heap peaked at 1.35 GB, against 2.14 GB.
  - The fit took 247 s with five executors throughout; the default level's run took 994 s, starting from one
    executor.
  - Results bit-identical.
- **The sandbox.** `OFF_HEAP` with off-heap memory off (Spark's default) puts the cache wholly on disk. With it on, it
  keeps it wholly in off-heap memory. The log-likelihood bits are the same either way. `PerfJobSuite` gains a test of
  the fallback, run where off-heap memory is off, 11 tests in all.
- **D-77 stays on hold.** Off-heap storage as the default is now its leading candidate: memory where the cluster has
  off-heap memory, disk otherwise, never the JVM heap, and no threshold to set.
- **The runbook** adds S7 and S8, logistic at 50M and 100M rows under `OFF_HEAP`.

Evidence (assistant sandbox): bench-test compiles after scalafmt, and `PerfJobSuite` passes (11). The patch applies to
a fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh` passes with its
self-test.

## Round 164 (2026-11-19): failures counted correctly on Databricks; off-heap in the comparison

- Round 163 is on `main` as `ada822d`. The maintainer ran point 5 (Cox, 20M rows, 100 features) with the default
  storage level, without a sweep.
- **A recorder fault.** Every operation reported `failed_executions` equal to its executions, with an empty error,
  although the fit succeeded. Databricks ends successful SQL executions with `errorMessage = Some("")`, where Spark
  gives `None`. `Recorder.failure` now keeps only non-blank messages, with a test of `None`, `""`, blank and a real
  message.
- **The run, in `perf-results.md`.**
  - Evaluation's CPU matches round 160's run of this point within 3%. The wall time (994 s against 305 s) follows the
    cores available: utilization 0.39 from one starting executor.
  - The default level's cache was 0.98 GiB in memory and 4.02 GiB on disk.
  - Evaluation spent 12.9% of its run time outside CPU and GC, reading 4.99 GiB per pass.
- **Off-heap memory is enabled on the production cluster,** 6.5 GiB per executor. The comparison S1 to S6 now runs
  `MEMORY_AND_DISK,DISK_ONLY,OFF_HEAP` (runbook, D-77's choice 3, OI-120).

Evidence (assistant sandbox): bench and bench-test compile after scalafmt, and `PerfJobSuite` passes (10). The patch
applies to a fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh` passes with
its self-test.

## Round 163 (2026-11-18): D-77 on hold; storage levels compared

- Round 162 is on `main` as `084fc8b`.
- **D-77 on hold.** The maintainer asked whether disk-only would slow fits on data that fit comfortably in memory,
  and for the trade-off across sizes first. The decision's evidence had compared different runs and sizes. D-77 now
  records three choices for after the cluster comparison: a fixed default, a size-based rule, or off-heap.
- **The sandbox comparison.** Paired fits, alternating storage levels: logistic with 200,000 rows and 180 features,
  and with 1,000,000 rows and 20 features. The fits differ by no more than noise. The disk blocks stayed in the page
  cache, so device reads are for the cluster to measure (`perf-results.md`).
- **Harness.**
  - `03_perf` gains widget 5, which runs the point once per listed storage level.
  - Reports give each operation's `input_bytes` (Spark's input metrics, which count cached reads) and `other_ms`
    (executor run time outside CPU and GC).
  - The cluster block records `spark.memory.fraction`, `storageFraction`, `offHeap.enabled` and `offHeap.size`.
- **The runbook** gains the comparison S1 to S6 (OI-120).

Evidence (assistant sandbox): bench and bench-test compile after scalafmt, and `PerfJobSuite` passes (10). The
notebook ran a two-level sweep end to end. The patch applies to a fresh clone of `main` with an identical tree,
scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

## Round 162 (2026-11-18): disk-only results; D-77 proposed; failures by operation

- Round 161 is on `main` as `82fd37a`. The maintainer ran points 7 to 10 with `--storage-level DISK_ONLY`.
- **Results.** Cox and logistic fit at 50M rows (1,244 s and 1,168 s), and Cox at 100M (1,677 s). The bytes to the
  driver per pass stay flat at 65.4 to 66.4 MiB from 20M to 100M rows. Cox's build GC fell from 3,683 s to 362 s at
  50M. Per-row CPU is no worse on disk.
- **Logistic at 100M fails late,** on executor memory, after all its passes had run, with executors down to 3 and lost
  partitions recomputed (OI-119).
- **D-77 proposed:** disk-only working sets by default.
- **Recorder.** Each SQL execution keeps Spark's `errorMessage`. Each site reports `failed_executions` and its first
  error (500 characters).
- **`PerfJob.redact`.** Every reported error has its IPv4 addresses and `ip-…` host names replaced by `<address>`.
- **`PerfJobSuite`.** A new test counts a failed execution against its operation and checks redaction, 10 tests in
  all.

Evidence (assistant sandbox): bench and bench-test compile after scalafmt, and `PerfJobSuite` passes (10). The patch
applies to a fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh` passes with
its self-test.

**Next.**
- After D-77's approval: the default and its documents.
- Rerun point 10 with this build, to name the failing operation.
- Step 2's design: chunked row storage and chunked compensated accumulation in the kernels, which carry about 90% of
  the CPU.

## Round 161 (2026-11-18): step 1 measured; 50M on executor memory

- Round 160 is on `main` as `7ad4839`. The maintainer ran points 3, 5, 6, 7 and 8 on it. They are recorded in
  `perf-results.md` by shape only.
- **20M rows.** Cox at 180 features fits, where it ran out of memory on round 156: 7,021 blocks in 502 groups,
  65.6 MiB to the driver per pass at most, and a bit-identical refit on 401 partitions. Cox and logistic at 100
  features fit too. Validation's fix is confirmed (OI-109).
- **50M rows and 180 features: both models fail on executor memory.** Each block holds one provider of 6,250 rows,
  a feature array of about 9 MB. GC exceeds CPU in the builds (3,683 and 4,039 s), executors die, and passes
  recompute lost partitions. The logistic failure is `OutOfMemoryError: Java heap space` while decoding a block in
  pass A (OI-118).
- **`PerfJob`.** It takes `--storage-level` (passed to `BlockOptions.storageLevel`), and reports `fit.reduction`:
  blocks, G and R by the engine's own `ReductionGroups.plan`. `PerfJobSuite` gains a test, 9 in all.
- **The runbook.** It states the expectations after step 1, and the experiment: points 7 and 8 with
  `--storage-level DISK_ONLY`.

Evidence (assistant sandbox): bench and bench-test compile after scalafmt, and `PerfJobSuite` passes (9). The patch
applies to a fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh` passes with
its self-test.

**Next.** It depends on the experiment: if disk-only storage carries 50M and 100M, that is the mitigation, and step 2
goes on to the kernels; if not, step 2 begins with chunked row storage (OI-118).

## Round 160 (2026-11-17): step 1, part 3: the logistic fit reduced in groups

- Round 159 is on `main` as `9416b09`.
- **`LogisticFE.fit`.** It plans at the target size (`LayoutPlan.create`), and `ReductionGroups.plan` replaces the
  block-count guard.
- **`LogisticWorkingSet.build(input, plan, groups, storageLevel)`.** It builds as Cox's does: partition keys, one
  shuffle into R partitions, sorted by block, blocks built one at a time (`LogisticBlockBuilder.buildAll`). The
  working set carries its groups.
- **Passes folded per group** with `GroupFold`, with the accumulators in `LogisticGroupSums.scala`:
  - **summaries** (`SummaryGroup`): plain sums of events and trials, as the driver adds them; Neumaier sums of the
    weighted features; co-moments merged from the group's first block on, so a one-block group is untouched;
    per-provider counts concatenated in block order, which the driver slices back with `groups.blocksOf`;
  - **pass A** (`SchurSum`, inside `SparkPasses.schur`; the groups are copied to locals before the lambda);
  - **variance** (`VarianceSum`);
  - **robust meat** (`MeatSum`).
- **Unchanged.** Pass B and the per-provider passes keep per-block partials, which are small. Covariate tests and
  predictions keep `BudgetedLayout` but build through the new path, with groups from `ReductionGroups.plan`, always
  one block each after growth.
- **`LogisticLayoutSuite`'s L5 test.** Under a budget a third of the partials:
  - blocks keep their size and count;
  - estimates and provider effects agree within T-part;
  - a refit from reversed rows on 7 partitions is bit-identical (estimates, covariance, γ, var γ, log-likelihood);
  - provider tests run on the grouped fit.
- **New open items.** OI-116, passes still collecting per block, and OI-117, recording G and R with a fit.

Evidence (assistant sandbox, JDK 17, Classic): `GoldenRunsSuite` passes unchanged (all 40 runs, the 14 logistic
ones included), and the logistic, three-stage, tag, duplicate-row and perf suites pass (counts in the evidence log).
The patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh`
passes with its self-test.

**Next: the step's exit on the cluster.** `03_perf` points 3 to 10 (20M, 50M and 100M rows) with rounds 159 and 160.
They should fit where round 156's 20M points ran out of memory.

## Round 159 (2026-11-17): step 1, part 2: Cox reduced in groups

- Round 158 is on `main` as `ccfe075`.
- **`CoxPH.withWorkingSet`.**
  - It plans blocks at the target size (`LayoutPlan.create` with `targetRowsPerBlock(p + 2)`), with no growth.
  - `ReductionGroups.plan` replaces the block-count guard: one partial must fit the budget, and R · partial ≤ budget
    holds by construction.
- **`CoxWorkingSet.build`.**
  - It joins each block's partition key (`PartitionKeys`), repartitions into R partitions by it, sorts within
    partitions by block, and builds blocks one at a time (`CoxBlockBuilder.buildAll`, which checks block order).
  - It is still one shuffle. The working set now carries its `ReductionGroups`.
- **The three passes** (`cox.evaluate`, `cox.summarize` and the per-row `cox.robust`) are `mapPartitions` with
  `layout.GroupFold`. Each group's accumulator (`EvaluationSum`, `SummarySum`, `RobustSum`, in `CoxGroupSums.scala`)
  replays the driver's Neumaier arithmetic in block order. A group of one block therefore returns that block's
  partial exactly. The driver's fold is unchanged, keyed by group.
- **`CoxLayoutSuite`'s L5 test** now checks the new behaviour under a budget a third of the partials:
  - blocks keep their size and count;
  - the fit agrees within T-part;
  - a refit from reversed rows on 7 partitions is bit-identical;
  - the baseline works.
- **Two faults found on the way.**
  - The anonymous iterators shadowed a value named `buffered` with `Iterator.buffered`.
  - The first closures captured `Prepared`, so the task was not serializable. `groups` is now read before the lambda.
- **`ReductionGroupsSuite`** gains a direct `GroupFold` test: three groups folded in block order, and a block or a
  group out of order rejected.
- **Left for round 160.** Recording G and R in `LayoutSummary` and its IO, and the logistic model. The other Cox
  passes, baseline, residuals, measures and reference, keep collecting per block.

Evidence (assistant sandbox, JDK 17, Classic): `GoldenRunsSuite` passes unchanged, so G = 1 is today's fold bit for
bit; `CoxLayoutSuite` (15), `CoxRobustSuite` (17) and the other suites in the evidence log pass. The patch applies to
a fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh` passes with its
self-test.

## Round 158 (2026-11-17): step 1, part 1: the design, groups and partition keys

- Round 157 is on `main` as `3c6cc34`.
- **`docs/spec/performance/step1-reduction.md`.**
  - Blocks stay at the target size.
  - At most M = ⌊budget / partial⌋ groups; G = 1 while B ≤ M (today's fold, bit for bit), otherwise G = ⌈B / M⌉.
  - Groups are placed one per partition by keys found with Spark's own hash, and blocks are built in a streaming
    `mapPartitions`.
  - Passes fold each group's blocks in block order on the executors, and the driver folds groups in group order.
  - Properties, tests and risks are in the note.
- **`layout.ReductionGroups`.** `plan(blocks, partialBytes, options)`, `groupOf` and `blocksOf`. A partial larger
  than the budget is refused by `DriverGuards`.
- **`layout.PartitionKeys.forPartitions(spark, R)`.** For each partition, the least long in 0 to 32R that Spark's
  `pmod(hash(key), R)` sends there. One small tagged job, `layout.partition-keys`, whose range widens if a partition
  is missed.
- **`ReductionGroupsSuite` (5 tests).**
  - G = 1 within the budget.
  - Grouping beyond it.
  - For 1 to 400 blocks and five partial sizes: the groups fit, G is the fewest, and every block is covered once.
  - Refusal.
  - Real rows repartitioned by the keys land, by `spark_partition_id()`, each in its group's partition, at 1, 2, 7,
    64 and 509 partitions.
- Nothing is wired into the fits yet, so no fit path changes.

Evidence (assistant sandbox): `ReductionGroupsSuite` passes on Spark 4.1 and on Spark 4.0.0's jars. The patch applies
to a fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh` passes with its
self-test.

**Next: round 159.** The Cox working set built in groups, with its passes (evaluate, summaries, robust) folded per
group; R0 at G > 1; the golden runs unchanged.

## Round 157 (2026-11-17): points 1 to 4 by operation; step 0b, validation (OI-109)

- Round 156 is on `main` as `7a14624`. The maintainer ran points 1 to 4 on it. They are recorded in
  `perf-results.md`, describing the cluster by shape only.
- **Cox, 5M rows.** The evaluations take 85.6% of executor CPU, at 140.6 µs per row each. Build 18% and validation
  11% of the wall time.
- **Logistic, 5M rows.**
  - SerBIN's passes take 58.4% of the CPU (pass A 84.9 µs per row), and the co-moment and variance passes another
    20.6%.
  - Wall time: AUC 14%, validation 11%.
  - Validation shuffles 2.02 GiB and spills 1.43 GiB.
- **Both models at 20M rows fail in the build:** executor out-of-memory with 64 MB blocks and 2.2 GB heaps (OI-115).
- **Correction.** The kernels' per-row costs on the cluster are about 2.8 times the sandbox's. The earlier arithmetic
  that the kernels took a third of the CPU was wrong. OI-106 is answered by per-row cost.
- **Step 0b (plan §3 item 4) applies to both models.** In this round:
  - Cox and logistic validation count distinct row identifiers, and Cox's row-key hashes, in jobs of their own
    (`distinctValues`, tagged `*.validate`) instead of inside the counts' aggregate, so Spark no longer groups some
    370 counters by row identifier.
  - The counts are the same, so the same problems are reported.
  - `DuplicateRowsSuite` covers Cox identifiers, Cox composite keys and logistic identifiers, with duplicates and
    nulls; none had a test before.
  - Four other validators keep the pattern (OI-114). The AUC pass is OI-113.

Evidence (assistant sandbox, JDK 17, Classic): `DuplicateRowsSuite` (3), `GoldenRunsSuite` (unchanged),
`OperationTagsSuite` (4), `CoxPHSuite` and `LogisticFESuite` pass (counts in the evidence log). The patch applies to a
fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh` passes with its self-test.

**Next: step 1.** Reduction in fixed groups, with block growth retired. It is needed for 20M rows on this cluster.

What to send back: the CI run. Optionally, point 2 on this build to measure validation's drop.

## Round 156 (2026-11-16): operation tags (OI-108)

- Round 155 is on `main` as `a9b0640`.
- **`backend.Operations`.**
  - `tagged(spark, operation)` adds the tag "pprof." plus the operation's name to the session for the thread while
    the body runs, and removes it afterwards, even when the body throws.
  - `collectAs` and `countAs` run a Dataset's action under a tag. `SparkSession.addTag` exists in Spark 4.0's and
    4.1's sql-api and serves Connect.
- **36 actions tagged**, each a one-token change on its line:

  | Code | Tags |
  |---|---|
  | `CoxPH` | `cox.evaluate`, `summarize`, `robust`, `baseline`, `residuals` |
  | Other Cox files | `cox.validate`, `build`, `measures`, `predict`, `reference`, `io` |
  | `LogisticFE` | `logistic.pass-a`, `pass-b`, `summarize`, `variance`, `provider-variance`, `robust`, `tests`, `auc`, `predict` |
  | Other logistic files | `logistic.validate`, `build` |
  | Shared code | `layout.group-sizes`, `layout.build`, `input.validate` |

  `GroupSizes`' `groupBy(…).count()` is an aggregation, not an action, and was left alone.
- **`OperationTagsSuite`.**
  - Every job of a Cox and a logistic fit carries exactly one operation tag, and the expected operations all appear
    (Classic, through a listener).
  - No tag outlives a fit (Classic and Connect) or a failing action.
- **Call sites.** Spark now names every call site after the helper's line (`collect at Operations.scala:23`), so the
  tag identifies the operation. `PerfJobSuite`, `03_perf`'s table and the runbook use the tags. A Spark-written
  description is still a code call site, never a notebook's cell.

Evidence (assistant sandbox, JDK 17, Classic):
- `GoldenRunsSuite` passes unchanged against round 155's manifest, so the tags change no bit.
- `OperationTagsSuite` (4), `PerfJobSuite` (8) and `CoxPHSuite` (89) pass.
- The patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh`
  passes with its self-test.

What to send back: the CI run. Then, when convenient, `03_perf` points 1 and 2 on this build: the report's `tags`
column names each operation.

## Round 155 (2026-11-16): the golden runs (NUM-2)

- Round 154 is on `main` as `7da13d2`.
- **`GoldenRunsSuite`** (engine tests) records 40 golden runs as IEEE-754 bit patterns in
  `engine/src/test/resources/golden/runs.json`, and fails on any difference (plan §6.1, OI-107 closed). The runs:
  - every Cox fixture case, both tie methods, at default and tight options;
  - every logistic fixture case at default and tight options;
  - four multi-block synthetic cases. Two Cox: strata, weights, offsets, entry times and tied times with Efron; and
    40 strata with Breslow. Two logistic: binomial trials; and a provider without events plus an excluded
    8-row provider.

  For each run it records the log-likelihood, estimates, standard errors, information or covariance, provider
  effects and their variances, iterations, halvings, convergence and bounded providers.
- **Its other tests.**
  - The multi-block runs must be bit-identical at 1 and 7 partitions (R0).
  - A negative control checks that a one-ulp change is reported.
  - Messages give, per quantity, how many values differ and by how many ulps.
- **Rewriting the manifest.** `PPROF_GOLDEN_WRITE=<repository>/engine/src/test/resources/golden/runs.json`, then
  rebuild the engine tests so the new manifest reaches the classpath.
- **`CoxPHSuite`** now uses the `CoxFixtures` helpers it had duplicated (`spec` and `frame` compared identical) and
  `CoxFixtures.Cases`.

Evidence (assistant sandbox, JDK 17, Classic):
- The suite wrote 40 runs, 4,728 values.
- A second JVM reproduced every bit, with the R0 check and the negative control passing.
- `CoxPHSuite` passes (89).
- The patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh`
  passes with its self-test.
- JDK 21 and Spark Connect are CI's to confirm. If either differs in bits, plan §6.1 keeps one manifest per platform.

What to send back: the CI run, especially `GoldenRunsSuite` on JDK 21 and under Spark Connect.

## Round 154 (2026-11-16): D-76 approved and implemented

- Rounds 152 and 153 are on `main` as `a9fd3c2` and `546d737`. D-76 was approved as proposed.
- **CI.** The Python job runs as a matrix on PySpark 4.1.0 and 4.0.0. After installing the package, it checks that
  the chosen PySpark is still in place. The job's displayed name now carries the version; a required check named
  after the old job would need renaming.
- **The package.** `python/pyproject.toml` requires `pyspark>=4.0,<4.2` instead of `>=4.1,<4.2`. The old requirement
  would have made `pip install` replace Runtime 17.3's own PySpark.
- **Records.** D-02 is amended. D-75 notes the amendment. Plan §1, §4 and §5 carry D-76, and §10 lists it. The README,
  the Databricks guide and the Python guide state Spark 4.0 or 4.1 and Runtime 17.3 LTS or 18.

Evidence (assistant sandbox): the Python suite, the CI job's tests, run with PySpark 4.0.0 against JARs built for
Spark 4.1 (see the evidence log). The patch applies to a fresh clone of `main` with an identical tree, scalafmt is
clean, and `check-engine-api.sh` passes with its self-test.

What to send back: the CI run, both PySpark legs. When convenient, `03_perf` points 1 and 2 (and 3 and 4) with rounds
152 to 154.

## Round 153 (2026-11-16): measuring on the cluster as it is (D-76 proposed); Spark 4.0

- The maintainer cannot change the cluster's autoscaling or runtime: Databricks Runtime 17.3 LTS with Photon, Spark
  4.0.0, and JVM executors of about 2.2 GB.
- D-76 is proposed: exits are measured on that cluster as it is, and Spark 4.0 and Runtime 17.3 are supported
  (amending D-02).
  - Exits are judged on CPU per row per pass, bytes to the driver, shuffle bytes, memory peaks, the share of GC and
    the three checks; wall time is read beside the core-seconds offered.
  - Step 1 adds task memory to its exit.
  - A CI job running the JARs on pyspark 4.0.0 follows approval.
- **Recorder.** It integrates the cores offered over a fit (sampling Spark's default parallelism every 0.5 s),
  reports the utilization, records the executors' range during the fit, and splits the cache's peak into memory and
  disk.
- **`03_perf`** prints CPU per row overall and by call site.
- **Spark 4.0 evidence (sandbox).** The engine's classes compiled against Spark 4.1 pass `CoxPHSuite` (89),
  `LogisticFESuite` (6) and `PerfJobSuite` (8) on pyspark 4.0.0's jars, with Scala library 2.13.16. That run needs
  a separate virtualenv with `pyspark==4.0.0` and a copy of `test.sh` pointing at its jars; neither is in the kit.

Evidence (assistant sandbox): bench and bench-test compile after scalafmt, and `PerfJobSuite` passes (8) on Spark 4.1
and on Spark 4.0. The patch applies after round 152's to a fresh clone of `main` with an identical tree, scalafmt is
clean, and `check-engine-api.sh` passes with its self-test.

What to send back: approval of D-76 (or changes), then a rerun of `03_perf` points 1 and 2 with rounds 152 and 153.

## Round 152 (2026-11-16): the harness after the first cluster runs

- Round 151 is on `main` as `d0b9bd5`. The maintainer ran `01_parity`, `02_scale` and `03_perf` points 1 and 2 on a
  small autoscaling test cluster: Databricks Runtime 17.3 with Photon, 16 GB workers with 2.2 GB JVM executor heaps,
  a 32 GB driver. The maintainer asked that no production path or other environment detail be recorded; the records
  give the cluster's shape only.
- **`01_parity`** passes all 155 comparisons on the cluster, including the three R0 refits (OI-72 answered).
- **`03_perf`, points 1 and 2** (Cox and logistic at 5M rows, 180 features, 8,000 providers) are in `perf-results.md`:
  - fits of 202 s and 219 s; truth recovered (max |z| 2.86 and 2.87);
  - bitwise-identical refits on 401 partitions;
  - largest execution sent to the driver: 56.5 MiB, matching the arithmetic.

  By arithmetic, the kernels account for only about a third of the CPU.
- **Fixed in bench:**
  - A notebook's job description and call-site properties are set aside during a run and restored, since Databricks
    described every execution by the cell's code (OI-110; a new test simulates it).
  - The executors' heap peak excludes the driver, and the driver's live heap (after collections) is recorded.
  - Executors are recorded at the end of the fit as well.
  - Reports record the master's kind but not its address, and leave out `--path` and `--report`.
- **`02_scale`** appended three rows from previous runs' fits when a fit did not complete, including an apparent
  failure to recover the truth at 200 features. It now refuses such a row (OI-111).
- New open items OI-110 to OI-112. OI-106 is not reproduced on `main`: `02_scale` fitted Cox at 5M rows and 100
  features in 44 s.

Evidence (assistant sandbox): bench and bench-test compile after scalafmt, and `PerfJobSuite` passes (8). The patch
applies to a fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh` passes with
its self-test.

What to send back: the baseline cluster's configuration (OI-112). Then a rerun of points 1 and 2 with this build, for
per-call-site figures.

## Round 151 (2026-11-14): bench in `00_build`; the notebook `03_perf`

- Round 150 is on `main` as `7635964`.
- The maintainer has no local Scala build, so the baseline runs from the workspace:
  - `databricks/00_build.py` builds and copies four JARs, adding bench to numerics, engine and app.
  - `databricks/03_perf.py` runs one point per run. Its dropdown holds the runbook's thirteen points, plus `custom`.
    It sets each point's data folder under an `s3://` folder and calls `PerfJob.runLine` in the notebook's session
    through py4j. It shows the outcome, the checks and the call sites, and prints the report line to send back.
- `PerfJob.runArgs` (main's work in an existing session) and `runLine` (the arguments on one line, for py4j);
  `PerfJobSuite` now has 7 tests.
- The runbook and the Databricks guide describe the four JARs and `03_perf`.

Evidence (assistant sandbox):
- bench and bench-test compile after scalafmt, and `PerfJobSuite` passes (7).
- The notebook was executed cell by cell against a local PySpark session, with JARs made from the build's classes and
  a stand-in for `dbutils`. It ran a small Cox point end to end, and all 13 preset points parse into valid designs
  through `PerfJob.arguments`. That test needs pandas in the sandbox's `venv-ci` (`pip install pandas`), which the kit
  does not install.
- `00_build.py`'s change could not run here, since the sandbox has no sbt. CI compiles bench on every push.
- The patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean on the build's modules, and
  `check-engine-api.sh` passes with its self-test.

What to send back: `00_build`'s output (the four JAR paths), then the report lines of `03_perf`'s points, starting
with points 1 and 2.

## Round 150 (2026-11-13): D-75 approved; performance step 0, the harness

- D-75 approved as proposed. Round 149 is on `main` as `67f31be`.
- `bench.perf` holds the harness:
  - `PerfDesign`, `PerfParameters` and `Generator`: the plan's two designs, with each row a pure function of the seed
    and its identifier, written once to Parquet with a manifest and checksum, and verified when reused.
  - `Recorder`: a listener attributing stages to SQL executions when they are submitted, so the build's and
    validation's shuffles are now counted, unlike in round 149's prototype. It drops Spark's own session, execution
    and broadcast job tags, keeping the engine's `pprof.` operation tags. It also samples the driver's heap and reads
    the executors' heap peaks and the cached blocks.
  - `PerfJob`: the `spark-submit` runner. It writes one line of JSON per run, checks recovery of the truth within
    4.5 SE and, with `--check-partitions`, R0 on a refit, and reports a refused fit with its error.
- `PerfJobSuite` has six tests: the generator for any partitioning; the correlated design's moments; a small point
  per model with the truth and R0 checks; a fit refused by the budget; the arguments; the tags.
- `docs/parity/scale/perf-runbook.md` lists thirteen baseline points and the build; `perf-results.md` keeps cluster
  and sandbox measurements apart.
- Correction: round 149's evidence log named `20b3350`, the rehearsal clone's commit, as the local commit. The local
  commit was `a162ff0`. Both have the delivered tree `b29119e`.

Evidence (assistant sandbox): bench and bench-test compile with the build's flags after scalafmt, and `PerfJobSuite`
passes (6). The patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean on the build's
modules, and `check-engine-api.sh` passes with its self-test. No engine code changed.

What to send back: the CI run for rounds 149 and 150, and the runbook's report lines as the points complete.

## Round 149 (2026-11-13): performance phase plan (D-75 proposed); Phase 4 paused

- The sandbox was rebuilt from `sandbox-tools-r148.zip`; round 148 is on `main` as `303ae11`. CoxPHSuite (89) and
  LogisticFESuite (6) pass.
- `docs/reviews/algorithmic-feasibility-2026-11.md`: the study, committed as written with a provenance note, with its
  evidence log and probes beside it (not part of the build).
- `docs/spec/performance/plan.md`, proposed as D-75: steps 0 to 6 with exit measurements, the benchmark grid and harness,
  a definition of golden runs and a re-baselining rule for changes of summation order (plan §6), and Phase 4's pause.
- Reading the code at round 148 corrected the study's starting point:
  - The 2026-11-13 scale runs used round 81's build, whose fixed 4 MB blocks account for each
    `DriverLimitExceededException` by arithmetic.
  - `main` grows blocks instead (round 83), up to 256 MB at 50M rows and 180 features, and should fail the guard only
    at 100M rows and 180 features (arithmetic, plan §2.2).
  - The two collect sites that run every SerBIN iteration (`LogisticFE.scala` 808 and 840) were missing from the
    study's list.
  - The Breslow sweep zeroes the Efron buffer at every distinct time.
- A one-core sandbox profile by call site (200,000 rows, 100 features): the Newton passes take three quarters of the Cox
  fit's attributed CPU, at 15.9 µs per row, and validation and the working-set build most of the rest. For the
  logistic model SerBIN's passes take only 39% of the CPU, and validation takes 35% of the wall time. Validation
  mixes `countDistinct` on the row identifier with 2p + 10 counts, which Spark plans by grouping every count on the
  row identifier (`explain`): the leading candidate for the slow Cox run of round 81 (OI-106, OI-109).
- New open items OI-103 to OI-109.

Evidence (assistant sandbox): the suites above; the profile's raw output and the guard arithmetic in the evidence log;
the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean on the build's modules, and
`check-engine-api.sh` passes with its self-test. The round changes documents only.

What to send back: approval of D-75 (or changes to it), and the CI runs for rounds 147 to 149.

## Round 148 (2026-11-05): slice 4d-3 Python, `cluster_vars`

- CI passed rounds 139 to 146.
- Python's `cluster_vars` for both random-effect models, through new facade methods. `LinearRandomEffect(...,
  cluster_vars=...)` and `LogisticRandomEffect(..., cluster_vars=...)` return `LinearRandomEffectClusterModel` and
  `LogisticRandomEffectClusterModel`, with pprof_py's names, save and load (with `attach` for the logistic one). The
  linear model's provider profiling raises, as pprof_py's does. Spec 4d-3 §9; the guide.
- `test_cluster_factors.py` (2 tests) against both fixture families. The single-factor tests that expected
  `cluster_vars` to raise were updated.
- Found by the first Python run: Jackson's generic `set` called as a Scala lambda's last expression is inferred to
  return `Nothing` and fails a cast at run time. The new facade code uses `replace`.

Evidence (assistant sandbox): app and app-test compile with the build's flags after scalafmt; the facade suites and the
whole Python suite pass (the evidence log lists them); `check-engine-api.sh` passes; the patch applies to a fresh clone
of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 147 and 148.

## Round 147 (2026-11-05): slice 4d-3 jobs, `columns.clusters`

- `LinearREJob` and `LogisticREJob` take `columns.clusters` (spec 4d-3 §2) and write every output that applies:
  - `effects/<factor>`;
  - the logistic job's `profile/<factor>`, and `exact` with one cluster factor;
  - predictions over the factors `reVars` names;
  - run records with θ̂ or σ̂ by factor.
  The parsers report the cluster rules' problems at parse time, among them the linear job's provider profiling,
  which pprof_py refuses with cluster factors. Spec 4d-3 §8 has the details.
- Each job suite gains a test that runs every applicable output and compares it with the library on the saved fit
  bit for bit, with the refusals. Both passed on the first run.

Evidence (assistant sandbox): engine, app and app-test compile with the build's flags after scalafmt;
`LinearREJobSuite` and `LogisticREJobSuite` pass, 5 of 5 each, and so do app's other suites (the evidence log lists
them); `check-engine-api.sh` passes; the patch applies to a fresh clone of `main` with an identical tree, and
scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 145 to 147.

## Round 146 (2026-11-05): slice 4d-3 persistence

- The maintainer approved D-74 as proposed (2026-11-05).
- `LinearREClusterFitIO` saves and loads the linear cluster fit bit for bit; its methods need no records.
  `LogisticREClusterFitIO` saves the logistic cluster fit without its rows. `load` returns `LogisticREClusterSaved`,
  and `attach` re-collects and checks the training data, then rebuilds the kernel's state. Spec 4d-3 §7 has the
  details, among them `effects/<factor index>` inside a saved fit, so that column names never become paths.
- `LinearREClusterFitIOSuite` (3) and `LogisticREClusterFitIOSuite` (3) passed on their first run:
  - the round trips, with every method of the loaded or re-attached fit unchanged bit for bit, a profile included;
  - the refusals.

Evidence (assistant sandbox): engine and engine-test compile with the build's flags after scalafmt; both suites pass,
6 of 6; `check-engine-api.sh` passes; the patch applies to a fresh clone of `main` with an identical tree, and
scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 144 to 146.

## Round 145 (2026-11-05): slice 4d-3 specification; X-050 approved

- The maintainer approved D-73 with the corrected degrees of freedom for X-050 (2026-11-05).
- `docs/spec/random-effects/cluster-terms-job.md` specifies slice 4d-3 (D-74, awaiting approval), with no new
  statistics:
  - `LinearREClusterFitIO` and `LogisticREClusterFitIO`, the logistic fit re-attached to its training data as 4c-3's
    is;
  - the jobs' `columns.clusters`, with the outputs that apply and an `effects` output;
  - Python's `cluster_vars` for both models;
  - the random-cluster model's stage 2 from a logistic cluster fit, by pprof_py's `_values_from_stages` rules, read
    this round.
  The cluster fits take kinds of their own rather than D-68's "format version 2", since they are types of their own;
  D-74 records the change.
- Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean
on the build's modules, and `check-engine-api.sh` passes.

What to send back: the decision on D-74, and the CI runs for rounds 143 and 144.

## Round 144 (2026-11-05): the cluster fits' missing outputs; X-050

- Preparing slice 4d-3 found that two specified outputs had never been written, though earlier rounds called the
  slices complete:
  - the linear cluster fit's `summary`, `fixed_effects_table` and `conf_int` (spec 4d-1 §5; rounds 138 and 139);
  - the logistic cluster fit's fitted values and predictions (spec 4d-2 §5; round 143).
  Both are written now: `LinearREClusters.summary`, `fixedEffectsTable` and `confInt`, and `LogisticREClusters.fitted`
  and `predict`.
- The linear fixtures now record pprof_py's three tables; every earlier value regenerates unchanged.
- Found while matching pprof_py: its linear `summary` with cluster factors counts the grouping factors where it means
  the providers (X-050, class B). D-73 proposes the corrected count; the tests document both.
- New tests:
  - `LinearREClustersSuite`: the tables on all seven cases;
  - `LogisticREClustersSuite`: fitted values and predictions on four cases.
  Their first runs failed only on two over-strict test assertions, now corrected: p-values compared beyond what
  T-opt implies, and prediction paths compared bit for bit.

Evidence (assistant sandbox): engine and engine-test compile with the build's flags after scalafmt; the four
cluster-factor suites pass in a full run (the evidence log lists them); the linear cluster fixtures regenerate with
only the new tables added; `check-engine-api.sh` passes; the patch applies to a fresh clone of `main` with an
identical tree, and scalafmt is clean on the build's modules.

What to send back: the decision on D-73 (X-050), and the CI runs for rounds 143 and 144.

## Round 143 (2026-11-05): slice 4d-2 measures, intervals and profiles

- `LogisticREClusters` gains the measures, options `alpha` and `SM` (4b-2's definitions on the driver's rows, with
  X-045 and X-046 as 4b-2 decided them) and `profileSigma(fit, factor)`. The profile follows pprof_py's
  `profile_sigma(var)`: it minimizes over β and the other σ's at each candidate and finds the limits by Brent's
  method. Spec 4d-2 §12.
- `LogisticREClustersSuite` gains a lockstep test for these on all six cases at pprof_py's tightened (σ, β). It
  passed on the first run: the measures and intervals at T-meas, every factor's profile limits at T-opt.
- Slice 4d-2's estimation and inference are complete; Python, persistence and the jobs come with 4d-3.

Evidence (assistant sandbox): engine and engine-test compile with the build's flags after scalafmt;
`LogisticREClustersSuite` passes, 16 of 16, and `LogisticREClustersKernelSuite` 6 of 6 (the evidence log lists them);
`check-engine-api.sh` passes; the patch applies to a fresh clone of `main` with an identical tree, and scalafmt is
clean on the build's modules.

What to send back: the CI runs for rounds 141 to 143.

## Round 142 (2026-11-05): slice 4d-2 engine, the logistic model's fit and tests

- Round 141 was not yet on `main` when this round began, so this patch applies after round 141's.
- `engine.logistic.LogisticREClusters`:
  - `fit` validates, collects the rows to the driver in canonical order and runs the kernel's two stages; past half
    the driver budget it fails, naming OI-102;
  - `fitAt` evaluates at given (σ, β);
  - `summary`, and `test` with all four methods as pprof_py defines them for cluster factors, over the three-stage
    model's clustered Poisson-binomial code.
  The kernel gains `at`, the outputs at given (σ, β). Spec 4d-2 §11 has the details.
- `LogisticREClustersSuite` (10 tests): fits against pprof_py and glmer; every case in lockstep for `summary` and
  every test method; the `exact` refusal; invariance.
- Found by the lockstep: the engine's default reference was the median, where pprof_py's is 0. The generator's
  description of the fixtures said the median too; the manifest now says 0, and the data are unchanged byte for
  byte.

Evidence (assistant sandbox): numerics, engine and engine-test compile with the build's flags after scalafmt;
`LogisticREClustersSuite` passes, 10 of 10, and `LogisticREClustersKernelSuite` 6 of 6 after the kernel's
refactor; the fixture family regenerates byte for byte; `check-engine-api.sh` passes; the patch applies after
round 141's to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 139 to 142.

## Round 141 (2026-11-05): slice 4d-2 kernel, the logistic model's cluster factors

- The maintainer approved D-72 as proposed (2026-11-05).
- `numerics.kernels.CrossedSystem` eliminates the provider block onto the cluster levels: log det, solves, and the
  inverse's diagonal.
- `numerics.kernels.LogisticREClusters` provides PIRLS for the modes, or for (β, u) jointly at nAGQ = 0, lme4's
  Laplace deviance, pprof_py's two-stage search, posterior variances σₖ²·diag(H⁻¹) and Var(β̂) conditional on the
  modes. Spec 4d-2 §10 has the details, among them central differences in β where §4 planned the analytic gradient.
- `LogisticREClustersKernelSuite` passed all six cases on its first run, against pprof_py and glmer: σ̂, β̂, every
  factor's BLUPs and posterior SEs, the log-likelihood, and D-59's optimality check.

Evidence (assistant sandbox): numerics, engine and engine-test compile with the build's flags after scalafmt;
`LogisticREClustersKernelSuite` passes, 6 of 6; `check-engine-api.sh` passes; the patch applies to a fresh clone of
`main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 139 to 141.

## Round 140 (2026-11-05): slice 4d-2 fixtures and calibration (`fixtures/logistic-re-clusters`)

- The maintainer approved D-71 as proposed (2026-11-05).
- `reference/fixtures/logistic_re_cluster_fixtures.py` and `logistic_re_cluster_r.R` (`generate.py --family
  logistic-re-clusters`, about three minutes) make six cases. Each has pprof_py's Laplace fits at its defaults and
  tightened, with every inference method and every factor's profile on the tightened fit, plus glmer's tightened
  fit and a negative control. `calibrate.py` gains `logistic_re_clusters`; `compare_outputs.py` knows the family.
- Findings (spec 4d-2 §9): pprof_py and glmer agree to the optima's precision, BLUPs and posterior SEs included,
  and the log-likelihoods within 10⁻⁹. glmer's `deviance()` is another quantity, so the log-likelihood is compared.
  Proposed as D-72, with the classes for the code round.
- The first generation recorded no deviance: pprof_py names its Laplace deviance `stage2_objective_`. The generator
  now records it, with `loglike_`, `aic_` and `bic_`.

Evidence (assistant sandbox): `generate.py --family logistic-re-clusters` and its regeneration from the committed
inputs, byte for byte; `calibrate.py` passes every family; the patch applies to a fresh clone of `main` with an
identical tree, scalafmt is clean, and `check-engine-api.sh` passes.

What to send back: the decision on D-72.

## Round 139 (2026-11-05): slice 4d-1's missing tests; slice 4d-2 specification

- Round 138's report named two gaps, both now closed:
  - D-59's optimality check: on every case, REML and ML, the kernel's optimum is no worse than pprof_py's or lme4's
    by its own criterion;
  - a fit without a row identifier: lrc-weights, shuffled and repartitioned, gives the same bits through the
    canonical order.
  Spec 4d-1 §12.
- `docs/spec/logistic/random-effect-clusters.md` specifies slice 4d-2 (D-71, awaiting approval), from a reading of
  pprof_py's `test` and `_get_posterior_var` with cluster factors:
  - the two-stage fit with a σ per factor, solved by 4d-1's elimination, with the driver's copy of the rows when
    they fit;
  - posterior variances σₖ²·diag(H⁻¹);
  - every test method as pprof_py defines it (the cluster BLUPs plugged in for `poibin_exact`, their posteriors
    for `resampling` and `exact`, `exact` with one cluster factor only), measures and intervals as 4b-2, and the
    profile for any factor;
  - a new fixture family.

Evidence (assistant sandbox): engine-test compiles with the build's flags after scalafmt; `LinearREClustersKernelSuite`
passes, 7 of 7, and `LinearREClustersSuite`, 10 of 10; `check-engine-api.sh` passes; the patch applies to a fresh clone
of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the decision on D-71, and the CI runs for rounds 137 to 139.

## Round 138 (2026-11-05): slice 4d-1 engine, the linear model's cluster factors

- `engine.linear.LinearREClusters` fits pprof_py's linear model with `cluster_vars` from a Spark DataFrame. A
  validation pass gives counts, the fingerprint and the outcome's mean. One pass groups the rows by provider, in
  canonical order, into provider and cell sums. The driver then assembles the kernel's data in key order and runs
  the search.
- `fitted` adds every factor's BLUPs, and `predict` the factors named. `LinearREClusterFit` carries every factor's
  BLUP table. Spec 4d-1 §11 has the details.
- `LinearREClustersSuite` (9 tests) passed on its first run:
  - all seven cases, REML and ML, against pprof_py and lme4 at D-70's classes, with the fitted values;
  - invariance bit for bit;
  - predictions and refusals.
  Slice 4d-1's estimation is complete; Python, persistence and the jobs come with 4d-3 (D-68).

Evidence (assistant sandbox): engine and engine-test compile with the build's flags after scalafmt;
`LinearREClustersSuite` passes, 9 of 9, and `LinearREClustersKernelSuite` 7 of 7; `check-engine-api.sh` passes; the
patch applies to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 137 and 138.

## Round 137 (2026-11-05): slice 4d-1 kernel, the linear model's cluster factors

- The maintainer approved D-70 as proposed (2026-11-05).
- `numerics.kernels.LinearREClusters` evaluates pprof_py's profiled REML/ML criterion with crossed cluster factors
  from sufficient statistics. It eliminates the provider block onto the cluster levels, factors their Schur
  complement, and searches θ with `BoundedQuasiNewton`. Spec 4d-1 §10 has the details.
- `LinearREClustersKernelSuite` builds every fixture case's statistics without Spark and passes all seven cases,
  REML and ML:
  - the criterion at pprof_py's tightened θ (T-fn);
  - θ, β, σ, the standard errors, the criterion and every factor's BLUPs against both pprof_py and lme4.
  Its first run failed in the test itself: a Set had deduplicated the level pairs' indices.
- The API check caught `math.log` and `math.sqrt` in the kernel; it uses `StrictMath` now, as §8.1 requires.
- Next: the engine's single pass, the fit, fitted values and predictions, under a spec of their own
  (`LinearREClusterSpec`), so that 4a's types stay unchanged (spec §10).

Evidence (assistant sandbox): numerics and engine-test compile with the build's flags after scalafmt;
`LinearREClustersKernelSuite` passes, 7 of 7; `check-engine-api.sh` passes; the patch applies to a fresh clone of
`main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI run.

## Round 136 (2026-11-05): slice 4d-1 fixtures and calibration (`fixtures/linear-re-clusters`)

- The maintainer approved D-69 as proposed (2026-11-05).
- `reference/fixtures/linear_re_cluster_fixtures.py` and `linear_re_cluster_r.R` (`generate.py --family
  linear-re-clusters`, about two minutes) make seven cases of crossed providers and cluster factors. Each has
  pprof_py's REML and ML fits at its defaults and tightened, `lmer`'s REML and ML fits with tight tolerances, and a
  negative control. `calibrate.py` gains `linear_re_clusters`; `compare_outputs.py` knows the family.
- Findings (spec 4d-1 §9): pprof_py's tightened optima and lme4's agree to the optimum's precision, BLUPs included,
  and the boundary case has θ = 0 in both. Proposed as D-70, with the classes for the code round.
- The fixtures are a new family rather than new `fixtures/linear-re` cases (D-70 item 1).

Evidence (assistant sandbox): `generate.py --family linear-re-clusters` and its regeneration from the committed
inputs, byte for byte; `calibrate.py` passes every family; the patch applies to a fresh clone of `main` with an
identical tree, scalafmt is clean, and `check-engine-api.sh` passes.

What to send back: the decision on D-70.

## Round 135 (2026-11-05): slice 4d-1 specification (the linear model's cluster factors)

- The maintainer approved D-68 as proposed (2026-11-05).
- `docs/spec/linear/random-effect-clusters.md` specifies slice 4d-1 (D-69, awaiting approval), from a reading of
  pprof_py's `_build_H_C`, `_solve_inner` and `_objective_from_state`.
  - θ per factor by profiled REML or ML, solved by eliminating the provider block onto the cluster levels;
  - one pass of level and level-pair sums, then the search on the driver with `BoundedQuasiNewton`;
  - the fixed-effect tables, θ̂ and σ̂θ̂, every factor's BLUPs, fitted values and predictions, with provider
    profiling refused as pprof_py refuses it;
  - a fit without cluster factors unchanged.
- Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean
on the build's modules, and `check-engine-api.sh` passes.

What to send back: the decision on D-69, and the CI runs for rounds 132 to 134.

## Round 134 (2026-11-05): part 4d plan, cluster terms

- `docs/spec/random-effects/cluster-terms-plan.md` proposes part 4d (D-68, awaiting approval): crossed cluster
  factors in the linear model (estimation only, as pprof_py) and in the logistic model (every method, `exact` with
  one cluster factor), then persistence, jobs, Python and 4c's stage 2. The core eliminates the provider block onto
  the cluster levels from provider × cluster cell sums.
- Round 134's probe (3,000 records, 30 providers crossed with 8 clusters):
  - pprof_py's linear fit with `cluster_vars` agrees with `lmer`'s REML within 2·10⁻⁷ in θ, and refuses provider
    profiling;
  - its logistic fit agrees with `glmer`'s Laplace fit within 4·10⁻⁵, and every method works, `exact` among them.
- Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean
on the build's modules, and `check-engine-api.sh` passes; the probe's scripts and output are in the evidence log.

What to send back: the decision on D-68, and the CI runs for rounds 132 and 133.

## Round 133 (2026-11-05): slice 4c-3 Python, save and load

- The facade gains save, load and attach for random-cluster fits, and summary, tables and covariate tests for a saved
  fit without its records. The engine's `summary` now rests on `summaryOf`, which needs no records.
- `LogisticFERandomClusterModel.save(path)` and `load(spark, path, df=None)`. Without `df`, the tables, scalars and
  `summary(stage1)` work, and the record-level methods raise and name the remedy.
- `test_fe_random_cluster.py` gains a save-and-load test; the Python guide's section; spec 4c-3 §10. Slice 4c-3 is
  complete, and with it part 4c's code.

Evidence (assistant sandbox): engine, engine-test, app and app-test compile with the build's flags after scalafmt;
the random-cluster suites (model, persistence, job) and `PythonApiLogisticRESuite` pass, and so do the random-cluster
Python tests and the whole Python suite (the evidence log lists them); `check-engine-api.sh` passes; the patch applies
to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 132 and 133.

## Round 132 (2026-11-05): slice 4c-3 persistence and job runner

- CI passed round 131; the maintainer approved D-67 as proposed (2026-11-05).
- The random-cluster fit now counts and fingerprints its rows in its validation pass. `LogisticFERandomClusterFitIO`
  saves everything but the records, `load` returns the saved fit, and `attach` re-joins the training data after
  checking it.
- `LogisticFERandomClusterRunSpec` and `LogisticFERandomClusterJob` run `fe-random-cluster` specifications, from given
  values or from saved stage-1 and three-stage fits, with every output and a run record. The other six parsers
  refuse the model by name.
- `LogisticFERandomClusterFitIOSuite` (3) and `LogisticFERandomClusterJobSuite` (3); `docs/guide/fe-random-cluster-job.md`;
  spec §9.
- Found by the API check: the first draft of `save` asked Hadoop whether the path existed, which needs the
  SparkContext (ARCH-2). The metadata write in `errorifexists` mode does the job instead.
- Found by the job suite: with both sources given, the parser did not report that `summary` needs the stages
  source alone. It does now.

Evidence (assistant sandbox): engine, engine-test, app and app-test compile with the build's flags after scalafmt; the
new suites, `LogisticFERandomClusterSuite` and app's other suites pass (the evidence log lists them);
`check-engine-api.sh` passes; the patch applies to a fresh clone of `main` with an identical tree, and scalafmt is
clean on the build's modules.

What to send back: the CI run.

## Round 131 (2026-11-05): slice 4c-3 specification (persistence, job runner, Python)

- CI passed round 130.
- `docs/spec/logistic/fe-random-cluster-job.md` specifies slice 4c-3 (D-67, awaiting approval), with no new
  statistics:
  - an order-free fingerprint of the fit's rows, computed in the validation pass;
  - `LogisticFERandomClusterFitIO` format version 1, saving everything but the records, with `attach` to re-join
    the training data, as the three-stage model does;
  - `LogisticFERandomClusterJob` for `model` `fe-random-cluster`, from given values or from the paths of saved
    `LogisticFE` and three-stage fits, with every output and a run record;
  - Python's `save` and `load(spark, path, df=None)`.
- Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean
on the build's modules, and `check-engine-api.sh` passes.

What to send back: the decision on D-67.

## Round 130 (2026-11-05): CI fix, the logistic random-effect searches and he2013 on the driver when they fit

- CI passed round 128, but round 129's run exceeded the job's 30-minute limit: its he2013 tests added minutes to
  suites that already paid a Spark job for each of hundreds of evaluations (OI-99).
- `LogisticREOptions.path` (`auto`, `driver`, `executors`): when the working set's rows take at most half the driver
  budget, `auto` collects the blocks once and the searches run the kernel on them. Otherwise each evaluation is a
  pass, as before. he2013 does the same with its cells, through the random-cluster model's existing `path` option.
  The same functions run in the same order, so both paths give the same bits. `LogisticRESuite` and
  `LogisticFERandomClusterSuite` each gain a test that checks this, driver against executors.
- Sandbox timings, before and after:
  - `LogisticREInferenceSuite`, about 4 minutes before and 1 after; its profile test went from 110 to 5 seconds;
  - the he2013 tests, about 3.5 minutes before and 0.5 after;
  - `LogisticRESuite`'s engine tests, about 3 minutes before and 1.3 after.
- No statistics change; spec notes in 4b-1 and 4c-2 §10; OI-99 updated.

Evidence (assistant sandbox): engine, engine-test, app, app-test, bench and bench-test compile with the build's flags
after scalafmt; `LogisticRESuite`, `LogisticREInferenceSuite`, `LogisticFERandomClusterSuite`, `LogisticREFitIOSuite`,
`LogisticREJobSuite`, `PythonApiLogisticRESuite` and `S1LogisticRESuite` pass, and so do the Python logistic
random-effect and random-cluster tests (the evidence log lists them); `check-engine-api.sh` passes; the patch applies
to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI run. If a job still nears its limit, its log's slowest suites.

## Round 129 (2026-11-05): slice 4c-2 code, the he2013 estimator

- The maintainer approved D-66 as proposed (2026-11-05).
- `engine.logistic.He2013` runs He et al.'s iteration in pprof_py's order, over record cells. Each iteration is
  three passes (the E-step, the M-step and the objective), with cell sums added on the driver in a fixed order.
  Spec 4c-2 §9 has the details.
- `LogisticFERandomClusterOptions` takes `estimator` `he2013` and `convergenceCriterion`; the facade and Python pass
  them.
- `LogisticFERandomClusterSuite` gains five he2013 tests, one per case, and the σ = 0 test of X-049. Every case's
  fixed point matches pprof_py at D-66's classes, and every default run takes pprof_py's iteration count.
  `test_fe_random_cluster.py` gains a he2013 test.
- Fixed on the way: integral keys arrived as `Integer` from CSV reading, which `GroupKey` rejects, so the cells' keys
  are cast to Long, as `compress` does.

Evidence (assistant sandbox): engine, engine-test and app compile with the build's flags after scalafmt;
`LogisticFERandomClusterSuite` passes, and so do the Python random-cluster tests and the whole Python suite (the
evidence log lists them); `check-engine-api.sh` passes; the patch applies to a fresh clone of `main` with an identical
tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 128 and 129.

## Round 128 (2026-11-05): slice 4c-2 fixtures and calibration (he2013)

- The maintainer approved D-65 as proposed, with X-049 (2026-11-05). Round 127 reached `main` during this round
  (`5003ab1`).
- `fe_random_cluster_fixtures.py` adds pprof_py's he2013 fits to every case, under both criteria, at the defaults and
  at the fixed point, with the fixed point's exact test, measures and a negative control. `calibrate.py`'s
  `fe_random_cluster` gains their checks.
- Findings (spec 4c-2 §8):
  - the two criteria reach the same fixed point;
  - convergence is linear, so the default runs stop about 10⁻⁵ from the fixed point;
  - the fitted values mix the last update's γ with the moments before it, as §2 says.
  Proposed as D-66, with the classes for the code round, the default runs' iteration counts among them.

Evidence (assistant sandbox): `generate.py --family fe-random-cluster` and its regeneration from the committed inputs,
byte for byte; `calibrate.py` passes every family; the patch applies to a fresh clone of `main` with an identical
tree, scalafmt is clean, and `check-engine-api.sh` passes.

What to send back: the decision on D-66.

## Round 127 (2026-11-05): slice 4c-2 specification (the `he2013` estimator)

- `docs/spec/logistic/fe-random-cluster-he2013.md` specifies slice 4c-2 (D-65, awaiting approval): pprof_py's
  `estimator="he2013"`, He et al. (2013)'s alternating iteration, step for step. It covers:
  - the fixed nodes of N(0, σ²), the E-step on the records with the fractional outcome's mixture form, and the Newton
    step with He et al.'s second-order terms;
  - the information floor, the clipping, both convergence criteria, and pprof_py's `maxIter` + 1;
  - two passes a iteration over cells in canonical order (OI-101 beyond the driver budget).
- Round 127's probe (pprof_py on frc-base, not a fixture):
  - he2013 converges in 22 iterations under `max_delta_gamma` and 34 under `relative`;
  - its γ̂ differs from `marginal`'s by up to 0.072, and its marginal log-likelihood is lower (−1535.559 against
    −1535.504);
  - pprof_py raises `ZeroDivisionError` at σ = 0 (X-049, proposed: pprof_spark takes the limit and iterates).
- Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean
on the build's modules, and `check-engine-api.sh` passes; the probe's script and output are in the evidence log.

What to send back: the decision on D-65, with X-049.

## Round 126 (2026-11-05): slice 4c-1 Python, the random-cluster wrapper

- `PythonApi` gains ten `feRandomCluster*` methods: fits from given values or from stages, and the summary, tables,
  tests, measures, intervals and fitted values.
- `LogisticFERandomCluster` and `LogisticFERandomClusterModel`, with pprof_py's names. `stage1` is a
  `LogisticFixedEffectModel` and `stage2` a `ThreeStageModel`; pprof_py's two-factor `LogisticRandomEffectModel`
  waits for part 4d.
- `test_fe_random_cluster.py` (2 tests); spec 4c-1 §12. Slice 4c-1 is complete.
- The sandbox's `pytest.sh` is rebuilt (§5).

Evidence (assistant sandbox): app and app-test compile with the build's flags after scalafmt; the new Python tests
pass, 2 of 2; `PythonApiSuite`, `PythonApiLinearRESuite` and `PythonApiLogisticRESuite` pass, and so does the whole
Python suite (the evidence log has both); `check-engine-api.sh` passes; the patch applies to a fresh clone of `main`
with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 125 and 126.

## Round 125 (2026-11-05): slice 4c-1 engine, fixed provider effects with random clusters

- The maintainer approved D-64 as proposed (2026-11-05). Round 124 reached `main` during this round (`2b2ab47`).
- `engine.logistic.LogisticFERandomCluster` makes the three-stage model's stage 3 a model of its own. It takes β, σ
  and the start given or from a `LogisticFE` fit and a three-stage stage-2 fit, and counts an optional observed
  outcome in the tests. `summary` is delegated to stage 1; `test`, `measures`, `intervals` and `fitted` use the
  three-stage code. Spec 4c-1 §11 has the details.
- `LogisticFERandomClusterSuite` (8 tests) passes on its first run:
  - every fixture case against pprof_py's tightened fit at D-64's classes;
  - σ = 0 by the score equations, since LogisticSpec has no offset for the comparison D-64 planned;
  - the stage sources reproducing a three-stage fit's own stage 3 bit for bit;
  - the refusals.

Evidence (assistant sandbox): engine and engine-test compile with the build's flags after scalafmt;
`LogisticFERandomClusterSuite` passes, 8 of 8; `check-engine-api.sh` passes; the patch applies to a fresh clone of
`main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 124 and 125.

## Round 124 (2026-11-05): slice 4c-1 fixtures and calibration (`fixtures/fe-random-cluster`)

- The maintainer approved D-63 as proposed (2026-11-05).
- `reference/fixtures/fe_random_cluster_fixtures.py` (`generate.py --family fe-random-cluster`, about two minutes)
  makes five cases of crossed providers and clusters. Each runs pprof_py's `LogisticFERandomClusterModel` with β, σ
  and the start given, at its defaults and tightened, with tests, intervals, measures and negative controls.
  `calibrate.py` gains `fe_random_cluster`, and `compare_outputs.py` compares the family at the classes it states.
- Findings (spec 4c-1 §10), proposed as D-64 with the classes for the code round:
  - `marginal` converges quadratically;
  - pprof_py cannot fit σ = 0 (X-005), so the fixtures take σ = 0.05;
  - every strict check passes, and the negative controls miss by at least 1.8·10⁷.
- The calibration's first run failed one check, which compared a provider's infinite limits (all outcomes 0) by
  difference. It now requires infinite ends to be equal.

Evidence (assistant sandbox): `generate.py --family fe-random-cluster` and its regeneration from the committed inputs
into a temporary directory, byte for byte; `calibrate.py` passes every family; the patch applies to a fresh clone of
`main` with an identical tree, scalafmt is clean, and `check-engine-api.sh` passes.

What to send back: the decision on D-64, and round 122's CI run.

## Round 123 (2026-11-05): part 4c begins, the slice 4c-1 specification

- CI passed round 121; round 122's run is to come.
- The sandbox's reference environment is restored (§5): R 4.3.3 with lme4 1.1-35.1 from Ubuntu's packages, and
  pprof_py at `9320766` with the fixtures' pinned requirements.
- `docs/spec/logistic/fe-random-cluster.md` specifies slice 4c-1 (D-63, awaiting approval). It covers pprof_py's
  `LogisticFERandomClusterModel` as a model of its own, over the three-stage model's stage 3 and its inference.
  - β, σ and the start come either given or from a `LogisticFE` fit and a three-stage stage-2 fit.
  - The estimator is `marginal`; `summary` is delegated to stage 1; the tests, intervals and measures use the
    three-stage code.
  - Validation uses the three-stage fixtures and a new `fixtures/fe-random-cluster` family.
- Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean
on the build's modules, and `check-engine-api.sh` passes.

What to send back: the decision on D-63, and round 122's CI run.

## Round 122 (2026-11-05): part 4b's S1 scale smoke, prepared

- The sandbox had been reset since round 121, so the round began by rebuilding a minimal build-and-test kit (§5).
- `pprof.spark.bench.S1LogisticRE` runs part 4b's S1 smoke as a `spark-submit` application, as `S1LinearRE` does for
  part 4a. On `bench.synthetic`'s logistic point (10⁷ rows, 10⁴ providers, 20 features by default) it runs:
  - the Laplace fit, then the Wald tests, option `alpha`, the measures and the SM ratio intervals;
  - an R0 rerun, checked bit for bit;
  - with `--layout true`, a fit with half-size blocks, within T-part.
  Its checks cover the fixed effects, σ̂ and the `alpha` intervals' coverage. The count tests and the profile are
  left to S2 (OI-99). One JSON report holds the timings, the driver's peak heap, the single-task stages and every
  verdict.
- `S1LogisticRESuite` runs a small point (n = 2·10⁴, m = 100, p = 4) and every check passes: R0 identical, max |z|
  1.31, σ̂'s z −1.23, coverage 0.93, half-size blocks equal. `docs/parity/scale/s1-logistic-re.md` describes the
  point, the checks and the commands; the parity matrix's 4b rows point to it; OI-100.

Evidence (assistant sandbox, the rebuilt kit): numerics, testkit, engine, bench and bench-test compile with the build's
flags after scalafmt; `S1LogisticRESuite` passes, 2 of 2, and its report is in the evidence log; `check-engine-api.sh`
passes; the patch applies to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's
modules.

What to send back: the CI run for rounds 121 and 122, and, when you can, the S1 reports of parts 4a and 4b.

## Round 121 (2026-10-23): slice 4b-3 Python, save and load

- CI passed rounds 118, 119 and 120.
- The facade gains `logisticRESave` and `logisticRELoad`. `LogisticRandomEffectModel` gains `save(path)` and
  `LogisticRandomEffectModel.load(spark, path)`.
- `PythonApiLogisticRESuite` gains a round-trip test and `test_logistic_re.py` one more; the Python guide; spec 4b-3
  §10. Slice 4b-3 is complete, and with it part 4b's code.

Evidence (assistant sandbox): app and app-test compile with the build's flags after scalafmt;
`PythonApiLogisticRESuite` passes, 4 of 4, and the Python logistic random-effect tests, 7 of 7; `check-engine-api.sh`
passes; the patch applies to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's
modules.

What to send back: the CI run.

## Round 120 (2026-10-23): slice 4b-3 persistence and job runner

- The maintainer approved D-62 as proposed (2026-10-23).
- `engine.logistic.LogisticREFitIO` (format version 1) saves and loads a fit bit for bit, never overwriting, and
  refuses other kinds, unknown versions and short provider tables.
- `app.LogisticRERunSpec.parse` and `app.LogisticREJob` run `model` `logistic-re` specifications with every output
  of slices 4b-1 and 4b-2: one or more provider-test methods, the measures and intervals, the profile, predictions
  and fitted values, then a run record. The five other parsers refuse `logistic-re` by name.
- `LogisticREFitIOSuite` (3 tests) and `LogisticREJobSuite` (4 tests); `docs/guide/logistic-re-job.md`; spec §9.

Evidence (assistant sandbox): engine, engine-test, app and app-test compile with the build's flags after scalafmt;
`LogisticREFitIOSuite` passes, 3 of 3, and all nine of app's suites, 32 of 32, after a parser fix (`stage2` kept when
another fit option is invalid); `check-engine-api.sh` passes; the patch applies to a fresh clone of `main` with an identical tree, and
scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 118 to 120.

## Round 119 (2026-10-23): slice 4b-3 specification (persistence, job runner, Python)

- CI passed round 117; round 118's run is to come.
- `docs/spec/logistic/random-effect-job.md` specifies slice 4b-3 (D-62, awaiting approval), as slice 4a-3 did for the
  linear model, with no new statistics:
  - `LogisticREFitIO` format version 1;
  - `pprof.spark.app.LogisticREJob` for `model` `logistic-re`, with every output of slices 4b-1 and 4b-2 and one or
    more provider-test methods, each in its own directory;
  - the six jobs refusing each other's specifications;
  - Python `save` and `load`.
- Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean
on the build's modules, and `check-engine-api.sh` passes.

What to send back: the decision on D-62, and round 118's CI run.

## Round 118 (2026-10-23): slice 4b-2 Python, the logistic random-effect inference wrapper

- `PythonApi` gains `logisticRECovariateTests`, `logisticRETest`, `logisticREAlphaIntervals`, `logisticREMeasures`,
  `logisticREIntervals` and `logisticREProfile`. `LogisticREInference.test` builds its table in the fit's session, so
  a Wald test needs no data.
- `LogisticRandomEffectModel` gains `summary`, `test`, `calculate_confidence_intervals`,
  `calculate_standardized_measures` and `profile_sigma`, with pprof_py's names. The methods that read rows take the
  training data `df`; `null_model`, `exact` and other intervals are refused.
- `PythonApiLogisticRESuite` gains one test and `test_logistic_re.py` three; the guide; spec 4b-2 §14. Slice 4b-2
  is complete.

Evidence (assistant sandbox): engine, app and app-test compile with the build's flags after scalafmt;
`PythonApiLogisticRESuite` passes, 3 of 3, and the Python logistic random-effect tests, 6 of 6, as CI's python job
runs them; `check-engine-api.sh` passes; the patch applies to a fresh clone of `main` with an identical tree, and
scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 117 and 118.

## Round 117 (2026-10-23): slice 4b-2 engine, logistic random-effect inference

- The maintainer approved D-61 as proposed (2026-10-23).
- The kernel's `at` and the engine's `LogisticRE.fitAt` give a fit at given (σ, β), and `LogisticRE.training` gives
  the fingerprint-checked training data. `engine.logistic.LogisticREInference` adds `summary`, `test` (`wald`,
  `poibin_exact`, `resampling`), `alphaIntervals`, `measures`, `smIntervals` and `profileSigma`; spec 4b-2 §13.
- Fixed on the way: nAGQ = 0 fits reported `records` = 0 in their provider table (round 112).
- Found by the lockstep and adopted:
  - pprof_py's floor rule for `resampling` (exact tails at the Monte Carlo floor);
  - X-024's allowance for `poibin_exact`'s small p-values;
  - the Monte Carlo standard error of a two-sided p.
- `LogisticREInferenceSuite` (9 tests) passes, the profile interval included. It takes about 4 minutes, the profile
  about 2 (OI-99).

Evidence (assistant sandbox): numerics, engine and engine-test compile with the build's flags after scalafmt;
`LogisticREInferenceSuite` passes, 9 of 9, and `LogisticREKernelSuite` and `LogisticRESuite` pass after the
refactor; `check-engine-api.sh` passes; the patch applies to a fresh clone of `main` with an identical tree, and
scalafmt is clean on the build's modules.

What to send back: the CI run.

## Round 116 (2026-10-23): slice 4b-2 fixtures and calibration

- The maintainer approved D-60 as proposed, with X-045 to X-048 (2026-10-23).
- `logistic_re_fixtures.py` adds `inference_pprof_py.json` to every case, from pprof_py's tightened fit:
  `summary`, twelve test variants, option `alpha`, the `SM` intervals, the measures, `profile_sigma` and negative
  controls. `logistic_re_r.R` adds R pprof's `logis_re` family on `glmer`'s tightened fit and lme4's profile
  interval on a fine grid. `REFERENCE.lock` pins R pprof's six files, and `calibrate.py` gains
  `logistic_re_inference`.
- The first calibration failed 14 checks, all on the references' precision: R pprof inside `glmer`'s default fit,
  and lme4's default profile grid. Run to their precision, every strict check passes; lgre-small-sigma's Wald tests
  are a boundary fit, informational (X-048). Proposed as D-61, with the classes for the code round.
- The family's generation takes about 10 minutes now, mostly the profiles.

Evidence (assistant sandbox): `generate.py --family logistic-re` and its regeneration from the committed inputs into
a temporary directory, compared by `compare_outputs.py`; `calibrate.py` passes every family; the patch applies to a
fresh clone of `main` with an identical tree, scalafmt is clean, and `check-engine-api.sh` passes.

What to send back: the decision on D-61.

## Round 115 (2026-10-23): slice 4b-2 specification (logistic random-effect inference, measures, σ's profile)

- CI passed round 114, and with it rounds 112 and 113.
- `docs/spec/logistic/random-effect-inference.md` specifies slice 4b-2 (D-60, awaiting approval):
  - `summary`; the tests `wald`, `poibin_exact` and `resampling`; option `alpha` and the `SM` intervals; the
    standardized ratios and rates; and `profile_sigma`;
  - the distributed plan, which reuses slice 2c's count tests, the three-stage model's resampling and X-026's
    binned direct sums;
  - lockstep validation at pprof_py's tightened estimates.
- Probes (sandbox, not fixtures) on lgre-base, of pprof_py, R pprof 1.0.3's `logis_re` family (its sources from the
  CRAN mirror's tag, with `computeDirectExp` written in R) and lme4:
  - pprof_py's and R pprof's Wald tests agree, and so do their direct measures and direct intervals;
  - R pprof's summary uses `glmer`'s default `vcov` and gives p-values of 2.000000 and 1.999991 for negative
    estimates; its indirect ratios are model-based (X-047);
  - pprof_py's one-sided indirect intervals keep a finite upper limit (X-045);
  - its intervals' `mean` is unweighted, 0.0091 against 0.0562 (X-046);
  - `profile_sigma` (0.422371, 0.743147) agrees with lme4's profile (0.422368, 0.743168) within 3·10⁻⁵;
  - `poibin_tails` rounds the observed count, so fractional outcomes run.
- X-048 is proposed from reading pprof_py's Wald test at a boundary fit. Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean
on the build's modules, and `check-engine-api.sh` passes; the probes' scripts and outputs are in the evidence log.

What to send back: the decision on D-60, with X-045 to X-048.

## Round 114 (2026-10-23): CI fix, T-est registered as a tolerance class

- CI failed rounds 112 and 113 in `TolerancesSuite` ("the file defines nothing beyond the known classes and
  parameters"): round 112 added T-est's two entries to `tolerances.conf` but not to `Tolerances.Classes`, and its
  rehearsal ran only `FixturesSuite` of testkit's tests.
- `Tolerances.Classes` gains T-est; PROJECT_CONTEXT §8.4 gains its row (v2.10); §6 of this file gains the lesson.
  Nothing else changes.

Evidence (assistant sandbox): testkit and testkit-test compile with the build's flags after scalafmt; all four of
testkit's suites pass (`TolerancesSuite`, `FixturesSuite`, `SparkSuiteSuite`, `LocalSparkSuite`), and so do
`LogisticREKernelSuite` and the kernel sweep of `LogisticRESuite`, which use T-est; `check-engine-api.sh` passes; the
patch applies to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI run.

## Round 113 (2026-10-23): slice 4b-1 Python, the logistic random-effect wrapper

- The maintainer approved D-59 as proposed (2026-10-23).
- `app.LogisticRERunSpec.model` parses the model's `columns` and `fit` JSON, every problem at once. The facade uses
  it from the start (no detour like round 99's), and slice 4b-3's job runner will extend it.
- `PythonApi` gains `logisticREFit`, `logisticREModel`, `logisticRESummary`, `logisticREProviders`,
  `logisticREPredict` and `logisticREFitted`.
- `LogisticRandomEffect` and `LogisticRandomEffectModel`: pprof_py's argument names, warnings for unused settings,
  `predict` (response or link, the BLUPs under any key type), `fitted_values`, `providers`, `get_random_effects`,
  `get_sigma` and `standard_errors`.
- `PythonApiLogisticRESuite` (2 tests) and `test_logistic_re.py` (3 tests); the Python guide's section, which notes
  how fractional outcomes are treated; spec §15, which records that `max_iter_pirls` is not used. Slice 4b-1 is
  complete.

Evidence (assistant sandbox): app and app-test compile with the build's flags after scalafmt;
`PythonApiLogisticRESuite` passes, 2 of 2, and the Python logistic random-effect tests, 3 of 3, with the whole
Python suite as CI's python job runs it; `check-engine-api.sh` passes; the patch applies to a fresh clone of `main`
with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 112 and 113.

## Round 112 (2026-10-23): slice 4b-1 engine `LogisticRE`; D-59 proposed

- The maintainer asked about the agreement between pprof_spark, lme4 and pprof_py. A probe of lme4's own objective
  found the three optima equally optimal there, within 2·10⁻¹¹ deviance units, except:
  - lgre-shifted, where lme4's own optimum is 0.021 units worse than pprof_spark's;
  - lgre-fractional, where `glmer` fits a different, internally inconsistent model (spec §14.3).
  The end-to-end class T-opt is about a hundred times looser than the observed agreement. The maintainer agreed to
  tighten it in this round (D-59, proposed).
- `engine.logistic.LogisticRE` (spec §14.1): validation, the centring and aliasing passes, `DistributedBlocks` over
  the linear model's provider-local working set, the provider table, `predict` (X-044 fixed), `fitted` and
  `laplaceDeviance`. `InputProblem.OutsideUnitInterval` and the class T-est are new; `LinearFE.fingerprintOf` is
  visible to the engine.
- The fixtures' fixed points move one centred coordinate at a time, and `fixtures/logistic-re` is regenerated. The
  calibration passes, and lgre-shifted's checks at fixed parameters are strict (0.006 of T-coef, where the old points
  gave 3.3·10⁸).
- `LogisticRESuite` (6 tests): the kernel on every case and both nAGQ at T-est against pprof_py, with the optimality
  check; the engine against the kernel on three cases; the invariances; the refusals.
- An engine fit takes about 200 Spark jobs, about 35 seconds on 3,000 rows locally (OI-99). The nAGQ = 0 step
  gathers m providers' sums on the driver (OI-98).

Evidence (assistant sandbox): numerics, engine, testkit and their tests compile with the build's flags after
scalafmt; `LogisticREKernelSuite`, `FixturesSuite` and `LogisticRESuite` pass (the evidence log lists them);
`calibrate.py` passes every family; `check-engine-api.sh` passes; the patch applies to a fresh clone of `main` with an
identical tree, and scalafmt is clean on the build's modules.

What to send back: the decision on D-59, and the CI runs for rounds 110 to 112.

## Round 111 (2026-10-22): slice 4b-1 numerics kernel `LogisticRE`

- The maintainer approved D-58 as proposed, with X-044 (2026-10-22). Round 110 was not yet on `main` when this round
  began, so this patch applies after round 110's.
- `numerics.kernels.LogisticRE`:
  - per block: the Laplace deviance and its analytic gradient, with every provider's mode by a bracketed Newton
    from 0; the nAGQ = 0 Newton sums; the modes;
  - `stage1Solve`, the nAGQ = 0 Newton through the Schur complement;
  - `fit`: nAGQ = 0 by a grid and Brent's minimization, then nAGQ = 1 by the new
    `BoundedQuasiNewton.minimizeWithGradient`; the estimates of spec §4, centred features transformed back.
- Two bugs were found and fixed while checking against the fixtures before delivery:
  - the nAGQ = 0 cross-products used features not yet centred for the row;
  - the mode's bracket moved an exact root to the bracket's midpoint, which Neumaier's sums make common.
- `LogisticREKernelSuite` (5 tests); `FixturesSuite` mirrors the 4b-1 calibration; spec §13.
- An out-of-repository harness checks the kernel against `fixtures/logistic-re`: D, its gradient and D₀ at fixed
  parameters, both fits against pprof_py and lme4, and lgre-shifted's invariance. Every check passes (the evidence
  log has the output).

Evidence (assistant sandbox): numerics, numerics-test, testkit and testkit-test compile with the build's flags after
scalafmt; `LogisticREKernelSuite` (5) and `FixturesSuite` (20) pass, 25 of 25; `check-engine-api.sh` passes; the patch
applies after round 110's to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 110 and 111 (apply round 110's patch first).

## Round 110 (2026-10-22): slice 4b-1 fixtures and calibration (`fixtures/logistic-re`)

- The maintainer approved D-57 as proposed, with X-043 (2026-10-22).
- `reference/fixtures/logistic_re_fixtures.py` and `logistic_re_r.R` (`generate.py --family logistic-re`, about two
  minutes) make the ten cases of spec 4b-1 §10 with nAGQ = 1 and nAGQ = 0:
  - pprof_py and `glmer` at their defaults and with their tolerances tightened;
  - the Laplace deviance at four points within two standard errors of the optimum, with central differences;
  - the nAGQ = 0 criterion at three values of σ;
  - negative controls at the provider level.
- `calibrate.py` gains `logistic_re` (`docs/parity/logistic-re-calibration.md`), and `compare_outputs.py` compares the
  family at T-opt, with the values at fixed parameters at 10⁻⁸.
- Findings (spec 4b-1 §12), proposed as D-58:
  - The tightened optima agree within 0.017 of T-opt.
  - The values at fixed parameters need T-coef, not T-fn: both references' inner PIRLS stop at a relative tolerance.
  - `glmer` fits another model to fractional outcomes, so that case is compared with pprof_py alone.
  - lgre-shifted goes to invariance against lgre-base.
  - Single-row controls are too weak for T-opt, so the controls flip a provider.
  - X-044: pprof_py's `predict(use_re=True)` adds no BLUP under integer keys.
- `FixturesSuite`'s mirror of these checks comes with 4b-1's code, once D-58 sets the classes.

Evidence (assistant sandbox): `generate.py --family logistic-re`, and its regeneration from the committed inputs into
a temporary directory, compared by `compare_outputs.py`; `calibrate.py` passes every family, and the earlier calibration
documents are unchanged; the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean, and
`check-engine-api.sh` passes.

What to send back: the decision on D-58, with X-044.

## Round 109 (2026-10-22): part 4b begins, the slice 4b-1 specification (logistic random-effect estimation)

- The maintainer has no time yet to run part 4a's S1 smoke and asked to move on. OI-97 records that part 4a's smoke
  and gate review wait for that run and for CI's reports on rounds 101 to 108.
- `docs/spec/logistic/random-effect-estimation.md` specifies slice 4b-1 (D-57, awaiting approval):
  - The Laplace optimum over (σ, β) by `BoundedQuasiNewton` with the analytic gradient (§2.1). Each evaluation is
    one pass over provider-local blocks, in which every provider's mode is found by Newton's method on its own rows
    from 0, as the three-stage stage 2 does.
  - The nAGQ = 0 fit: Newton over (β, u) through the Schur complement, then Brent over σ. It also starts nAGQ = 1.
  - pprof_py's estimates and fit statistics, with Var(β̂) as the information conditional on the modes; the data
    contract with X-038's and X-040's rules; edge cases; the Python mapping; fixtures `fixtures/logistic-re` at T-opt
    with function-level checks of D and its gradient.
- Probes (sandbox, not fixtures), on round 94's data:
  - pprof_py's standard errors match `glmer`'s `vcov(use.hessian = FALSE)`; `glmer`'s default is about 0.25% larger
    (X-043, proposed).
  - pprof_py's −2ℓ equals `glmer`'s −2·`logLik`, whose `deviance` is the conditional `drsum`; AIC and BIC count p + 1.
  - Without a provider effect, both fits give an interior σ̂ = 0.0312.
- Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean
on the build's modules, and `check-engine-api.sh` passes; the probes' scripts and outputs are in the evidence log.

What to send back: the decision on D-57, with X-043.

## Round 108 (2026-10-22): part 4a's S1 scale smoke, prepared

- `pprof.spark.bench.S1LinearRE` (bench module) runs the S1 smoke of part 4a as a `spark-submit` application (the
  maintainer's choice). It generates `bench.synthetic`'s linear point under `--path` (n = 10⁷, m = 10⁴, p = 20 by
  default) unless its manifest is there, and verifies it. It then fits three times:
  - on the driver;
  - with the driver budget at three quarters of the providers' summaries, so the search runs across the cluster;
  - on input repartitioned under another `spark.sql.shuffle.partitions` (R0).
  The provider tests, option `alpha` and the measures follow the first fit. One JSON report records the stage
  timings and the driver's peak heap, the single-task stages, and every check with its verdict: bitwise identity of
  the three fits, the search paths, the recovery of β, σ_α and σ (|z| ≤ 4.5), and the coverage of the `alpha`
  intervals.
- `S1LinearRESuite` runs a small point (n = 2·10⁴, m = 100, p = 4): every check passes, and a second run reuses the
  data. `docs/parity/scale/s1-linear-re.md` describes the point, the checks, the commands and what to send back, and
  its results section waits for the maintainer's run; the parity matrix's 4a rows point to it.

Evidence (assistant sandbox): testkit, bench and bench-test compile with the build's flags after scalafmt;
`S1LinearRESuite` passes, 2 of 2, and its report is in the evidence log; `check-engine-api.sh` passes; the patch
applies to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the S1 report from the cluster, and the CI runs for rounds 107 and 108.

## Round 107 (2026-10-22): slice 4a-3 Python, save and load

- `PythonApi.linearREModel` now delegates to `LinearRERunSpec.model`, so the facade and `LinearREJob` report the same
  problems in the same words; round 99's parser is gone. `linearRESave` and `linearRELoad` wrap `LinearREFitIO`.
- `LinearRandomEffectModel.save(path)` and `LinearRandomEffectModel.load(spark, path)`.
- `PythonApiLinearRESuite` (2 tests) and one Python test (save, load, overwriting, a parser problem); the Python guide;
  the parity matrix's 4a-3 row; spec §10. Part 4a's slices are complete.

Evidence (assistant sandbox): app and app-test compile with the build's flags after scalafmt;
`PythonApiLinearRESuite` passes, 2 of 2, and the Python linear random-effect tests, 7 of 7; `check-engine-api.sh`
passes; the patch applies to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's
modules.

What to send back: the CI runs for rounds 106 and 107.

## Round 106 (2026-10-22): slice 4a-3 persistence and job runner

- The maintainer approved D-56 as proposed (2026-10-22).
- `engine.linear.LinearREFitIO` (format version 1): a `metadata` record with every double as its bit pattern
  (θ_upper and the search's record included) and the provider table in Parquet; never overwriting; other kinds,
  unknown versions and a provider table of the wrong length refused.
- `app.LinearRERunSpec` and `app.LinearREJob` run `model` `linear-re` specifications with every output of slices
  4a-1 and 4a-2 and a run record written last; `RunSpec`, `LogisticRunSpec`, `ThreeStageRunSpec` and `LinearRunSpec`
  refuse `linear-re`, naming `LinearREJob`, and `LinearRERunSpec` refuses theirs. `LinearRERunSpec.model` parses
  `columns` and `fit` alone for the Python facade (round 107).
- `LinearREFitIOSuite` (3 tests) and `LinearREJobSuite` (4 tests); `docs/guide/linear-re-job.md`; spec §9.

Evidence (assistant sandbox): engine, engine-test, app and app-test compile with the build's flags after scalafmt;
`LinearREFitIOSuite`, `LinearREJobSuite` and `LinearJobSuite` pass, 9 of 9; `check-engine-api.sh` passes; the patch
applies to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI run.

## Round 105 (2026-10-22): slice 4a-3 specification (persistence, job runner, Python)

- `docs/spec/linear/random-effect-job.md` specifies slice 4a-3 (D-56, awaiting approval), as slice 3c did for the
  fixed-effect model, with no new statistics:
  - `LinearREFitIO` format version 1: a `metadata` line with every double as its bit pattern, and the provider table
    in Parquet, saved and loaded bit for bit.
  - `pprof.spark.app.LinearREJob` for `model` `linear-re`, with every output of slices 4a-1 and 4a-2 and a run record;
    the five jobs refuse each other's specifications by name.
  - Python `save` and `load`; the facade's parser moves to `LinearRERunSpec`'s.
- Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean
on the build's modules, and `check-engine-api.sh` passes.

What to send back: the decision on D-56, and the CI runs for rounds 103 and 104.

## Round 104 (2026-10-22): slice 4a-2 Python, the linear random-effect inference wrapper

- Round 103 is on `main` as `d3b233e`, with exactly the rehearsed tree, but it was committed with round 102's message
  ("Round 102: slice 4a-2 fixtures and calibration (linear-re inference)"). The maintainer kept the history; the
  round log and `STATUS.md` record the mapping. Re-applying an applied patch fails at every file it touches, and
  `git apply -R --check <patch>` says whether a patch is already in.
- `PythonApi` gains the linear random-effect inference methods: covariate tests, `fixed_effects_table` and
  `conf_int` as JSON; provider tests, option `alpha`, the measures and option `SM` as DataFrames.
- `LinearRandomEffectModel` gains `summary`, `fixed_effects_table`, `conf_int`, `test` (γ₀ = 0 by default),
  `confidence_intervals` and `standardized_measures`, with the fixed-effect wrapper's names; `LinearREFixedEffect`
  holds a table row.
- `python/tests/test_linear_re.py` gains 2 tests on lre-offset, against base R and pprof_py; the guide shows the
  methods; spec 4a-2 §14.

Evidence (assistant sandbox): app compiles with the build's flags after scalafmt; the linear random-effect Python
tests pass, 6 of 6, and the whole Python suite as CI's python job runs it; `check-engine-api.sh` passes; the patch
applies to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 103 and 104.

## Round 103 (2026-10-21): slice 4a-2 engine, linear random-effect inference and measures

- The maintainer approved D-55 as proposed (2026-10-21).
- `engine.linear.LinearREInference`: `summary`, `fixedEffectsTable` and `confInt`; `reference` and `test`
  (normal tails, slice 2c's table, every provider untested at a boundary fit); `alphaIntervals`; `measures` and
  `smIntervals`, from one pass over the training data checked against the fit's fingerprint (API-3).
- The fit's working set carries the offset after the weight, so the measures read ηᵢ = oᵢ + xᵢᵀβ̂ from the fit's own
  blocks; the estimates are unchanged and `LinearRESuite` passes as before.
- `LinearREInferenceSuite` (11 tests) checks every case but lre-shifted end to end. Covariate tables and tests at
  γ₀ = 0 and the median are compared with base R on lme4's tight fit, weighted fits included. The other test
  variants, option `alpha`, the SM intervals and the measures are compared with pprof_py. `FixturesSuite` mirrors
  `calibrate.py`'s 4a-2 checks. Spec §13 records the implementation.

Evidence (assistant sandbox): engine, engine-test, testkit and testkit-test compile with the build's flags after
scalafmt; `LinearREInferenceSuite` (11) and `LinearRESuite` (22) pass, 33 of 33; `FixturesSuite` passes, 19 of 19;
`check-engine-api.sh` passes; the patch applies to a fresh clone of `main` with an identical tree, and scalafmt is
clean on the build's modules.

What to send back: the CI run.

## Round 102 (2026-10-21): slice 4a-2 fixtures and calibration

- The maintainer approved D-54 as proposed, with X-041 and X-042 (2026-10-21).
- `linear_re_fixtures.py` and `linear_re_r.R` add slice 4a-2's outputs at the tight optima: pprof_py's `summary`,
  `fixed_effects_table`, `conf_int`, `test` (eight variants), intervals and measures (`inference_pprof_py.json`);
  base R's tails and quantiles on lme4's tight fit and R pprof's tests on its own default fit (`r_lme4.json`); the
  negative controls' z. REFERENCE.lock pins R pprof's `linear_re`, `test.linear_re` and `confint.linear_re`.
- `calibrate.py` gains `linear_re_inference` (`docs/parity/linear-re-inference-calibration.md`): every strict check
  passes, with the margins of D-55; the controls miss by at least 5.7·10⁵.
- Findings (spec 4a-2 §12), proposed as D-55:
  - pprof_py's rounded `summary` p-values are compared within their rounding.
  - At a boundary fit pprof_py leaves every provider untested, and §8 now follows it.
  - X-042 is corrected: R pprof's BLUP labels are in text order over values in numeric key order, so with integer
    keys its tests, intervals and direct differences are misaligned. Round 101's evidence had it backwards: provider
    10's 0.545 is right, and R's 0.188 is provider 2's.
  - The family's optimizer-limited values move beyond T-part between sandbox sessions, so `compare_outputs.py`
    compares them at T-opt and 10⁻⁸ (OI-96).
- `FixturesSuite`'s mirror of the new checks comes with 4a-2's code, once D-55 sets the classes.

Evidence (assistant sandbox): `generate.py --family linear-re` in 30 seconds, regenerating 4a-1's committed values
within the new classes; `calibrate.py` passes every family; the patch applies to a fresh clone of `main` with an
identical tree, scalafmt is clean, and `check-engine-api.sh` passes.

What to send back: the decision on D-55.

## Round 101 (2026-10-21): slice 4a-2 specification (linear random-effect inference and measures)

- CI is green through round 100, as the maintainer reported; `STATUS.md` records rounds 99.1 and 100 as merged.
- `docs/spec/linear/random-effect-inference.md` specifies slice 4a-2 (D-54, awaiting approval), as pprof_py defines
  it. `summary` uses t with n − p − m degrees of freedom, and `fixed_effects_table` and `conf_int` n − p. Provider
  tests take z = (b̂ⱼ − γ₀)/seⱼ with X-037's conditional SD, the theoretical null and slice 2c's table, with γ₀ = 0 by
  default. Intervals come with option `alpha` and with option `SM`. The indirect and direct differences follow
  pprof_py, whose observed values sum fitted values rather than outcomes, and they read the training data (API-3).
- Probes (sandbox, not fixtures) on lre-base, pprof_py against R pprof 1.0.3 (sourced at `1efc404`) with lme4:
  - pprof_py's `summary` rounds p-values to seven decimals after computing them as 1 − F, so t = 13.5 gives 0 (X-041).
  - R pprof's `summary.linear_re` uses n − p − m + 1 degrees of freedom and normal intervals.
  - Its `SM_output.linear_re` and option `SM` misalign providers: provider 10's indirect difference is 0.545
    against a BLUP of 0.188, outside its own interval (X-042).
  - Its `test.linear_re` and option `alpha` agree with pprof_py on provider 1.
- Proposed with D-54: X-041 (class B) and X-042 (R pprof a reference for `test` and option `alpha` on unweighted fits
  only). Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, scalafmt is clean
on the build's modules, and `check-engine-api.sh` passes; the probes' scripts and outputs are in the evidence log.

What to send back: the decision on D-54, with X-041 and X-042.

## Round 100 (2026-10-21): the distributed search for linear random effects (OI-95)

- The engine keeps pass 1's block partials persisted, each with its totals and its providers' summaries. The search
  sums the providers block by block on both paths and combines the blocks' sums pairwise in block order: on the
  driver when the summaries fit `driverBudgetBytes`, otherwise by mapping the persisted partials at each evaluation
  (spec 4a-1 §7 step 5). The two paths give the same bits, and `LinearRESearch.path` records which ran.
- The kernel gains `ProviderBlock`, `Totals`, `FirstSums` and `SecondSums` with their combinations, the `Providers`
  abstraction (`LocalProviders` in numerics, `DistributedProviders` in the engine), `solve` and
  `providerEstimate`; `fit` and `Problem(data, reml)` keep their signatures. The provider table is computed from the
  partials, and ‖u‖² from the second sums at τ̂.
- The grid's scale W̃ is now the mean weight total ΣW/m, available from the totals, instead of the median (spec §3,
  §18); the grid only brackets the root.
- `LinearRESuite` gains a check on lre-many in about ten blocks: the distributed search gives the driver's bits, and
  both match lme4. OI-95 is closed; the Python summary's `search` gains `path`.

Evidence (assistant sandbox), on round 99.1: `check-engine-api.sh` passes; numerics, numerics-test, engine,
engine-test and app compile with the build's flags after scalafmt; `LinearREKernelSuite` and `LinearRESuite` pass,
29 of 29; the Python linear random-effect tests pass, 4 of 4; the patch applies after 99.1's to a fresh clone of
`main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 99.1 and 100.

## Round 99.1 (2026-10-21): CI fix, `StrictMath` in the linear random-effect kernel

- CI's first job, "API rules, format, linkage", failed on round 98 (as the maintainer reported; the cause arrived in
  round 97): `scripts/check-engine-api.sh` requires `StrictMath` for transcendental functions in numerics and
  engine main code (§8.1, §13), and `numerics.kernels.LinearRE` called `scala.math.log`, `log1p` and `pow`. They
  now go through `StrictMath`, as `f.pivots.map(StrictMath.log)` does for the one call the script's pattern cannot
  see. Results move at most in the last bits, far inside D-53's classes.
- The job stopped at that step, so its scalafmt and linkage steps did not run on rounds 97 to 99; scalafmt passes
  in the sandbox, and the linkage check needs sbt.
- Rehearsals now run `scripts/check-engine-api.sh` and its self-test (§5, §6). Spec 4a-1 §15 records the rule.

Evidence (assistant sandbox): `check-engine-api.sh` passes, with its self-test; numerics and numerics-test compile
with the build's flags; `LinearREKernelSuite` (7) and `LinearRESuite` (21) pass, 28 of 28; the patch applies to a
fresh clone of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI run.

## Round 99 (2026-10-21): slice 4a-1 Python, the linear random-effect wrapper

- `PythonApi` gains `linearREFit` (column roles and options as JSON, unknown keys refused, `blocks` parsed as the
  linear job runner's), `linearRESummary`, `linearREProviders`, `linearREPredict` and `linearREFitted`.
- `pprof_spark.LinearRandomEffect` takes the column roles and pprof_py's `LinearRandomEffectModel` arguments: `reml`,
  `theta_upper`, `max_iter_outer` (the evaluation cap), and `tol_outer`, `max_iter_inner` and `optimizer` accepted
  with a warning when they differ from pprof_py's defaults; `cluster_vars` refers to part 4d (OI-93).
  `LinearRandomEffectModel` carries the summary and offers `providers()`, `get_random_effects()`, `get_sigma()`,
  `residual_standard_error()`, `get_random_effect_sd()`, `standard_errors()`, `predict(df, use_re, offset_var)`
  (pprof_py's offset convention) and `fitted_values(df)`.
- `python/tests/test_linear_re.py` (4 tests); the Python guide's new section; the parity matrix's 4a-1 row; spec §17.

Evidence (assistant sandbox): app compiles with the build's flags; `tools/pytest.sh` runs the new tests (4 of 4)
and the whole Python suite as CI's python job does; the patch applies to a fresh clone of `main` with an identical
tree, and scalafmt is clean on the build's modules.

What to send back: the CI runs for rounds 97 to 99.

## Round 98 (2026-10-21): slice 4a-1 engine, the distributed linear random-effect fit

- `engine.linear.LinearRE`: `fit` validates per spec 4a-1 §5 (X-038's counts, non-positive weights, and X-040's new
  input problems `TooFewProviders`, `ProvidersNotFewerThanRows` and `TooFewRows`), plans budgeted ProviderLocal
  blocks, runs pass 1 over `LinearWorkingSet` (the prior weight carried as one more feature column), reduces the
  block partials in block order, gathers the providers' summaries on the driver in key order, solves the within
  system, runs pass 2, checks aliasing (X-039, `LinearREAliasingException`), fits through the kernel and builds the
  provider table. `predict` (with or without the BLUPs and the offset) and `fitted` complete the slice's engine.
- The search runs on the driver; OI-95 records spec §7 step 5's distributed evaluation, needed before 4a's S1 smoke.
- `LinearRESuite` (21 tests) checks every fixture case under REML and ML against both references' tight optima under
  D-53's classes, lre-shifted's invariance against lre-base, bitwise invariance to row order and partitioning, the
  data contract and the aliasing message. Spec §16 records the implementation.

Evidence (assistant sandbox): engine and engine-test compile with the build's flags; `LinearRESuite` passes 21 of 21
on the formatted sources; the patch applies to a fresh clone of `main` with an identical tree, and scalafmt is clean
on the build's modules.

What to send back: the CI runs for rounds 97 and 98.

## Round 97 (2026-10-21): slice 4a-1 numerics, the linear random-effect kernel

- The maintainer approved D-53 as proposed (2026-10-21).
- `numerics.kernels.LinearRE` implements spec 4a-1 §2 to §4 and §14 on provider summaries: pass 1 (weight totals,
  weighted means, pooled within co-moments), the within solution and pass 2 (its residual sum of squares), the
  profiled REML and ML deviance with its slope in τ, the grid and Brent's root, boundary fits, and the estimates in
  the original coordinates after the between part's centring. `Cholesky` gains `solveUnaliased`.
- `LinearREKernelSuite` (numerics) checks the kernel against exact sums and a dense solve of the mixed-model
  equations (within 10⁻¹²), the slope against central differences, the minimum, the boundaries, the shift and
  weight invariances, aliasing and the refused designs. `FixturesSuite` now mirrors `calibrate.py`'s linear
  random-effect checks, with the classes of D-53.
- An out-of-repository harness runs the kernel on every case of `fixtures/linear-re`: within 0.0053 of T-coef,
  0.0019 of T-var and 0.0024 of T-fn against both references on the eight well-conditioned cases, and lre-shifted's
  invariance against lre-base within 0.0025 of its classes. The committed parity suite comes with the engine
  (spec §15).

Evidence (assistant sandbox): numerics, numerics-test, testkit and testkit-test compile with the build's flags;
`LinearREKernelSuite` (7 of 7), `FixturesSuite`, `LinearKernelSuite` and `CholeskySuite` pass, 33 tests in all;
the patch applies to a fresh clone of `main` with an identical tree, and scalafmt is clean on the build's modules.

What to send back: the CI run.

## Round 96 (2026-10-21): slice 4a-1 fixtures and calibration (`fixtures/linear-re`)

- The maintainer approved D-52 as proposed, with X-038 to X-040 (2026-10-21).
- `reference/fixtures/linear_re_fixtures.py` and `linear_re_r.R` (`generate.py --family linear-re`) make the nine
  cases of spec 4a-1 §11 under REML and ML: pprof_py and `lmer` at their defaults and at their tight optima, the
  deviance at fixed θ and its central-difference slope in τ, NumPy's summaries and pprof_py's negative controls.
  A tight optimum is the root in τ of Richardson-extrapolated central differences of the reference's own deviance.
  Regenerating from the committed inputs reproduces every file byte for byte.
- `calibrate.py` gains `linear_re` (`docs/parity/linear-re-calibration.md`), and `compare_outputs.py` now compares
  the linear and linear random-effect families on regeneration; the linear family was checked only by checksum
  before.
- Findings (spec 4a-1 §13): an exact evaluation of the specification's formulas, outside the repository, matches
  both references' deviance at fixed θ within 2.6·10⁻¹⁵ and lies within 2.3·10⁻¹⁰ of their tight τ* on the eight
  well-conditioned cases, where the two tight optima agree within 7.4·10⁻⁴ of T-coef, 3.7·10⁻⁴ of T-var and
  1.3·10⁻³ of T-fn. On lre-shifted both references lose up to 4.2·10⁻⁷ in τ* and 6.2·10⁻⁸ in β̂ to conditioning.
- Proposed as D-53: T-coef, T-var and T-fn for 4a-1's parity tests (PWRSS, log det H and ‖u‖² under T-var, as they
  move to first order with θ̂), the default runs informational under T-opt, and invariance against lre-base for
  lre-shifted, with the features of the between part centred in the implementation (spec §14).
- `FixturesSuite`'s mirror of the new calibration checks comes with the code, once D-53 sets the classes; its
  checksum test already covers the new files.

Evidence (assistant sandbox): `generate.py --family linear-re` in 31 seconds; regeneration from the committed
inputs byte-identical; `compare_outputs.py` worst difference 0 of T-part; `calibrate.py` passes every family, and
the earlier calibration documents are unchanged; the patch applies to a fresh clone of `main` with an identical
tree, and scalafmt is clean on the build's modules.

What to send back: the decision on D-53.

## Round 95 (2026-10-21): D-51 approved; the slice 4a-1 specification (linear random-effect estimation)

- The maintainer approved D-51 as proposed, with X-037 (2026-10-21). The plan, `DISCREPANCIES.md`, OI-93 and OI-94
  record it.
- `docs/spec/linear/random-effect-estimation.md` specifies slice 4a-1 (D-52, awaiting approval). After one pass
  for per-provider weight totals and weighted means with pooled within co-moments, and a second for the within
  residual sum of squares, lme4's profiled deviance and its derivative in τ = θ² are evaluated from the provider
  table alone. The penalized residual sum of squares is formed from non-negative terms, never from co-moments that
  cancel. A grid brackets the minimum and Brent's root of the derivative refines it, with boundary fits at 0 and
  θ_upper. Aliasing is checked on the full weighted cross-product, so features constant within providers stay
  identified, unlike in the fixed-effect model.
- Proposed with it: X-038 (class C: incomplete rows fail with counts, where pprof_py and `lmer` drop them),
  X-039 (class C: aliased features fail and are named) and X-040 (class C: one provider, one row per provider, or
  n ≤ p fail at validation).
- Probes (sandbox, not fixtures), pprof_py against `lmer` on nine designs: with one provider pprof_py returns
  θ̂ = 2.03 under REML from a deviance exactly flat in θ, and with one row per provider θ̂ = 0.65, where `lmer`
  refuses both; with x₃ = 2x₁ it splits x₁'s effect arbitrarily under ML and raises under REML, where `lmer`
  drops the column; both drop incomplete rows; a zero weight fails in pprof_py and gives `lmer` an infinite
  deviance. A feature constant within providers, no provider variance, no intercept and an offset agree within
  7·10⁻⁸ in θ̂.
- §6 gains a lesson: grep given an empty file list holds the call until its time limit.
- Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, and scalafmt is
clean on the build's modules; the probes' scripts and outputs are in the round's evidence log.

What to send back: the decision on D-52, with X-038 to X-040.

## Round 94 (2026-10-21): Phase 4 plan, the random-effect models (M4); D-50 amended

- D-50 amended at the maintainer's request: M4, the random-effect models, comes before M2's inference parity, while
  he runs his own scale tests; M1's remaining items continue alongside.
- `docs/spec/random-effects/plan.md` reads pprof_py v0.7.0's three random-effect models with their inference and
  measures modules, lme4 1.1-35.1 and R pprof 1.0.3's `linear_re` and `logis_re` families, and maps them onto the
  existing code. `LogisticFERandomClusterModel` is the three-stage model's stage 3 as a model of its own. The
  logistic model generalizes stage 2 (`ThreeStageGlmm`) to covariates, which rules out stage 2's compressed cells.
  The linear model with one provider intercept, offsets and weights reduces to provider summaries and pooled
  within co-moments. Proposed as D-51: parts 4a (linear), 4b (logistic), 4c (fixed effects with random clusters)
  and 4d (cluster terms), their slices, designs, references and tolerance classes, and REML by default; with
  X-037 (class B: BLUP standard errors under prior weights). New open items OI-93 (cluster terms) and OI-94
  (`he2013`, which the spike planned for 2f-4 and its specification left out).
- Probes (sandbox, not fixtures). Linear: pprof_py against `lmer` within 8·10⁻⁸ in θ̂, σ̂, β̂ and the BLUPs and
  within 10⁻⁸ in the deviance, REML and ML, with and without weights; with weights pprof_py's BLUP standard errors
  are 18% larger than lme4's conditional SDs (X-037). Logistic: pprof_py's default fit against `glmer`'s within
  4.2·10⁻⁵ in σ̂, β̂ and a BLUP, with pprof_py's Laplace deviance 1.9·10⁻⁴ lower; nAGQ = 0 runs agree within
  2.6·10⁻⁶; the two stages' intercepts differ by 1.5%.
- PROJECT_CONTEXT v2.9: §4 adds Phase 4 and follows D-50's order. §6 of this file gains round 92's three lessons
  and one from this round. CI is green through round 93 as the maintainer reported; `STATUS.md` records rounds 92
  and 93 as merged.
- Documents only; no code changed.

Evidence (assistant sandbox): the patch applies to a fresh clone of `main` with an identical tree, and scalafmt is
clean on the build's modules; the probes' scripts and outputs are in the round's evidence log.

What to send back: the decision on D-51, with X-037.

## Round 93 (2026-10-19): production-specific details removed

At the maintainer's request, the repository no longer describes production data, environments or results.

- The issue review moves to `docs/reviews/issues-2026-10.md`. It describes round 82's ten issues as issues the
  maintainer reported, with every quantity that came from outside the repository replaced by a synthetic or
  general example. Links follow it: `DECISIONS.md`, `OPEN_ITEMS.md`, `STATUS.md`, this file and round 90's memo.
- D-49's title and text, D-50's context, OI-72 to OI-80, the round 82 entry and the session summary say the same
  without those details. Code comments and test docstrings name issues, not their source.
- PROJECT_CONTEXT v2.8 names no particular source of protected data, and the Python guide's examples use general
  sizes. The scale-test plan's A12 and the memo's X4 become a general comparison with pprof_py (n = 10⁷,
  m = 10⁴, p = 50).
- A fixed null's scale that came from outside the repository becomes 1.5 in `LogisticNullModelSuite`, the Python
  logistic tests and the Python guide.
- Generic uses of the word stay: production code and defaults, and the definition of test layer T12.

Evidence (assistant sandbox): a search of the tree finds no production-specific detail. The engine, the testkit
and the engine's tests compile with the build's flags; the fixed-null tests of `LogisticNullModelSuite` (9 of 9)
and the Python logistic tests (9 of 9) pass with the new scale; scalafmt is clean on the whole repository. The removed text remains in earlier commits; removing it there needs a history rewrite, which
is the maintainer's decision.

What to send back: the CI run.

## Round 92 (2026-10-19): the scale kit's synthetic data (M1)

The first part of milestone M1 (D-50): deterministic synthetic data for the Cox, logistic and linear models.

- `pprof.spark.bench.synthetic`:
  - `Draws`: counter-based uniforms, and Box–Muller normals with `StrictMath`, in the bootstrap's SplitMix64
    construction.
  - `Sizes`: equal, dominant and Zipf provider sizes, each provider owning a contiguous range of identifiers.
  - `Design` and `Model`: the processes of the plan's §4, with defaults for the parameters it leaves open.
  - `Synthetic`:
    - rows from `spark.range` in any number of partitions;
    - the true provider effects;
    - an order-independent checksum;
    - writing a point with its manifest.
  - The provider starts are computed once per JVM, so generation needs neither a broadcast nor a `SparkContext`.
- Tests:
  - `DrawsSuite`: SplitMix64 values checked against an independent implementation; the moments of the uniforms
    and normals; no correlation across streams, draws, seeds or neighbouring rows.
  - `SizesSuite`: provider sizes and identifier ranges.
  - `SyntheticSuite`:
    - identical rows and checksums for 1 and 7 partitions;
    - the designed sizes and feature distributions;
    - recovery of the true coefficients within 4.5 standard errors by the logistic (single trials and counts),
      linear and stratified Cox fits;
    - a written point verifies against its manifest, and a regeneration matches its checksum.
- The plan:
  - §4 records the implementation and its defaults.
  - The grid's skew points S1 and S2 become K1 and K2, since S0 to S3 now name the phases; round 90's memo
    follows.
  - The Zipf exponent the plan states contradicts its "about 1%" (OI-92).

Evidence (assistant sandbox): `bench` and its tests compiled with the build's flags, and scalafmt is clean on the
whole repository. `DrawsSuite` passed 4 of 4, `SizesSuite` 5 of 5 and `SyntheticSuite` 6 of 6.

Negative control: generating without the covariate effects fails the three recovery tests (estimates 5.6, 16 and
8.4 standard errors from the truth) and nothing else.

Not run here: sbt, Spark Connect, JDK 21.

What to send back: the CI runs for rounds 91 and 92 (the bench tests now run in CI's main job), and the notebook
results when you have them.

## Round 91 (2026-10-19): the roadmap after Phase 3 (D-50); scale testing in phases

A comparison of pprof_spark with pprof_py v0.7.0 proposed a roadmap. The maintainer approved it, asked for it to be
recorded, and asked for S0 to be added to the scale-test plan before Stage A.

- `DECISIONS.md`: D-50, with:
  - the priorities: P0, inference parity; P1, random-effect models; P2, survival extensions; P3, penalized models
    and enhancements;
  - four phases of scale testing (S0 to S3), with the rule for what may be fixed before parity;
  - the milestones M1 to M6;
  - pprof_spark's standalone scope.
- `docs/spec/scale/plan.md`:
  - the status line and the open items it measures;
  - the three-stage generator moved into S0 (§4);
  - §2, §3, §6 and §10 cluster-agnostic: a Spark application on any Spark 4.1 cluster;
  - §9 rewritten as four phases, with S0's points and pass criteria (§9.1);
  - §11 by milestone instead of round;
  - §12's approval under the next free number, and a new item for S0's cluster.
- `docs/spec/scale/plan-decisions.md`: its recommendations now apply to S2 and S3; the decision number and the
  next steps follow D-50; the cluster advice no longer names a platform.
- `OPEN_ITEMS.md`: OI-87 to OI-91, for the gaps that had no item: null models on provider tests, funnel limits,
  the logistic fixed-effect model's intervals, the `interval` option and VIF screening, the Python facade's tests.
- §2, §3, §7 and §8 above follow D-50; `STATUS.md` records rounds 89 and 90 as merged.

Evidence: a documentation round, rehearsed on a fresh clone of `main` (identical tree); its links resolve; no code
changed.

What to send back: the CI runs for rounds 89 to 91, and, for S0, the cluster of the plan's §12, item 7.

## Round 90 (2026-10-19): a memo on the scale-test plan's decisions

- `docs/spec/scale/plan-decisions.md` recommends an answer to each decision of the plan's §12:
  - approve the plan as D-50, with amendments;
  - one worker type, and the largest number of workers decides the shapes (C3 moves to P3 below 32);
  - in P1, W4 (p = 150) in place of W3 and X4 (against pprof_py), with composite row keys at C2;
  - the three-stage model in a second wave;
  - the targets' form fixed now, their numbers from Stage A;
  - results exported without paths or identifiers.
- The plan's §12 points to the memo; §8 above names it.

Evidence: a documentation round, rehearsed on a fresh clone of `main` after round 89's patch (identical tree);
its links resolve; no code changed.

What to send back: your decisions (1 to 6 as recommended, or amendments), with the worker type and the largest
number of workers.

## Round 89 (2026-10-19): session summary refreshed; suites clear the session cache (OI-83)

The maintainer reported round 88's CI green and a green `fixtures.yml` run on its tree.

- `SparkSuite.afterAll` clears the shared session's cache, so cached tables (every `CoxPH.baseline` call caches its
  result) no longer outlive their suite in the shared test JVM (OI-83); `SparkSuiteSuite` checks it.
- OI-62 closed: the `fixtures.yml` run regenerated every family on CI's runner, the three-stage `glmer` blocks
  included, within T-part, as round 54's sandbox did; round 63's sandbox remains the exception.
- The three tutorial probes (`docs/tutorials/*/probe`, outside the build) formatted, so a repository-wide
  `scalafmt --test` passes.
- The session summary above rewritten for 2026-10-19: the fixes for the reported issues, the rebuilt sandbox
  tools, the lessons (one added), the open items and what comes next. `STATUS.md` records rounds 88 and 89.

Evidence (assistant sandbox): testkit and the testkit, engine and app tests compiled with the build's flags;
scalafmt 3.11.5 `--test` clean on the whole repository. `SparkSuiteSuite` 1 of 1, `LocalSparkSuite` 1 of 1,
`CoxBaselineSuite` 28 of 28. A probe suite run after `CoxBaselineSuite` found 40 persisted RDDs in the session before
the change and none after, with the heap after a full collection at 268 MB instead of 329 MB. The probes compile
before and after formatting to the same 17 classes, with identical bytecode apart from line numbers. Python tests
(unchanged): 27 of 27 as CI's python job runs them (pytest 8.4.2). Not run here: sbt,
Spark Connect.

What to send back: the CI run.

## Round 88 (2026-10-16): fixtures for reference points, standardized-test options and added providers

The maintainer reported round 87's CI green and chose to regenerate the fixtures in the sandbox, as the fixture
rounds up to 68 did, rather than through `fixtures.yml`, whose comparison would have failed on the new quantities.

- `reference/fixtures/logistic_fixtures.py` emits `standardized_test_options` for `lfe-base` and `lfe-clustered`
  (OI-84): `test_standardized` with mean, median and numeric null values, a `FixedNull` with `inversion` and
  `scale_only` intervals, bounds `none` and fixed, and all of them together, on `direct_rate` and `indirect_ratio`,
  with robust variance on clustered data: 16 and 17 sets, each recorded with its options.
- It emits `added_providers` for `lfe-base` (OI-85), set up as `LogisticAddProvidersSuite`: the two smallest provider
  keys left out of the fit and added back at -17 and +17, the sixth fitted provider replaced by 0.5; measure tables,
  the five measures, four standardized tests, four provider tests and predictions for every row, in key order.
- The Cox and logistic families regenerated from the committed inputs (pprof_py at the pin; R 4.3.3, survival 3.5-8,
  R pprof and poibin as `fixtures.yml` installs them). Only additions: four quantities in each Cox `r_survival.json`
  (`basehaz_centered_hazard` and `means`, both tie methods; OI-82) and the two blocks above. Every earlier value is
  unchanged and every other fixture file byte-identical; the manifest follows.
- Tests: `CoxBaselineReferenceSuite`'s four R comparisons for `means` run, their skip removed so that a missing
  quantity fails; `LogisticNullModelSuite` (4 new) and `LogisticAddProvidersSuite` (5 new) compare with the new
  blocks through `LogisticFixtures.checkTestTable`.
- Documents: Phase 1b addendum §2a, logistic specification §8a, standardization §2a and the review's statuses; §6
  above gains the lessons of rounds 76 to 88; `STATUS.md` lists rounds 76 to 88. OI-82, OI-84 and OI-85 closed.

Evidence (assistant sandbox, rebuilt this session from PySpark 4.1.0's jars and its Scala 2.13.17 compiler):
numerics, testkit, engine, app and their tests compiled with `-Xlint -Wunused -Werror`; scalafmt 3.11.5 clean.
Regeneration: `compare_outputs.py` found every earlier quantity bit for bit (0 of T-part); a second regeneration
from the new fixtures reproduced them byte for byte and compares clean; `calibrate.py` passes. `FixturesSuite` 16 of
16; `CoxBaselineReferenceSuite` 11 of 11, none skipped; `LogisticNullModelSuite` 12 of 12; `LogisticAddProvidersSuite`
11 of 11; regressions `LogisticStandardizationSuite` 4, `LogisticProviderTestsSuite` 5, `LogisticFESuite` 10,
`LogisticInferenceSuite` 8 and `CoxBaselineSuite` 28, all passing. Negative controls: six fixture values perturbed
(an interval end, a flag far from the threshold, a direct rate, a Wald z, a prediction, an R mean) each fail their
test, at 43 to 100 times the tolerance, and nothing else fails. Not run here: sbt, Spark Connect, Python (unchanged).

What to send back: the CI run; when convenient, a `fixtures.yml` run, which should now pass for the Cox and logistic
families (whether CI's runner reproduces the three-stage `glmer` blocks is OI-62's open question).

## Round 87 (2026-10-16): composite row keys (C2)

- `CoxSpec.rowKey` (last parameter; exclusive with `rowId`; exempt from the one-role rule, so a key may include
  the entry column): `CoxValidation.rowIdentifier` hashes the key with `xxhash64`; validation checks non-null
  atomic columns and distinct hashes, and on a shortfall counts the keys to report repeated keys or a collision
  (`InputProblem.DuplicateRowKeys`). Residuals join back through the hash and return the key columns.
- `CoxFitIO` format version 5 (`rowKeyCols`); the run specification's `columns.rowId` takes a string or an array;
  the facade's summary lists the key; Python `row_id` takes a string or a list.
- Specification §4a; the Python and job-runner guides; the review's C2 status. OI-74 closed. The other models keep
  a single `rowId` column.

Evidence (assistant sandbox): engine, app and tests compiled with `-Xlint -Wunused -Werror`; scalafmt clean.
`CoxRowKeySuite` 5 of 5 (a fit by key equals the fit by an explicit `xxhash64` column bit for bit; `baseline`
accepts the data rebuilt in reverse order and repartitioned; residuals carry the key and equal the hashed ones);
regressions `CoxFitIOSuite` 4, `CoxResidualsSuite` 15, `CoxPHSuite` 89 (85 in one run, whose JVM stopped while in
the background, and the last 4 in the foreground), all passing; Python `test_cox.py` 9 of 9. Not run here: sbt,
Spark Connect.

What to send back: the CI run.

## Round 86 (2026-10-16): providers added after fitting (L1)

- `LogisticAddedProviders` and `LogisticFit.added` (default empty) with `withProviders(keys, gamma, seGamma,
  groupSizes)`; `LogisticProviderView` merges fitted and added providers in key order for the outputs that list
  providers: the reference effect, `measure`, `measures`, `measureTable`, `test`, provider tests (data-based rows
  re-indexed into the view, added rows with z 0 and p 1, Wald from the view), `providerTable` (new `added`
  column, in `ProviderColumns`) and `predict`. Passes over the data use the fitted providers only.
- `LogisticFitIO` format version 4: an `added` table and count; `load` wraps the old reader (`loadFitted`).
- Facade `logisticWithProviders`; Python `add_providers` (changes the model in place and returns it, as pprof_py).
- `LogisticFitIOSuite` no longer hard-codes "versions 1 to 3" (the round 83.1 lesson; a narrow search missed it).
- Specification §8a; the Python guide; the review's L1 status. OI-77 closed; OI-85 and OI-86 opened.

Evidence (assistant sandbox): engine, app and tests compiled with `-Xlint -Wunused -Werror`; scalafmt clean.
`LogisticAddProvidersSuite` 6 of 6; regressions `LogisticProviderTestsSuite` 5, `LogisticFitIOSuite` 4,
`LogisticBehaviourSuite` 7, `LogisticNullModelSuite` 8, `LogisticStandardizationSuite` 4, all passing; Python
`test_logistic.py` 9 of 9. pprof_py v0.7.0 against pprof_spark, `lfe-base` fitted without two providers that were
added back at -17 and +17 with a third replaced: 70 comparisons of every output, 0 mismatches in missing values
or flags, within 4.4e-12 relative except the tiny direct standard errors of the added providers (7.3e-10, from the
binned sums, X-026). The cross-check found one bug before it shipped: `measureTable` took the fitted providers'
keys; fixed and tested. Not run here: sbt, Spark Connect.

What to send back: the CI run.

## Round 85 (2026-10-16): null models, intervals, bounds and null values for standardized tests (L2 to L4)

- `NullValue` (reference, mean, median, a value), `NullModel` (theoretical, fixed) and `IntervalBounds` (auto,
  unbounded, fixed) in `engine/.../logistic/StandardizedTestOptions.scala`; `LogisticStandardization.test` applies
  them with pprof_py's formulas (z_adjusted = (z - mu)/sigma; p-values and flags from it; `inversion` and
  `scale_only` limits; clipping), and its defaults reproduce the old output bit for bit. The job runner maps its
  numeric null value; the facade's `logisticTestStandardizedWith` carries the new options.
- Python: `test_standardized(null_value=..., null_model=..., interval=..., bounds=...)`; `FixedNull` and
  `TheoreticalNull` (`pprof_spark.nulls`); pprof_py's `FixedNull` objects and dicts accepted; callable null values.
- L6 corrected: pprof_py v0.7.0 refuses `variance="robust"` for indirect measures, so pprof_spark's refusal is
  parity. A change made early in the round was reverted; the review, D-49 and the specification record the
  correction.
- Specification addendum, standardization §2a; the Python guide; OI-79 and OI-81 closed, OI-78 narrowed, OI-84 opened.

Evidence (assistant sandbox): engine, app and tests compiled with `-Xlint -Wunused -Werror`; scalafmt clean.
`LogisticNullModelSuite` 8 of 8; `LogisticStandardizationSuite` 4 of 4 (unchanged against `main`); Python
`test_logistic.py` 8 of 8. pprof_py v0.7.0, installed in the sandbox, against pprof_spark on `lfe-base` and
`lfe-clustered`, both measures, every option: within 9e-13 relative, flags identical; both refuse robust variance
for indirect measures. Not run here: sbt, Spark Connect.

What to send back: the CI run.

## Round 84.1 (2026-10-16): the Python reference-point test without pandas

CI's Python job failed with `PySparkImportError: Pandas >= 2.2.0 must be installed`: round 84's
`test_baseline_reference_points` called `toPandas()`, and the job installs only `pyspark` and `pytest`. The test
now uses `collect()`, as the other Python tests do. Evidence: the test passes in the sandbox; no `toPandas` remains
in `python/tests`.

## Round 84 (2026-10-16): baseline reference points (C1)

- `BaselineReference` (`raw`, `mean_offset`, `means`) and `CoxReferencePoint` (`engine/.../cox/CoxReference.scala`):
  `CoxPH.baseline(df, fit, reference = Raw)` scales the raw increments and cumulative hazards by exp(c) and
  recomputes survival; `CoxPH.referencePoint(df, fit)` gives the weighted mean offset and R's covariate means
  (`nocenter` for values in {-1, 0, 1}; weighted for right-censored data, unweighted with entry times), from
  compensated block sums reduced in block order. Rules read in survival's source (3.8-13); specification
  addendum Phase 1b §2a; X-014 updated.
- Facade `coxBaselineAt`, `coxReferencePoint`; Python `baseline(df, reference=...)`, `reference_point(df)`.
- `cox_survival.R` emits `basehaz(fit, centered = TRUE)` and `fit$means` (OI-82: regenerate the fixtures).
- Docs: the Python guide, the review's C1 status. OI-73 closed; OI-82 and OI-83 opened. The job runner's
  baseline output stays raw (saved models need it).

Evidence (assistant sandbox): engine, app and tests compiled with `-Xlint -Wunused -Werror`; scalafmt clean.
`CoxBaselineReferenceSuite`: 7 passed (raw unchanged bit for bit; `mean_offset` against pprof_py's public
baseline and R's `basehaz(centered = FALSE)` within T-base on both fixtures with offsets, both tie methods;
`means` against an independent computation with added 0/1 and -1/0/1 covariates), 4 skipped until OI-82.
`CoxBaselineSuite` 28 of 28. Python: the new test and the baseline tests, 3 of 3. Not run here: sbt, R,
Spark Connect.

What to send back: the CI run; then, when convenient, the fixture regeneration (OI-82).

## Round 83.1 (2026-10-16): CI fixes after round 83

Round 83's CI failed two suites:

- `CoxFitIOSuite` asserted the literal "format versions 1 to 3" in the message for an unreadable version; round 83
  moved `CoxFitIO` to format version 4. The assertion now follows `CoxFitIO.FormatVersion`, as the same test's
  other checks already did.
- `ThreeStageStage3Suite` failed with `OutOfMemoryError: Java heap space` while Spark serialized a task. Measured in
  the sandbox on JDK 17 with CI's 2 GB cap: the heap after a full collection grows with every Spark test even when
  nothing stays persisted (the three-stage code releases all four datasets it persists; Spark's own bookkeeping,
  such as broadcast task binaries awaiting cleanup, accounts for the growth; lowering Spark's job, stage and
  execution history changed it by under 10 MB). From about 100 MB at the start, 33 layout and stage-3 tests
  reach 480 MB, the stage-3 tests adding most; in CI about 350 tests share the JVM. The test JVM's heap is
  now 3 GB (`build.sbt`); GitHub's standard runners for public repositories have 16 GB.

Evidence (assistant sandbox): `CoxFitIOSuite` passes against round 83's engine; the heap measurements above. Not
run here: sbt, the full suites.

What to send back: the CI run.

## Round 83 (2026-10-12): block options and growth (L5); stratum byte budget (C3)

The maintainer approved the round 82 recommendations (D-49). This round delivers the first item of their order.

- `layout/BudgetedLayout`: when a plan's block partials would exceed `driverBudgetBytes`, the block size doubles,
  up to 256 MiB, until they fit; a plan that fits is unchanged, so no fit that succeeded before changes. Used by
  the Cox working set, the logistic fit and its two later plans, and the linear fit and its later plan, so later
  calls rebuild the fit's plan exactly; the grown size shows in the fit's layout summary.
- `blocks` for the logistic model: parsed by the Python facade (`PythonApi.logisticModel`, unknown keys reported)
  and accepted by `LogisticFixedEffect`; the job runner already took it.
- `CoxOptions.maxStratumBytes` (4 GiB, estimated as rows x 8 (p + 4)) with `maxStratumRows` now unlimited by
  default; the error names both and keeps the TimeRange pointer; the Cox run specification and `CoxPH`
  (`max_stratum_bytes`) take it; `CoxFitIO` format version 4, versions 1 to 3 read with the default.
- Docs: a "Large data" section in the Python guide (including C2's `xxhash64` row identifiers), the Cox
  specifications, the scale plan, the Cox tutorial and the review. OI-75 and OI-80 closed; OI-74 updated.

Evidence (assistant sandbox): engine and app compiled with the build's `-Xlint -Wunused -Werror`; scalafmt
3.11.5 clean. `CoxLayoutSuite` 15 of 15 (two new: the stratum budget; growth, with a later `baseline` on the
grown fit) and `LogisticLayoutSuite` 13 of 13 (one new: growth, with later provider tests) through the munit
stand-in; CoxPHSuite's stratum test passes; Python `test_cox.py` and `test_logistic.py`, 14 of 14 (two new),
with JARs from this code. Not run here: sbt, the full suites, Spark Connect.

What to send back: the CI run.

## Round 82 (2026-10-12): diagnosis of ten reported issues

The maintainer reported ten issues against `b670dbb` (round 81), C1 to C4 for `CoxPH` and L1 to L6 for
`LogisticFixedEffect`. `docs/reviews/issues-2026-10.md` gives each a diagnosis, the code involved, a proposed
fix and its risks; no code changed. Highlights:

- C1 (reported High) is a reference-point convention, not an estimator error: on counting-process data with
  2,505 rows starting at event times, daily ties and an offset, the fit's score under R's risk set was 1e-13,
  the baseline increments matched R's definitions to 5e-16 and the martingale residuals (Efron with R's tied-death
  rule) to 2e-15; pprof_spark's baseline is at offset 0 (X-014), R's and pprof_py's at the weighted mean offset.
- L4 is pprof_py's `null_value="reference"` versus `"mean"`; pprof_spark lacks the latter.
- L5's arithmetic: at large p, 4 MiB blocks give more partials than the 64 MiB driver budget holds.
- OI-72 partly answered; OI-73 to OI-81 opened.

Evidence (assistant sandbox): the C1 probe ran pprof_spark (round 81 code, local Spark) against an independent
NumPy implementation of R's definitions; the other diagnoses come from the source and pprof_py v0.7.0's
(`add_providers`, `test_standardized`, its null models). Not run here: R.

What to send back: decisions on the document's section 3.

## Round 81 (2026-10-12): Databricks build, parity and scale notebooks

The maintainer has no local Scala or sbt and no Unity Catalog volumes, and wants no GitHub Actions costs; his personal
Databricks cluster installs libraries from workspace files or S3. He chose this round over a CI packaging step.

- `databricks/00_build.py`: checks outbound access to github.com and Maven Central, clones a commit on the driver,
  builds `numerics/package engine/package app/package` with an sbt launcher from GitHub, builds the wheel, and writes
  `pprof_spark_builds/<commit>/` in workspace files: the JARs, the wheel, the Python package, the Cox, logistic and
  linear fixtures, `tolerances.conf` and a manifest. Optional copy to S3; optional installation through the SDK.
- `databricks/01_parity.py`: refuses JARs from another commit (`BuildInfo.gitSha` against the manifest), then 155
  comparisons through the PySpark wrappers: Cox tight fits with 2 KiB blocks against pprof_py and R, and default
  iteration counts; logistic default fits and exact provider tests against pprof_py; linear fits against pprof_py;
  R0 for each model under other shuffle partitions and input order. Saves a CSV and an environment record.
- `databricks/02_scale.py`: deterministic synthetic data from Spark SQL hashes with known β, one model per run,
  timings per phase, max |z| of the coefficients against the truth, a row appended to a CSV per run.
- `docs/guide/databricks.md`; a README link; the scale-test plan's §2, §6, §10 and §11 follow the notebook workflow,
  with the kit's rounds renumbered 82 to 84. OI-72 opened.

Evidence (assistant sandbox; not Databricks): PySpark 4.1.0 in local mode with this commit's JARs and a harness that
runs Databricks source notebooks cell by cell with stand-ins for `dbutils` and `display`. `01_parity` passed 155 of
155 comparisons in 178 s. `02_scale` ran Cox, linear and logistic (the last through the Parquet branch) at 200,000
rows, each recovering its coefficients (max |z| 1.0 to 1.9). `00_build`'s outbound check stops with the guide's
pointer when Maven Central is unreachable; the sbt launcher's archive has `sbt/bin/sbt`; the wheel builds. Not run
here: sbt on a Databricks driver, library installation, Databricks itself.

What to send back: the outputs listed in step 6 of the guide.

## Round 80 (2026-10-12): scale-test plan (draft for approval); L-01 recorded

Round 79's CI went green after the maintainer re-ran the JDK 17 job. Its one failure, a 2-minute timeout in
`LinearBehaviourSuite`, did not reproduce: on JDK 17 with CI's 2 GB heap the test took 8 s after either new
suite, so it is treated as a runner stall. If it recurs, the test-reports artifact or the job log is needed;
the assistant cannot read Actions logs.

- `docs/spec/scale/plan.md` (Draft; to become D-49): the package-level scale test (D-28). What it decides:
  §9.8's scale-verified status, the targets D-04 left open, the measure-first items, PERF-1. Five
  correctness checks that need no reference at scale: R0 on the cluster, R1, recovery of the generating
  parameters, sample parity with pprof_py on the driver, and the guards. Deterministic synthetic generators
  in `bench`; a grid in tiers P1 to P3; `ScaleJob` with a listener; kernel benchmarks for OI-38; proposed
  decision rules for OI-02, OI-03, OI-30, OI-43, OI-45, OI-50, OI-57, OI-68, OI-70 and PERF-1; two stages,
  calibration then verification; rounds 81 to 83.
- L-01 recorded: the 2a specification's §11 and an amendment to ADR-0006 say the kernels use Neumaier sums;
  OI-34 and OI-69 closed; OI-38 points to the plan's kernel benchmarks; the logistic tutorial's L-01 resolved.

Evidence (assistant sandbox): documentation only; links checked; the patch applies to a fresh clone of
`20e1e5b`.

What to send back: the decisions of the plan's §12.

## Round 79 (2026-10-11): distributed-correctness tests (OI-67, OI-71)

Tests only; no source or result changes. The maintainer chose this round from the recommendation after round 78.

- `CoxLayoutSuite` (with a `CoxFixtures` helper; `CoxPHSuite` keeps its own): function-level values and
  tight fits against pprof_py and R with about twenty blocks (`targetBlockBytes` = 2,048) on every
  stratified fixture, both tie methods; bitwise R0 at `spark.sql.shuffle.partitions` 1, 4 and 7 on
  reversed, repartitioned input, for fits with per-row robust variance and for baselines; a skewed
  stratum-size distribution (one stratum of 400 rows, 10 of 40, 40 of 4) whose layout must be exactly 15
  blocks with one oversized, bitwise across input order and partitioning and within T-part of one block.
- `LogisticLayoutSuite`: default fits against pprof_py with many blocks on every fixture; bitwise R0
  across shuffle partitions with exact tests, robust variances and the AUC; skewed provider sizes (one
  provider of 600 records) laid out in exactly 17 blocks; the eight-step ladder bitwise against a
  sequential Armijo search from a start that needs a second ladder pass; twenty features bitwise against
  the in-memory SerBIN and at a stationary point; twenty thousand providers generated by Spark expressions,
  with the `maxProvidersOnDriver` guard.
- The Cox and logistic tutorials record F-07 and L-05 as resolved. OI-67 and OI-71 closed.

Evidence (assistant sandbox; not CI): both suites pass against local Classic Spark 4.1.0 (Cox 13 tests in
101 s, logistic 12 in 112 s) through a munit stand-in, with the testkit compiled and its Connect session
stubbed; the new files compile with the build's `-Xlint -Wunused:imports,privates,locals -Werror` and pass
scalafmt 3.11.5. Not run here: sbt, the real munit, Spark Connect (T8).

What to send back: the CI run, especially the Spark Connect job, where these suites are new.

## Round 78 (2026-10-11): logistic fixed-effect tutorial

Documentation only: no source, test or build file changes.

- `docs/tutorials/logistic/`: a tutorial on slices 2a to 2e in nine chapters: the model and its arrowhead
  information; SerBIN derived (block elimination, the centred Schur complement, the eight-step ladder, the
  bound, stopping, variances from the block inverse); covariate inference; provider tests (exact tails,
  limits by inversion); standardized measures (binned Taylor sums); distributed execution with a traced
  fit; validation; performance; and `lfe-base` worked against the stored pprof_py and R results, with
  troubleshooting.
- `docs/tutorials/logistic/review-findings.md`: L-01 to L-06, registered as OI-69 to OI-71. L-01 answers
  the maintainer's question: pprof_py sums provider statistics with `np.bincount`, sparse and BLAS
  products and numpy's pairwise `np.sum`, R pprof with Armadillo's two-accumulator `sum` and BLAS; neither
  compensates or cascades; the specification, ADR-0006 and OI-34 describe a fused pairwise cascade, while
  the kernels use Neumaier sums.
- `docs/tutorials/logistic/probe/`: the program and script that produced the numbers; not compiled by sbt
  and not run by CI. README links the tutorial.

Evidence (assistant sandbox; not CI): at `3e70739`, the probe (scalac 2.13.17 from PySpark 4.1.0, no
`-release 17`, a stand-in `BuildInfo`, OpenJDK 21.0.10, `local[4]`) reproduces on lfe-base pprof_py's
log-likelihood bitwise and its scores and information to 8.3e-16, the five iterates to 1.4e-15, β̂
bitwise equal to R pprof's SerBIN and within 6.4e-16 of `glm`, the variances, the AUC and the exact
provider tests (flags equal to both references); the Spark fit equals the in-memory kernels bitwise in
40 jobs; four blocks, and shuffle partitions 1, 4 and 7 on reversed, repartitioned input, leave β̂
bitwise unchanged. pprof_py at `9320766` and R pprof 1.0.3 (GitHub's CRAN mirror) read at their sources.
Not verified: sbt, CI.

What to send back: the CI run as usual; no compiled file changes.

## Round 77 (2026-10-11): OI-64 documentation corrections; PROJECT_CONTEXT v2.7

The maintainer asked for OI-64's corrections (2026-10-11). No result changes.

- `docs/PROJECT_CONTEXT.md` v2.7: §3.4 and §7.3.2 describe X-010's step control as corrected by D-20
  (convergence tested on the full step first, as R does); §3.6 shows the engine API and marks the Spark ML
  adapter as planned; §6.9's capability traits and §6.11's adapters are marked planned; an Appendix A
  entry. Replace the claude.ai project copies of PROJECT_CONTEXT.md and HANDOFF.md with this round's files.
- ADR-0003: a dated amendment for the Cox kernel's per-row Neumaier sums (OI-38).
- Phase 1c specification §4: clustered robust variance has two shuffles, not one.
- Parity matrix: the counting-process specification is approved (D-23), not a draft.
- `CoxPH`: the `maxStratumRows` message says TimeRange is not implemented (OI-03) instead of naming
  Phase 1b; `CoxPHSuite` only requires it to mention TimeRange. No line moves.
- The Cox tutorial records F-01, F-04's message, F-08, F-09 and F-10 as resolved. OI-64 closed.

Evidence (assistant sandbox; not CI): scalafmt 3.11.5 (native) reports `CoxPH.scala` formatted; `engine`
compiles with scalac 2.13.17; a local fit with `maxStratumRows = 100` raises the new message, which
mentions TimeRange; every relative link in the changed documents resolves; the patch applies to a fresh
clone of `582c3c8` and reproduces the committed tree. Not verified: sbt, CI.

What to send back: the CI run.

## Round 76 (2026-10-11): Cox tutorial

Documentation only: no source, test or build file changes.

- `docs/tutorials/cox/`: a tutorial on the Cox implementation, from survival analysis and the partial
  likelihood through Breslow and Efron ties, Newton–Raphson with X-010's step control, inference,
  robust variance, baselines and residuals, to the mapping from formulas to source (line references at
  `efb6329`), the distributed execution (blocks, the one shuffle, the Spark jobs of a fit, driver and
  executors, determinism), architecture, validation, performance and worked examples on `tiny-ties`.
- `docs/tutorials/cox/review-findings.md`: twelve findings, F-01 to F-12, registered as OI-64 to OI-68.
  Among them: PROJECT_CONTEXT v2.6 §3.4 and §7.3.2 still call X-010 bug-compatible (F-01); monotone
  likelihood is not detected (F-02); extreme offsets and covariate scales fail or mislead (F-03); an
  unstratified fit is one task and capped at 1,000,000 rows, with a message naming Phase 1b (F-04).
- `docs/tutorials/cox/probe/`: the two Scala programs and the script that produced the tutorial's
  numbers; not compiled by sbt and not run by CI. README links the tutorial.

Evidence (assistant sandbox; not CI): the review and the probes ran at `9385836` (round 69); between the two,
no Cox kernel, engine code, job runner, specification, fixture or test changed (the shared run
specification and Python entry point only gained the linear model). `numerics` and `engine` compiled
with scalac 2.13.17 from the PySpark 4.1.0 source distribution (no `-release 17`; a stand-in
`BuildInfo`) on OpenJDK 21.0.10. On tiny-ties the kernel reproduces R's stored log-likelihood, score,
information, estimates, standard errors, baseline, residuals and robust variance to 7e-15 or better;
`CoxPH.fit` in local Spark returns β̂ and ℓ bitwise equal to the kernel; a two-block fit is bitwise
identical at `spark.sql.shuffle.partitions` 1, 4 and 7 with reversed, repartitioned input; a listener
recorded 15 Spark jobs for a three-iteration fit. Not verified: sbt, the pinned compiler, CI.

What to send back: the CI run as usual; no compiled file changes.

## Round 75 (2026-10-11): Phase 3 closed; PROJECT_CONTEXT v2.6

The maintainer approved D-48, with the substitute for 3a's function-level check, and reported CI green for every run
since round 57.1.

- D-48 accepted; `docs/gates/phase-3.md` records the outcome; the parity matrix marks slices 3a to 3c parity-verified,
  every feature `Experimental` until the scale test (D-28); STATUS records CI green for rounds 58 to 74 (and drops a
  stale planned row).
- `docs/PROJECT_CONTEXT.md` v2.6: §4 records Phases 0 to 3 closed, completing the numbered roadmap; §7.5 describes the
  linear design as built (two passes, two-pass centring per provider, TSQR deferred under OI-61, exact t tails and a
  finite z, X-031 to X-035); §6.12 lists the linear wrapper; §16 adds D-45 to D-48; Appendix A has the v2.5-to-v2.6
  entry. Replace the claude.ai project copies of PROJECT_CONTEXT.md and HANDOFF.md with this round's files.
- README: the status paragraph covers Phases 0 to 3, with the linear models and `LinearJob`.

## Round 74 (2026-10-11): the Phase 3 gate review

- `docs/gates/phase-3.md`: slices 3a to 3c against the parity gate. Every linear engine suite passed again in the
  sandbox (Classic Spark, JDK 17: `LinearFESuite` 8, `LinearBehaviourSuite` 5, `LinearProviderTestsSuite` 6,
  `LinearStandardizationSuite` 3, `LinearStandardizationMoreSuite` 4, `LinearFitIOSuite` 3), and none of the 3,544
  tolerance ratios they compute exceeds 1 (the ratio-printing testkit copy, sandbox only). Worst: T-meas 0.887 on
  lin-shifted, inside the references' own spread there (R pprof against pprof_py, 0.504 of T-meas); T-fn 0.0496;
  T-test 7.3e-4; T-coef 6.4e-5.
- D-48 proposes closing Phase 3 at parity-verified once CI is reported green for `main` at this round; rounds 61 to 73
  have no CI report. It also proposes accepting that the within cross-products are verified against exact arithmetic
  and end to end, not against the fixtures' NumPy values as spec 3a §11 planned.

## Round 73 (2026-10-09): slice 3c Python access

The maintainer chose to amend the wording for OI-63.

- app `PythonApi.linear*` (fit and model through `LinearRunSpec`'s parser, summary, provider table, covariate tests,
  provider tests, effect intervals, measures, measure intervals, prediction, R², save, load) and a `PythonApiSuite`
  test (the facade's fit, provider table, summary, tests and measures equal the engine's bit for bit; invalid roles
  reported at once). Python `pprof_spark.LinearFixedEffect`, `LinearFixedEffectModel`, `LinearCoefficient` and
  `LinearTest` (`linear.py`), `python/tests/test_linear.py` (4), and a section of `docs/guide/python.md`. Spec 3c §9.
- OI-63 closed: the logistic and linear job-runner specifications now say an existing output path is detected at the
  first write, after the fit.
- Evidence (sandbox): app main, linkage and tests compile; `PythonApiSuite` 6/6 under Classic Spark (151 s) and Spark
  Connect (184 s); the `python` job's step: 21 passed (17 before) in 254 s, against pprof_py's fixtures within T-coef,
  T-var, T-fn, T-test and T-meas, and base R's for the provider tests.

## Round 72 (2026-10-09): slice 3c job runner

The maintainer approved D-47.

- app `LinearRunSpec` (version 1, `model` `linear`: `columns`, `fit` with `varianceOption` and `blocks`, eight output
  sections) and `LinearJob` (`--spec`, `--spec-json`; one Parquet directory per output, the run record last with the
  options used); `RunSpec`, `LogisticRunSpec` and `ThreeStageRunSpec` refuse `model` `linear`, naming `LinearJob`.
  Guide `docs/guide/linear-job.md`; spec 3c §8.
- `LinearJobSuite` (2): every output on lin-base equals the library's result bit for bit, the fit loads back, the run
  record holds the counts, options and outputs; invalid specifications list every problem; the four jobs refuse each
  other's specifications; a second run to the same path fails; argument handling. Classic Spark 2/2 (103 s), Spark
  Connect 2/2 (129 s). Regression after the parser changes, Classic Spark: `CoxJobSuite` 3/3, `LogisticJobSuite` 5/5,
  `ThreeStageJobSuite` 3/3.
- OI-63: D-37's "fails before reading any data" for an existing output path is not what any job does; they fail at
  the first write, after the fit.
- The rehearsal's `scalafmt --test` caught four unformatted app files (`app41.sh` does not format); formatted, and
  `LinearJobSuite` rerun (2/2, Classic Spark).

## Round 71 (2026-10-09): the slice 3c specification

- `docs/spec/linear/job-and-python.md` (D-47, awaiting approval): the run specification for `model` `linear`
  (`columns` as `LinearSpec`, `fit` as `LinearOptions`, outputs `fit`, `providers`, `summary`, `providerTests`,
  `effectIntervals`, `measures`, `measureIntervals`, `predictions`), the entry point `LinearJob`, the output
  directories and run record, the behaviour (as D-37), the Python classes `LinearFixedEffect` and
  `LinearFixedEffectModel` with pprof_py's method names, the `PythonApi.linear*` facade, and the validation plan.
- Documents only; no code changed.

## Round 70 (2026-10-09): slice 3b standardized differences

- engine `LinearStandardization`: `measures` (indirect and direct differences with observed and expected values) and
  `intervals` (option `SM`), from one pass over the training data's ProviderLocal blocks with a fingerprint check
  (API-3); the limits come from the provider table, so they agree with `LinearProviderTests`. `LinearFE` shares its
  fingerprint and training working set (`fingerprintOf`, `trainingWorkingSet`). Spec 3b §13.
- `LinearStandardizationSuite` (3) and `LinearStandardizationMoreSuite` (4): on all six cases, the measures at the
  median and the mean and the `SM` intervals for every alternative against base R, pprof_py and R pprof (X-036);
  refusal of other data (API-3); a provider subset. Classic Spark 3/3 (123 s) and 4/4 (125 s), Spark Connect 3/3
  (213 s) and 4/4 (216 s). After the refactor, `LinearFESuite` 8/8, `LinearFitIOSuite` 3/3 and
  `LinearProviderTestsSuite` 6/6 under Classic Spark.
- Found while testing: one suite ran past 285 s under Spark Connect, hence the split; a scripted edit anchored on text
  scalafmt had reformatted (the file was rewritten instead).

## Round 69 (2026-10-09): slice 3b provider tests

- numerics: `Normal.logUpperTail`, `Normal.upperQuantileOfLog`, `StudentT.logTwoSided` and `StudentT.toZ`, so a t
  whose tail underflows keeps a finite z (X-035); `StudentTSuite` gains a test against mpmath at 50 digits (z within
  1.6e-15 down to log tails of −88,754). numerics 91 on JDK 17 and 21.
- engine `LinearProviderTests`: `reference` (median or size-weighted mean on the driver, guarded), `test` (slice 2c's
  columns from the distributed provider table) and `gammaIntervals`. Spec 3b §12.
- `LinearProviderTestsSuite` (6, one per case): z, p-values, flags and limits for every variant against base R, z
  against pprof_py where pprof_py tests the provider, the subset, the effect intervals; on lin-extreme every provider
  tested. Classic Spark 6/6 (115 s), Spark Connect 6/6 (139 s); worst ratios (instrumented testkit): T-test 7.3e-4,
  T-coef 6e-6 over 3,175 ratios.
- Found while testing: `val Seq(…) = …` destructuring fails `-Werror` ("match may not be exhaustive"); index instead.

## Round 68 (2026-10-09): slice 3b fixtures and calibration

The maintainer approved D-46 with X-035 and X-036.

- `linear_fixtures.py` writes `inference_pprof_py.json` (tests in six variants, a subset, `gamma` and `SM` intervals,
  measures at the median and the mean, two negative controls; lin-many reduced) and `inference_r.json` (base R from
  `lm` as pprof_py defines each quantity, z from log-scale tails; R pprof's `test.linear_fe` and `SM_output.linear_fe`
  with the `full` variance, its three files pinned by SHA-256) for six cases, lin-extreme new (X-035).
  Regeneration byte-identical from scratch and from the committed inputs.
- `calibrate.py` gains `linear_inference` (386 checks, all pass; worst T-meas 0.5 (lin-shifted: R pprof SM_output indirect expected vs pprof_py), T-test 0.31 (lin-shifted: R pprof test.linear_fe statistic vs pprof_py's t), T-p 3.1e-05 (lin-shifted: test number p_value vs base R), T-coef 6e-06 (lin-shifted: test critical ci_upper vs base R); weakest negative control
  2.63e+03); `FixturesSuite` mirrors it; testkit 23 under Classic Spark and Spark Connect. Every other family's
  calibration still passes; slice 3a's now covers lin-extreme as well.

## Round 67 (2026-10-09): the slice 3b specification

- Read pprof_py v0.7.0's `test`, `calculate_confidence_intervals` and `calculate_standardized_measures` for the linear
  model, and R pprof 1.0.3's `linear_fe`, `test.linear_fe`, `confint.linear_fe` and `SM_output.linear_fe` (pure R: OI-60
  closed). `docs/spec/linear/provider-inference.md` specifies slice 3b (D-46, awaiting approval).
- Probes on lin-base (sandbox): R pprof with the `full` variance matches pprof_py's statistics (1e-14), flags and
  standardized differences (1e-14); its p-values differ by up to 1e-4 relative (2·min(prob, 1 − prob)) and its
  `confint` limits are z-based (γ̂ − 1.96·se within 1.4e-13; 6.4e-2 from pprof_py's t-based ones): X-036. pprof_py's
  `critical` sets the flags by |z| > c and the limits by the t quantile at Φ(c); one-sided tests behave as specified.
  A provider shifted by +60 (t = 549) loses its p-value, flag and limits in pprof_py, z = ∞ becoming NaN; R pprof
  flags it: X-035.
- Documents only; no code changed.

## Round 66 (2026-10-09): slice 3a complete, persistence, `score` and the metamorphic tests

- engine `LinearFitIO` (format version 1: one JSON metadata record with doubles as 64-bit patterns, the provider
  table in Parquet; never overwriting; other kinds and versions refused) and `LinearFE.score` (R² on any data:
  residuals as column expressions, then ProviderLocal blocks and block-ordered sums, so partitioning does not
  matter; any provider key type, X-034). Spec 3a §16.
- `LinearFitIOSuite` (3: bit-for-bit round trips on lin-base and lin-text, with identical predictions and scores;
  no overwriting; a logistic kind and format version 2 refused) and `LinearBehaviourSuite` (5: y + c, a feature
  scaled by 4, duplicated records, smaller blocks within T-part, `score` against pprof_py's R² and invariant to
  partitioning). With `LinearFESuite` (8, rerun after `predict` was refactored): Classic Spark 16/16, Spark Connect
  16/16.

## Round 65 (2026-10-09): slice 3a engine, the linear fixed-effect estimator

- engine `linear`: `LinearSpec` and `LinearOptions` (`complete` or `simplified` variances), `LinearValidation`,
  `LinearBlocks`, and `LinearFE`: `fit` (two passes over ProviderLocal blocks reduced in block order; Cholesky with
  the aliasing rule, X-032; the provider table distributed and persisted), `summary` (t tests and intervals with
  `StudentT`) and `predict`. `InputProblem.NoResidualDegreesOfFreedom` (X-033). Spec 3a §15.
- `LinearFESuite` (8): on all five `fixtures/linear` cases, against pprof_py and R's `lm`, β̂, γ̂, both variances,
  σ̂, RSS, ℓ, AIC, BIC, R², degrees of freedom, provider order, `summary` for three alternatives (statistics,
  limits, p-values against R everywhere and pprof_py above 1e-8) and predictions; the `simplified` option;
  aliasing, n − m − p ≤ 0 and unknown providers; bitwise invariance to row order and partitioning. Classic Spark
  8/8 (79 s), Spark Connect 8/8 (93 s); worst ratios (instrumented testkit, sandbox only): T-fn 0.0496
  (lin-shifted), T-test 2.5e-4, T-meas 8.7e-5, T-coef 6.4e-5, T-var 5.2e-7.

## Round 64 (2026-10-09): slice 3a numerics

The maintainer approved X-034. Slice 3a's code is split: numerics here, the engine in round 65, persistence and
`score` on new data in round 66.

- numerics `kernels.LinearFE` (within co-moments, effects, variance factors, sums of squares), `StudentT` and
  `CholeskyFactor.pivots`; spec 3a §14 records the methods.
- `StudentT` is exact at every degree of freedom: the incomplete beta by BGRAT where ν ≥ 30 and |log x| ≤ 1, by
  the continued fraction elsewhere. A first version followed a normal approximation above 4·10⁵ degrees of freedom,
  believed to be R's; the strict tests showed it 3.3e-12 from R 4.3.3, and the maintainer asked for the source of
  the difference before any cutoff. R's source keeps that approximation only under `#ifdef R_version_le_260`, and
  R 4.3.3's `pt` matches mpmath within 6.8e-15; the continued fraction's error at large ν came from cancellation
  in its first coefficient. The approximation was removed; the tests stayed strict.
- `LinearKernelSuite` (4: against exact BigDecimal arithmetic; an exact within fit recovered) and `StudentTSuite`
  (3: tails within 6.3e-14 and quantiles within 1.7e-15 of mpmath at 40 digits, 1 to 10⁹ degrees of freedom).
  numerics 90 on JDK 17 and 21.

## Round 63 (2026-10-09): slice 3a fixtures and calibration

The maintainer approved D-45 with X-031 to X-033.

- `reference/fixtures/linear_fixtures.py` and `linear_r.R`: five cases (lin-base, lin-singletons, lin-shifted,
  lin-text, lin-many; 20 files, 2.0 MB) from pprof_py's `LinearFixedEffectModel` (both variance options,
  `summary` with three alternatives, the within cross-products, predictions, R², two negative controls) and
  R's `lm`. `generate.py --family linear`; the family dispatch now regenerates only the family named.
  Regeneration is byte-identical from scratch and from the committed inputs.
- Calibration (`calibrate.py`, `docs/parity/linear-calibration.md`): every comparison passes, worst T-fn 0.11 (lin-shifted, rss), T-meas 0.003 (lin-shifted, predict), T-coef 8.9e-05 (lin-shifted, summary two_sided ci_lower), T-test 1.7e-05 (lin-shifted, summary greater stat), T-var 1.1e-06 (lin-shifted, var_gamma (simplified)), T-p 1.1e-06 (lin-text, summary two_sided p_value (1 of 3 above 1e-8 in pprof_py));
  every negative control misses by at least 138; no new tolerance class. `FixturesSuite` mirrors it (two
  tests); testkit 22 under Classic Spark and Spark Connect.
- Found: X-034 (proposed, class C): pprof_py's `score` fails on string provider keys. X-031 shows in every case.
- Sandbox: `generate.py` checks the Rcpp and RcppArmadillo versions at start even for one family, so both were
  installed from Ubuntu's archive (1.0.12 and 0.12.8.1.0, as REFERENCE.lock pins).
- A full regeneration from the committed inputs (CI's `fixtures` steps) reached every family before the call's 270 s
  limit (19 of 20 linear files); only three-stage's R `glmer_stage2` blocks differ (up to 1.0e4 times T-part): OI-62. The
  `fixtures` workflow is manual, so push CI checks the committed fixtures through `FixturesSuite` only.

## Round 62 (2026-10-09): Phase 3 plan and the slice 3a specification

- Read pprof_py v0.7.0's `LinearFixedEffectModel` (model, inference and measures mixins, and the shared
  `effect_test`, `t_to_z` and reference helpers) and listed R pprof 1.0.3's `linear_fe` family.
  `docs/spec/linear/plan.md` proposes slices 3a to 3c with references, fixtures, tolerance classes and the
  distributed design; `docs/spec/linear/fixed-effect-estimation.md` specifies slice 3a (D-45, awaiting
  approval).
- Probes (sandbox, not fixtures; 2,592 rows, 40 providers, three features): pprof_py agrees with R's
  `lm(y ~ 0 + factor(provider) + x)` within 5.4e-14 relative in β̂, γ̂, σ̂, both variances, AIC and BIC; its
  provider test's limits are γ̂ ± t·se (4.4e-16) and its p-values the t test's (5.5e-15); the `mean`
  reference is size-weighted; both standardized differences equal γ̂ − γ₀. Found: `summary` p-values of 0
  where R gives 2.47e-284, 3.12e-33 and 4.55e-30 (X-031); a provider-level feature gets an arbitrary
  coefficient without a warning (X-032); n − m − p = 0 gives σ̂ = ∞ (X-033); shuffled rows move β̂ by 7.8e-16.
- New open items OI-60 (R pprof's linear functions as references) and OI-61 (§7.5's TSQR path deferred).
  Documents only; no code changed.

## Round 61 (2026-10-09): Phase 2 closed; PROJECT_CONTEXT v2.5

The maintainer reported CI green and approved D-44: Phase 2 is closed at parity-verified, every feature
`Experimental` until the package-level scale test (D-28).

- D-44 accepted; `docs/gates/phase-2.md` records the outcome; the parity matrix marks slices 2b to 2f and both
  Python wrapper rows parity-verified (D-44); STATUS records round 59's CI and the merges of rounds 59 and 60.
- `docs/PROJECT_CONTEXT.md` v2.5: §7.4 describes the three-stage model as specified (He et al. 2013:
  providers crossed with clusters; stage 1 on cells, stage 2 a crossed random-intercept GLMM, stage 3 fixed
  provider effects with the cluster effects integrated out), closing OI-48; §4's status, §6.12's Python
  access, §16 (D-44) and an Appendix A entry. Replace the claude.ai project copies of PROJECT_CONTEXT.md and
  HANDOFF.md with this round's files.
- README: the status paragraph, last updated in round 23, now covers Phases 0 to 2.

## Round 60 (2026-10-09): the Phase 2 gate review

- `docs/gates/phase-2.md`: slices 2a to 2f against the parity gate. Every Phase 2 engine suite passed in the
  sandbox (Classic Spark, JDK 17: 15 suites, 76 tests) and none of the 10,042 tolerance ratios they compute
  exceeds 1. Worst: T-coef 0.683 (ts-golden-prep, stage 1) and 0.431 (lfe-clustered), T-opt 0.331
  (ts-shuffled, stage 2), T-meas 0.169, T-fn 0.142, T-test 0.0528, T-var 0.0253, T-iter 0.0176. Numerics 83 on
  JDK 17 and 21, and testkit 20 under Classic Spark and Spark Connect, passed again. The ratios came from a
  sandbox-only copy of the testkit that prints each one; the repository's testkit is unchanged.
- D-44 proposes closing Phase 2 at parity-verified once CI for round 59 (b876d51) is reported green; every
  discrepancy affecting Phase 2 has an approved decision.
- Bookkeeping: the parity matrix's 2b, 2c, 2d and 2f rows still said "planned", their progress written into
  the specification cell; they now carry fixtures, tests, status and worst ratios, as does 2a's row. OI-49,
  OI-51 and OI-52 closed (settled by D-36, D-38 and D-35); OI-53 updated; OI-48 stays open, because
  PROJECT_CONTEXT v2.4 §7.4 still describes stage 2 without the crossed GLMM. X-027 was never assigned: no entry or reference in the repository or its history. STATUS records round 59 as
  merged.

## Round 59 (2026-10-09): the Python three-stage wrapper

The maintainer approved the wrapper's shape: `ThreeStage(...)` holds the column roles and options, its
`fit(df)` returns `ThreeStageModel`, and `ThreeStageModel.load(spark, path, df)` takes the training data,
because a saved fit is re-attached to it (spec 2f-4 §13).

- app `PythonApi.threeStage*`: fit and model (the job runner's parser for `columns` and `fit`), the summary
  (JSON, doubles in hexadecimal), the job's providers and clusters tables, tests, measures, intervals, σ
  sensitivity (summary, flags, tests), fitted probabilities, save, and load with attach.
- Python `pprof_spark.ThreeStage`, `ThreeStageModel` and `SigmaSensitivity` (`three_stage.py`); guide
  `docs/guide/python.md`; spec 2f-4 §13 (its §12 had said round 58); a parity-matrix row.
- Evidence (sandbox, JDK 17): app main, its 2.13.16 linkage and tests compile; `PythonApiSuite` 5/5 under
  Classic Spark (86 s) and Spark Connect (105 s), its new test showing the facade's fit, summary, exact
  tests and measures equal to the engine's bit for bit on ts-golden; the `python` job's step: 17 passed
  (12 before) in 145 s, where `test_three_stage.py` finds stage 3's effects, posterior means, σ̂_c, the exact
  z and the σ sensitivity within T-opt of pprof_py's, flags and `stable` equal, observed counts equal, a
  bit-for-bit save and load round trip, and changed data refused.
- Sandbox rebuilt from `sandbox-tools.zip` (1 CPU): `build33.sh` needs one run of `compile-only.sh` first
  (it generates `BuildInfo.scala`); the zip lacks `verify/probe/Probe.scala` (an informational step).

## Round 58 (2026-10-09): PROJECT_CONTEXT v2.4 and the session handoff

The maintainer reported CI fixed after round 57.1 and asked for a handoff to a new session.
- `docs/PROJECT_CONTEXT.md` v2.4: Phase 2 folded in (status in §4, the jobs and Python access in §6.12,
  three-stage and tail limitations in §3.4, T-opt in §8.4, the fixture catalog in §9.3, the `python` CI job in
  §11.4, D-30 to D-43 in §16, Appendix A). Replace the claude.ai project copy with this file.
- This file's session handoff is rewritten for the end of Phase 2's slices; replace the project copy too.
- `sandbox-tools.zip` (outside the repository) now carries the round 33+ scripts and the R and Python setup.

## Round 57.1 (2026-10-09): fix the Python CI job

The maintainer reported that the `python` job had failed since round 30 (run 37945209150 for round 56; the
other jobs passed: engine 295, numerics 83, testkit 20, app 12 tests). Its annotation said only "exit code 1",
because the failure reporter read sbt's reports, not pytest's.

- Cause, reproduced in the sandbox with a fresh virtual environment (pyspark 4.1.0, pytest 8.4.2) and the CI
  step verbatim: `PPROF_SPARK_JARS` held paths relative to the repository root, the tests ran from `python/`,
  and Spark looked for `python/numerics/target/...` (`FileNotFoundException`), so every wrapper raised "the
  pprof_spark JARs are not on the Spark classpath". Sandbox runs had used absolute paths.
- Fix: the job lists the JARs with absolute paths; `conftest.py` resolves relative entries against the
  repository root and fails early, naming any missing file; pytest writes a JUnit report under
  `python/target/test-reports`, which `ci_failure_report.py` now counts (pytest's `<testsuites>` root) and
  turns into annotations; the job publishes test counts.
- Evidence: the new step verbatim, 12 passed and the count annotation "python: 12 tests"; the old relative
  paths now also pass through conftest; a missing JAR fails every test at setup with the file named, and the
  reporter shows each failure as an annotation.

## Round 57 (2026-10-09): slice 2f-4b, persistence and the job runner

- engine `ThreeStageFitIO` (`save`, `load` to `ThreeStageSaved`, `attach` with stage 1's fingerprint check).
- app `ThreeStageRunSpec` and `ThreeStageJob` (`model` `three-stage`: fit, providers, clusters, tests, measures,
  intervals, sensitivity, fitted probabilities, run record); `RunSpec` and `LogisticRunSpec` point three-stage
  specifications here. Guide: `docs/guide/three-stage-job.md`.
- `ThreeStageJobSuite` (3, four minutes per test): outputs bit-for-bit equal to the library's on the saved and
  re-attached fit, changed data refused; resampling, measure intervals and sensitivity (lower limit 0 on
  ts-synthetic) consistent with the library; invalid specifications, cross-job pointers, no overwriting.
  Classic Spark 3/3 (144 s), Spark Connect 3/3 (192 s). `LogisticJobSuite` 5/5 and `CoxJobSuite` 3/3 after the
  parser changes (Classic).
- The round was assembled across two turns: the first ran out of tool calls after the tests passed.

## Round 56 (2026-10-09): slice 2f-4a code, σ sensitivity

- numerics `ThreeStageGlmm.profile` and `profileInterval` (pprof_py's `profile_sigma` with the exact Laplace
  deviance: warm-started profile minimizations, doubling bracket, Brent's method); engine
  `ThreeStagePipeline.profileInterval` and `sigmaSensitivity` (`ThreeStageSensitivity`: the interval, stage 3 at
  the lower limit, estimate and upper limit, their tests, flags and `stable`).
- `ThreeStageSensitivitySuite` (ts-golden) and `ThreeStageSensitivityMoreSuite` (ts-synthetic, ts-shuffled):
  the 0.9 and 0.95 intervals within T-opt of pprof_py's; on ts-golden the three σ values, flags and `stable`
  equal to `sigma_sensitivity`'s; where pprof_py raises (X-005) the lower limit is 0 with stage 3 at the σ = 0
  limit, and the upper refit's effects (T-opt) and flags match pprof_py's. Classic Spark and Spark Connect,
  1/1 and 2/2; numerics 83 on JDK 17 and 21.

## Round 55 (2026-10-09): slice 2f-4a code, the pipeline and stage 3's inference

- numerics `ClusteredPoissonBinomial` (the `exact` null: 32-node posterior mixtures per cluster convolved
  across clusters, tails summed from the entries; posterior-integrated probabilities; counter-based
  resampling). `ThreeStageNumericsSuite` gains a test; numerics 83 on JDK 17 and 21.
- engine `ThreeStagePipeline`: `fit`, `test` (`exact`, `poibin_exact`, `resampling`, inversion limits),
  `measures` (indirect from compressed cells, direct from pooled cluster moments; the measures' `mean`
  unweighted, the tests' size-weighted, as pprof_py) and `intervals` (`gamma`, `SM`).
- `ThreeStagePipelineSuite` (2) and `ThreeStagePipelineMoreSuite` (2): on all three cases, with pprof_py's
  stage outputs as input, every test (z under T-test where pprof_py's tails are reliable, p-values, flags,
  limits under T-coef), resampling p within Monte Carlo error, measures (median, mean, −1.0; T-meas) and
  intervals; end to end on ts-golden, stage 3 and its exact z within T-opt of pprof_py's. Classic Spark and
  Spark Connect, 4/4 each.
- Found: pprof_py's one-sided `exact` tail that is exactly 1 is a rounded sum (1 − 3e-16 on ts-synthetic's
  provider with only events, z 8.08 instead of the cap); recorded under X-024.

## Round 54 (2026-10-08): slice 2f-4a fixtures and calibration

The maintainer approved D-43.

- Generator (`three_stage_fixtures.py`, `inference` block): from pprof_py's pipeline on ts-golden,
  ts-synthetic and ts-shuffled: stage 3's γ, posterior moments and fitted probabilities; `test` (`exact`
  two-sided, `greater`, `less`; `poibin_exact`; `resampling`, seed 1); measures (indirect and direct;
  median, mean, −1.0); intervals (`gamma`; `SM` for the four measures); σ_c's profile interval at 0.95 and
  0.9; `sigma_sensitivity`, or, where it raises (X-005: ts-synthetic and ts-shuffled reach σ_c = 0), stage
  3's refit and flags at the upper end; controls: the reference shifted by 0.01, the first event flipped.
- Calibration passes: the 0.9 intervals nest in the 0.95 ones around the estimate; ts-golden's sensitivity
  equals its profile interval; controls at least 5.5e5 times T-test. Regeneration byte-identical; the full
  run with copied inputs (155 s) reproduces every file.
- `FixturesSuite` checks slice 2f-4a; testkit 20 pass under Classic Spark and Spark Connect.

## Round 53 (2026-10-08): the slice 2f-4 specification

- `docs/spec/logistic/three-stage-pipeline.md` (D-43, awaiting approval), read from pprof_py v0.7.0: the
  pipeline; stage 3's tests (`exact`: each cluster's effect drawn once from its posterior, Gauss–Hermite
  mixtures of Poisson-binomial counts convolved across clusters, tails summed directly; `poibin_exact`;
  `resampling` with exact tails at the floor), measures (indirect and direct with the clusters' posterior
  means; the measures' `mean` reference is unweighted, the tests' size-weighted, as pprof_py) and intervals
  (test inversion, mapped for measures); `sigma_sensitivity` (σ_c's profile interval, refits at both ends,
  flag stability); persistence, the job runner and Python; sub-rounds 2f-4a and 2f-4b.
- Probes (golden data): `exact` 1.1 s, `poibin_exact` 0.16 s, `resampling` 2.2 s for 40 providers;
  `sigma_sensitivity` 5.1 s, interval (0.2458, 0.7280), 34 of 40 flags stable. No new discrepancy: pprof_py's
  clustered tails sum the distribution's entries, so X-024 does not arise for `exact`.

## Round 52 (2026-10-08): slice 2f-3 code

The maintainer approved D-42 (T-opt: rtol 2e-4, atol 1e-6).

- numerics: `BoundedQuasiNewton`, `kernels.ThreeStageGlmm` (PIRLS on compressed cells from u = 0, the
  Schur complement and its Cholesky for the solve and log|H|, the Laplace deviance, the optimizer).
  `ThreeStageNumericsSuite` gains a test (Rosenbrock, and a bound-constrained bowl); numerics 82 on JDK 17
  and 21.
- engine: `ThreeStage.stage2`, `ThreeStage.laplace`, `ThreeStageStage2(.start)`. `ThreeStageStage2Suite` (4):
  on ts-golden, ts-synthetic and ts-shuffled with pprof_py's β, D at three fixed points (T-fn) and û (T-coef),
  the optimum against pprof_py's tight run (T-opt), our D not above pprof_py's by more than 1e-9 relative,
  against `glmer` on integral outcomes (T-opt); bitwise invariance to row order and partitioning. Classic
  Spark 4/4 and Spark Connect 4/4. The stage 2 fixtures now record pprof_py's β (regenerated; calibration
  unchanged).
- Measured: σ within 6.7e-7 of pprof_py's tight optimum at worst (ts-golden), D at most 1.5e-10 above.

## Round 51 (2026-10-08): slice 2f-3 fixtures and calibration

The maintainer approved D-41 with X-030 and OI-59 as proposed.

- Generator: a fourth three-stage case, ts-shuffled (the golden data with hospital labels permuted, seed 5,
  σ_c ≈ 0.086). On ts-golden, ts-synthetic and ts-shuffled: pprof_py's stage 2 on its pipeline's data at
  its defaults and at `tol_outer` 1e-12 (σ's, μ, BLUPs, the exactly converged deviance), the deviance and û
  at three fixed points (the optimum, (0.5, 0.3, −0.2), and σ_c = 0) with PIRLS to 1e-14 from zero, and two
  controls (offsets + 0.01; the first five events flipped); `glmer` at bobyqa `rhoend` 1e-12 and its
  deviance function at the points (`three_stage_glmer.R`; lme4 1.1-35.1 pinned in REFERENCE.lock, the
  manifest and `fixtures.yml`).
- T-opt (D-42, proposed): rtol 2e-4, atol 1e-6, added to `tolerances.conf` and testkit's classes. Calibration
  passes: pprof_py against `glmer` at most 0.48 of T-opt on integral outcomes, default against tight at most
  1.7e-4 of it, controls at least 23.9 times outside (a single flipped outcome moved σ only 6 times on
  ts-shuffled, hence five events). On ts-synthetic (fractional `y_adj`) lme4's likelihood differs from
  pprof_py's by a parameter-dependent amount (σₚ 8.6e-4 apart), unchanged by a tighter `tolPwrss`, so `glmer`
  is informational there.
- `FixturesSuite` checks slice 2f-3; testkit 19 pass under Classic Spark and Spark Connect; `ThreeStageSuite`
  6/6 with ts-shuffled. Regeneration byte-identical; the full run with copied inputs reproduces every file.

## Round 50 (2026-10-08): the slice 2f-3 specification

- `docs/spec/logistic/three-stage-stage2.md` (D-41, awaiting approval), read from pprof_py v0.7.0's
  `LogisticRandomEffectModel`: crossed random intercepts with the stage 1 offset, PIRLS on the joint system,
  the nAGQ = 0 stage then Nelder–Mead on the Laplace deviance (lme4's, without the saturated constant).
  Proposed: PIRLS from zero to 1e-12 at every evaluation, sums from 2f-2's compressed cells, the joint system
  eliminated onto the smaller set of levels (dense Schur complement, OI-59), and a bounded quasi-Newton to a
  gradient tolerance (X-030) with a new optimizer-limited tolerance class T-opt to calibrate.
- Probes (golden data): pprof_py's σ_c 0.422943038 at its defaults and 0.422943033 at `tol_outer` 1e-12;
  `glmer` at bobyqa `rhoend` 1e-12 0.422935194 (7.8e-6 away); lme4's deviance function 1.6e-8 lower at its
  optimum than at pprof_py's, and 5.9e-4 above pprof_py's tightly converged D at (0.5, 0.3, −0.2) (lme4's
  PIRLS tolerance); the golden data have no fractional `y_adj`, so the saturated constant is 0 there.

## Round 49 (2026-10-08): slice 2f-2 code, the executor path

- numerics: `ThreeStageKernel` reorganized per cluster (`clusterMode`, `clusterTerms`, `assemble` in
  cluster order) behind `Passes` (`InMemoryPasses`); numerics 81 on JDK 17 and 21, and round 48's
  parity tests still pass.
- engine: the compressed cells stay distributed; `ThreeStageStage3Options.path` (`auto`, `driver`,
  `executors`); the executor path packs whole clusters into blocks in cluster order and runs each
  iteration's modes, terms and Hessian entries per cluster (`SparkThreeStagePasses`), the driver
  assembling and solving; `ThreeStage.fitted` adds stage 3's fitted probability per record.
- `ThreeStageStage3Suite` (5): a new test shows the executor path (blocks of about 2 KB of moments)
  equal to the driver path bit for bit in effects, log-likelihood, posterior moments and iterations, at
  σ̂ and at σ = 0, and the fitted probabilities equal to pprof_py's (T-meas). Classic Spark 5/5 and Spark
  Connect 5/5.

## Round 48 (2026-10-08): slice 2f-2 code, the driver path

- numerics: `GaussHermite`, `SparseSymmetric` (conjugate gradients), `kernels.ThreeStageKernel` (sums from
  compressed cells, cluster modes, quadrature terms with the sparse negative Hessian, the σ = 0 limit,
  pprof_py's projected Newton). `ThreeStageNumericsSuite` (3): rules integrate exactly and are symmetric,
  the solver on a sparse SPD block, compressed sums against record sums to 1e-13; numerics 81 on JDK 17
  and 21.
- engine: `ThreeStage.compress`, `ThreeStage.stage3` (prepared records or compressed cells),
  `ThreeStage.marginal`. `ThreeStageStage3Suite` (4): on ts-golden and ts-synthetic with pprof_py's β,
  σ and start, ℓ (T-fn) at three points and the score (T-fn) at two, iterates 1 to 3 (T-iter), the
  tight fit's effects (T-coef), log-likelihood and cluster posterior moments, the default fit, σ = 1e-4
  and the σ = 0 limit (T-coef); Gauss–Hermite rules against mpmath; bitwise invariance to row order and
  partitioning. Classic Spark 4/4 and Spark Connect 4/4.
- Found while testing: a test expected one-node rules to integrate t² (they are exact to degree 1);
  the score at the tight fit is rounding noise in both implementations, so it is checked for optimality.
- Still to come (round 49): the cluster-local executor path for compressed tables above the driver budget,
  and per-record fitted probabilities.

## Round 47 (2026-10-08): slice 2f-2 fixtures and calibration

The maintainer approved D-40 with X-029 as recommended.

- Generator (`three_stage_fixtures.py`): on ts-golden and ts-synthetic, pprof_py's pipeline gives β, σ and
  the start; `LogisticFERandomClusterModel` (marginal) with them at `tol` 1e-5 and 1e-10 gives γ,
  iterations, criterion, log-likelihood, cluster posterior means and variances and fitted probabilities;
  iterates 1 to 3 (by `max_iter`); ℓ and the score at the start, at start + 0.05·(k mod 5 − 2) and at the
  tight fit; σ = 1e-4 and the σ = 0 limit (numpy); controls σ + 0.01 and one `y_adj` flipped.
  `fixtures/three-stage/gauss-hermite.json`: rules for 5, 10, 20 and 40 nodes from mpmath (50 digits)
  with numpy's `hermgauss` beside them.
- Calibration passes: max abs(score) at the tight fits 7.7e-13 and 1.5e-13; σ = 1e-4 within 1.15e-7 of the
  σ = 0 limit (below 100σ²); controls at least 1.5e5 times T-coef; numpy's rules against mpmath within
  1.2e-4 of T-fn. Regeneration byte-identical; the full run with copied inputs reproduces every file.
- `FixturesSuite` checks slice 2f-2; testkit 18 pass under Classic Spark and Spark Connect.

## Round 46 (2026-10-08): the slice 2f-2 specification

- `docs/spec/logistic/three-stage-stage3.md` (D-40, awaiting approval), read from pprof_py v0.7.0's
  `LogisticFERandomClusterModel` (`marginal`): the marginal likelihood with β and σ fixed; adaptive
  Gauss–Hermite quadrature at each cluster's posterior mode; the projected Newton with a sparse Hessian
  (posterior cell-score covariances and curvatures), Armijo line search, relative or absolute bounds;
  sums from per-cell offset-bin moments (X-029, class C); conjugate-gradient steps and Newton-computed
  Gauss–Hermite rules (class D); the σ = 0 limit (X-005); `ThreeStage.stage3` and its outputs; the
  distributed plan (compression, then the driver or cluster-local executors); validation.
- Probes (golden data): stage 3 alone with pprof_py's β, σ and start reproduces the pipeline's γ exactly,
  4 iterations at `tol` 1e-5 and 5 at 1e-10, differing by 9.0e-8 (parity on tight fits); as σ → 0 the
  estimates approach the fixed-effect limit as σ² (1.1e-3, 1.2e-5, 1.2e-7 at σ = 0.01, 0.001, 0.0001),
  and σ = 0 raises `ZeroDivisionError`.

## Round 45 (2026-10-08): slice 2f-1 code

- engine `ThreeStage.prepare`: validation (missing columns, reserved output names, types, then counts of
  null and non-binary outcomes, null keys, invalid features, all at once), provider sizes and events
  (one aggregation, joined back), `y_adj` in pprof_py's arithmetic order, cells keyed cluster␟provider
  with their sizes and `included`, stage 1 (slice 2a on included cells, no screening), the offset, counts
  and the excluded providers; `InputProblem.ReservedColumn`.
- `ThreeStageSuite` (5): every three-stage case against pprof_py (counts, excluded providers and their
  sizes, `y_adj`, cells, `included` and offset by record; β, covariance and cell effects) and R (`glm`
  and R's golden stage 1 β, tight fits); bitwise invariance to row order and partitioning; the strict
  cutoff; validation failures. Classic Spark 5/5 and Spark Connect 5/5.
- Fixture correction: round 44's `excluded` held the excluded providers' sizes (pprof_py's exclusion
  record is indexed by provider, and the generator read its first column); now the identifiers, with
  the sizes as `excluded_records`. Regeneration byte-identical; testkit 17 under both APIs.

## Round 44 (2026-10-08): slice 2f-1 fixtures and calibration

The maintainer approved D-39 with X-028 as recommended.

- A third fixture family, `fixtures/three-stage` (`reference/fixtures/three_stage_fixtures.py`,
  `three_stage_r.R`, `generate.py --family three-stage`): ts-golden-prep and ts-golden are pprof_py's
  golden data (`glmm_prep`, `three_stage`) with their R outputs, read at the pinned commit from
  `pprof_py/tests/data` and checked against new digests in REFERENCE.lock (`[pprof_py_test_data]`; a
  record identifier `rid` added where missing); ts-synthetic has text keys, providers at the cutoff
  (10 and 11 records) and providers without events and with only events. pprof_py: preparation
  (kept records, `y_adj`, cells keyed hospital␟facility, `included`, excluded providers) and stage 1 (β,
  its covariance, cell effects, the offset) at the default and a tight tolerance; controls: `cutoff`
  11 and one flipped outcome. R: `glm` stage 1 on the included cells for every case.
- Calibration (`docs/parity/three-stage-calibration.md`) passes: pprof_py's preparation equals R's
  `glmm.data.prep` (records, cells, `included`; `y_adj` within 3.3e-8 of T-meas); stage 1's β against
  `glm` within 0.683 of T-coef at worst (ts-golden-prep) and against R's golden β within 4.7e-6; controls
  change the counts or miss by at least 6e5 times T-coef. Regeneration byte-identical; the full run
  with copied inputs reproduces every file; `compare_outputs.py` compares key lists exactly.
- `FixturesSuite` checks the family; testkit 17 pass under Classic Spark and Spark Connect.

## Round 43 (2026-10-08): the slice 2f-1 specification

The maintainer approved D-38 with X-005 as recommended.

- `docs/spec/logistic/three-stage-preparation.md` (D-39, awaiting approval): pprof_py's `glmm_data_prep`
  (providers with more than `cutoff` records, `y_adj`, provider × cluster cells, `included`) and stage 1
  (slice 2a on included cells, no screening), the offset, `ThreeStage.prepare` and its outputs, the
  distributed plan (aggregations by provider and by cell joined back), edge cases and validation;
  X-028 (no dense provider × cluster table, class C).
- Probes: pprof_py's preparation equals R's `glmm.data.prep` on its golden data (854 of 903 records kept,
  `y_adj` within 3.3e-16, cells, `included` and the 23 × 8 table equal); stage 1's β within 3.9e-16 of
  R's on the three-stage golden data; strict `cutoff`; `y_adj` = ±0.01/nⱼ.

## Round 42 (2026-10-08): the three-stage spike

- `docs/spec/logistic/three-stage-spike.md` (D-38, awaiting approval), read from pprof_py v0.7.0: the
  three-stage model is He et al. (2013)'s, as R's `glmm.fac.hosp` (providers crossed with clusters,
  random cluster effects): preparation, stage 1 on provider × cluster cells, stage 2 an lme4-style
  crossed random-intercept GLMM (PIRLS, Laplace, Nelder–Mead), stage 3 fixed provider effects with
  cluster effects integrated by adaptive Gauss–Hermite quadrature and a sparse Newton step,
  `sigma_sensitivity` by σ's profile interval.
- Probes on pprof_py's golden data (2,637 records, 40 providers, 12 clusters, 94 cells): fit 1.2 s;
  stage 2's σ̂ 0.422943 against `glmer`'s 0.4229358 (default) and 0.4229352 (bobyqa to 1e-12); pprof_py
  falls back from nlopt's bobyqa when nlopt is absent; stage 3's marginal log-likelihood from 950
  per-cell offset-bin moment rows equals the record-level sum to 1.6e-16; `sigma_sensitivity` raises
  `ZeroDivisionError` when σ's profile interval reaches 0 (X-005). lme4 1.1-35.1 available in the sandbox.
- Proposed: compress records into per-cell offset-bin moments so stages 2 and 3 iterate on cells;
  sub-slices 2f-1 to 2f-4.

## Round 41 (2026-10-08): slice 2e code

The maintainer approved D-37.

- `app`: `LogisticRunSpec` (version 1 with `model` `logistic`; every problem at once, including fields
  that do not belong to a logistic specification and robust options without a cluster column) and
  `LogisticJob` (`--spec`, `--spec-json`; fit, provider table, covariate tests, provider tests,
  standardized measures, tests on measures and predictions as requested; the run record written last).
  `RunSpec.parse` (Cox) reads `model` and refuses `logistic`. Guide: `docs/guide/logistic-job.md`.
- `LogisticJobSuite` (5): on lfe-clustered with every output, each table equals the library's bit for bit
  and the fit loads back bit for bit; the run record; a second run fails; an invalid specification
  lists 13 problems; each job refuses the other's specification; existing Cox specifications parse;
  arguments. Classic Spark and Spark Connect; `CoxJobSuite` (3) rerun under both.

## Round 40 (2026-10-08): the slice 2e specification

The maintainer pushed rounds 37 to 39 to main.

- `docs/spec/logistic/job-runner.md` (D-37, awaiting approval): the run specification (version 1) gains
  `model` (`cox` by default, `logistic`); `LogisticJob` (`--spec`, `--spec-json`) writes the fit, the
  provider table, covariate tests, provider tests, standardized measures, tests on measures and
  predictions as requested, never overwriting, and a run record; `CoxJob` and `LogisticJob` refuse
  each other's specifications; validation as `CoxJobSuite`, under Classic Spark and Spark Connect. No
  statistical change, so no discrepancies.

## Round 39 (2026-10-08): slice 2d code

Rounds 37 and 38 were not yet on main; this round's patch applies after them.

- numerics `TaylorBins`: σ⁽ᵏ⁾ as polynomials in σ, bins of 0.1 on η, row moments to order 8, and the sums
  of σ and σ′ from them. `TaylorBinsSuite` (2): derivatives against closed forms and finite differences,
  binned sums against direct sums to 1e-13 relative; numerics 78 on JDK 17 and 21.
- engine `LogisticStandardization`: `measures` (pprof_py's tables; percent rates clipped; extreme
  observations), `measure` (five measures; model, robust and β-known variances; indirect variance at γ₀ or
  γ̂ⱼ; `binned` or `exact` direct sums) and `test` (identity, logit, log; reference or given null; flags,
  intervals, bounds). `LogisticStandardizationSuite` (4) and `LogisticStandardizationMoreSuite` (3): every
  case against pprof_py (measures, standard errors, reference values, tests) and R pprof
  (`SM_output.logis_fe`), binned against exact; Classic Spark and Spark Connect.
- While testing: kryo encoders (unsupported by Spark Connect) were replaced by product encoders before
  the Connect runs; a test's non-exhaustive match warning failed the -Werror compile; munit's
  `assertEqualsDouble` is not in the sandbox's stand-in, so the suite uses plain tolerance checks.
- Python: `standardized_measures`, `standardized_measure`, `test_standardized` through
  `PythonApi.logisticStandardized*` and `logisticTestStandardized`; facade suite 4 (both APIs); Python
  tests 12.

## Round 38 (2026-10-08): slice 2d fixtures and calibration

The maintainer approved D-36 with X-026 as recommended. Round 37 was not yet on main, so this
round's patch applies after round 37's.

- Generator: pprof_py's `calculate_standardized_measures` (indirect and direct; reference median, mean
  and −0.5; R's extreme observations with 50 trials), `standardized_measure` (five measures; model,
  robust and β-known variances where clusters exist; indirect variance at γ₀ and at γ̂ⱼ) and
  `test_standardized` (each measure on its automatic scale, the direct ones also on the identity
  scale, the direct rate also on the log scale), at the default fit; controls with the reference
  shifted by 0.01 and one outcome flipped. R pprof's `SM_output.logis_fe` (sourced at the pinned commit,
  checksum in REFERENCE.lock) on the R SerBIN fit for Bernoulli cases.
- Calibration passes: pprof_py against R within 0.169 of T-meas (lfe-clustered's direct measures);
  controls at least 4.4e5 times outside, including the log scale against the logit for the direct
  rate. Regeneration byte-identical; the full run with copied inputs reproduces every file.
- `FixturesSuite` checks slice 2d; testkit 16 pass under Classic Spark and Spark Connect.

## Round 37 (2026-10-08): the slice 2d specification

- `docs/spec/logistic/standardization.md` (D-36, awaiting approval), read from pprof_py v0.7.0's
  `calculate_standardized_measures`, `standardized_measure` and `test_standardized` (with
  `z_statistic`): indirect and direct ratios and rates, standard errors, tests on identity, logit and
  log scales, R's extreme observations; R pprof's `SM_output.logis_fe` as the R reference.
- OI-49: direct sums by binned Taylor expansions (bins of 0.1 on η, order 8). The remainder is below
  4.2e-17 per unit weight (abs(σ⁽⁹⁾) ≤ 7.75); probe against the exact sums: 8.8e-16 relative at worst
  on lfe-many and a 200,000-row synthetic population, 11 times faster there in numpy, and independent
  of n·m at scale (X-026, class C). OI-58: external standard populations deferred.

## Round 36 (2026-10-08): slice 2c code

- numerics `PoissonBinomial`: exact tails by the smaller-tail recursion with binomial trials, z from
  tails (one-sided tails above one half read from their complements), inversion as pprof_py's
  `invert_decreasing` with Brent's method, and a counter-based bootstrap (SplitMix64 of seed,
  provider position, replicate and trial). `PoissonBinomialSuite` (5): enumeration, trials, z, inversion,
  bootstrap; numerics 76 on JDK 17 and 21.
- engine `LogisticProviderTests.test` (exact, score, Wald, bootstrap; median, mean or fixed
  reference; flags and inversion or Wald limits; providers subset); the data are checked against the
  fit's fingerprint. `LogisticProviderTestsSuite` (5) and `LogisticProviderTestsMoreSuite` (3): every
  case against pprof_py and R pprof, tails against mpmath, bootstrap p within four Monte Carlo
  standard errors of the exact test's and bitwise invariant to row order and partitioning; Classic
  Spark and Spark Connect.
- X-024 seen in the fixtures (lfe-binomial providers 20 and 27); comparisons restricted to reliable
  tails (spec §9). The first bootstrap check used the standard error of a tail for a two-sided
  p-value (twice the smaller tail); corrected.
- Python: `PythonApi.logisticProviderTests`, `LogisticFixedEffectModel.provider_tests`; facade suite 4
  (both APIs); Python tests 11.

## Round 35 (2026-10-08): slice 2c fixtures and calibration

The maintainer approved D-35 with X-024 and X-025 as recommended.

- Generator: pprof_py's `test` at the default fit for every case: `poibin_exact` (two-sided,
  `greater`, `less`; reference median, mean and −0.5), `score` (median, mean), `wald`, and
  `bootstrap_exact` (seed 1); controls with the reference shifted by 0.01 and one outcome flipped.
  R pprof's `test.logis_fe` (sourced at the pinned commit, `poibin` 1.6 from the CRAN mirror, both
  pinned) on the R SerBIN fit for Bernoulli cases: exact (three alternatives) and modified score.
  `fixtures/logistic/poibin-tails.json`: tails of four probability vectors from mpmath at 60 digits,
  with pprof_py's beside them.
- Calibration passes: pprof_py against R within 0.0076 of T-test with equal flags (R's z is
  uncapped where pprof_py caps it at the normal quantile of 1e-300); controls at least 6e5 times
  outside; pprof_py's tails against mpmath within 7.1e-11 in the lower tails and down to 1e-7 in
  the upper, with X-024's losses listed below that. Regeneration byte-identical; the full run with
  copied inputs reproduces every file.
- testkit: `Fixtures.parseDouble` reads Python's `inf`, `-inf` and `nan`; FixturesSuite checks slice
  2c; 15 pass under Classic Spark and Spark Connect. `compare_outputs.py` covers family-level files.

## Round 34 (2026-10-08): the slice 2c specification

- `docs/spec/logistic/provider-tests.md` (D-35, awaiting approval), read from pprof_py v0.7.0's
  `test`, `count_test`, `poibin_tails`, `z_from_tails`, `effect_test`, `invert_decreasing` and
  `provider_test`: the four methods, the reference effect, tails to z, flags, inversion limits,
  binomial expansion (20,000 trials), the bootstrap, the distributed plan and validation.
- OI-52 proposal: the smaller tail by the exact recursion, truncated at the observed count. Probe
  against mpmath (500 rows): the recursion keeps about 1e-15 relative accuracy in both tails, while
  pprof_py's upper tails (1 − cdf) lose it: 1.4e-5 at 6.4e-11, none at 1.3e-25 (X-024). pprof_py's
  tests on the fixtures reach p of 1e-5 at least, where it is accurate. X-025: bootstrap parity is
  distributional. R pprof's `test.logis_fe` needs `poibin` 1.6 (GPL-2; to run only) for the R
  reference.

## Round 33 (2026-10-08): slice 2b code and the logistic Python wrappers

- numerics: kernels for the cluster meat, the robust provider variances, the score test's terms,
  fitted probabilities and the sandwich; `Rows.cluster`.
- engine: `LogisticSpec.cluster` (validated; blocks carry cluster ranks; canonical order unchanged);
  `fit` adds the robust covariance, the providers' robust variances (case mix, β known), the cluster
  count and an exact AUC (one sort, integer counts); `waldTests`, `covariateTests` (refits on the
  working set, fingerprint checked) and `predict` (unknown providers fail with counts, X-022);
  the provider table gains the robust columns; `LogisticFitIO` format version 3.
- Tests, sandbox (JDK 17): `LogisticInferenceSuite` 8 (every case against pprof_py's default fit
  and R: Wald variants, LR, score, AUC, predictions, robust variances; bitwise fit with and without a
  cluster column; failures) under Classic and Spark Connect; `LogisticFitIOSuite` 4 (both); the 2a
  suites and numerics (71) rerun.
- Python: `PythonApi.logistic*` (a JSON model parser reporting every problem); `pprof_spark`
  `LogisticFixedEffect` and `LogisticFixedEffectModel`; `PythonApiSuite` 4 (both APIs); Python tests
  10 (6 Cox, 4 logistic) in PySpark 4.1.0. OI-56: a Spark CSV pushdown error seen with a literal
  provider column.

## Round 32 (2026-10-07): slice 2b fixtures and calibration

The maintainer approved D-34 with X-022 and X-023 as recommended.

- Generator: a sixth case, lfe-clustered (lfe-base's design with `patient = id div 3`, so patients
  repeat and 25 span two providers); for every case pprof_py's LR and score tests, Wald variants
  (null 0.25, `greater` and `less`), AUC, predictions of the first 100 fitted rows, at the default
  and tight fits, and with clusters its robust variances; R's `glm` LR, Rao score, AUC and
  predictions, and `vcovCL` (provider-patient clusters, `drop = TRUE`) with the β-known variance.
  Controls gain those outputs; lfe-clustered adds a shifted-cluster control. sandwich 3.1-0 pinned
  (REFERENCE.lock, `fixtures.yml`, manifest).
- Round 26's values are unchanged; regeneration and the full run with copied inputs are
  byte-identical. Calibration passes: worst 2b agreement 2.1e-4 of T-test (score against Rao,
  lfe-many), robust variances within 1.3e-7 of T-var; every control at least ten times outside.
- `FixturesSuite` checks slice 2b in CI; testkit 14 pass; the engine's logistic parity suites pass on
  the six cases (24).

## Round 31 (2026-10-07): the slice 2b specification

- `docs/spec/logistic/covariate-inference.md` (D-34, awaiting approval), read from pprof_py v0.7.0's
  `covariates.py` (Wald variants, LR and score tests by refits, the cluster-robust sandwich and its
  two provider forms), `fit` (AUC) and `predict`: formulas, conventions, a distributed plan (two
  passes for the robust variances, refits on the working set for the tests, an exact integer AUC
  from one sort), outputs, edge cases and the validation plan.
- Probes (sandbox; lfe-base with patients `id div 3`): pprof_py at tol 1e-13 against R: LR 4.3e-15
  (`glm`), score 2.4e-13 (`anova`, Rao), robust β 3.6e-15 and the case-mix robust variance 2.1e-14
  (`vcovCL` with `interaction(..., drop = TRUE)`; with unused levels it differed), fixed-β variance
  5.6e-16, AUC exact, predictions 4.0e-16. pprof_py's `predict` gives an unknown provider a
  neighbour's effect (X-022); clusters are nested in providers (X-023). sandwich 3.1-0 installed
  from Ubuntu's archive.

## Round 30 (2026-10-07): Python access, the Cox wrappers

The maintainer approved ADR-0009 (D-33).

- `app`: `pprof.spark.app.python.PythonApi`, the py4j facade: Cox fit (column roles and options as
  the job runner's JSON, through `RunSpec`'s parser), a JSON summary with hexadecimal doubles,
  baseline, predictions, residuals, standardized measures, provider tests, save and load.
  `PythonApiSuite` (3): facade results equal the engine's bit for bit, under Classic Spark and Spark
  Connect.
- `python/`: the `pprof_spark` package (`CoxPH`, `CoxPHModel`, `api`): Classic sessions only, a
  version check against the JARs, errors as PySpark's captured exceptions. `python/tests` (6) pass
  in PySpark 4.1.0 with JARs built from this tree.
- CI: a `python` job builds the JARs with sbt and runs the Python tests (not yet run on GitHub).
- `docs/guide/python.md`; OI-55 (a wheel bundling the JARs, with the release workflow).

## Round 29 (2026-10-07): the correlation warning and ADR-0009

The maintainer approved D-32 with X-021 option (a).

- Correlation warning: `Moments.centred`, `merge` and `correlations` (numerics); the summary pass
  adds each block's centred co-moments, merged in block order on the driver; a warning names the
  feature pairs above `LogisticOptions.correlationThreshold` (0.9) on the fitted rows. `LogisticFitIO`
  format version 2 saves the threshold; version 1 loads with 0.9.
- ADR-0009 (D-33, proposed): the py4j wrappers' facade, Python package, supported sessions,
  packaging and CI. Spike: PySpark 4.1.0 reached `LogisticFE` through py4j; β within 5.6e-17 of
  pprof_py on lfe-base; JVM errors arrive as `pyspark.errors.IllegalArgumentException`.
- Sandbox: numerics 71 (JDK 17 and 21); `LogisticBehaviourSuite` 7 and `LogisticFitIOSuite` 3 under
  Classic Spark and Spark Connect; `LogisticFESuite` and `LogisticKernelParitySuite` under Classic.

## Round 28 (2026-10-07): logistic persistence and the slice 2a review

The maintainer asked for one-line commit messages.

- `logistic.LogisticFitIO`: save and load a `LogisticFit` bit for bit (format version 1): one JSON
  metadata record with doubles as 64-bit patterns, the providers in Parquet; never overwrites;
  other kinds and versions fail with a message naming both. `LogisticFitIOSuite` (3) passes under
  Classic Spark and Spark Connect (JDK 17).
- `docs/gates/phase-2a.md`: slice 2a meets every requirement in the sandbox except CI (rounds 27
  and 28), the correlation warning and the scale test. D-32 proposes closing it at parity-verified
  once CI is green and X-021 (the warning's scope: fitted rows, class C, recommended) is decided.

## Round 27 (2026-10-07): the logistic fixed-effect estimator (slice 2a)

The maintainer approved the py4j schedule (ADR-0009 after this estimator, then the Cox wrappers,
then each logistic slice) and asked for a commit message with every patch.

- numerics: `kernels.LogisticFE` (per block: the centred Schur system, Δγ with ℓ at several step
  lengths, the uncentred terms for function-level parity, variances), `Serbin` (pprof_py's step
  control, bound, stopping rule and both loop forms) and `InMemorySerbinPasses`;
  `NeumaierSum.reset`.
- engine: `logistic.LogisticFE.fit` and `providerTable`, `LogisticSpec`, `LogisticOptions`,
  `LogisticFit`, validation with counts (new `InputProblem`s), ProviderLocal blocks with γ shipped
  per block through a broadcast join, partials reduced in block order, γ on the driver under
  `maxProvidersOnDriver`.
- Tests, sandbox: numerics 70 (new `LogisticFESuite`: derivatives, the Schur and Newton identities,
  origin invariance, median and bound, loop forms, degenerate and aliased providers);
  `LogisticKernelParitySuite` 15 (function level, iterates of steps 1 to 5, in-memory fits);
  `LogisticFESuite` 5 (every case against pprof_py's default and tight fits, `glm` and R SerBIN;
  steps exact); `LogisticBehaviourSuite` 6 (bitwise row-order and partitioning invariance, block
  sizes within T-part, binomial against expanded Bernoulli rows, validation, aliasing, degenerate
  and screened providers, the provider table). JDK 17, Classic Spark and Spark Connect.
- Two comparisons are restricted by the reference's accuracy (spec §14): pprof_py's subtracted S on
  lfe-shifted, and its Wald p-values below 1e-6.

## Round 26 (2026-10-07): Phase 2a fixtures and calibration; py4j wrappers chosen

The maintainer approved D-30 (the plan, the 2a specification and the decisions on X-004 and X-016
to X-020) and chose py4j wrappers for Python access (D-31, superseding D-03; round 25 had recorded
his "Continue" as no change).

- `reference/fixtures/logistic_fixtures.py` and `logistic_r.R`: five cases in `fixtures/logistic`
  (lfe-base, lfe-degenerate, lfe-shifted, lfe-binomial, lfe-many): pprof_py's default and tight
  fits (estimates, the three variances, Wald table, ℓ, AIC, BIC, steps, flags), iterates of steps
  1 to 5, function-level values at two points, negative controls; `glm` (MLE, variances, ℓ) and R
  pprof's SerBIN at tol 1e-8 and 1e-13. R pprof 1.0.3 is pinned in REFERENCE.lock (commit and
  file checksums; sources fetched by the generator); `generate.py --family` regenerates one family.
- Calibration (`docs/parity/logistic-calibration.md`): every comparison within its class, worst
  0.0253 of T-var (provider variances against `glm`); every negative control at least 1.6e3 times
  outside. X-018 shown: 0.119 of T-coef on lfe-degenerate, informational.
- testkit: `Fixtures.cases(family)`; FixturesSuite checks the logistic inputs and calibration.
- `fixtures.yml`: installs the Rcpp toolchain; `compare_outputs.py` covers both families.
- Sandbox: regeneration is byte-identical, also the full run with copied inputs (as
  `fixtures.yml`, 36 s); testkit 13 tests pass on JDK 17 and 21 (Classic) and JDK 17 (Spark
  Connect); engine tests compile. Cox fixtures unchanged; only the manifest gains entries.

## Round 25 (2026-10-07): Phase 2 plan and the first-slice specification

- New session. The sandbox was rebuilt from `sandbox-tools.zip` on a one-CPU, 3 GB machine
  (OpenJDK 17.0.20.1 and 21.0.10): `compile-only.sh` passes (123 s); numerics 60 and testkit 11
  pass on JDK 17 and 21 (Classic) and testkit under Spark Connect; five engine suites (29 tests)
  pass under Classic and Spark Connect. The zip lacks the optional `probe/Probe.scala`, so that
  informational step reports a missing file.
- D-03 revisited as planned after Phase 1d: the maintainer replied "Continue"; recorded as no
  change (no Python access in v1).
- Read pprof_py v0.7.0's logistic models (fixed effects, provider tests, standardization, the
  three-stage pipeline) and R pprof 1.0.3 (MIT). `docs/spec/logistic/plan.md` proposes slices 2a
  to 2f with references, fixtures, tolerance classes and the distributed design;
  `docs/spec/logistic/fixed-effect-estimation.md` specifies slice 2a (D-30, awaiting approval).
- Probes (sandbox, not fixtures): pprof_py's logistic suites pass at the pin (175 passed);
  pprof_py at tol 1e-13 agrees with `glm` within 1.4e-13 for estimates and variances, with equal
  ℓ; R pprof's SerBIN differs by 2.2e-10 (X-017); feature shifts change β̂ by 5.6e-15 (X-004
  resolved); 30 row orders vary β̂ by 2.2e-16; degenerate providers end at med(γ) ∓ 10 (X-018);
  edge cases in the specification's §9 (X-019); binomial rows equal expanded Bernoulli rows (X-020).
- PROJECT_CONTEXT §7.4's account of the three-stage model does not match the reference (OI-48).
  New open items OI-48 to OI-52. Documents only; no code changed.

## Round 23 (2026-10-07): Phase 1d gate review and PROJECT_CONTEXT v2.3

- `docs/gates/phase-1d.md`: all requirements met except the design-envelope run, which the
  maintainer does on his Databricks once the whole package is done (D-28). Measured worst ratios:
  indirect measures 1.2e-7 and direct 1.6e-6 of T-base; provider-test z 2.1e-6 of T-test, limits
  4.5e-7 of T-base; flags exact. D-29 proposes closing Phase 1d once CI for round 22 is green.
- CI results for rounds 20 to 22 were not reported; STATUS and the parity matrix now say so instead
  of "green".
- PROJECT_CONTEXT v2.3 (OI-47 closed): D-14's clarification, D-28 (scale test on the maintainer's
  Databricks at package completion), the implemented job runner (§6.12), T9 and §10.4 updated, D-20
  to D-29 in §16, and an Appendix A entry. Replace the claude.ai project copy with this file.
- README status updated for the Cox package as it stands.

## Round 22 (2026-10-07): the job runner (1d-3)

- `app` module (already declared in build.sbt, now with sources): `RunSpec.parse` reads a version-1
  JSON run specification with Jackson (from Spark's classpath), defaulting omitted fit options to
  the library's and reporting every problem at once; `CoxJob.main` (`--spec <path>` read through
  Spark, or `--spec-json <text>`) and `CoxJob.run` fit, then write the fit with its baseline
  (`CoxFitIO`), residuals, standardized measures and provider tests as Parquet, and a one-line JSON
  run record (specification, software, fingerprint, convergence, warnings, outputs, timings).
  Outputs are never overwritten.
- `CoxJobSuite` (3): on lt-weights-offset with Efron ties, every output equals the library's bit
  for bit, the run record is right and a second run fails rather than overwriting; an invalid
  specification lists ten problems; argument handling.
- CI: the Spark Connect job now runs `app/test` too.
- `docs/guide/cox-job.md`: usage with `spark-submit` and as a Databricks JAR task, the run
  specification and the outputs.
- Sandbox verification: the app module compiles at Scala 2.13.17 and, for linkage, 2.13.16; its suite
  passes under Classic and Spark Connect (JDK 17). The end-to-end test takes about 70 s here, within
  the two-minute limit for Spark suites. The engine and other modules are unchanged this round.

## Round 21 (2026-10-07): provider tests (1d-2)

The maintainer prefers to run the scale test on his Databricks once the whole package is done, not
per phase (D-28 updated): phase gates close at parity-verified and scale verification happens once.

- Fixtures: pprof_py's `CoxPH.test` for every case and tie method, mid-p and exact at level 0.95:
  estimate, z_raw, p_value, flag, limits (p-values down to 1.4e-25; flags +1, −1 and 0).
- `numerics`: `Brent.root` (zeroin); `Gamma.logGamma` (Lanczos g = 7) and `Gamma.regularized`
  (series and continued fraction, smaller tail direct); `Poisson.cdf`, `atLeast`, `pmf`,
  `chiSquareQuantile`; `PoissonTests.midpZ`, `exactP`, `exactLimits` (χ² below E = 100, Byar
  above), `midpLimits` (pprof_py's bracketing and tolerances) and `test`. `PoissonSuite` checks them
  against mpmath, scipy and pprof_py's own functions.
- `engine.cox.CoxProviderTests.test(df, fit, provider, method, level, providers)`: indirect
  measures, then a Scala UDF per provider; pprof_py's `PROVIDER_TEST_COLUMNS` plus observed,
  expected and person-time; columns pprof_py leaves empty for Poisson tests are NaN or null.
- `CoxProviderTestsSuite` (13): both methods for every case and tie method at pprof_py's estimates;
  the column list; level validation.
- Sandbox verification: JDK 17 Classic numerics 60, testkit 11, engine 215 (all suites); Spark
  Connect: CoxProviderTestsSuite (13), so the Scala UDF works there.

## Round 20 (2026-10-06): Phase 1d fixtures and standardized measures

The maintainer approved the Phase 1d specification (D-27) and settled the scale-test site: he runs
it himself on his Databricks workspace (D-28). D-14 is clarified: AI assistants never access his
Databricks environment; pprof_spark itself may run there (OI-47 tracks folding this into
PROJECT_CONTEXT).

- Fixtures: pprof_py's indirect and direct measures for every case and tie method, with the
  stratum as provider for stratified (two-stage) fits and id mod 10 for pooled fits. Σ Eⱼ = O holds
  to 2.3e-13. Regeneration byte-identical; calibration passes.
- `numerics.kernels.CoxMeasures`: per-time totals (Σ w by exit and by entry, events), the national
  baseline RS(t) = Σ_{exit ≥ t} w − Σ_{entry ≥ t} w and Λ₀, and per provider Oⱼ, Eⱼ, person-time and
  E⁽ʲ⁾ = Σ RS(t)/RSⱼ(t); w = exp(η − max η), no case weights, as pprof_py.
- `engine.cox.CoxMeasures.standardized(df, fit, provider, kinds, providers)`: a provider-local
  working set (the fit's own when the provider is its strata, after the fingerprint check; otherwise
  the fit's layout checks the fingerprint first, OI-46), time totals reduced by time in block order,
  the K-scale national baseline on the driver (guarded by `maxGroupsOnDriver`), provider tables
  distributed; providers without expected events are logged.
- `CoxMeasuresSuite` (15): every case and tie method against pprof_py at its estimates; Σ Eⱼ = O;
  the provider filter; the fingerprint checks.
- Sandbox verification: JDK 17 Classic numerics 54, testkit 11, engine 202 (all suites); Spark
  Connect: CoxMeasuresSuite (15). Not rerun on Spark Connect or JDK 21: the other suites.

## Round 19 (2026-10-06): Phase 1c closed; Phase 1d specification

- Round 18's CI passed and the maintainer closed Phase 1c (D-26).
- `docs/spec/cox/provider-workflows.md` (D-27, awaiting approval), read from pprof_py v0.7.0's
  `calculate_standardized_measures`, `cox_standardized_expectations`, `test`,
  `poisson_exact_test` and `poisson_midp_zscore`: indirect (Oⱼ/Eⱼ, national Breslow baseline with η
  as offset) and direct (E⁽ʲ⁾/O) ratios; Breslow baselines whatever the ties and no case weights,
  as pprof_py; exact Poisson tests (p clipped at 0.999; χ² limits below E = 100, Byar above) and
  mid-p tests (p floor 1e-6, limits by root finding) with the theoretical null; flags and
  `PROVIDER_TEST_COLUMNS`; a JSON-driven `spark-submit` job runner; a distributed plan (national
  baseline from time-keyed partials, K-scale on the driver; provider sums by keyed reduction;
  provider-local blocks for E⁽ʲ⁾); scale validation with synthetic data up to n = 10⁹.
- D-28 asks where the scale test runs: a university HPC cluster with Spark standalone, a managed
  cloud service, or one large machine.

## Round 18 (2026-10-06): robust variance and the Phase 1c gate review

- `CoxOptions.robust` and `CoxSpec.cluster` (integral or string, no nulls; it implies robust).
  `CoxPH.fit` computes B = Σ_c s_c s_cᵀ at β̂ from the residual kernel: per row from block partials
  in block order; clustered through one shuffle by cluster (sums in block and position order)
  and 256 MurmurHash3 buckets reduced in bucket order. V_rob = V B V, exactly symmetric; standard
  errors, z, p and intervals use it; `CoxFit.naiveCovariance` keeps V, and `robust` and
  `clusters` record the choice. Per-row robust variance on data with entry times records a
  warning. dfbeta residuals use the model-based covariance.
- Blocks carry the cluster key (canonical order and fingerprint include it).
- `CoxFitIO` format version 3: cluster column, robust flags, cluster count, model-based
  covariance; versions 1 and 2 load as model-based.
- `CoxRobustSuite` (17): per-row and clustered robust variance against R and pprof_py (X-015 cases
  against pprof_py's dfbeta sandwich) for six fixtures and both tie methods; clusters of one row;
  renamed clusters; R0 bitwise; the warning; validation; persistence.
- `docs/gates/phase-1c.md`: everything met except the scale test; D-26 proposes closing Phase 1c on
  the terms of D-22 and D-24 once CI passes.
- Sandbox verification: JDK 17 Classic numerics 54, testkit 11, engine 187 (all suites); Spark
  Connect: CoxRobustSuite and CoxFitIOSuite (21), CoxPHSuite (89). Not rerun on Spark Connect:
  CoxBaselineSuite and CoxResidualsSuite, which this round touched only through shared block code.

## Round 17 (2026-10-06): Phase 1c fixtures and residuals

Round 16.1's CI passed; the maintainer closed Phase 1b (D-24) and approved the Phase 1c
specification with X-015 (D-25).

- Fixtures: for six cases and both tie methods, pprof_py's martingale, score and dfbeta residuals,
  its naive, per-row robust and clustered robust covariances (clusters id mod 40), and sandwiches
  of its dfbeta residuals; R's residuals and robust variances (`cluster = id` and `id %% 40`).
  Fixtures grow from 0.9 MB to 3.0 MB; regeneration is byte-identical; calibration passes.
- Calibration findings: residuals of pprof_py and R differ by up to 2.1e-9 for Breslow, past
  T-res (atol 1e-9), because their tight estimates differ; at fixed estimates the computations
  agree, so residual parity is tested at each reference's own estimates and covariance. Robust
  variances: X-015 on both left-truncated Breslow cases (8% and 11%); the dfbeta sandwiches match
  R everywhere (2.3e-9 or better).
- `numerics`: `CoxResiduals.stratum`: one descending sweep for per-time h, g, the Efron dying share
  c₀ = Σₖ (k/d)·m/Aₖ and c₁, and the mean of the k-th means; ascending running totals; per-row
  differences over (entry, exit]. Zero-weight rows get the residuals of an at-risk row that never
  dies (X-013).
- `engine`: `CoxPH.residuals(df, fit)`: the row identifier, `martingale`, `score_<feature>`,
  `dfbeta_<feature>` (wᵢ·Uᵢ·V); needs `CoxSpec.rowId`; checks the fingerprint; distributed.
- Tests (`CoxResidualsSuite`, 15): martingale, score and dfbeta against pprof_py and R at their
  estimates for all six cases and both tie methods, including Efron with left truncation;
  weighted martingale residuals sum to zero per stratum and weighted score residuals to the
  score; API checks.
- Sandbox verification: numerics 54 and testkit 11 (JDK 17); engine non-Cox suites, CoxFitIOSuite
  and CoxResidualsSuite on JDK 17 Classic (53) and CoxResidualsSuite on Spark Connect (15; slowest
  test 36 s, within Spark suites' two minutes). CoxPHSuite and CoxBaselineSuite were not rerun:
  their code is unchanged and the fixture values they read are unchanged.

## Round 16.1 (2026-10-06): fix round 15's CI failure

- Round 15's Spark Connect job (run 37533252860) failed one test: `java.util.concurrent.
  TimeoutException: test timed out after 30 seconds`, from munit's default per-test limit, in a
  CoxBaselineSuite test that looped over twelve fits. The sandbox missed it because its munit
  stand-in did not enforce timeouts; it now does, as munit does (OI-44).
- Fix: the long Cox tests register one test per fixture case and tie method (CoxPHSuite 23 to 89
  tests, CoxBaselineSuite 6 to 28), and `SparkSuite` allows two minutes per test for whole-fit
  Spark tests. The slowest test in the sandbox's Spark Connect run took 33 s, the first of the
  suite including session start-up; the rest took at most 9 s.
- Engine tests now number 155 per job (Spark Connect included); numerics 54, testkit 11.
- Records corrected: rounds 11 to 14 are green; Phase 1a's closure (D-22) depended on rounds 11
  and 12 and stands; Phase 1b's CI evidence waits on this round.

## Round 16 (2026-10-06): Phase 1a closed, Phase 1b gate review, Phase 1c specification

- The maintainer confirmed CI green for rounds 11 to 15, which closes Phase 1a (D-22).
- `docs/gates/phase-1b.md`: everything met except the scale test; worst T-base ratios 3.2e-6 for
  the baseline and predictions against pprof_py (at its estimates) and 3.8e-8 against R's
  `basehaz`. D-24 proposes closing Phase 1b on Phase 1a's terms.
- `docs/spec/cox/residuals-robust.md` (D-25, awaiting approval): martingale, score and dfbeta
  residuals as R's agmart3 and agscore3 and pprof_py; robust variance V(Σ s_c s_cᵀ)V per row or
  clustered; residual tables keyed by the row identifier; a deterministic clustered reduction over
  256 hash buckets; fixtures and tests.
- Probe of pprof_py v0.7.0 against R (lt-weights-offset, 40 clusters): martingale, score and dfbeta
  residuals agree to 2e-11 (Breslow) and 8e-15 (Efron); robust variances agree to 3e-14 for Efron
  and to 3e-10 for right-censored Breslow, but pprof_py's Breslow robust variance on (start, stop]
  data is 11% off R's, while the sandwich of its own dfbeta residuals matches R to 7e-12 (X-015).
  R refuses per-row robust variance for (start, stop] data without `cluster` or `id`.

## Round 15 (2026-10-06): baseline hazard, prediction, and format version 2

- `numerics`: `CoxStratum.baseline` returns each stratum's event times and increments at β with
  uncentered covariates (x = 0, offset 0): d_w/S₀, or m·Σ 1/Aₖ for Efron with ties, with the same
  risk sets and entry-time removals as the likelihood.
- `CoxPH.baseline(df, fit)`: checks the data fingerprint (API-3), builds the table on the executors
  (stratum, time, hazard_increment, cumulative_hazard, survival) with a Neumaier running total,
  persists it and never collects it (DIST-1).
- `CoxPrediction`: linear predictor, relative hazard exp(min(η, 700)), and the cumulative hazard and
  survival at each row's own time through a union-and-window as-of join, right-continuous; Spark's
  EXP is StrictMath-based. Missing or non-finite inputs and strata without a baseline fail with
  counts (`InputProblem.UnknownStrata`).
- `CoxFitIO` format version 2: `hasBaseline` and the baseline table as Parquet; versions 1 and 2
  load. `loadBaseline` returns the table when one was saved.
- Tests (`CoxBaselineSuite`): baselines and predictions against pprof_py at pprof_py's own
  estimates (so X-010 does not enter) and against R's `basehaz` end to end, for six fixtures and
  both tie methods; steps between grid points; R0; the fingerprint check; validation; persistence.
- Sandbox verification, run in parts to fit the sandbox time limit: JDK 17 Classic, JDK 21 Classic
  and JDK 17 Spark Connect each pass numerics 54, testkit 11 and engine 67.

## Round 14 (2026-10-06): Phase 1b fixtures and fitting with entry times

The maintainer approved the Phase 1b specification with X-014 (D-23).

- Fixtures: two left-truncated cases (lt-stratified; lt-weights-offset with weights and offsets),
  entries in [0, exit) for about half the rows. For all six cases the generator now records the
  tight fit's raw baseline (stratum, time, cumulative hazard, survival), the public baseline,
  the weighted mean offset, linear predictors and relative hazards for three covariate profiles,
  and cumulative hazards and survival on two strata's grids; R records `basehaz(fit, centered =
  FALSE)`. pprof_py's public baseline agrees with R's at every event time within 0.046 of T-base,
  and equals the raw baseline times exp(weighted mean offset) exactly (X-014). Regeneration is
  byte-identical and calibration passes for all six cases.
- `numerics`: `CoxStratum` removes rows whose entry time is at or after the current event time,
  using a per-stratum entry order; with every entry below every event time the sums are exactly
  those of right-censored data. Tested against brute-force risk sets and finite differences.
- `engine.cox`: `CoxSpec.entry`; validation (finite entries below the exit; exits may then be zero
  or negative); entries in the blocks, canonical order, fingerprint and `CoxFitIO`.
- Tests: the Cox suite now covers six fixtures and both tie methods, plus an entry column of zeros
  (bitwise equal to right-censored fits), interval splitting, and a shift of every time to below
  zero (bitwise equal).
- Sandbox verification: JDK 17 Classic (numerics 54, testkit 11, engine 61), JDK 21 Classic (the
  same counts) and JDK 17 Spark Connect (engine 61) pass.

## Round 13 (2026-10-06): Phase 1a signed off; Phase 1b specification

- D-22 accepted: asked to sign off the Phase 1a gate, the maintainer replied "Continue". Phase 1a
  closes when CI confirms rounds 11 and 12 (not readable from the sandbox).
- `docs/spec/cox/counting-process-baseline.md` (D-23, awaiting approval): (start, stop] data and
  left truncation with the risk set a < t ≤ b; per-stratum baseline increments (Breslow d_w/S₀;
  Efron Σ m/Aₖ), cumulative hazard and survival exp(−Λ₀) at x = 0 and offset 0 (X-014);
  prediction of the linear predictor, relative hazard (exp clipped at 700, as pprof_py), cumulative
  hazard and survival as DataFrame columns, the baseline as a distributed table, an as-of join for
  times; fixtures, metamorphic tests and the distributed plan.
- Probes of pprof_py v0.7.0: baseline tables list each stratum's event times with cumulative
  hazard and survival; the public baseline is the raw one times exp(weighted mean offset); negative
  entry times are accepted; a small dataset with one zero-weight tied event raised "Empty risk
  set" (OI-42).

## Round 12 (2026-10-06): persistence, logging, and the Phase 1a gate review

- `CoxFitIO` saves a `CoxFit` as one JSON metadata record with doubles as 64-bit patterns and loads
  it bit for bit (PERS-1), through Spark's public API (PERS-3), never overwriting; another kind or
  format version fails with a message naming both versions (PERS-2). `Ties.fromName` added.
- `CoxFit` now carries the information matrix I(β̂) (a Phase 1a output, checked against the
  inverse of the fixtures' covariance under T-var) and its feature status, `experimental` (NN-12).
- `CoxPH` logs each fit warning through slf4j (OI-36): the iteration-cap tests show
  `WARN CoxPH$: the Cox fit did not converge: ...` in the test log.
- `docs/gates/phase-1a.md`: every requirement is met except the scale test (no cluster, D-14; no
  targets yet, D-04). D-22 proposes closing Phase 1a at parity-verified once CI confirms rounds 11
  and 12, keeping the features Experimental and moving scale verification to the Phase 1d gate.
- Sandbox verification: all suites pass on JDK 17 and 21 (Classic) and JDK 17 (Spark Connect):
  numerics 51, testkit 11, engine 57 each. A test that edits a saved file must also delete
  Hadoop's `.crc` checksum beside it.
- Round 11's CI result could not be read (the GitHub API was unavailable from the sandbox).

## Round 11 (2026-10-06): Efron ties, case weights and offsets

Round 10 passed CI (run 37502839703). The maintainer approved this round in advance (D-21) and,
asked to confirm X-013, replied "Continue", so the corrected behavior stands.

- Spec addendum `docs/spec/cox/efron-weights-offsets.md`: pprof_py's Efron formula (mean weight,
  k = 1 to d, the d = 1 shortcut), which R's coxfit6 shares; weights finite and non-negative;
  offsets finite; model-based variance; X-013, a zero weight equals an absent row under both
  methods (pprof_py still counts a zero-weight tied event under Efron; R rejects zero weights).
- `numerics`: `CoxStratum` replaces `CoxBreslow`, with weights, offsets and Efron. Unweighted
  Breslow fits are bitwise identical to round 10's.
- `engine.cox`: `CoxSpec.weight` and `CoxSpec.offset`, `Ties.Efron`, validation of both columns,
  weights and offsets in the blocks, canonical order and fingerprint.
- Tests: `CoxStratumSuite` (7) and `CoxPHSuite` (19), both tie methods on all four fixtures, plus
  metamorphic tests for weights and offsets and the X-013 equivalence.
- Spark Connect caught a defect: with no weight column, two validation counts shared an expression
  and Spark Connect rejected the duplicate column names (OI-39). Every count now has an alias.
- Sandbox verification: JDK 17 and 21 under Classic Spark and JDK 17 under Spark Connect pass
  (numerics 51, testkit 11, engine 53 each); the eight fixture fits are bitwise identical across
  the three. Worst ratios: T-coef 0.995 (Breslow) and 0.596 (Efron), both tiny-ties against
  pprof_py (X-010); T-fn 0.020; T-iter 2.3e-4; T-var 1.5e-3; T-test 1.6e-7.

## Round 10 (2026-10-06): the first Cox slice

The maintainer approved the Cox first-slice specification with its three discrepancy decisions
(D-20). This round implements it.

- `numerics`: `Normal` (upper tail by series and Laplace's continued fraction, quantile by Newton
  steps; within 2e-13 and 1e-14 of 160-digit mpmath references), `Cholesky` with R's aliasing
  rule (tolerance 2^-39), `Newton` with the approved step control (convergence tested on the full
  step before halving), and the `CoxBreslow` kernel (Neumaier running sums in canonical order).
  `NeumaierVector` gained `addAt` and `valueAt`; `add` keeps its arithmetic.
- `engine.cox`: `CoxSpec`, `CoxValidation` (one job; counts, never values; fails on no events),
  canonical `CoxBlock`s on StratumLocal layouts, `CoxKernel`, and `CoxPH.fit`, returning `CoxFit`
  with Wald inference, warnings, the iteration log and reproducibility metadata.
- Fixtures: the generator now records pprof_py's Newton iterates and z, p and interval outputs
  (OI-35 closed); regeneration is byte-identical and calibration still passes. R outputs are
  unchanged.
- Tests: 19 new `numerics` tests and 16 in `CoxPHSuite`: function-level, lockstep and end-to-end
  parity against pprof_py and R; inference; negative controls; R0 and R1; metamorphic relations;
  every edge case of the specification. Worst ratios: T-coef 0.995 (tiny-ties against pprof_py:
  the X-010 half step) and 1.2e-7 against R; T-fn 0.011; T-iter 2.1e-4; T-var 2.9e-4; T-test
  1.3e-7; T-part 1.6e-7. Scaling x1 by 4 and shifting x2 by 3 left the estimates bitwise unchanged.
- Spec amendment (implementation note, no statistical change): the normal quantile uses Newton
  steps instead of AS 241.
- New open items: OI-36 (log fit warnings), OI-37 (persist `CoxFit`), OI-38 (kernel cost).
- Sandbox verification: every suite passes on JDK 17 and 21 under Classic Spark and on JDK 17
  under Spark Connect (numerics 48, testkit 11, engine 50 tests each). The three fixture fits are
  bitwise identical across those three configurations (R2). One Spark Connect log line
  (`INVALID_CURSOR.DISCONNECTED`) appears during an existing BlockMoments test that passes; it
  is the server's timing-dependent notice of a detached result stream, not a failure.

## Round 9 (2026-10-06): Cox first-slice specification (Phase 1a starts)

Rounds 7 and 8 passed CI (runs 37484837090 and 37487451760), so Phase 0 is closed.

`docs/spec/cox/first-slice.md` specifies the first Cox slice (D-11): stratified, right-censored,
Breslow, model-based variance, with its data contract, conventions, algorithm, inference, outputs,
edge cases, reference mapping to pprof_py v0.7.0 and R, distributed plan and validation plan. It
awaits the maintainer's approval (D-20, NN-2); no Cox code is written before that.

Evidence gathered for it (assistant sandbox, pprof_py v0.7.0): the reference's behavior on ten edge
cases (it raises on invalid times, events and covariates; returns β̂ = 0 when there are no events;
returns pseudo-inverse estimates for collinear covariates) and a row-order experiment: under
pprof_py's step rule, 30 row orders of tiny-ties give 9 distinct coefficient vectors up to 1.05e-8
apart; testing convergence first, as R does, gives a spread of 2.3e-15. Hence the proposed change
to X-010. X-002 is resolved at v0.7.0 (CoxPH warns on non-convergence).

## Round 8 (2026-10-06): PROJECT_CONTEXT v2.2

PROJECT_CONTEXT.md v2.2 folds in decisions D-01 to D-19 and the corrections found in Phase 0, and
drops the v2.1 amendments preface. Main changes: the platform is a standalone Apache Spark 4.1
package (§5, NN-13, D-14); Phase 0's exit and ROAD-1 follow D-11; PLAT-4 and §5.4 describe the
compilation-classpath hazard, the linkage compile and the source check; §3 records the pin, the
verification at v0.7.0 and X-009 and X-010; §6 records the 4 MB block default, negative-zero
normalization, TimeRange's consequences, the reduction-volume question and bit-exact persistence;
§8.4 the calibrated tolerance rule; §9 the T8 cadence and the fixture format; §11 the actual
build, workflows and environments; §12 the licenses; §16 the outcomes; Appendix A the changes.
The claude.ai project copy of PROJECT_CONTEXT.md should be replaced with this file.
No code changed.

## Round 7 (2026-10-06): remaining spikes and the Phase 0 gate review

### CI result of round 6
Run 37477285324 on `main` (0be6e54): every job passed; tests counted engine 34, numerics 29 and
testkit 11, so `FixturesSuite` and the calibration checks pass in CI.

### What this round adds
- S-05 (ADR-0006, D-18): `bench` module with `DeterminismCost` and the manual `bench.yml`.
  Deterministic mode stays the default; multi-sum kernels use a fused pairwise cascade (OI-34).
- S-06 (ADR-0007, D-19): `.devcontainer/` for Codespaces; the maintainer's trial is pending.
- ADR-0008: S-01, S-02's Databricks legs, S-03, S-04 and S-07 deferred, with reasons.
- `docs/gates/phase-0.md`: the gate review. Phase 0 closes when this round's CI passes.

### Evidence (assistant sandbox)
`DeterminismCost` compiled with scalac 2.13.16 and the build's flags and ran twice on OpenJDK
17.0.20 and 21.0.12; the fused cascade reproduced the per-statistic pairwise bits (checked by the
program before timing). The dev container is configuration only (JSON parses; `bash -n` passes).
No test or main code of the other modules changed.

### Next
Round 8 opens Phase 1a: PROJECT_CONTEXT v2.2 (OI-27), then the Cox specification (approval needed,
NN-2).

## Round 6 (2026-10-06): Cox reference fixtures and tolerance calibration

### CI result of round 5
Run 37458038911 on `main` (7f31717): every job passed; tests counted engine 34, numerics 29 and
testkit 6. The first Phase 0 exit criterion (D-11) is met.

### What this round adds (ADR-0005, D-17)
- `reference/fixtures/`: `generate.py` (inputs once, outputs from pprof_py and R),
  `cox_survival.R`, `calibrate.py`, `compare_outputs.py`, `requirements.txt`.
- `fixtures/`: four Cox cases (tiny-ties, rc-unstratified, rc-stratified,
  rc-stratified-weights-offset) with Breslow and Efron outputs, function-level values, negative
  controls, and a checksummed manifest; `docs/parity/cox-calibration.md`.
- testkit: `Fixtures` (reader), the element-wise tolerance rule (`Tolerance.worstRatio`), and
  `FixturesSuite`, which checks checksums, the pin, exact inputs and the calibration in CI.
- `.github/workflows/fixtures.yml`, run by hand, recomputes outputs and compares them under T-part.
- Decisions D-01 to D-04, D-06, D-08 and D-09 approved with the recommendations; D-17; X-007
  resolved; X-008, X-009 and X-010 registered.

### Evidence (assistant sandbox)
Fixture generation is deterministic (byte-identical reruns). Calibration passes every check
(ADR-0005). pprof_py's survival suite passes at v0.7.0, and R regenerates its R results byte for
byte. All modules compile with scalac 2.13.16 and the build's flags; 74 tests (engine 34, numerics
29, testkit 11) pass on OpenJDK 17.0.20 and 21.0.12 under Classic Spark and Spark Connect.
Not verified: `fixtures.yml` on GitHub's runners.

### Next
Round 7: S-05 (cost of deterministic mode), S-06 (Codespaces), ADRs recording S-04 and the spikes
deferred by D-14, then the Phase 0 gate review. Phase 1a starts with the Cox specification.

## Round 5 (2026-10-05): platform skeleton (Phase 0 exit candidate, D-11)

### CI result of rounds 3 and 4
Run 37361715287 on `main` (08b378f): every job passed, the linkage compile included (OI-28
closed); tests on JDK 17 and 21 counted engine 9, numerics 25, testkit 6; T8 counted engine 9.

### What this round adds (ADR-0004, D-16)
- `engine.data`: `InputSpec` and `Validation` (data contract; counts, never values).
- `engine.layout`: `GroupKey`, `LayoutPlan` (key order, dedicated blocks for oversized groups,
  largest-first packing) and `GroupSizes.collectGroupSizes` (guarded).
- `engine.backend`: `BlockOptions` and driver guards, `BlockBuilder` (canonical order, negative
  zeros normalized), `WorkingSet` (broadcast-joined plan, `groupByKey` blocks, explicit
  persistence) and `OrderedReduction`.
- `numerics.kernels`: `Moments` (pairwise column sums and packed cross products) and
  `Fingerprint`.
- `engine.skeleton`: `BlockMoments.fit`, the statistics-free end-to-end computation, and
  `BlockMomentsIO` (bit-exact save and load).
- `SoftwareInfo.fromFields` for persisted metadata.

### Evidence (assistant sandbox; not CI)
All modules compiled with scalac 2.13.16 and the build's flags. 69 tests (engine 34, numerics 29,
testkit 6) pass on OpenJDK 17.0.20 and 21.0.12, under Classic Spark and under in-process Spark
Connect. The skeleton suite covers bitwise invariance (R0), agreement with a Spark-free
evaluation, layout invariance within T-part (R1), exact integer sums, guards, persistence
(PERS-1) and the result schema. scalafmt and the source checks pass.

### Next
Round 6, the fixture pipeline: reference generators for pprof_py v0.7.0 and R, manifests, the
R-comparison triage (OI-12) and tolerance calibration (D-09). Then S-05, S-06 and the Phase 0
gate review.

## Round 4 (2026-10-05): deterministic summation in `numerics`

Apply after round 3.

### What this round adds
- `pprof.spark.numerics.Summation.pairwise`, `NeumaierSum`, `Summation.neumaier` and
  `NeumaierVector`: the summation algorithms that fix the bits of every reduction (§6.4, §6.8),
  specified in ADR-0003 (D-15, delegated).
- `SummationSuite` pins results computed by an independent Python implementation,
  `reference/numerics/summation_reference.py` (standard library only), checks error bounds
  against the exactly rounded sum, and includes a negative control.
- `scripts/check-engine-api.sh` now also rejects `math.*` and `Math.*` transcendental functions in
  `numerics` and `engine` main code (§8.1); its self-test covers 16 violations.

### Evidence (assistant sandbox; not CI)
scalac 2.13.16 with the build's flags compiled `numerics` against scala-library 2.13.16 only, and
every other module as before. Tests: 40 of 40 on OpenJDK 17.0.20 and 21.0.12 (numerics 25,
testkit 6, engine 9), and the engine suites again under Spark Connect. The Python reference and
the Scala code agree bit for bit; scalafmt and the source check pass.

## Round 3 (2026-10-05): maintainer decisions and the round-2 CI fix

### Decisions recorded
D-05 (pprof_py v0.7.0, commit 9320766, pinned in reference/REFERENCE.lock), D-10 (`pprof.spark`),
D-11 (Phase 0 exits on the platform skeleton in CI), D-13 (in-process Connect for T8; ADR-0002
accepted) and D-14 (no Databricks deployment work). PROJECT_CONTEXT.md is v2.1, with a preface
listing the amendments in force; README, CLAUDE.md and docs/compatibility.md describe a
standalone Spark package.

### Round-2 CI result
Run 37351537662 on `main` (c89fcee): both test jobs passed (33 tests each: engine 9, numerics 18,
testkit 6) and the T8 job passed (9 engine tests through Spark Connect). The linkage compile
failed: spark-connect-client-jvm depends on scala-compiler 2.13.17, and sbt keeps scala-library,
scala-reflect and scala-compiler at one version, so forcing only the first two to 2.13.16 is
rejected (OI-28). Round 3 forces all three. The T8 job is now required.

### Evidence
The CI facts above come from the run's public annotations. The fix itself is not verified (sbt
cannot run in the sandbox); the POM of spark-connect-client-jvm 4.1.0 shows the scala-compiler
dependency.

## Round 2 (2026-10-05): Spark Connect locally (spike S-02, local part)

### CI result of round 1.1
Run 37325078166 on `main` (0c0bdd8): every job passed, including the tests on JDK 17 and 21,
which confirms the Classic test-classpath fix (OI-21).

### What this round adds
- Selectable test sessions: `-Dpprof.test.sparkApi=connect` runs Spark suites through the Scala
  Spark Connect client, served by a Connect server started inside the test JVM on the local
  Classic session (`TestSessions`, `LocalSparkConnect`).
- `SparkSuite.withSqlConf` works with either session; `SoftwareInfoSuite` expects the session
  API of the selected mode.
- build.sbt: testkit depends on the Connect server and client; Test classpaths put the client
  jar last (ADR-0002); the mode property reaches forked test JVMs.
- CI: a Spark Connect (T8) job runs the engine suites under Connect, informational until
  ADR-0002 is accepted; every test job publishes per-module test counts as a notice.
- ADR-0002 and D-13, both proposed.

### Evidence (assistant sandbox; not CI)
scalac 2.13.16 with the build's flags compiled every module with the Connect jars on the
classpaths. Classic: 33 of 33 tests pass on OpenJDK 17.0.20 and 21.0.12. Connect: 33 of 33 pass
on both JDKs, the 9 engine tests running through the Connect client; the backend-shape results
were bitwise identical across partition counts, input orders and ANSI modes, and equal to the
Spark-free evaluation, hence to Classic. Negative control: with the client jar first, 7 of 9
engine tests fail with the server's `NoSuchMethodError`. scalafmt, the API check and the workflow
YAML pass; the counts reporter was run on synthetic reports.
Not verified: sbt's resolution of spark-connect and spark-connect-client-jvm, the classpath order
inside sbt, and the new CI job.

### What to send back
The CI run link. Annotations now show per-module test counts for every job, plus failure details
when something fails.

### Next
Round 3 needs the Databricks prerequisites listed under round 1 below.

## Round 1.1 (2026-10-05): fix for the round-1 CI failure

### Round-1 CI result
Run 37318035767 on `main` (434ce01). The checks job passed: engine API rules, scalafmt through
sbt, and the linkage compile against scala-library 2.13.16, which also shows that sbt resolves
every dependency and loads both plugins. Both test jobs failed in step 5 with exit code 1 after
writing test reports. Workflow logs require signing in, so the failing lines were not read.

### Diagnosis: reproduced in the sandbox, not yet confirmed by CI
spark-sql-api depends on spark-connect-shims, whose placeholder `SparkConf`, `SparkContext` and
`RDD` classes shadow spark-core's real ones. Spark's Classic modules (spark-catalyst, spark-sql)
exclude the shims from their spark-sql-api dependency; `engine` declares spark-sql-api directly,
so its Test classpath carried both the shims and spark-core. With the shims first, 7 of 9 engine
tests fail with `NoSuchMethodError` on `SparkConf.set`; with spark-core first, all pass. This
matches the CI symptoms (compilation fine, the same failure on both JDKs, a fast failure), but
the classpath order in CI was not observed directly.

### Changes
- build.sbt: the Test classpaths of Spark modules drop spark-connect-shims; main code still
  compiles against them (ARCH-2).
- testkit: `LocalSpark.requireSparkCoreClasses()` fails fast, with an actionable message, when a
  placeholder `SparkConf` is on the classpath; `LocalSparkSuite` exercises it.
- Test logging goes to stdout, so sbt no longer reports Spark's warnings at error level.
- CI keeps the sbt output and, on failure, publishes failed tests and sbt `[error]` lines as
  annotations and a job summary (`scripts/ci_failure_report.py`); the public run page shows both.
- LICENSE: MIT, Copyright (c) 2026 Kevin He (D-07). The scripts regain their executable bit.

### Evidence (assistant sandbox; not CI)
The round-1 emulation on 434ce01 plus this change: scalac 2.13.16 with the build's flags compiled
every module, including the linkage compile against scala-library 2.13.16; 33 of 33 tests pass on
OpenJDK 17.0.20 and 21.0.12. Negative control: with the shims ahead of spark-core, the engine
tests fail with the guard's message instead of `NoSuchMethodError`. The failure reporter was run
on synthetic JUnit reports and logs; scalafmt and the API check pass. Not verified: the sbt
classpath filter itself (sbt cannot run in the sandbox) and the workflow changes.

### What to send back
The URL of the next CI run. If it fails, its annotations carry the failing tests and sbt errors,
readable without signing in.

## Round 1 (2026-10-03): repository bootstrap

Delivered as a patch; not merged. Decisions D-01 to D-11 are open, and round 1 used their
recommended options as reversible defaults.

### What the round adds
- An sbt multi-module build (`numerics`, `engine`, `ml`, `app`, `testkit`, `bench`) pinned to
  Spark 4.1.0, Scala 2.13.16 and `-release 17`. Spark modules accept the newer scala-library
  that open-source Spark 4.1.x needs (PLAT-4); `-Dpprof.linkageCheck=true` forces 2.13.16 for a
  compile-only linkage check (PLAT-3).
- CI (`.github/workflows/ci.yml`): engine API rules with a self-test, scalafmt, the linkage
  compile, and tests on JDK 17 and 21 with JUnit reports uploaded.
- `engine`: `SoftwareInfo` and `SparkApi`, the "Software" part of the NN-11 metadata, with a
  Classic/Connect classification for §9.6.
- `testkit`: the shared local Classic session, an ANSI on/off test helper, and the tolerance
  file with its loader.
- Tests: a StrictMath canary (17 golden bit patterns); tolerance rules; `SoftwareInfo`; and a
  Dataset-backend shape test (DIST-3) that requires bitwise-identical results across partition
  counts 1, 3 and 8 and two input orders, with ANSI on and off, plus a negative control.
- `scripts/check-engine-api.sh`, a PR template with the §11.6 checklist, state files, ADR and
  specification templates, and a proposed `reference/REFERENCE.lock`.

### Evidence (assistant sandbox) — not CI evidence
sbt could not run in the sandbox, which has no access to Maven Central. Emulation instead:
- Every source compiled with scalac 2.13.16 and the exact scalacOptions of build.sbt
  (`-Xlint`, `-Wunused`, `-Werror`, `-release 17`) against the Spark 4.1.0 jars of the PySpark
  4.1.0 distribution. `engine` main compiled against spark-sql-api and spark-connect-shims only,
  without spark-core. `engine` and `testkit` main also compiled against scala-library 2.13.16.
- Suites ran under a munit stand-in, in separate JVMs with the build's 22 Java module options:
  32 of 32 tests passed on OpenJDK 17.0.20 and on OpenJDK 21.0.12 (x86-64).
- scalafmt 3.11.5 (native binary) reports every file formatted; the API-check self-test detects
  13 of 13 seeded violations and accepts compliant code.
- The tests found two defects, both fixed: `Tolerance.accepts` accepted any finite value against
  an infinite expected value, and the first negative-control data did not distinguish reduction
  orders (now anchor blocks do so by construction).

Not verified: sbt dependency resolution, the sbt plugins, real munit, and the workflow file.
The first CI run is the evidence for those (OI-18).

### Applying the patch
Create an empty GitHub repository (no README, license or .gitignore), then:

```
git clone <repository-url> pprof_spark && cd pprof_spark
git commit --allow-empty -m "Initial commit" && git push -u origin HEAD:main
git checkout -b phase0/round1-bootstrap
git apply --index ../pprof_spark-round1.patch
git commit -m "Phase 0 round 1: repository bootstrap"
git push -u origin phase0/round1-bootstrap      # open a pull request; CI runs
```

### Next round (2): Databricks deployment path and S-01
Needs from the maintainer: the workspace URL; a Unity Catalog catalog and schema for synthetic
data plus a volume for artifacts; a service principal with a GitHub OIDC federation policy for
this repository, limited to development; permission to create DBR 18 LTS job clusters in
dedicated access mode; a GitHub environment for the deployment workflow.
Plan: bundle definition, JAR upload under an immutable name, a smoke job that prints
`SoftwareInfo`, runs the StrictMath canary and the backend shape test on a multi-node cluster,
and fails if the loaded git SHA differs from the commit under test (§9.6).

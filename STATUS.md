# Status

Updated 2026-12-01, round 209.

**Phase 0 closed on 2026-10-06** (docs/gates/phase-0.md). **Phase 1a, Cox estimation core: closed** (D-22; CI green through round 14).
**Phase 1b, counting process and baseline: closed** (D-24). **Phase 1c, residuals and robust variance: closed** (D-26). **Phase 1d, provider workflows: closed** (D-29). **Phase 1 is complete.** **Phase 2, logistic provider
models: closed** (D-44, 2026-10-09, after CI green as reported by the maintainer; docs/gates/phase-2.md): plan and slice 2a specification approved (D-30); 2a fixtures and calibration in
round 26; the 2a estimator in round 27; persistence and the slice review in round 28 (D-32, approved); the correlation warning and ADR-0009 (D-33, approved) in round 29; the Cox py4j wrappers in round 30; the slice 2b specification in round 31 (D-34, approved); its fixtures in round 32; its code and the logistic Python wrappers in round 33; the slice 2c specification in round 34 (D-35, approved); its fixtures in round 35; its code in round 36; the slice 2d specification in round 37 (D-36, approved); its fixtures in round 38; its code in round 39; the slice 2e specification in round 40 (D-37, approved); `LogisticJob` in round 41; the three-stage spike and 2f direction in round 42 (D-38, approved); the 2f-1 specification in round 43 (D-39, approved); its fixtures in round 44; `ThreeStage.prepare` in round 45; the 2f-2 specification in round 46 (D-40, approved); its fixtures in round 47; its driver path in round 48 and its executor path in round 49; the 2f-3 specification in round 50 (D-41, approved); its fixtures and T-opt in round 51 (D-42, approved); its code in round 52; the 2f-4 specification in round 53 (D-43, approved); 2f-4a's fixtures in round 54; the pipeline, stage 3's tests, measures and intervals in round 55; `sigma_sensitivity` in round 56; persistence and the job runner in round 57; the Python three-stage wrapper in round 59; the Phase 2 gate review in round 60 (D-44, approved); PROJECT_CONTEXT v2.5 in round 61. **Phase 3, linear fixed effects: closed** (D-48, 2026-10-11, after CI green as reported by the maintainer; docs/gates/phase-3.md): the plan and slice 3a's specification approved (D-45, round 62); slice 3a's fixtures and calibration in round 63; its numerics in round 64; its engine (`LinearFE`) in round 65; persistence, `score` and the metamorphic tests in round 66, completing slice 3a; the slice 3b specification in round 67 (D-46, approved); its fixtures and calibration in round 68; provider tests in round 69; standardized differences in round 70, completing slice 3b; the slice 3c specification in round 71 (D-47, approved); the linear job runner in round 72; Python access in round 73, completing slice 3c; the Phase 3 gate review in round 74 (D-48, approved); PROJECT_CONTEXT v2.6 in round 75. Python access: py4j wrappers (D-31). The maintainer runs the
scale test on his Databricks workspace once the whole package is done (D-28).

**Phase 4, random-effect models (milestone M4): plan approved** (D-51, 2026-10-21, with X-037;
`docs/spec/random-effects/plan.md`); slice 4a-1's specification (D-52) and fixtures (D-53) approved; its numerics kernel, engine, Python wrapper and distributed search in rounds 97 to 100; slice 4a-2 complete in rounds 101 to 104; slice 4a-3 complete in rounds 105 to 107; part 4a's S1 smoke prepared in round 108 and not yet run, its gate review waiting with it (OI-97); slice 4b-1 complete in rounds 109 to 114 (D-57, D-58, D-59; CI green); slice 4b-2 complete in rounds 115 to 118 (D-60, D-61); slice 4b-3 complete in rounds 119 to 121 (D-62); part 4b's S1 smoke prepared in round 122 and not yet run, its gate review waiting with it (OI-100); slice 4c-1 complete in rounds 123 to 126 (D-63, D-64); slice 4c-2 complete in rounds 127 to 129 (D-65, D-66); slice 4c-3 complete in rounds 131 to 133 (D-67); part 4c's code is complete; part 4d's plan approved (D-68), slice 4d-1 complete in rounds 135 to 139 (D-69, D-70); its Python with 4d-3; slice 4d-2 complete in rounds 139 to 144 (D-71, D-72), on the driver path only (OI-102); slice 4d-3's specification approved (D-74), its persistence, jobs and Python in rounds 146 to 148. D-50, amended in round 94, puts M4 before M2's inference parity. CI is green
through round 100 as the maintainer reported.

**Phase 4 paused on 2026-11-13 after round 148**, at a clean point. To resume: slice 4d-3's stage 2 from a logistic cluster fit (spec 4d-3 §4, fixture case frc-stages-re), then OI-102, then the S1 runs and gate reviews (OI-97, OI-100). **Performance phase for Cox and logistic fixed effects: plan approved** (D-75, 2026-11-13; round 149, `docs/spec/performance/plan.md`): steps 0 to 6, from a harness and a baseline of `main` to profile-likelihood Newton, each with an exit measurement on the standard cluster. The 2026-11-13 scale runs used round 81's build (OI-103). Step 0's harness is in round 150; the baseline of `main` waits for the maintainer's runs (`docs/parity/scale/perf-runbook.md`), which `00_build` and `03_perf` make possible from the workspace since round 151. Points 1 and 2 were first measured on 2026-11-16 on a small test cluster (`perf-results.md`), and `01_parity` passes all 155 comparisons on the cluster (OI-72).

## Phase 0 exit criteria (§4, as amended by D-11 and D-14)

| Criterion | Status | Evidence |
|---|---|---|
| CI green on the platform skeleton, under Classic Spark and Spark Connect | Met | Run 37458038911 (`main` at 7f31717): every job passed; the test jobs counted engine 34, numerics 29, testkit 6 |
| Every spike recorded as an ADR | Met with round 7 | S-02 local: ADR-0002; S-05: ADR-0006; S-06: ADR-0007 (trial pending); deferred spikes: ADR-0008 |
| Phase 0 decisions resolved | Met | D-01 to D-17 are approved or delegated (2026-10-06) |

## Rounds

| Round | Scope | Status |
|---|---|---|
| 1 | Repository bootstrap | Merged (434ce01); tests failed in CI (OI-21) |
| 1.1 | Classic test-classpath fix, public CI failure details, LICENSE | Merged (0c0bdd8); CI green, run 37325078166 |
| 2 | Engine suites under Spark Connect (layer T8), test counts, ADR-0002 | Merged (c89fcee). Run 37351537662: tests and T8 passed; the linkage compile failed (OI-28) |
| 3 | Maintainer decisions (D-05, D-10, D-11, D-13, D-14); reference pinned to pprof_py v0.7.0; T8 required; linkage fix | Merged (35f5a7c); CI green, run 37361715287 |
| 4 | `numerics`: deterministic summation and the StrictMath rule (ADR-0003) | Merged (08b378f); CI green, run 37361715287 (40 tests per JDK) |
| 5 | Platform skeleton: data contract, layout plan, working set, kernels, ordered reduction, result table, persistence (ADR-0004) | Merged (7f31717); CI green, run 37458038911 |
| 6 | Reference fixtures for Cox (pprof_py v0.7.0, R 4.3.3, survival 3.5-8), calibration, R-comparison triage (ADR-0005) | Merged (0be6e54); CI green, run 37477285324 |
| 7 | S-05 (ADR-0006), S-06 (ADR-0007), deferred spikes (ADR-0008), Phase 0 gate review | Merged (d47532c); CI green, run 37484837090; Phase 0 closed |
| 8 | PROJECT_CONTEXT v2.2: Phase 0 decisions and review fixes folded in | Merged (3565b66); CI green, run 37487451760 |
| 9 | Phase 1a: Cox specification for the first slice (D-20) | Merged (697e5df); approved 2026-10-06 |
| 10 | First Cox slice: numerics (normal distribution, Cholesky, Newton, Breslow kernel), engine estimator, lockstep fixtures, parity tests | Merged (099fefe); CI green, run 37502839703 |
| 11 | Efron ties, case weights and offsets (D-21, X-013) | Merged (f619e9b); CI green |
| 12 | `CoxFit` persistence (OI-37), information matrix in the result, warning logging (OI-36), Phase 1a gate review (D-22) | Merged (094fd5b); CI green |
| 13 | Phase 1b specification: (start, stop] data, left truncation, baseline hazard, prediction (D-23, X-014) | Merged (f7aed80); approved 2026-10-06 |
| 14 | Phase 1b fixtures (left truncation, baselines, predictions) and fitting with entry times | Merged (ac55216); CI green |
| 15 | Baseline hazard table, prediction, and persisting the baseline (format version 2) | Merged (1453442); CI: the Spark Connect job failed on a test timeout (run 37533252860), fixed in round 16.1 |
| 16 | Phase 1b gate review (D-24) and the Phase 1c specification (D-25, X-015) | Merged with 16.1 (04ea163); signed off and approved |
| 16.1 | Fix round 15's CI failure: one test per fixture case and tie method in the long Cox tests; Spark suites allow two minutes per test | Merged (04ea163); CI green |
| 17 | Phase 1c fixtures (residuals, robust variances) and residuals | Merged (09167b4) |
| 18 | Robust variance, per row and clustered; format version 3; Phase 1c gate review (D-26) | Merged (1f2ed5c); CI green |
| 19 | Phase 1d specification (D-27) and the scale-test site question (D-28) | Merged (3ebf680); approved; site decided |
| 20 | Phase 1d fixtures and standardized measures (1d-1) | Merged (bafd12f); covered by round 22's green CI |
| 21 | Provider tests (1d-2): Poisson numerics, exact and mid-p tests, flags, result tables | Merged (7d17f65); covered by round 22's green CI |
| 22 | Job runner (1d-3): `app` module, JSON run specification, outputs and run record | Merged (1b1971a); CI green |
| 23 | Phase 1d gate review (D-29); PROJECT_CONTEXT v2.3 | Merged; Phase 1d closed |
| 24 | Phase 1 closed; session handoff for Phase 2 (HANDOFF.md) | Merged (c34eab7) |
| 25 | Phase 2 plan and the 2a specification (D-30, X-016 to X-020); D-03 revisited | Merged (2a3f813); D-30 approved 2026-10-07; CI not reported |
| 26 | Phase 2a fixtures (`fixtures/logistic`), calibration, R pprof pin; D-31 (py4j wrappers) | Merged (fcbe03c); CI not reported |
| 27 | Slice 2a: SerBIN kernels and iteration (numerics), the distributed estimator (engine), parity tests | Merged (c9640f3); CI not reported |
| 28 | Slice 2a: persistence (`LogisticFitIO`), slice review (D-32), X-021 | Merged (1022efc); CI not reported |
| 29 | The correlation warning (X-021, a); `LogisticFitIO` format version 2; ADR-0009 (D-33) with a py4j spike | Merged (7391a78); CI not reported |
| 30 | Python access: the `PythonApi` facade, the `pprof_spark` package with the Cox wrappers, the `python` CI job, a user guide | Merged (c277147); CI not reported; the `python` job failed in every run from here to round 56 (relative JAR paths; fixed in round 57.1) |
| 31 | Slice 2b specification (D-34, X-022, X-023) | Merged (45e38b1); D-34 approved |
| 32 | Slice 2b fixtures (`lfe-clustered`; tests, AUC, predictions, robust variances) and calibration | Merged (a956da7); CI not reported |
| 33 | Slice 2b code (robust variances, Wald variants, LR and score tests, prediction, AUC, `LogisticFitIO` v3); logistic Python wrappers | Merged (e917a68); CI not reported |
| 34 | Slice 2c specification: provider tests (D-35, X-024, X-025) | Merged (c493084); D-35 approved |
| 35 | Slice 2c fixtures (provider tests, R pprof's `test.logis_fe`, mpmath tails) and calibration | Merged (db5d49a); CI not reported |
| 36 | Slice 2c code: exact, score, Wald and bootstrap provider tests; Python `provider_tests` | Merged (32715b6); CI not reported |
| 37 | Slice 2d specification: standardization (D-36, X-026, OI-49) | Merged (90a2f04); D-36 approved |
| 38 | Slice 2d fixtures (standardized measures, R pprof's `SM_output.logis_fe`) and calibration | Merged (a01c824); CI not reported |
| 39 | Slice 2d code: indirect and direct measures, binned direct sums, tests on measures; Python | Merged (8c651d9); CI not reported |
| 40 | Slice 2e specification: the logistic job runner (D-37) | Merged (27fefc8); D-37 approved |
| 41 | Slice 2e code: `LogisticJob`, the run specification's `model`, the guide | Merged (953ee52); CI not reported |
| 42 | Three-stage spike (OI-51) and the 2f direction (D-38, X-005) | Merged (73e6ef0); D-38 approved |
| 43 | Slice 2f-1 specification: preparation and stage 1 (D-39, X-028) | Merged (9563028); D-39 approved |
| 44 | Slice 2f-1 fixtures (`fixtures/three-stage`) and calibration | Merged (e1a2e78); CI not reported |
| 45 | Slice 2f-1 code: `ThreeStage.prepare`; excluded providers corrected in the fixtures | Merged (1f1ea56); CI not reported |
| 46 | Slice 2f-2 specification: stage 3 on compressed cells (D-40, X-029) | Merged (dabaeb4); D-40 approved |
| 47 | Slice 2f-2 fixtures (stage 3, Gauss–Hermite rules) and calibration | Merged (f11dd9d); CI not reported |
| 48 | Slice 2f-2 code, driver path: compression, Gauss–Hermite rules, sparse CG, `ThreeStage.stage3` | Merged (91f9347); CI not reported |
| 49 | Slice 2f-2 code, executor path for large compressed tables; fitted probabilities | Merged (a81ca26); CI not reported |
| 50 | Slice 2f-3 specification: stage 2, the crossed random-intercept GLMM (D-41, X-030, OI-59) | Merged (c1ea317); D-41 approved |
| 51 | Slice 2f-3 fixtures (stage 2, `glmer`, ts-shuffled) and calibration; T-opt (D-42) | Merged (77283db); D-42 approved |
| 52 | Slice 2f-3 code: PIRLS on compressed cells, the Schur-complement Cholesky, the bounded quasi-Newton | Merged (47c4048); CI not reported |
| 53 | Slice 2f-4 specification: the pipeline, `sigma_sensitivity`, stage 3's tests, measures and intervals, persistence, job and Python (D-43) | Merged (d6f2527); D-43 approved |
| 54 | Slice 2f-4a fixtures (stage 3 tests, measures, intervals, σ sensitivity) and calibration | Merged (0416194); CI not reported |
| 55 | Slice 2f-4a code: the pipeline, stage 3's tests, measures and intervals | Merged (4015d6c); CI not reported |
| 56 | Slice 2f-4a code: `sigma_sensitivity` | Merged (a215676); CI run 37945209150: checks, JDK 17 and 21 and Spark Connect passed (engine 295, numerics 83, testkit 20, app 12 tests); the `python` job failed |
| 57 | Slice 2f-4b: persistence (`ThreeStageFitIO`) and the job runner (`ThreeStageJob`) | Merged (e0a635c) |
| 57.1 | Fix of the `python` CI job (absolute JAR paths; conftest resolves and checks them; pytest's report feeds the annotations) | Merged (7d5190a); CI green as reported by the maintainer |
| 58 | PROJECT_CONTEXT v2.4 and the session handoff (documents) | Merged (2fa916b); CI green as reported by the maintainer |
| 59 | Slice 2f-4b: the Python three-stage wrapper (`ThreeStage`, `ThreeStageModel`) | Merged (b876d51); CI green as reported by the maintainer |
| 60 | Phase 2 gate review (`docs/gates/phase-2.md`, D-44); worst ratios measured; the parity matrix's Phase 2 rows brought up to date | Merged (7f8b49f); D-44 approved 2026-10-09; CI green as reported by the maintainer |
| 61 | D-44 approved: Phase 2 closed at parity-verified; PROJECT_CONTEXT v2.5 (§7.4's three-stage model, OI-48); README status | Merged (da6aa4e); CI green as reported by the maintainer |
| 62 | Phase 3 plan and the slice 3a specification (D-45, X-031 to X-033, OI-60, OI-61) | Merged (fb9cecf); D-45 approved; CI green as reported by the maintainer |
| 63 | Slice 3a fixtures (`fixtures/linear`) and calibration; X-034 proposed | Merged (9513936); X-034 approved; CI green as reported by the maintainer |
| 64 | Slice 3a numerics: `kernels.LinearFE`, `StudentT` (exact at every degree of freedom), Cholesky pivots | Merged (6ea993e); CI green as reported by the maintainer |
| 65 | Slice 3a engine: `LinearFE` (fit, `summary`, `predict`, the distributed provider table), `LinearFESuite` | Merged (793be3e); CI green as reported by the maintainer |
| 66 | Slice 3a: `LinearFitIO`, `score` on new data, the metamorphic tests | Merged (87ebb96); CI green as reported by the maintainer |
| 67 | Slice 3b specification: provider tests, intervals, standardized differences (D-46, X-035, X-036; OI-60 closed) | Merged (8f8d285); D-46 approved; CI green as reported by the maintainer |
| 68 | Slice 3b fixtures (`inference_*.json` for six cases, lin-extreme new) and calibration | Merged (f478360); CI green as reported by the maintainer |
| 69 | Slice 3b: log-scale tails (X-035), `LinearProviderTests` (`test`, `gammaIntervals`) | Merged (9385836); CI green as reported by the maintainer |
| 70 | Slice 3b: `LinearStandardization` (standardized differences, `SM` intervals) | Merged (3133a2f); CI green as reported by the maintainer |
| 71 | Slice 3c specification: the linear job runner and Python access (D-47) | Merged (ad55dab); D-47 approved; CI green as reported by the maintainer |
| 72 | Slice 3c: `LinearRunSpec`, `LinearJob`, `LinearJobSuite`, the job guide; OI-63 | Merged (eba212c); CI green as reported by the maintainer |
| 73 | Slice 3c: `PythonApi.linear*`, `pprof_spark.LinearFixedEffect` and `LinearFixedEffectModel`, their tests, the guide section; OI-63 closed | Merged (6722631); CI green as reported by the maintainer |
| 74 | Phase 3 gate review (`docs/gates/phase-3.md`, D-48); worst ratios measured | Merged (9e33d27); D-48 approved; CI green as reported by the maintainer |
| 75 | D-48 approved: Phase 3 closed at parity-verified; PROJECT_CONTEXT v2.6; README status | Merged (efb6329) |
| 76 | Cox tutorial (`docs/tutorials/cox/`) | Merged (582c3c8) |
| 77 | OI-64 documentation corrections; PROJECT_CONTEXT v2.7 | Merged (3e70739) |
| 78 | Logistic fixed-effect tutorial (`docs/tutorials/logistic/`) | Merged (b1d92b6) |
| 79 | Distributed-correctness tests (OI-67, OI-71) | Merged (20e1e5b) |
| 80 | Scale-test plan, a draft for approval (`docs/spec/scale/plan.md`); L-01 recorded | Merged (132eca4) |
| 81 | Databricks build, parity and scale notebooks (`databricks/`, `docs/guide/databricks.md`) | Merged (b670dbb) |
| 82 | Diagnosis of ten reported issues (`docs/reviews/issues-2026-10.md`) | Merged (29e21ce); D-49 approved |
| 83 | Block options and growth (L5); stratum byte budget (C3) | Merged (3c77562); CI failed two suites, fixed in 83.1 |
| 83.1 | CI fixes after round 83; test JVM heap 3 GB | Merged (00c3a46) |
| 84 | Baseline reference points (C1) | Merged (5151915); CI's Python job failed, fixed in 84.1 |
| 84.1 | The Python reference-point test without pandas | Merged (0b1fc9e) |
| 85 | Null models, intervals, bounds and null values for standardized tests (L2 to L4); L6 corrected | Merged (22e9486) |
| 86 | Providers added after fitting (L1) | Merged (41d83dc); CI green as reported by the maintainer |
| 87 | Composite row keys for Cox (C2) | Merged (07746bb); CI green as reported by the maintainer |
| 88 | Fixtures for reference points, standardized-test options and added providers (OI-82, OI-84, OI-85) | Merged (7a9ee31); CI and `fixtures.yml` green as reported by the maintainer |
| 89 | Session summary refreshed; suites clear the session cache (OI-83); OI-62 closed; tutorial probes formatted | Merged (3f81802) |
| 90 | A memo on the scale-test plan's §12 decisions (`docs/spec/scale/plan-decisions.md`) | Merged (9f580b4) |
| 91 | D-50: the roadmap after Phase 3; the scale-test plan revised for S0 (phases and milestones); OI-87 to OI-91 | Merged (4e63c8e) |
| 92 | Scale kit, M1: deterministic synthetic data for the Cox, logistic and linear models (`pprof.spark.bench.synthetic`) | Merged (ae65236) |
| 93 | Production-specific details removed from code comments, documents and logs | Merged (0147dfa) |
| 94 | Phase 4 plan, the random-effect models (`docs/spec/random-effects/plan.md`, D-51 proposed); D-50 amended (M4 before M2); X-037 proposed; OI-93 and OI-94; PROJECT_CONTEXT v2.9; lessons in `HANDOFF.md` §6 | Merged (bb8d05d) |
| 95 | D-51 approved with X-037; slice 4a-1's specification (`docs/spec/linear/random-effect-estimation.md`, D-52 proposed); X-038 to X-040 proposed | Merged (2592ed1) |
| 96 | D-52 approved with X-038 to X-040; slice 4a-1's fixtures (`fixtures/linear-re`, nine cases) and calibration (`docs/parity/linear-re-calibration.md`); D-53 proposed | Merged (09dbc44) |
| 97 | D-53 approved; slice 4a-1 numerics: the `LinearRE` kernel, `Cholesky.solveUnaliased`, `LinearREKernelSuite`; `FixturesSuite` mirrors the linear random-effect calibration | Merged (182ab44); its kernel broke CI's engine API rules, fixed by 99.1 |
| 98 | Slice 4a-1 engine: `LinearRE.fit`, `predict` and `fitted`, the provider table, X-040's input problems; `LinearRESuite` (21 tests); OI-95 | Merged (30addca); CI failed at the engine API rules, as reported; fixed by 99.1 |
| 99 | Slice 4a-1 Python: the facade's linear random-effect methods, `pprof_spark.LinearRandomEffect` and `LinearRandomEffectModel`, `test_linear_re.py`; the Python guide and the parity matrix | Merged (5502f40) |
| 99.1 | CI fix: `StrictMath` for the transcendental functions of the linear random-effect kernel (CI's engine API rules, §8.1 and §13); rehearsals now run `scripts/check-engine-api.sh` | Merged (56d6fb9); CI green |
| 100 | The distributed search for linear random effects (OI-95): persisted pass-1 partials, block sums combined in block order on both paths, the driver's bits from the distributed table; the grid's scale ΣW/m | Merged (86b2c65); CI green |
| 101 | Slice 4a-2's specification (`docs/spec/linear/random-effect-inference.md`, D-54 proposed); X-041 and X-042 proposed; CI green through round 100 | Merged (e2d9950) |
| 102 | D-54 approved; slice 4a-2's fixtures (`inference_pprof_py.json`, R references) and calibration (`docs/parity/linear-re-inference-calibration.md`); X-042 corrected; `compare_outputs.py`'s classes for linear-re; D-55 proposed; OI-96 | Merged (568ba2c) |
| 103 | D-55 approved; slice 4a-2 engine: `LinearREInference` (covariate tables, tests, intervals, measures), the offset in the fit's working set, `LinearREInferenceSuite`, `FixturesSuite`'s 4a-2 mirror | Merged (d3b233e, committed with round 102's message) |
| 104 | Slice 4a-2 Python: the facade's linear random-effect inference methods, `LinearRandomEffectModel`'s `summary`, `fixed_effects_table`, `conf_int`, `test`, `confidence_intervals` and `standardized_measures`, 2 tests; the guide | Merged (84b8ae4) |
| 105 | Slice 4a-3's specification (`docs/spec/linear/random-effect-job.md`, D-56 proposed): `LinearREFitIO`, `LinearREJob`, Python save and load | Merged (aa6e9f3) |
| 106 | D-56 approved; slice 4a-3: `LinearREFitIO` (format version 1), `LinearRERunSpec` and `LinearREJob`, the other jobs refusing `linear-re`; `LinearREFitIOSuite`, `LinearREJobSuite`; the job guide | Merged (ee511b6) |
| 107 | Slice 4a-3 Python: the facade on `LinearRERunSpec.model`, `linearRESave` and `linearRELoad`, `LinearRandomEffectModel.save` and `load`; `PythonApiLinearRESuite`; the guide | Merged (96a852c) |
| 108 | Part 4a's S1 scale smoke prepared: `pprof.spark.bench.S1LinearRE` (three fits, downstream operations, bitwise and recovery checks, one JSON report), `S1LinearRESuite`, `docs/parity/scale/s1-linear-re.md` | Merged (d057404) |
| 109 | Part 4b begins: slice 4b-1's specification (`docs/spec/logistic/random-effect-estimation.md`, D-57 proposed); X-043 proposed; OI-97 (part 4a's S1 smoke and gate pending) | Merged (14afaf0) |
| 110 | D-57 approved with X-043; slice 4b-1's fixtures (`fixtures/logistic-re`, ten cases) and calibration (`docs/parity/logistic-re-calibration.md`); D-58 proposed with X-044 | Merged (6359c70) |
| 111 | D-58 approved with X-044; slice 4b-1's numerics kernel `LogisticRE` (Laplace deviance and gradient, the nAGQ = 0 Newton, both fits), `BoundedQuasiNewton.minimizeWithGradient`, `LogisticREKernelSuite`, `FixturesSuite`'s 4b-1 mirror | Merged (9fe2f50) |
| 112 | Slice 4b-1 engine `LogisticRE` (validation, provider-local blocks, distributed sums, provider table, `predict`, `fitted`, `laplaceDeviance`); the fixtures' fixed points moved one coordinate at a time and regenerated; class T-est; `LogisticRESuite` (6 tests); D-59 proposed; OI-98, OI-99 | Merged (d8b1391); CI failed in `TolerancesSuite`, fixed by round 114 |
| 113 | D-59 approved; slice 4b-1 Python: `LogisticRERunSpec.model`, the facade's logistic random-effect methods, `LogisticRandomEffect` and `LogisticRandomEffectModel`; `PythonApiLogisticRESuite`, `test_logistic_re.py`; the guide | Merged (5c42a64); CI failed in `TolerancesSuite`, fixed by round 114 |
| 114 | CI fix: T-est registered in `Tolerances.Classes` and PROJECT_CONTEXT §8.4 (v2.10) | Merged (4447402); CI green |
| 115 | Slice 4b-2's specification (`docs/spec/logistic/random-effect-inference.md`, D-60 proposed); X-045 to X-048 proposed | Merged (a7471e6) |
| 116 | D-60 approved with X-045 to X-048; slice 4b-2's fixtures (`inference_pprof_py.json`, R pprof's `logis_re` outputs, lme4's profile) and calibration (`docs/parity/logistic-re-inference-calibration.md`); D-61 proposed | Merged (0ee9d2d) |
| 117 | D-61 approved; slice 4b-2 engine: `fitAt`, `LogisticREInference` (summary, tests, intervals, measures, `profileSigma`), nAGQ = 0's provider records fixed; `LogisticREInferenceSuite` | Merged (6d8957b); CI green |
| 118 | Slice 4b-2 Python: the facade's logistic random-effect inference methods, `LogisticRandomEffectModel`'s `summary`, `test`, `calculate_confidence_intervals`, `calculate_standardized_measures` and `profile_sigma`; tests; the guide | Merged (6ae6271); CI green |
| 119 | Slice 4b-3's specification (`docs/spec/logistic/random-effect-job.md`, D-62 proposed): `LogisticREFitIO`, `LogisticREJob`, Python save and load | Merged (7f1fa9b); CI green |
| 120 | D-62 approved; slice 4b-3: `LogisticREFitIO` (format version 1), `LogisticRERunSpec.parse` and `LogisticREJob`, the five other jobs refusing `logistic-re`; `LogisticREFitIOSuite`, `LogisticREJobSuite`; the job guide | Merged (1be793c); CI green |
| 121 | Slice 4b-3 Python: `logisticRESave` and `logisticRELoad`, `LogisticRandomEffectModel.save` and `load`; tests; the guide. Slice 4b-3 and part 4b's slices complete | Merged (087c0ae); CI green |
| 122 | Part 4b's S1 scale smoke prepared: `pprof.spark.bench.S1LogisticRE`, `S1LogisticRESuite`, `docs/parity/scale/s1-logistic-re.md`; OI-100; the sandbox's tools rebuilt after a reset | Merged (e43857f); CI to report |
| 123 | Part 4c begins: slice 4c-1's specification (`docs/spec/logistic/fe-random-cluster.md`, D-63 proposed); the sandbox's reference environment restored (R 4.3.3 with lme4, pprof_py at `9320766`) | Merged (92adf1c) |
| 124 | D-63 approved; slice 4c-1's fixtures (`fixtures/fe-random-cluster`, five cases) and calibration (`docs/parity/fe-random-cluster-calibration.md`); D-64 proposed | Merged (2b2ab47) |
| 125 | D-64 approved; slice 4c-1's engine `LogisticFERandomCluster` over the three-stage stage 3 and its inference; `LogisticFERandomClusterSuite` | Merged (8eced2b) |
| 126 | Slice 4c-1 Python: the facade's `feRandomCluster*` methods, `LogisticFERandomCluster` and `LogisticFERandomClusterModel`, `test_fe_random_cluster.py`; the sandbox's `pytest.sh` rebuilt | Merged (86ddcc9) |
| 127 | Slice 4c-2's specification (`docs/spec/logistic/fe-random-cluster-he2013.md`, D-65 proposed); X-049; OI-101 | Merged (5003ab1) |
| 128 | D-65 approved with X-049; slice 4c-2's fixtures (he2013 in `fixtures/fe-random-cluster`) and calibration; D-66 proposed | Merged (d08c808); CI green |
| 129 | D-66 approved; slice 4c-2's code: `He2013` in the engine, the options, the facade and Python; tests | Merged (e6a54d2); CI timed out (30 minutes) |
| 130 | CI fix: the logistic random-effect searches and he2013 run on a driver copy of their blocks or cells when they fit (`path` option; OI-99); bitwise path tests | Merged (ff1ecba); CI green |
| 131 | Slice 4c-3's specification (`docs/spec/logistic/fe-random-cluster-job.md`, D-67 proposed) | Merged (a36287b); CI green |
| 132 | D-67 approved; slice 4c-3: the fit's rows and fingerprint, `LogisticFERandomClusterFitIO` (load, attach), `LogisticFERandomClusterRunSpec` and `LogisticFERandomClusterJob`, the six other parsers' refusals; tests; the job guide | Merged (48742db) |
| 133 | Slice 4c-3 Python: the facade's save, load, attach and saved-fit methods; `LogisticFERandomClusterModel.save` and `load(spark, path, df=None)`; tests; the guide. Slice 4c-3 and part 4c's slices complete | Merged (a1f0270) |
| 134 | Part 4d's plan (`docs/spec/random-effects/cluster-terms-plan.md`, D-68 proposed), from a probe of pprof_py and lme4 with crossed cluster factors | Merged (f98a5eb) |
| 135 | D-68 approved; slice 4d-1's specification (`docs/spec/linear/random-effect-clusters.md`, D-69 proposed) | Merged (6c1328e) |
| 136 | D-69 approved; slice 4d-1's fixtures (`fixtures/linear-re-clusters`, seven cases) and calibration; D-70 proposed | Merged (37ea85b) |
| 137 | D-70 approved; slice 4d-1's kernel `LinearREClusters` (elimination onto the cluster levels, the criterion, the search) and `LinearREClustersKernelSuite` | Merged (1b4561c) |
| 138 | Slice 4d-1's engine: `LinearREClusters` (validation, one pass by provider, the fit, fitted values, predictions) and `LinearREClustersSuite`; slice 4d-1's estimation complete | Merged (6845908) |
| 139 | Slice 4d-1's missing tests (D-59's optimality check; a fit without a row identifier); slice 4d-2's specification (`docs/spec/logistic/random-effect-clusters.md`, D-71 proposed) | Merged (a28a224); CI green |
| 140 | D-71 approved; slice 4d-2's fixtures (`fixtures/logistic-re-clusters`, six cases) and calibration; D-72 proposed | Merged (11535a0); CI green |
| 141 | D-72 approved; slice 4d-2's kernel: `CrossedSystem` and `LogisticREClusters` (PIRLS, both deviances, the two stages, posterior variances) and `LogisticREClustersKernelSuite` | Merged (90f19ee); CI green |
| 142 | Slice 4d-2's engine: `LogisticREClusters` (fit on the driver, `fitAt`, `summary`, every test method) and `LogisticREClustersSuite`; OI-102 | Merged (d2fa035); CI green |
| 143 | Slice 4d-2's measures, options `alpha` and `SM`, and every factor's σ profile; the lockstep test; slice 4d-2's estimation and inference complete | Merged (c3947e6); CI green |
| 144 | The specified outputs rounds 138 to 143 had missed: the linear cluster fit's `summary`, `fixedEffectsTable` and `confInt`; the logistic cluster fit's `fitted` and `predict`; their tests; X-050 and D-73 proposed | Merged (a1af003); CI green |
| 145 | D-73 approved (X-050 corrected); slice 4d-3's specification (`docs/spec/random-effects/cluster-terms-job.md`, D-74 proposed) | Merged (b63f9a8); CI green |
| 146 | D-74 approved; slice 4d-3's persistence: `LinearREClusterFitIO`, `LogisticREClusterFitIO` (load, attach) and their suites | Merged (e5c9484); CI green |
| 147 | Slice 4d-3's jobs: `columns.clusters` in `LinearREJob` and `LogisticREJob` (`effects`, factor-wise profiles and predictions, the cluster rules); their tests | Merged (9c254df) |
| 148 | Slice 4d-3 Python: `cluster_vars` for both models (facade methods, `LinearRandomEffectClusterModel`, `LogisticRandomEffectClusterModel`), their tests; the guide | Merged (303ae11) |
| 149 | Performance phase plan (`docs/spec/performance/plan.md`, D-75 proposed); the algorithmic feasibility study, its evidence and probes in `docs/reviews/`; Phase 4 paused | Merged (67f31be) |
| 150 | D-75 approved; performance step 0, part 1: the harness in `bench.perf` (`PerfDesign`, `Generator`, `Recorder`, `PerfJob`) and `PerfJobSuite`; the runbook (`docs/parity/scale/perf-runbook.md`) and the results page | Merged (7635964) |
| 151 | `00_build` packages bench; the notebook `03_perf` runs each baseline point from the workspace (`PerfJob.runLine`); the runbook and guide updated | Merged (d0b9bd5) |
| 152 | Performance harness after the first cluster runs: executions keep their call sites under a notebook, the executors' heap peak without the driver, the driver's live heap, executors at the end, no master address or paths in reports; `02_scale` refuses a row from a previous fit; first cluster results recorded | Merged (a9fd3c2) |
| 153 | D-76 proposed (measure on the production cluster as it is: autoscaling, Runtime 17.3 with Photon; exits on CPU per row, bytes and memory; Spark 4.0 supported); the recorder integrates core-seconds and records executor range and cache memory and disk; `03_perf` shows CPU per row; the engine suites pass on Spark 4.0.0 | Merged (546d737) |
| 154 | D-76 approved and implemented: CI's Python job also runs on PySpark 4.0.0; the package requires `pyspark>=4.0,<4.2`; D-02 amended; the plan, README and guides updated | Merged (7da13d2) |
| 155 | Performance step 0: `GoldenRunsSuite` and its manifest of 40 golden runs (NUM-2, plan §6.1), with an R0 check of the multi-block runs and a one-ulp negative control; `CoxPHSuite` uses `CoxFixtures` | Merged (a9b0640) |
| 156 | Operation tags on every action of the Cox and logistic fits and the shared validation and layout code (`backend.Operations`, OI-108), with `OperationTagsSuite`; the golden runs unchanged; `PerfJobSuite`, `03_perf` and the runbook identify passes by tag | Merged (7a14624) |
| 157 | Points 1 to 4 recorded by operation (both 20M points fail in the build, OI-115); step 0b: Cox and logistic validation run their distinct counts as jobs of their own (OI-109), with `DuplicateRowsSuite` | Merged (3c6cc34) |
| 158 | Performance step 1, part 1: the design (`docs/spec/performance/step1-reduction.md`); `layout.ReductionGroups` and `layout.PartitionKeys` with `ReductionGroupsSuite` (not yet wired into the fits) | Merged (ccfe075) |
| 159 | Performance step 1, part 2: Cox blocks stay at the target size and are built one group per partition; its evaluation, summary and robust passes fold per group on the executors (`GroupFold`); growth retired for Cox; the golden runs unchanged | Merged (9416b09) |
| 160 | Performance step 1, part 3: the logistic fit at the target block size, built one group per partition; its summary, pass A, variance and robust-meat passes fold per group; the golden runs unchanged | Merged (7ad4839) |
| 161 | Step 1 measured: both models fit at 20M rows, both fail at 50M on executor memory (OI-118); `PerfJob` takes `--storage-level` and reports the reduction groups; the runbook's step-1 expectations and the disk-only experiment | Merged (82fd37a) |
| 162 | Disk-only runs recorded: 50M fits for both models and 100M for Cox, while logistic at 100M fails late (OI-119); D-77 proposed (disk-only by default); the recorder counts failed executions per operation, and `PerfJob` redacts addresses from errors | Merged (084fc8b) |
| 163 | D-77 on hold: storage levels compared in the sandbox (no difference beyond noise); `03_perf` sweeps storage levels; reports give input bytes, time outside CPU and GC, and memory settings; the runbook's comparison S1 to S6 (OI-120) | Merged (ada822d) |
| 164 | The recorder counts only non-blank error messages as failures (Databricks ends successful executions with an empty one); point 5 with the default storage level recorded; off-heap storage added to the comparison | Merged (6b7583a) |
| 165 | Point 5 with off-heap storage recorded; off-heap falls back to disk where off-heap memory is off (`PerfJobSuite`); off-heap the leading candidate for D-77; S7 and S8 in the runbook | Merged (ee7e514) |
| 166 | S1 to S8 recorded (off-heap alone): every working set to 50M rows wholly in off-heap memory; logistic at 100M fails in the AUC pass (OI-119) | Merged (ea08cf5) |
| 167 | `03_perf`'s last cell shows every storage level side by side and prints every report line (it printed only the last level's) | Merged (f50687c) |
| 168 | Storage levels paired, S1 to S6: off-heap fastest or within 1.4% everywhere, memory-and-disk slowest at five of six; D-77 revised to an off-heap default | Merged (2ac2519) |
| 169 | D-77 approved and implemented: `OFF_HEAP` is the default storage level of every model's working set (disk where off-heap memory is off, never the JVM heap); PROJECT_CONTEXT v2.11 §10.3, the Python guide, the runbook, `03_perf` and the Cox tutorials; `PerfJob` reports the level each fit used; OI-120 closed; OI-121, Spark's warnings on the disk fallback | Merged (195885b) |
| 170 | D-77 amended at the maintainer's direction (OI-121 closed): where the session has no off-heap memory, the engine persists at `DISK_ONLY` itself, so Spark no longer warns for each cached partition; off-heap memory counts as present when `spark.memory.offHeap.size` is positive or the flag is on; `PerfJob` reports the level used | Merged (882941a) |
| 171 | OI-119's first step: the golden runs record the AUC of every logistic fit with 0/1 outcomes (11 runs; the manifest only gains these values), so that a leaner AUC pass must keep its bits | Merged (f513712) |
| 172 | CI fix: from round 166, one job per run failed to download Scala 2.13.17 from Maven Central, which rate-limits GitHub's runners (HTTP 429, at times reported as not found), because the shared cache lacked it. One job now fetches every artifact with retries and writes the only dependency cache, which the other jobs restore | Merged (5adcc31) |
| 173 | OI-119: the AUC pass made leaner, same bits: each task takes its blocks' effects instead of a join that copied every cached block, and the scores are computed once and cached for the sort; `LogisticAucSuite` checks the AUC against an exact driver-side Mann–Whitney on data with many ties; in the sandbox at 180 features the pass reads half as much and its GC fell from 0.4–0.9 s to 0.15 s | Merged (5d71c58) |
| 174 | OI-117 closed: a fit's layout records G, the blocks per reduction group, and R, the groups; Cox and logistic fits save them (file formats 6 and 5), and older files read as G = 1; `PerfJob` reports the recorded values instead of recomputing them | Merged (9bed0e5) |
| 175 | OI-114 closed: the shared validator and the linear and random-effect models count distinct row identifiers in a job of their own, as Cox and logistic have since round 157, instead of inside the counts' aggregate; `DuplicateRowsSuite` covers all five models | Merged (f87f2c9) |
| 176 | OI-116 closed by size: Cox's reference point, the only per-block collect that grows with the features (3 + 3p values per block), folds in the working set's reduction groups, the same to the bit with one block per group; the other per-block collects send O(m + blocks) values | Merged (5db844e) |
| 177 | D-78 recorded: plan §6.3's re-baselining rule for changes of summation order, approved by the maintainer on 2026-11-21, in force from step 2; D-79 proposed (how D-78 applies to the golden runs); step 2's design note (`docs/spec/performance/step2-chunks.md`), for the maintainer's review: chunked row storage, the tests' and measures' layouts, chunked compensated sums (L = 256), and the rounds that re-baseline; a sandbox probe of five summations | Merged (b92919c) |
| 178 | Step 2's design note and D-79 approved by the maintainer (2026-11-21). Step 2, round A: the logistic working set stored in records of at most 256 KiB of covariates (`LogisticChunk`), read back as block views; the kernels read rows through a view, with the same arithmetic; every pass takes its blocks' effects in the task (OI-105 closed; OI-122 opened); the covariate tests, provider tests and measures plan as their fit, with the score test's and the exact direct standardization's sums folded in groups; the golden runs unchanged | Merged (8a0cea3) |
| 179 | S8 recorded: on round 177's build the logistic model fits at 100M rows and 180 features in 3,934.9 s (OI-119 closed); its passes recompute cached partitions (OI-123, new); CI green for rounds 176 to 178 | Merged (86a7d9f) |
| 180 | Step 2, round B: the Cox working set stored in records (`CoxChunk`), read back as block views; the Cox kernels read rows through `CoxRowsView`; Breslow fits no longer zero the Efron buffers (OI-104 closed) and the Breslow term's means are computed once per time; the golden runs unchanged; OI-124 opened (the Cox tutorials) | Merged (200e7e3) |
| 181 | Step 2, round C: the golden runs record D-79's fixed points, at each fit's start and its estimates (Cox: log-likelihood, score and information; logistic: pass A's and the variance pass's terms, and the merged co-moments); every recorded value unchanged; `fit`'s summaries and variance pass shared with the new `LogisticFE.fixedPoints` | Merged (cb6f8c1) |
| 182 | Step 2, round D: chunked compensated sums (L = 256) for the logistic Schur complement and co-moments and for Cox's S₂ and information, after the specifications and ADR-0006 were amended; `GoldenRunsSuite` compares with a previous manifest under D-78's bounds; the manifest re-baselined (largest differences 9.0·10⁻¹⁶ at fixed points, 1.7·10⁻¹⁵ converged; counts identical); OI-38 closed | Merged (2138485) |
| 183 | Step 3's specification, the Cox weighted-Gram information (`docs/spec/cox/weighted-gram.md`), proposed as D-80: the identity with Efron ties and entry times, a two-pass algorithm with chunked sums, a new fixture case `lt-heavy-ties`; a sandbox probe (1.1 to 2.4 times faster than round 182's kernel; agreement 3.0·10⁻¹⁶ to 4.5·10⁻¹⁶) | Merged (44b9201) |
| 184 | D-80 approved (2026-11-22). Step 3's fixture: `lt-heavy-ties` (Efron ties with truncation), generated with the pinned reference environment, the existing Cox fixtures reproduced byte for byte; the case joins every Cox suite, the calibration (22 rows, all within class) and the golden runs (4 new runs, every recorded value unchanged) | Merged (2f084b5) |
| 185 | Step 2's exit recorded: on round 184's build, the heaviest pass's CPU per row is 2.25 to 2.66 times lower at 180 features (logistic pass A 30.4 to 37.2 µs, Cox evaluation 42.5 to 55.5 µs); at 100M rows logistic fits in 1,195.4 s and Cox in 986.0 s (OI-118 closed); rebuilt partitions reduced (OI-123 open) | Merged (f18e528) |
| 186 | Step 3's kernel: the Cox information in the weighted-Gram form (D-80), after the specifications and ADR-0006 were amended; round 182's kernel kept as a test reference (ℓ and U identical, information within 1e-13); exact-reference tests; the golden runs re-baselined under D-78 | Merged (c3bbc66) |
| 187 | Step 3's exit recorded: on round 186's build Cox evaluation needs 31.6 to 33.8 µs of CPU per row from 5M to 100M rows, 1.27 to 1.76 times less than on round 184's; Cox at 100M fits in 745.3 s (986.0 before); OI-125 opened (ℓ-only halvings, not built) | Merged (1ba99f6) |
| 188 | Step 4's specification, Cox per-time aggregates for strata larger than a block (`docs/spec/cox/per-time-aggregates.md`), proposed as D-81; OI-125 deferred to step 6 by the maintainer | Merged (64c8247) |
| 189 | D-81 approved (2026-11-23). Step 4's fixture: `lt-unstratified` (5,000 rows, unstratified, 60 days, truncation, weights, offsets), generated with the pinned reference environment, the existing Cox fixtures reproduced byte for byte; the case joins the Cox suites, the calibration (22 rows, all within class) and the golden runs (new runs, every recorded value unchanged) | Merged (b89f0d2) |
| 190 | Step 4's evaluation (D-81): Cox strata larger than a block on gridded times spread over blocks of their own and are evaluated from per-time aggregates in two passes; robust fits keep whole strata until round 191; specifications and ADR-0004 amended; existing golden runs unchanged, two aggregated runs added; OI-126 opened (pass 1's cost) | Merged (c74247a) |
| 191 | The baseline, residuals and robust variance of aggregated strata (D-81 §6): per-time totals on the driver give the baseline and each stratum's residual tables; blocks compute their rows' residuals from them; robust and clustered fits now aggregate, the budget counting residual tables | Merged (0814d9a) |
| 192 | Step 4's exit recorded: on round 191's build an unstratified 20M-row Cox fit at 180 features ran over 7,021 blocks and up to ten executors in 704.7 s (42.0 µs of CPU per row per evaluation, 1.24 times the stratified sweep); agreement with the sweep on the cluster awaits two runs | Merged (6da406d) |
| 193 | Step 4's exit complete: on the cluster, one unstratified stratum aggregated over 46 and 88 blocks gave the same log-likelihood as one block (1M × 20, 250,000 × 180); at those sizes aggregation cost 3.1 to 4.9 times the sweep's CPU per row (OI-126) | Merged (3daa2a5) |
| 194 | D-82 proposed: aggregate a Cox stratum only when its covariates exceed `CoxOptions.aggregateAboveBytes` (default 256 MiB), from step 4's exit measurements (`per-time-aggregates.md` §2a) | Merged (3a6c921) |
| 195 | D-82 approved and built: `CoxOptions.aggregateAboveBytes` (default 256 MiB), persisted in `CoxFitIO` format 7, and set by the run specification, Python and PerfJob; aggregation starts only above it; tests and golden runs that force aggregation set it to 0 | Merged (c3883fa) |
| 196 | Step 5's specification, logistic profile-likelihood Newton through SerBIN's reduced system (`docs/spec/logistic/profile-newton.md`), proposed as D-83: intercepts solved in the tasks, the β step from S⁻¹r, one pass per iteration, as an option; X-051 to register | Merged (dd6b96b) |
| 197 | D-83 approved. Step 5's fixture `lfe-zero-events` (30,000 rows, 600 providers, 22 without events by chance), generated with the pinned environment, the existing logistic fixtures reproduced byte for byte; pprof_py's default stops 0.6 to 1.4 short of the bound there (X-051); SerBIN passes it; golden runs added, every recorded value unchanged | Merged (6e8dce7) |
| 198 | X-051 registered as proposed (class C): with `newton = "profile"`, providers without events report the bound at the default tolerance, where pprof_py's and R pprof's SerBIN stop short; measured on `lfe-zero-events`. pprof_py's `at_bound` rule (C35) corrected in the specifications | Merged (1ae77cf) |
| 199 | X-051 approved, with its addendum on variances. Step 5's build: the profile-likelihood Newton as `LogisticOptions.newton = "profile"` (one `logistic.profile` pass per iteration, intercepts solved in the tasks, Δβ = S⁻¹r, the held intercepts settled at the final median's bound), persisted (format 6) and settable from the run specification, Python and PerfJob; tests against pprof_py at both tolerances; golden runs for the method, SerBIN's unchanged. Also fixes a provider-tests assertion that had failed on `lfe-zero-events` since round 197, when that suite was not run | Merged (ab26641) |
| 200 | Step 5's exit prepared: perf-runbook's "Comparing the logistic Newton methods" (points 2, 4, 8 and 10, `serbin,profile`), `03_perf`'s widget 6, and `scripts/compare_newton.py` (passes, pass CPU, T-coef and T-var with tolerances.conf's values; `--self-test`) | Merged (91012fa) |
| 201 | Step 5's exit measured on the cluster (points 2, 4, 8, 10; SerBIN against the profile method): the same fit (ℓ to the bit, T-coef worst ratio 2.9·10⁻⁶, R0), passes 37% to 50% fewer, Newton CPU 1.19 times less at 5M and equal at 4 iterations; OI-127 opened for the last pass's unused S and r | Merged (e8de432) |
| 202 | Round 201 corrected after the maintainer found that autoscaling took most of the first fits' time: the GC and task-time savings are no longer attributed to the method; the runbook asks for a fixed cluster and the order `serbin,profile,profile,serbin`; `compare_newton.py` compares fit times only on one fixed executor count. Applies after round 201 | Merged (11659c3) |
| 203 | The cluster held before each timed fit, since its size cannot be fixed: PerfJob's `--hold-executors n` (rounds of sleeping tasks until n executors are attached, asked again before the fit, recorded as `hold`), after statcompute's `hold_at` and D-22; `03_perf`'s widget 7; the runbook's "Holding the cluster" replaces round 202's fixed cluster; `compare_newton.py` lists each fit's executors | Merged (759ea70) |
| 204 | D-84 proposed (profile-newton.md §13, OI-127): a trial whose change in β is below `tol` gets a pass without S and r, tagged `logistic.profile-final`; results the same to the bit; a sandbox prototype's evidence, not committed | Merged (52f3b63) |
| 205 | D-84 approved and built: the profile method's last pass forms no S and r and is tagged `logistic.profile-final`; results the same to the bit (golden manifest unchanged); `compare_newton.py` counts the final pass; OI-127 closed | Merged (2c3cdcb) |
| 206 | Step 5's exit on the held cluster (perf-results.md, 2026-11-30): N1 to N4 on round 205's build, each method twice with the cluster held at 10 executors; the same fit to the bit; passes 5 against 8 or 10, Newton CPU 1.14 to 1.42 times less, fits 8% shorter at 50M; D-85 proposed at the maintainer's direction, SerBIN stays the default; OI-128 opened, the profile method's window on features far from zero, with a NumPy probe (profile-newton.md §15); the runbook's report collection | Merged (440d1ff) |
| 207 | D-85 approved (2026-11-30): SerBIN stays the default. D-86 proposed (profile-newton.md §16, OI-128): each trial's window re-centred at m − v·x̄ᵀΔβ, x̄ the features' mean; the probe gains shifted copies of lfe-degenerate and lfe-zero-events, where §3's window took 24 and 17 iterations and the re-centred one 6 | Merged (8154669) |
| 208 | D-86 approved (2026-11-30) and built: each trial's window centred at m − v·x̄ᵀΔβ, x̄ from the first pass's column sums (kernel, in-memory and Spark passes); six golden runs re-baselined, the profile method's on lfe-shifted, lfe-degenerate and lfe-zero-events, and the other 61 unchanged; on lfe-shifted 5 iterations at both tolerances, against 7 and 8; OI-128 closed | Merged (1d692cb) |
| 209 | Step 6's specification, internal scaling (`docs/spec/performance/step6-scaling.md`), proposed as D-87: for Cox, each stratum's η shifted by its largest offset and the covariates divided by their standard deviations; for the logistic methods, the features divided by theirs; results transformed back, the same iterates in exact arithmetic, aliasing on the scaled information and its condition number reported; built in two rounds | Delivered as a patch |

## Decisions and spikes

See the table above and DECISIONS.md. S-02's local part is complete; the remaining spikes are
listed under the exit criteria.

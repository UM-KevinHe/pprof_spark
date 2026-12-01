# Specification: Logistic fixed effects / profile-likelihood Newton through SerBIN's reduced system

- Status: **Approved** (2026-11-25, the maintainer) as D-83. The fixture is built in round 197 (§12). Step 5's exit is met (round 206, §12); the default
  is D-85's, approved on 2026-11-30 (§14). D-86, each trial's window re-centred, is built (round 208, §16).
- Decision references:
  - D-75: performance step 5, in the class "other iterates";
  - plan §6.3: a change of iterates is compared at convergence. The maintainer accepted on 2026-11-13 that lockstep
    parity with pprof_py would no longer apply to this method, while converged parity would.
  - D-78 and D-79: the golden runs.
- Parity matrix entry: logistic fixed effects keep T-coef and T-var at convergence. Lockstep parity does not apply to
  this method (§9).

## 1. Purpose and scope

Plan §4's step 5 (study §4.3) fits the logistic fixed-effect model by Newton's method on β alone. Each provider's
intercept is solved inside its task, and every iteration needs one pass where SerBIN (fixed-effect-estimation.md §6)
needs two.

**The same estimator.** SerBIN's Schur complement S is the profile log-likelihood's negative Hessian, so the model,
the objective, the fixed point and every output are SerBIN's. Only the path to the fixed point changes, so the
iterates are other iterates (D-75).

**An option.** The method is chosen by `LogisticOptions.newton = "profile"`. SerBIN, `"serbin"`, stays the default
until the cluster's measurement (§10) and the maintainer decide otherwise.

**Scope.** The fit of fixed-effect logistic models. Providers added after fitting (§8a), tests, measures and the
variance pass consume the fitted γ and β as they do now.

## 2. Notation

As fixed-effect-estimation.md §2:
- for each provider j: the score gⱼ, the information hⱼ, the cross information bⱼ, and x̄ⱼ = bⱼ/hⱼ;
- the centred sums Sⱼ = Σᵢ qᵢⱼ(xᵢⱼ − x̄ⱼ)(xᵢⱼ − x̄ⱼ)ᵀ and rⱼ = Σᵢ (xᵢⱼ − x̄ⱼ)(yᵢⱼ − nᵢⱼπᵢⱼ);
- S = Σⱼ Sⱼ and r = Σⱼ rⱼ.

The weight floor of §5 applies: qᵢⱼ is raised to 10⁻²⁰. The bound is B = `bound` (10). A provider is **bounded** when
its intercept sits at mₖ ∓ B, where mₖ is a median (§3).

## 3. The iteration

**Starting values**, as SerBIN's: β⁽⁰⁾ = 0, γⱼ⁽⁰⁾ = logit(Ȳ), and m₀ = logit(Ȳ).

**The pass at β, with the window's centre c.** For each provider j, in its task, in canonical row order:

1. **The intercept.** γⱼ(β) maximizes the provider's log-likelihood over [c − B, c + B], warm-started from its last γⱼ.
   - With no events, γⱼ = c − B; with only events, γⱼ = c + B. Neither has a finite root.
   - Otherwise it is found by scalar Newton on gⱼ(γ) = 0, with the information hⱼ(γ). Each step is clipped to the
     interval and halved while the provider's log-likelihood falls. The solve stops when the step's size is at most
     10⁻¹²·max(1, |γ|), or after 100 steps, which is counted and warned of.
   - The provider's log-likelihood is concave in γ, so the result is the root when it lies inside the interval, and
     the nearer end when it does not.
2. **The provider's sums** at (γⱼ(β), β), as SerBIN's pass A computes them: hⱼ, bⱼ, x̄ⱼ, Sⱼ, rⱼ and ℓⱼ.

The pass returns:
- S, r and ℓₚ(β) = Σⱼ ℓⱼ, reduced as pass A's partials are;
- the solved γ, m numbers, for the next pass's warm starts and median;
- with the first pass, the features' column sums and the row count, reduced as S is (D-86).

**The driver**, after a pass at β:
- **The step.** Δβ = S⁻¹r, by Cholesky with SerBIN's aliasing rule, and λ = rᵀΔβ.
- **The trial.** The pass at β + vΔβ, from v = 1, gives ℓₚ(β + vΔβ). The trial is accepted when either holds:
  - ℓₚ(β + vΔβ) − ℓₚ(β) ≥ s·v·λ;
  - 0 < s·v·λ ≤ 10⁻¹²·(1 + |ℓₚ(β)|).

  Otherwise v ← t·v and the pass runs again, with s = 0.01 and t = 0.6, as SerBIN's line search (§5). With
  `backtrack = false`, v = 1.
- **The next iteration.** An accepted trial's pass is the next iteration's, so an iteration without a rejected trial is
  one pass. The median for the next pass is that of the accepted pass's γ, over the fitted providers (§5's median).
- **The window's centre** (D-86, §16). The first pass, at β⁽⁰⁾, takes c = m₀. A trial at β + vΔβ takes
  c = m − v·x̄ᵀΔβ, with m the accepted pass's median and x̄ the features' mean over the fit's rows, from the first
  pass's sums. The intercepts move with β by about −x̄ᵀΔβ, so the window moves with them; in exact arithmetic a shift
  of the features then changes no iterate, as it changes none of SerBIN's.
- **Convergence.** Stop when the accepted step satisfies ‖vΔβ‖∞ < `tol` (10⁻⁸), as SerBIN's. The iteration cap and
  the non-convergence warnings are SerBIN's, counting outer iterations.

**After convergence.** The fit's γ is the accepted pass's, at the final β. `at_bound` flags, as now, every provider
without events or with only events, and any within 0.1 of the bound: pprof_py's rule since its C35. The variance
pass is SerBIN's, with π clipped to [10⁻¹⁰, 1 − 10⁻¹⁰] (§5).

## 4. Why the β step is SerBIN's reduced system

Write g_β for the plain score in β. For an interior provider gⱼ = 0, so rⱼ = g_β,ⱼ: there, the reduced right-hand side
is the profile gradient. For a bounded provider gⱼ ≠ 0, and rⱼ = g_β,ⱼ − x̄ⱼgⱼ.

SerBIN converges where r = 0, not where g_β = 0. The study measured g_β at 4·10⁻⁴ at pprof_py's converged estimate,
with 73 of 600 providers without events.
- A profile method stepping on the plain score would converge elsewhere: β 1.4·10⁻⁶ away, 2·10⁻⁵ standard errors.
  That is immaterial statistically, and far outside T-coef.
- Stepping on r instead, with interior intercepts solved exactly and bounded ones held at the bound, reaches SerBIN's
  fixed point. It matched pprof_py within 9·10⁻¹⁷ in β at a tolerance of 10⁻¹², in 5 outer iterations against
  SerBIN's 13.

**The median.** The bound in a pass uses the median of the previous pass's γ, because a task cannot know the median of
intercepts it has not solved. At convergence the two medians agree, and the fixed point is SerBIN's:
- interior providers at their roots;
- bounded providers at med(γ) ∓ B;
- r = 0.

## 5. Differences from SerBIN at the default tolerance (X-051)

**Tight tolerance.** Both methods reach the same fixed point (§4).

**Default tolerance, 10⁻⁸.** SerBIN stops when β has converged. Its providers without events may then not yet have
reached the bound. In the study's case their reported effects were up to 2.4 short of it, depending on when SerBIN
stopped.
- This method reports the bound itself, which is also what SerBIN reports at a tighter tolerance.
- β differed by 1.5·10⁻⁹, within the tolerance.
- The variances computed at the effects differ too: Var(β̂), the standard errors, and the held providers'
  Var(γ̂ⱼ). This addendum to X-051 was confirmed by the maintainer in round 199.
- The numbers of iterations differ.

These differences are registered as X-051 in the discrepancy round (§10). Interior providers' effects and β agree
within the classes.

**Measured on `lfe-zero-events`** (round 198). Between pprof_py's default and tight fits:
- the 22 providers without events differ by 0.61 to 1.40;
- ℓ differs by 0.0064 (8·10⁻⁷ relative), and AIC and BIC by 0.013;
- β differs by 4.8·10⁻¹⁰, and the other providers' effects by 1.2·10⁻⁹.

R pprof's SerBIN stops short in the same way, by up to 1.3988. The `at_bound` flags agree, since they include every
provider without events.

## 6. Distributed plan

**Per pass.**
- The tasks receive β, the window's centre and the previous γ: m numbers in the pass's function, as pass A receives γ now
  (OI-122).
- They return pass A's partials, reduced in groups (step 1), and the solved γ: m numbers, as pass B returns Δγ now.
  The first pass's partials also carry the features' column sums and the row count (D-86).

**Per iteration.** One pass, plus one per rejected trial. The last pass forms no S and r (§13, D-84). There is no
pass B and no Δγ. SerBIN takes two passes,
plus one per eight rejected step lengths.

**Compute per pass.**
- O(n·p²) for the centred sums, as pass A.
- O(n·p) per inner Newton step. The study measured about two inner steps per pass when warm-started, at 0.65 µs per
  row against pass B's 2.7.

**Layout.** ProviderLocal blocks, as now: a provider's rows are in one block, so its solve is local.

**Determinism.**
- The inner solves run in canonical row order with a fixed tolerance. Every sum is SerBIN's kernel's, so fits are
  bit-identical across partition counts and input orders for one layout (R0, DIST-6).
- Across layouts they agree within T-part (R1), as SerBIN's do.

## 7. Outputs

The fit's outputs are SerBIN's, with one difference: `iterations` counts outer iterations. The result also records the
total of inner Newton steps and the number of solves that reached the 100-step cap.

## 8. Edge cases

| Case | This method |
|---|---|
| A provider with no events, or only events | Held at the window's ends, c ∓ B, from the first pass; `zero_events` or `all_events`, and `at_bound`, as now |
| A provider whose finite root lies beyond the bound | The nearer end of [c − B, c + B]; `at_bound` |
| An inner solve reaching 100 steps | Its last γ is used; the fit warns with the count |
| One provider | As SerBIN's: m is its γ |
| `backtrack = false` | v = 1 |
| Aliasing, screening, validation | As SerBIN's |

## 9. Validation plan

- **Function level.** At fixed β, the pass's S, r and ℓ equal SerBIN's pass A at (γ(β), β), to the bit: they come
  from the same kernel. Interior providers' gⱼ is at most 10⁻¹⁰·hⱼ.
- **Converged parity** (plan §6.3), on every logistic fixture case:
  - at the tight tolerance, against pprof_py's and R's references, within T-coef and T-var, β, γ and the variances
    included;
  - at the default tolerance, against pprof_py's default references: β, the interior providers' effects and
    `at_bound` within their classes. The degenerate providers' effects, ℓ, AIC and BIC are taken from the tight
    references instead, and iteration counts are not compared (X-051).
- **Lockstep parity.** It does not apply, because the iterates differ (plan §6.3). SerBIN's lockstep tests stay for
  SerBIN.
- **Golden runs.** New runs pin the method on the fixture cases and on a synthetic multi-block case, with R0 at 1 and
  7 partitions. SerBIN's runs keep their bits.
- **A new fixture**, `lfe-zero-events`, like the study's case:
  - 30,000 rows, 600 providers, about 12% without events;
  - pprof_py's references at the default and a tight tolerance, from the pinned environment.

  At the default tolerance pprof_py stops short of the bound there, which shows X-051.
- **The cluster's exit** (plan §4):
  - passes and CPU per fit against step 2;
  - converged estimates within T-coef of SerBIN's, on the same points.

## 10. Rounds

1. **This specification** (round 196), for approval as D-83.
2. **The fixture.** `lfe-zero-events`, from the pinned environment, added to the logistic fixture suites. SerBIN must
   pass it as it passes the others.
3. **The discrepancy.** X-051 is registered with the fixture's evidence, and the default-tolerance comparisons of §9
   are written to allow it, for this method only.
4. **The build.**
   - The specification amendments first (NN-2): fixed-effect-estimation.md §6, §11 and §14.
   - Then `LogisticOptions.newton`, persisted by `LogisticFitIO` as a new field that older fits read as `"serbin"`.
   - Then the pass, the driver's loop, the tests of §9, new golden runs, and a sandbox measurement.
5. **The cluster's measurement** at step 5's exit.

## 11. For review

1. **The method (§3).** Intercepts solved in the tasks within the previous pass's median ∓ B; the β step from S⁻¹r;
   SerBIN's line search and convergence on ℓₚ.
2. **The default.** SerBIN stays the default until the exit's measurement.
3. **X-051 (§5).** At the default tolerance, providers without events report the bound.
4. **Validation and rounds** (§9, §10).

## 12. As built

**Round 197, the fixture.**
- **The case.** `lfe-zero-events` follows the study's probe (`docs/reviews/feasibility-probes/bound_check.py`):
  - 500 providers of 55 rows and 100 of 25, 30,000 rows;
  - intercepts drawn around −3.5, so event rates are low (2,615 events) and 22 providers have no events by chance.
- **Generation.**
  - `logistic_fixtures.py` gained two case options: `intercept`, whose default −0.5 leaves every other case's bits
    unchanged, and `natural_degenerate`.
  - A natural degenerate provider is named in the case like a designated one, after the data are written.
  - R pprof's sources and `poibin` 1.6 come from their pinned commits. The 25 files of the six existing logistic
    cases regenerated byte for byte.
- **X-051 shows in it.**
  - pprof_py's default fit stops after 9 iterations, with the 22 providers 0.61 to 1.40 short of the bound.
  - Its tight fit takes 13 iterations and puts them on it.
  - β agrees between the two within 4.8·10⁻¹⁰, and the other providers' effects within 1.2·10⁻⁹.
- **Departs from §9.** §9 expected about 12% of providers without events; the case has 22 of 600.
- **Earlier designs that failed.** Designating 73 providers without events, at 20 to 80 rows or at 11, did not show
  X-051: pprof_py's default reached the bound. The study's low event rates are what leave them short.
- **The `at_bound` question, resolved in round 198.** pprof_py flags all 22 `at_bound` at the default tolerance,
  although they are short of the bound. Its `at_bound` includes every provider without events or with only events
  (its C35), and SerBIN's code already does the same. The specification's text named only the second clause and is
  corrected.
- **Calibration and suites.** `docs/parity/logistic-calibration.md` gains the case's 36 rows, all within class.
  Every logistic fixed-effect suite takes the case from the manifest. The twelve suites run in round 197 passed it
  with SerBIN. `LogisticProviderTestsMoreSuite` was not among them, and one of its assertions failed on the case
  until round 199 fixed it (below).

**Round 198, the discrepancy.** X-051 is registered, class C, as proposed, with `lfe-zero-events`' measurements, for
the maintainer's sign-off. The default-tolerance comparisons of §9 are stated as the build's tests will make them.

**Round 199, the build.**
- **Numerics.**
  - `kernels.LogisticFE.profile` solves a block's intercepts as §3 says. Its inner Newton runs on the provider's rows
    with xᵀβ computed once; the information is floored at 10⁻²⁰, steps are clipped and halved, and solves stop at
    10⁻¹²·max(1, |γ|) or after 100 steps. It then calls `schur` at the solved intercepts, so its sums are pass A's to
    the bit.
  - `ProfileNewton.fit` runs the loop over `ProfilePasses`, with SerBIN's Armijo test, noise level and stopping rule,
    and returns SerBIN's result type with the inner counts.
- **Two choices made in the build.**
  - **The settle.** A pass bounds intercepts by the previous pass's median. So after the last pass, the intercepts
    the bound held are set to the median of the last pass's intercepts ∓ the bound, as SerBIN's clip leaves them.
    Without that step they sat 10⁻⁹ (tight) to 6·10⁻⁹ (default) from that bound. Held intercepts are extremes, so the
    median does not move.
  - **The shrink cap.** One trial shrinks at most 60 times, then its last pass is accepted. SerBIN's ladder ends
    because λ > 0, which a zero r would not give.
- **Engine.**
  - `LogisticOptions.newton`, `"serbin"` or `"profile"`, validated.
  - `SparkProfilePasses` makes the `logistic.profile` pass. Its group partials carry pass A's sums and the blocks'
    intercepts.
  - `LogisticFit` gains `innerSteps` and `cappedSolves`. `LogisticFitIO`, at format 6, keeps them with the method;
    versions 1 to 5 read as SerBIN with none.
  - The run specification's `fit.newton`, Python's `newton` and PerfJob's `--newton` choose the method.
- **Tests.**
  - `ProfileNewtonSuite`: SerBIN's fixed point at 10⁻¹²; pass A's sums to the bit; interior scores within 10⁻¹⁰·hⱼ;
    the bound at the default tolerance; fewer passes.
  - `LogisticProfileSuite`, over every logistic case:
    - at 10⁻¹³ against pprof_py's tight fit;
    - at the default against its default fit, with X-051's handling;
    - R0 and DIST-6 to the bit;
    - persistence and validation.
  - New golden runs pin the method.
- **A test fixed** (found by round 199's full run).
  - `LogisticProviderTestsMoreSuite` compares exact-test z with R's. Where R's exact tails are unreliable (X-024),
    beyond |z| = 5.2, it then required our |z| to exceed 37, assuming such values are extreme.
  - On `lfe-zero-events`, provider 446 has z of 5.53 to 5.90 by the alternative. Ours, pprof_py's and R's agree to six
    digits or more there.
  - The assertion now requires |z| > 37 only where R's z is infinite. Where R's z is finite it requires z beyond the
    reliable tail, with R's sign. The test fits with SerBIN, whose fits round 199's golden runs show unchanged to the
    bit, so the failure had been on `main` since round 197.

**Round 200, the exit's preparation.**
- `perf-runbook.md` gains "Comparing the logistic Newton methods", for step 2's exit points 2, 4, 8 and 10.
- `03_perf`'s widget 6 fits a point by each listed method.
- `scripts/compare_newton.py` compares the reports: passes, pass CPU, and T-coef and T-var with `tolerances.conf`'s
  values.
- In the sandbox, at 100,000 × 20, the profile estimates were within T-coef of SerBIN's at a worst ratio of
  7.3·10⁻⁸, largest |Δβ|/SE 9.9·10⁻¹⁵.

**Round 201, the exit** (perf-results.md, 2026-11-26). On the cluster, at 5M to 100M rows × 180 features:
- **The fit.** Log-likelihoods are identical to the bit, the estimates within T-coef of SerBIN's (worst ratio
  2.9·10⁻⁶), and R0 holds.
- **Passes.** 5 against 8 or 10.
- **CPU.** 1.19 times less where SerBIN took 5 iterations, and equal at 4, because a profile pass costs a pass A. The
  last pass forms S and r that nothing uses (OI-127).

**Round 206, the held comparison** (perf-results.md, 2026-11-30). On round 205's build each method fitted N1 to N4
twice, with the cluster held at 10 executors before each fit.
- **The fit.** As in round 201, to the bit: ℓ identical, the estimates within T-coef of SerBIN's (worst ratio
  2.9·10⁻⁶), and each method's two fits identical.
- **Passes and CPU.** 5 passes against 8 or 10. Newton CPU 1.14 to 1.17 times less at 4 iterations and 1.42 at 5; fit
  CPU 8% less, and 22% at 5M.
- **Fit time,** where every fit held 10 executors: 8% shorter at 50M, and 31% at 5M by the medians.
- **Step 5's exit is met.** The default is D-85's (§14), and OI-128 is §15.

## 13. D-84 (Accepted 2026-11-26; built in round 205): the last pass without S and r

**The problem** (OI-127). On the cluster (round 201), a profile pass costs what pass A does, 32 to 37 µs per row at 180
features, and pass B 7 to 8. So the profile method's 5 passes for 4 iterations cost about SerBIN's 4 pass A and 4 pass
B. The last of the 5 is the trial at the converged β, and it forms S and r that nothing uses.

**The rule.**
- A trial is **final** when its change in β, max over j of |βⱼ − β′ⱼ| computed as the loop computes its criterion
  (§3), is below `tol`; at most `tol` without backtracking. Accepted, such a trial ends the loop.
- Its pass solves the intercepts as §3 says, and forms ℓ and the score term from the same provider sums in the same
  order as pass A, but not S and r.
- The loop checks that no iteration follows such a pass. A final trial that is rejected is followed by a shorter one,
  which is final too.

**The same bits.**
- The last pass's S and r are never used: the iteration stops, the fit's intercepts come from the pass's solved ones
  (settled, §12), and the variance pass forms its own information.
- ℓ is formed by the same kernel in the same order, so Armijo's test decides exactly as before.
- Every output is therefore the same to the bit, and so are the iterates, X-051's behaviour and what a fit persists.

**The tag.** Such passes are tagged `logistic.profile-final`, so reports show their cost apart.

**The cost.**
- O(n·p) per row instead of O(n·p²), about pass B's.
- On round 201's figures: at 4 iterations, 4 full passes and 1 final against SerBIN's 4 pass A and 4 pass B, about
  4 × 36 + 7.5 ≈ 151 µs per row against 4 × (36 + 7.5) = 174, about 13% less Newton CPU. Where SerBIN takes 5
  iterations (5M), about 29% less.
- **The sandbox prototype** (one core, round 204, two runs of each method, alternating):
  - **200,000 × 180.** The final pass cost 2.2 to 2.8 µs per row, against a full pass's 11.6 to 12.0 and SerBIN's
    pass B 3.4. Newton CPU was 9.92 s against SerBIN's 14.59: 1.47 times less, against 1.32 without D-84 (round 199).
  - **1M × 20.** The final pass cost 0.47 to 0.49 µs per row, against 0.79 for a full pass and 0.70 to 0.73 for
    pass B. Newton CPU was 3.63 s against 4.99: 1.37 times less, against 1.34 without.
  - **The same fit.** Log-likelihoods are identical to the bit, and the estimates within T-coef of SerBIN's (worst
    ratios 9.2·10⁻⁸ and 1.1·10⁻⁸).

**Validation.**
- A numerics test: fits whose passes honour the request, and fits whose passes always form S and r, agree to the
  bit in β, intercepts, trace, iterations and inner steps, under the default, a tight tolerance, and no backtracking.
- The profile method's 15 golden runs keep their bits.
- `LogisticProfileSuite` passes as before.
- The sandbox measurement above; then the cluster's comparison with the hold: N1 to N4, widget 6
  `serbin,profile,profile,serbin`, widget 7 `10`.

**Rounds.**
1. This proposal (round 204). The prototype that gave the evidence is not committed.
2. After approval, the build: the prototype's code and tests, and `compare_newton.py` counting
   `logistic.profile-final` among the Newton passes.
3. The held cluster comparison.

**As built (round 205).**
- **The code.** Round 204's prototype, unchanged:
  - `kernels.LogisticFE.schur(…, moments)` and `profile(…, moments)`;
  - `ProfilePasses.solve(…, moments)`, the loop's final-trial test, and its guard;
  - `InMemoryProfilePasses`;
  - the engine's `ProfileSum(p, moments)` and `SparkProfilePasses`, which tags the pass `logistic.profile-final`.
- **The tests.** `ProfileNewtonSuite`'s bitwise test, and a `PerfJobSuite` test: a profile fit's report shows one
  `logistic.profile-final` pass, and as many `logistic.profile` passes as iterations.
- **The script.** `compare_newton.py` counts the final pass among the Newton passes.
- **Bits.** The golden manifest is unchanged.

**Measured on the cluster (round 206).** The final pass cost 4.6 to 4.9 µs per row, about 13% of a profile pass (once
6.6, at 100M). The profile method's Newton CPU was 1.14 to 1.17 times less than SerBIN's at 4 iterations and 1.42 at 5,
the 13% and 29% predicted.

## 14. D-85 (Accepted 2026-11-30): SerBIN stays the default

At step 5's exit the maintainer chose to keep SerBIN as the default (2026-11-30). D-85 records it, and he approved it as
written the same day.

**The rule.** `LogisticOptions.newton` keeps `"serbin"` as its default, and so do the run specification, Python and
PerfJob. The profile method stays an option, chosen with `newton = "profile"` (D-83).

**The reasons.**
- SerBIN's default output stays pprof_py's, in lockstep. At the default tolerance its providers without events stop
  where pprof_py's do, where the profile method reports the bound (X-051).
- On the exit's points, which have features near zero and no provider at the bound, the profile method's gain was
  moderate: Newton CPU 12% to 14% less at 4 iterations, and fits 8% shorter at 50M (perf-results.md, 2026-11-30).
- Its iterations depend on the data. In the golden runs it takes half SerBIN's where providers sit at the bound, 5
  against 10 on `lfe-degenerate` and 9 on `lfe-zero-events`, and as many on four cases, but 7 against 5 on
  `lfe-shifted`, whose features lie far from zero (§15).

**What changes.** No code: SerBIN is the default already. §11's item 2 is settled.

**Afterwards.** The question can return once §15's window is remedied, or after step 6's internal scaling.

## 15. The window on features far from zero (OI-128)

**The finding.** In the golden runs the profile method takes 7 iterations on `lfe-shifted` at the default tolerance
(8 at 10⁻¹³), where SerBIN takes 5 (6). On `lfe-base`, the same design without the shift, both take 5. In exact
arithmetic neither method's iterates depend on a shift s of the features: it turns γⱼ into γⱼ − sᵀβ and leaves ℓ and
ℓₚ(β) unchanged. SerBIN's count is indeed unchanged, so the profile method's extra iterations come from its window.

**The cause.** A pass solves each intercept within m ∓ B, m the median of the accepted pass's intercepts (§3). When the
features lie far from zero the intercepts move with β, by about −x̄ᵀΔβ, x̄ the features' mean. On `lfe-shifted` x̄ is
about (50, −30, 0.37), and the first full step moves the median intercept from 0.02 to −29.6. Every provider is then
held at m − B, ℓₚ is understated, the trial fails Armijo's test, and the step shrinks until the move fits within B. The
exit's points have features near zero, so they could not show it.

**A probe**, `probes/profile_window.py`, writes §3's iteration in NumPy; it is not the engine's code. It gives the
engine's 5 iterations on the five other Bernoulli cases. On `lfe-shifted` §3's window gives 9 iterations and 25 passes,
15 of them rejected trials, where the engine's golden run took 7 iterations. Re-centring each trial's window at
m − v·x̄ᵀΔβ gives 5 iterations and 6 passes, as on `lfe-base`, at the same fixed point, and leaves the other cases'
counts unchanged. "Held" counts interior intercepts held at the window's edge, over all passes:

| Case | x̄ | §3's window: iterations, passes, rejected, held | Re-centred | max abs Δβ | Δℓ |
|---|---|---|---|---|---|
| lfe-base | (0.00, -0.18, 0.37) | 5, 6, 0, 0 | 5, 6, 0, 0 | 1.1e-16 | 0.0e+00 |
| lfe-shifted | (50.00, -30.18, 0.37) | 9, 25, 15, 428 | 5, 6, 0, 0 | 8.3e-12 | 1.1e-13 |
| lfe-many | (-0.00, -0.25, 0.40) | 5, 6, 0, 0 | 5, 6, 0, 0 | 8.9e-16 | 1.8e-12 |
| lfe-clustered | (0.03, -0.25, 0.38) | 5, 6, 0, 0 | 5, 6, 0, 0 | 6.4e-15 | 2.3e-13 |
| lfe-degenerate | (-0.03, -0.18, 0.40) | 5, 6, 0, 0 | 5, 6, 0, 0 | 5.9e-12 | 3.4e-13 |
| lfe-zero-events | (0.01, -1.74, 0.40) | 5, 6, 0, 0 | 5, 6, 0, 0 | 2.1e-12 | 2.2e-11 |

**Next.** D-86 (§16), approved and built in round 208, closed OI-128.

## 16. D-86 (Accepted 2026-11-30; built in round 208): each trial's window re-centred (OI-128)

**The rule.** A trial at β + vΔβ solves the intercepts within c ∓ B, where c = m − v·x̄ᵀΔβ, in place of m ∓ B:
- m is the median of the accepted pass's intercepts, as in §3;
- x̄ is the features' mean over the fit's rows, each row counted once. It is computed once per fit: the first pass's
  partials carry the p column sums and the row count, reduced in block order as its other sums are;
- the first pass, at β⁽⁰⁾, keeps m₀.

Everything else in §3 stays: the warm starts, the inner Newton and its clipping to the interval, the providers without
events or with only events held at the interval's ends (c ∓ B in a trial), Armijo's test, the stopping rule, the settle
after convergence (§12) and D-84's final pass.

**Why.** With the intercepts' scores held at zero, a step Δβ moves provider j's intercept by about −x̄ⱼᵀΔβ, x̄ⱼ its own
features' mean weighted by its information, which is how SerBIN's update moves γ. Where the features share a common
offset, as ages in years would, or `lfe-shifted`'s +50 and −30, the median intercept moves by about −x̄ᵀΔβ. c follows
that move, where m lags it by the whole move. With features near zero x̄ᵀΔβ is small, and c is nearly m.

**Its limit.** c predicts from the overall mean. Where a minority of providers have features far from the rest, it can
miss the median's move; the window then holds intercepts as §3's does, with the same fallback of rejected trials and
shorter steps. Centring on each provider's predicted intercept would avoid that, but needs m·p numbers on the driver.

**The evidence.** The probe of §15, NumPy and not the engine's code, gains two rows in round 207: copies of
`lfe-degenerate` and `lfe-zero-events` with their first two features moved by +50 and −30.

| Case | §3's window: iterations, passes | Re-centred |
|---|---|---|
| The five unshifted Bernoulli cases | 5, 6 | 5, 6 |
| `lfe-shifted` | 9, 25 | 5, 6 |
| `lfe-degenerate`, shifted | 24, 51 | 6, 7 |
| `lfe-zero-events`, shifted | 17, 40 | 6, 7 |

- **The same fixed point,** within the default tolerance: |Δβ| at most 1.4·10⁻⁹ between the two windows.
- **Against SerBIN.** Its iterates do not depend on a shift (its count on `lfe-shifted` is `lfe-base`'s), and it takes
  10 and 9 iterations on `lfe-degenerate` and `lfe-zero-events` at the default tolerance, so at least 20 and 18 passes.
  Re-centred, the profile method makes fewer passes than SerBIN on every row above; with §3's window it makes more on
  the three shifted ones.

**What stays.** The fixed point (§4); X-051, since the settle puts providers without events at the final median − B;
SerBIN; and determinism: x̄ is reduced in block order, so fits stay bit-identical across partition counts (R0, DIST-6).

**What changes.** The profile method's iterates where the window binds or holds providers at the bound. Its golden runs
change on `lfe-shifted`, `lfe-degenerate` and `lfe-zero-events`, at both tolerances, and are re-baselined under plan
§6.3: compared at convergence, within T-coef and T-var. Where no provider is held and the window never binds, c moves
the interval without touching any solve, so the other runs should keep their bits; the build will show whether they do.

**Cost.** p + 1 numbers in the first pass's partials, and one dot product per trial.

**As built (round 208).**
- §3 and §6 amended first (NN-2), with §7's table.
- `kernels.LogisticFE.profile` takes the window's centre and, with `means`, returns the block's column sums
  (`columnSums`: compensated, in canonical row order). `ProfilePasses.solve` takes the centre and `means`, and
  `ProfilePass` carries the sums and the row count. `ProfileNewton.fit` asks the first pass for them and centres each
  trial's window at m − v·x̄ᵀΔβ.
- `SparkProfilePasses`' first pass folds the column sums and the rows with pass A's partials in reduction groups
  (`ProfileSum`), and reduces them in block order, as S is.
- **The golden runs.** Six changed, the expected ones: the profile method's on `lfe-shifted`, `lfe-degenerate` and
  `lfe-zero-events`, at both tolerances; the other 61 kept their bits. On `lfe-shifted` its iterations fell from 7 to 5
  at the default tolerance (SerBIN's 5) and from 8 to 5 at the tight one (SerBIN's 6); the other changed runs kept
  theirs. Between the old bits and the new, the estimates moved by at most 1.4·10⁻¹⁵, the intercepts by 3.0·10⁻¹², the
  standard errors by 7.4·10⁻¹⁶ and the intercepts' variances by 1.4·10⁻¹², far inside T-coef and T-var (plan §6.3).
- **Tests.** `ProfileNewtonSuite`: the first pass's sums and row count; a shift of the features by +50 and −30 keeps
  the iterations and passes at both tolerances, and moves only the intercepts. `LogisticProfileSuite`: on
  `lfe-shifted` the profile method takes no more iterations than SerBIN, at either tolerance.

**The alternative.** Step 6's internal scaling, if it centres the features, removes a common offset for both methods.
Its scope is not yet decided, and it changes the summation of both models.

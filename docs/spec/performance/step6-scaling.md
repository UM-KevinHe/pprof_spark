# Performance step 6: internal scaling (OI-66)

- Status: **Proposed** (round 209) as D-87, for the maintainer's approval.
- Plan: `plan.md` §4, step 6: internal scaling (OI-66); a sparse Gram if the covariates warrant it; whether a
  wide-model mode is wanted. This specification takes the first item; §8 puts the other two to the maintainer.
- Models: the Cox fit (`CoxPH`) and the provider fixed-effect logistic fit (`LogisticFE`, SerBIN and the profile
  method). The linear and random-effects models are not changed (§5).

## 1. What fails now

OI-66 records F-03: the Cox fit has no per-stratum shift of η, no covariate scaling and no condition estimate, all of
which PROJECT_CONTEXT §8.3 describes.
- **Offsets far from zero.** A common offset of 710 overflows exp(η), one of −800 underflows every risk to zero, and
  −745 gives a wrong estimate reported as not converged. The partial likelihood does not depend on a constant added to
  η within a stratum, so each of these fits should equal the fit without the offset.
- **Unequal scales.** A covariate whose scale is 10⁶ times another's makes the information's diagonal entries differ by
  10¹². Cholesky's rule, a pivot below `toler.chol` times the largest diagonal entry, then reports the smaller column
  as aliased.
- **No condition estimate.** Nothing reports how near the information is to singular.
- **Logistic.** The same scale problem reaches the reduced system S of SerBIN and the profile method, whose aliasing
  follows the same rule. Location is not a problem there: pass A centres the features within providers, and the
  intercepts take the rest.

The feasibility study measured the gain on its correlated design (§5.1): standardizing the columns took the
information's condition number from 3.7·10⁵ to 34, with no extra pass and the same estimates apart from rounding.

## 2. The rule

**Cox.**
- **The shift.** Each stratum's η is shifted by c_s, the largest offset among its rows: the kernels form exp(η − c_s)
  where they now form exp(η). c_s is computed once per fit, with the working set, as an exact maximum, so it is the same
  for every partition count. It is exact for the fit: ℓ, U and I do not depend on it. A row whose η − c_s lies below
  the smallest exponent gets a risk of zero, as the smaller terms of a log-sum-exp do.
- **The scale.** The covariates stay centred as now (`center`, with its per-column choice) and are also divided by
  their standard deviations: x̃ = (x − center)/s. The fit runs on β̃ = s·β, element by element.

**Logistic.**
- **The scale.** The features are divided by their standard deviations, x̃ = x/s, and not centred: the intercepts keep
  their meaning. SerBIN and the profile method run on β̃ = s·β. The profile method's window (§3 of `profile-newton.md`,
  D-86) is unchanged, since x̃̄ᵀΔβ̃ = x̄ᵀΔβ.

**Both.**
- **s** is each column's standard deviation over the rows the fit uses, each row counted once, computed before the
  first Newton pass in a pass the fit already makes where one exists (for Cox, the pass that forms `center`). A column
  with s = 0 keeps s = 1, and the aliasing rule finds it as now. Any positive scale gives the same estimates; s only
  sets the rounding.
- **Every reported quantity is transformed back.** β = β̃/s, and V = S⁻¹ṼS⁻¹ with S = diag(s); the standard errors,
  intervals, tests and everything derived from them follow from β and V. For Cox, the baseline hazard is formed from
  the shifted risk sums and multiplied by exp(−c_s) within each stratum, as exp(log Ĥ − c_s) so that no intermediate
  overflows, at the same reference point as now. Residuals form their risk scores with the same shift.
- **The same iterates.** Newton's step does not depend on the parametrization β̃ = Sβ, the line searches use ℓ, which
  does not either, and each stopping test uses a quantity that does not: Cox's relative change in ℓ, as now, and for
  SerBIN and the profile method the change in β in the original units, Δβ = S⁻¹Δβ̃. In exact arithmetic every fit
  then takes the iterates it takes now; in floating point its last bits change.
- **Aliasing** is judged on the scaled information, Ĩ = S⁻¹IS⁻¹ for Cox and S̃ for the logistic methods, with the same
  rule and tolerance. A column now aliased only for its scale is then estimated; a column aliased for its values,
  collinear or constant, still is not.
- **The condition estimate.** κ₁ = ‖Ĩ‖₁·‖Ĩ⁻¹‖₁, the 1-norm condition number of the scaled information at the estimate
  over the columns not aliased, from the information and the covariance the fit already forms: p² operations, once. It
  is reported with the fit and persisted: Cox fit format 8, logistic 7, and fits of earlier formats read without it.

## 3. Exactness and parity

- **Class.** The same estimates in exact arithmetic, and the same iterations: the last bits change in every Cox and
  logistic fit. SerBIN's lockstep parity with pprof_py holds as now, iteration by iteration within the T-classes.
- **Golden runs.** Every Cox and logistic run changes its bits. They are re-baselined under plan §6.3, compared value
  by value with D-78's comparison, and the fixtures are re-compared with their references under T-coef, T-var and T-fn.
- **NUM-2 evidence.** OI-66's cases become tests: offsets of 710, −745 and −800 give the fit without the offset, within
  T-coef; a column scaled by 10⁶ is not aliased, and its estimate is the unscaled one divided by 10⁶; κ₁ is reported.

## 4. Cost

In the kernels, one more multiplication per covariate per row (x̃ = (x − c)·(1/s)), against p² per row for the
information, and one subtraction per row for the shift. s comes from a pass the Cox fit already makes, and for the
logistic fit from the working set's build, or one more pass where that is not possible. κ₁ costs p² once per fit.

## 5. Not changed

- **The linear models** keep the within condition estimate of slice 3a, and OI-61 (a TSQR path) stays deferred: it is
  wanted only if conditioning defeats scaling.
- **OI-125**, the ℓ-only evaluation of halved Cox steps, stays deferred: no golden-run profile or cluster run has shown a
  halving.
- **The random-effects models.**

## 6. The build, in two rounds (plan §4)

1. **Cox.** The shift in `CoxStratum`, `CoxAggregates` and `CoxResiduals`, and in the baseline; the scale beside
   `center` in the same kernels; the transformation back in `CoxPH`; aliasing on Ĩ; κ₁; `CoxFitIO` format 8. OI-66's
   cases as tests; the Cox golden runs re-baselined.
2. **Logistic.** The scale in `kernels.LogisticFE`'s passes (SerBIN's A and B, the profile pass and its final pass);
   the stopping test in the original units; aliasing on S̃; κ₁; `LogisticFitIO` format 7. The lockstep tests unchanged;
   the logistic golden runs re-baselined.

Each round amends this specification as built first (NN-2), runs every suite of the modules it changes, and
compares the golden runs value by value. PROJECT_CONTEXT §8.3 ("scaled when poorly conditioned") is amended at the
next revision to say that the covariates are always scaled.

## 7. For review

1. **Always scaled,** not only when poorly conditioned, as §8.3 has it: a threshold would make results depend on where it
   lies, and the study found no cost.
2. **The largest offset per stratum, once per fit,** rather than the largest η in each pass: it needs no pass and covers
   OI-66's cases. A stratum whose centred, scaled x̃ᵀβ̃ reaches about 700 would still overflow; no fit with realistic
   hazard ratios comes near.
3. **Standard deviations** rather than R's mean absolute deviations: any positive scale gives the same estimates.
4. **Aliasing on the scaled information.** Where a reference judges aliasing on unscaled data, a column aliased there
   only for its scale is estimated here. If a fixture shows it, it is recorded as a class-C discrepancy.
5. **Every Cox and logistic golden run re-baselined.**

## 8. The other two items of step 6

They need the maintainer's data and wishes, and are asked after D-87:
- **A sparse Gram** pays only if most covariate values are zero, as with rare binary indicators. On a production fit,
  the average share of non-zero covariates per row would decide it; that figure can be measured without any data
  leaving the maintainer's environment.
- **A wide-model mode**, p in the thousands: the study found the representative workload well below that, and called
  such a mode a separate project. Whether it is wanted is the maintainer's question.

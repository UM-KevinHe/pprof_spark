"""OI-128 probe: the profile method's window on features far from zero (profile-newton.md §15).

§3's iteration written in NumPy, not the engine's code and not part of the build. Each pass solves every
provider's intercept within m ∓ B, m the median of the accepted pass's intercepts, and the driver steps
Δβ = S⁻¹r with SerBIN's Armijo test (s = 0.01, t = 0.6, at most 60 shrinks). The same iteration then runs with
each trial's window re-centred at m − v·x̄ᵀΔβ, x̄ the features' mean over all rows.

Run from the repository's root (NumPy needed): python3 docs/spec/logistic/probes/profile_window.py
It reads the Bernoulli cases of fixtures/logistic (lfe-binomial has trials and is left out), and two shifted copies
made in memory: lfe-degenerate and lfe-zero-events with their first two features moved by +50 and −30, as lfe-shifted's
are (round 207).
"""
import csv
import math
import os

import numpy as np

CASES = [(name, name, None) for name in
         ["lfe-base", "lfe-shifted", "lfe-many", "lfe-clustered", "lfe-degenerate", "lfe-zero-events"]]
CASES += [(name + ", shifted", name, (50.0, -30.0, 0.0)) for name in ["lfe-degenerate", "lfe-zero-events"]]
BOUND, TOL, ARMIJO, SHRINK, MAX_SHRINKS, NOISE = 10.0, 1e-8, 0.01, 0.6, 60, 1e-12


def load(case, shift=None):
    with open(os.path.join("fixtures", "logistic", case, "input.csv"), encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    names = [k for k in rows[0] if k.startswith("x")]
    provider = np.array([int(r["provider"]) for r in rows])
    y = np.array([float(r["y"]) for r in rows])
    x = np.array([[float(r[k]) for k in names] for r in rows])
    if shift is not None:
        x = x + np.array(shift)
    return provider, y, x


def intercept(x, y, beta, low, high, start):
    """The maximizer of the provider's log-likelihood over [low, high]: the root, or the nearer end."""
    events = y.sum()
    if events == 0:
        return low, False
    if events == len(y):
        return high, False
    eta = x @ beta

    def score(g):
        return events - np.sum(1.0 / (1.0 + np.exp(-(g + eta))))

    if score(low) <= 0:
        return low, True
    if score(high) >= 0:
        return high, True
    a, b, g = low, high, min(max(start, low), high)
    for _ in range(200):
        mu = 1.0 / (1.0 + np.exp(-(g + eta)))
        s, h = events - mu.sum(), np.sum(mu * (1.0 - mu))
        a, b = (g, b) if s > 0 else (a, g)
        new = g + s / h if h > 0 else 0.5 * (a + b)
        if not a < new < b:
            new = 0.5 * (a + b)
        if abs(new - g) <= 1e-13 * max(1.0, abs(g)):
            return new, False
        g = new
    return g, False


def solve(groups, x, y, beta, centre, warm):
    """One pass: S, r, ℓ, the intercepts, and how many interior providers the window held."""
    p = x.shape[1]
    s_mat, r, loglik, gamma, held = np.zeros((p, p)), np.zeros(p), 0.0, {}, 0
    for j, rows in groups.items():
        g, at_edge = intercept(x[rows], y[rows], beta, centre - BOUND, centre + BOUND, warm[j])
        held += int(at_edge)
        eta = g + x[rows] @ beta
        mu = 1.0 / (1.0 + np.exp(-eta))
        w = mu * (1.0 - mu)
        xw = (w[:, None] * x[rows]).sum(0)
        h = w.sum()  # 0 where a provider held far beyond its root has every μ at 0 or 1: its term is 0
        s_mat += (x[rows].T * w) @ x[rows] - (np.outer(xw, xw) / h if h > 0 else 0.0)
        r += ((y[rows] - mu)[:, None] * x[rows]).sum(0)
        loglik += np.sum(y[rows] * eta - np.logaddexp(0.0, eta))
        gamma[j] = g
    return s_mat, r, loglik, gamma, held


def fit(case, recentre, shift=None):
    provider, y, x = load(case, shift)
    groups = {j: np.where(provider == j)[0] for j in np.unique(provider)}
    xbar = x.mean(0)
    beta = np.zeros(x.shape[1])
    m = math.log(y.mean() / (1.0 - y.mean()))
    s_mat, r, loglik, gamma, held = solve(groups, x, y, beta, m, {j: m for j in groups})
    passes, rejected, iterations = 1, 0, 0
    while iterations < 100:
        m = float(np.median(list(gamma.values())))
        step = np.linalg.solve(s_mat, r)
        lam, v, shrinks = r @ step, 1.0, 0
        while True:
            centre = m - v * (xbar @ step) if recentre else m
            trial = solve(groups, x, y, beta + v * step, centre, gamma)
            passes += 1
            held += trial[4]
            predicted = ARMIJO * v * lam
            if trial[2] - loglik >= predicted or 0 < predicted <= NOISE * (1 + abs(loglik)) or shrinks >= MAX_SHRINKS:
                break
            v *= SHRINK
            shrinks += 1
            rejected += 1
        beta = beta + v * step
        s_mat, r, loglik, gamma = trial[:4]
        iterations += 1
        if np.max(np.abs(v * step)) < TOL:
            break
    return {"iterations": iterations, "passes": passes, "rejected": rejected, "held": held, "loglik": loglik,
            "beta": beta, "xbar": xbar}


def main():
    print("| Case | x̄ | §3's window: iterations, passes, rejected, held | Re-centred | max abs Δβ | Δℓ |")
    print("|---|---|---|---|---|---|")
    for label, case, shift in CASES:
        a, b = fit(case, recentre=False, shift=shift), fit(case, recentre=True, shift=shift)
        xbar = ", ".join(f"{v:.2f}" for v in a["xbar"])
        print(f"| {label} | ({xbar}) | {a['iterations']}, {a['passes']}, {a['rejected']}, {a['held']} | "
              f"{b['iterations']}, {b['passes']}, {b['rejected']}, {b['held']} | "
              f"{np.max(np.abs(a['beta'] - b['beta'])):.1e} | {abs(a['loglik'] - b['loglik']):.1e} |")


if __name__ == "__main__":
    main()

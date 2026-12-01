package pprof.spark.numerics

import java.util.SplittableRandom

import munit.FunSuite
import pprof.spark.numerics.kernels.LogisticFE

/** Profile-likelihood Newton (docs/spec/logistic/profile-newton.md §9, D-83) on blocks held in memory: SerBIN's fixed
  * point at a tight tolerance, pass A's sums at the solved intercepts, the bound for providers without events at the
  * default tolerance (X-051), and fewer passes than SerBIN.
  */
class ProfileNewtonSuite extends FunSuite {

  /** One block of providers with low event rates, so some have no events by chance. */
  private def block(sizes: Seq[Int], p: Int, seed: Long): LogisticFE.Rows = {
    val rng = new SplittableRandom(seed)
    val starts = sizes.scanLeft(0)(_ + _).init.toArray
    val total = sizes.sum
    val x = Array.fill(total * p)(math.rint(rng.nextGaussian() * 64) / 64)
    val beta = Array.tabulate(p)(j => if (j % 2 == 0) 0.4 else -0.3)
    val y = new Array[Double](total)
    var r = 0
    sizes.foreach { size =>
      val g = -3.0 + 0.5 * rng.nextGaussian()
      (0 until size).foreach { _ =>
        var eta = g
        (0 until p).foreach(j => eta += x(r * p + j) * beta(j))
        y(r) = if (rng.nextDouble() < LogisticFE.sigmoid(eta)) 1.0 else 0.0
        r += 1
      }
    }
    LogisticFE.Rows(starts, y, Array.fill(total)(1.0), x, p)
  }

  private val p = 3
  private val blocks: Seq[LogisticFE.Rows] =
    (0 until 3).map(b => block((0 until 20).map(k => 20 + (7 * k + 11 * b) % 41), p, 40L + b))

  private def eventsOf(rows: LogisticFE.Rows): Seq[Double] =
    (0 until rows.providers).map(k => (rows.start(k) until rows.end(k)).map(rows.y).sum)

  private val events = blocks.flatMap(eventsOf)
  private val degenerate = events.indices.filter(k => events(k) == 0.0).toSet
  private val start = {
    val yBar = blocks.map(_.y.sum).sum / blocks.map(_.y.length).sum
    Array.fill(events.size)(StrictMath.log(yBar / (1.0 - yBar)))
  }

  test("the data have providers without events") {
    assert(degenerate.size >= 3, s"only ${degenerate.size} providers without events")
  }

  test(
    "at a tight tolerance the profile fit reaches SerBIN's fixed point, bounded providers included"
  ) {
    val options = SerbinOptions(tol = 1e-12)
    val serbin = Serbin.fit(start, new Array[Double](p), new InMemorySerbinPasses(blocks), options)
    val profile = ProfileNewton
      .fit(start, new Array[Double](p), new InMemoryProfilePasses(blocks), options)
      .result
    assert(serbin.converged && profile.converged)
    profile.beta.indices.foreach { j =>
      val d = math.abs(profile.beta(j) - serbin.beta(j))
      assert(d <= 1e-10 + 1e-8 * math.abs(serbin.beta(j)), s"beta $j differs by $d")
    }
    val median = Serbin.median(profile.gamma)
    profile.gamma.indices.foreach { k =>
      val d = math.abs(profile.gamma(k) - serbin.gamma(k))
      assert(d <= 1e-8, s"gamma $k differs by $d")
      if (degenerate(k))
        assert(
          math.abs(profile.gamma(k) - (median - 10.0)) <= 1e-9,
          s"gamma $k: ${profile.gamma(k)}, bound ${median - 10.0}"
        )
    }
  }

  test("a pass gives pass A's sums at the solved intercepts, and interior scores near zero") {
    val beta = Array(0.35, -0.25, 0.3)
    val bounds = blocks.map(_ => 10.0)
    blocks.zip(bounds).foreach { case (rows, bound) =>
      val warm = Array.fill(rows.providers)(-3.0)
      val part = LogisticFE.profile(rows, warm, beta, -3.0, bound)
      val direct = LogisticFE.schur(rows, part.gamma, beta)
      assertEquals(part.schur.packed.toSeq, direct.packed.toSeq)
      assertEquals(part.schur.rhs.toSeq, direct.rhs.toSeq)
      assertEquals(part.schur.loglik, direct.loglik)
      val terms = LogisticFE.terms(rows, part.gamma, beta)
      eventsOf(rows).indices.foreach { k =>
        if (eventsOf(rows)(k) > 0.0)
          assert(
            math.abs(terms.scoreGamma(k)) <= 1e-10 * terms.infoGamma(k),
            s"provider $k: score ${terms.scoreGamma(k)}, information ${terms.infoGamma(k)}"
          )
      }
    }
  }

  test(
    "at the default tolerance, providers without events sit at the bound (X-051), in fewer passes than SerBIN"
  ) {
    val serbinPasses = new InMemorySerbinPasses(blocks)
    val serbin = Serbin.fit(start, new Array[Double](p), serbinPasses, SerbinOptions())
    val passes = new InMemoryProfilePasses(blocks)
    val profile = ProfileNewton.fit(start, new Array[Double](p), passes, SerbinOptions())
    assert(profile.result.converged)
    val median = Serbin.median(profile.result.gamma)
    degenerate.foreach { k =>
      val g = profile.result.gamma(k)
      assert(math.abs(g - (median - 10.0)) <= 1e-12, s"gamma $k: $g, bound ${median - 10.0}")
    }
    // SerBIN makes a pass A and at least one pass B per iteration.
    assert(
      passes.count < 2 * serbin.iterations,
      s"profile ${passes.count} passes, SerBIN ${serbin.iterations} iterations"
    )
    assertEquals(profile.capped, 0)
  }

  test("D-84: passes without S and r once the step is below tol give the same fit to the bit") {
    def bits(values: Array[Double]): Seq[Long] =
      values.toSeq.map(java.lang.Double.doubleToRawLongBits)
    final class Counted(inner: ProfilePasses, force: Boolean) extends ProfilePasses {
      var light = 0
      def solve(
          gamma: Array[Double],
          beta: Array[Double],
          centre: Double,
          bound: Double,
          moments: Boolean,
          means: Boolean
      ) = {
        if (!moments) light += 1
        inner.solve(gamma, beta, centre, bound, moments || force, means)
      }
    }
    for (
      options <- Seq(SerbinOptions(), SerbinOptions(tol = 1e-12), SerbinOptions(backtrack = false))
    ) {
      val honoured = new Counted(new InMemoryProfilePasses(blocks), force = false)
      val forced = new Counted(new InMemoryProfilePasses(blocks), force = true)
      val a = ProfileNewton.fit(start, new Array[Double](p), honoured, options)
      val b = ProfileNewton.fit(start, new Array[Double](p), forced, options)
      assert(honoured.light >= 1, s"$options: no pass without S and r")
      assertEquals(bits(a.result.beta), bits(b.result.beta))
      assertEquals(bits(a.result.gamma), bits(b.result.gamma))
      assertEquals(a.result.trace, b.result.trace)
      assertEquals(
        (a.result.iterations, a.result.converged, a.innerSteps),
        (b.result.iterations, b.result.converged, b.innerSteps)
      )
    }
  }

  test(
    "D-86: the first pass gives the features' column sums and the row count; the others do not"
  ) {
    val passes = new InMemoryProfilePasses(blocks)
    val first = passes.solve(start, new Array[Double](p), Serbin.median(start), 10.0, means = true)
    assertEquals(first.rows, blocks.map(_.y.length).sum.toLong)
    (0 until p).foreach { j =>
      val direct = blocks.flatMap(b => b.y.indices.map(r => b.x(r * p + j))).sum
      val d = math.abs(first.featureSums(j) - direct)
      assert(
        d <= 1e-9 * math.max(1.0, math.abs(direct)),
        s"feature $j: ${first.featureSums(j)} against $direct"
      )
    }
    val other = passes.solve(start, new Array[Double](p), Serbin.median(start), 10.0)
    assert(other.featureSums.isEmpty && other.rows == 0L)
  }

  test(
    "D-86: shifting the features keeps the iterations and passes, and moves only the intercepts"
  ) {
    val shift = Array(50.0, -30.0, 0.0)
    val shifted =
      blocks.map(b => b.copy(x = Array.tabulate(b.x.length)(i => b.x(i) + shift(i % p))))
    for (options <- Seq(SerbinOptions(), SerbinOptions(tol = 1e-12))) {
      val plainPasses = new InMemoryProfilePasses(blocks)
      val shiftedPasses = new InMemoryProfilePasses(shifted)
      val plain = ProfileNewton.fit(start, new Array[Double](p), plainPasses, options).result
      val moved = ProfileNewton.fit(start, new Array[Double](p), shiftedPasses, options).result
      assert(plain.converged && moved.converged, s"$options")
      assertEquals((moved.iterations, shiftedPasses.count), (plain.iterations, plainPasses.count))
      plain.beta.indices.foreach { j =>
        val d = math.abs(moved.beta(j) - plain.beta(j))
        assert(
          d <= 1e-7 * math.max(1.0, math.abs(plain.beta(j))),
          s"$options: beta $j differs by $d"
        )
      }
      val offset = shift.indices.map(j => shift(j) * plain.beta(j)).sum
      plain.gamma.indices.foreach { k =>
        val d = math.abs(moved.gamma(k) - (plain.gamma(k) - offset))
        assert(
          d <= 1e-6 * math.max(1.0, math.abs(plain.gamma(k))),
          s"$options: gamma $k differs by $d"
        )
      }
    }
  }
}

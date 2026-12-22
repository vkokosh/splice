// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.scan.store

import com.digitalasset.canton.config.NonNegativeFiniteDuration as NonNegativeFiniteDurationConfig
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.time.NonNegativeFiniteDuration
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import io.grpc.Status
import org.scalatest.wordspec.AsyncWordSpec

import scala.concurrent.Future

class CredentialStoreTimeModelTest
    extends AsyncWordSpec
    with BaseTest
    with HasExecutionContext {

  private val margin = NonNegativeFiniteDurationConfig.ofMinutes(2)
  private val processed = CantonTimestamp.assertFromInstant(java.time.Instant.parse("2025-01-01T12:00:00Z"))
  private val storeStart = processed.minusSeconds(3600)

  private def model(
      processedTime: Option[CantonTimestamp] = Some(processed),
      startTime: Option[CantonTimestamp] = Some(storeStart),
  ) =
    new CredentialStoreTimeModel(
      () => processedTime,
      _ => Future.successful(startTime),
      margin,
      loggerFactory,
    )

  private def unavailable(f: Future[?]) =
    f.failed.map { e =>
      Status.fromThrowable(e).getCode shouldBe Status.Code.UNAVAILABLE
    }

  "publishedUntil" should {
    "be unavailable without processed time" in {
      unavailable(model(processedTime = None).publishedUntil())
    }

    "be the processed time minus the margin" in {
      model().publishedUntil().map(_ shouldBe processed.minusSeconds(120))
    }

    "be unavailable while the tolerance exceeds the margin, and log the error once" in {
      val m = model()
      m.updateSynchronizerTolerance(NonNegativeFiniteDuration.tryOfMinutes(3))
      for {
        _ <- unavailable(
          // the error is logged when publishedUntil is called
          loggerFactory.assertLogs(
            m.publishedUntil(),
            _.errorMessage should include("tolerance margin"),
          )
        )
        // no further error on the next call
        _ <- unavailable(m.publishedUntil())
      } yield succeed
    }

    "answer when the tolerance is at most the margin" in {
      val m = model()
      m.updateSynchronizerTolerance(NonNegativeFiniteDuration.tryOfMinutes(2))
      m.publishedUntil().map(_ shouldBe processed.minusSeconds(120))
    }
  }

  "checkAsOf" should {
    "reject an asOf after publishedUntil" in {
      unavailable(model().checkAsOf(processed.minusSeconds(60)))
    }

    "reject when the store start time is unknown" in {
      unavailable(model(startTime = None).checkAsOf(processed.minusSeconds(600)))
    }

    "reject an asOf before the store start time plus margin" in {
      unavailable(model().checkAsOf(storeStart.plusSeconds(60)))
    }

    "accept an asOf in range" in {
      model().checkAsOf(processed.minusSeconds(600)).map(_ => succeed)
    }
  }
}

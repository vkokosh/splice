// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.scan.automation

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.NonNegativeFiniteDuration
import com.digitalasset.canton.data.CantonTimestamp
import org.scalatest.wordspec.AnyWordSpec

class PruneCredentialStoreTriggerTest extends AnyWordSpec with BaseTest {

  "PruneCredentialStoreTrigger.cutoff" should {
    "be the retention before publishedUntil" in {
      val publishedUntil = CantonTimestamp.assertFromInstant(java.time.Instant.parse("2025-01-10T12:00:00Z"))
      PruneCredentialStoreTrigger.cutoff(publishedUntil, NonNegativeFiniteDuration.ofDays(8)) shouldBe
        CantonTimestamp.assertFromInstant(java.time.Instant.parse("2025-01-02T12:00:00Z"))
    }
  }

  // The trigger itself skips a round (logs at DEBUG, returns false) when publishedUntil fails with
  // UNAVAILABLE, i.e. while the processed time is not known after a restart.
}

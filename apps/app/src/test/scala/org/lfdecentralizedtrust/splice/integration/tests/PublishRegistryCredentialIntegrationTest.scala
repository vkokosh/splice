// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.integration.tests

import com.digitalasset.canton.config.NonNegativeFiniteDuration
import org.lfdecentralizedtrust.splice.config.ConfigTransforms
import org.lfdecentralizedtrust.splice.integration.EnvironmentDefinition
import org.lfdecentralizedtrust.splice.integration.tests.SpliceTests.{
  IntegrationTest,
  SpliceTestConsoleEnvironment,
}
import org.lfdecentralizedtrust.splice.sv.automation.delegatebased.PublishRegistryCredentialTrigger
import org.lfdecentralizedtrust.splice.sv.config.InitialCredentialRegistryConfig

import java.time.Duration
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

@org.lfdecentralizedtrust.splice.util.scalatesttags.SpliceAmulet_0_1_27
class PublishRegistryCredentialIntegrationTest extends IntegrationTest {

  // A short free period, so that the registry credential is renewed within the test.
  private val freePeriod = Duration.ofSeconds(20)

  override def environmentDefinition: SpliceEnvironmentDefinition =
    EnvironmentDefinition
      .simpleTopology1Sv(this.getClass.getSimpleName)
      .addConfigTransforms((_, config) =>
        ConfigTransforms.updateAllSvAppFoundDsoConfigs_(
          _.copy(
            initialCredentialRegistryConfig = Some(
              InitialCredentialRegistryConfig(
                freePeriod = Some(NonNegativeFiniteDuration.tryFromJavaDuration(freePeriod))
              )
            )
          )
        )(config)
      )

  private def registryCredential()(implicit env: SpliceTestConsoleEnvironment) =
    PublishRegistryCredentialTrigger.newestRegistryCredential(
      dsoParty,
      sv1Backend.appState.dsoStore.listDsoHeldCredentialRecords().futureValue,
    )

  "the SVs publish and renew the registry credential of the DSO" in { implicit env =>
    val expectedUrls = PublishRegistryCredentialTrigger.publishableScanUrls(
      sv1Backend.appState.dsoStore.getDsoRulesWithSvNodeStates().futureValue
    )
    expectedUrls should not be empty

    val first = clue("The registry credential carries the Scan URLs of the SVs") {
      eventually() {
        val credential = registryCredential().value
        val claims = credential.payload.claims.asScala.map(c => c.property -> c.value).toMap
        claims.get(PublishRegistryCredentialTrigger.credentialRegistryUrlsProperty) shouldBe Some(
          expectedUrls.mkString(",")
        )
        claims.get("splice.lfdecentralizedtrust.org/registry-urls") shouldBe Some(
          expectedUrls.mkString(",")
        )
        credential.payload.expiresAt shouldBe credential.payload.createdAt.plus(freePeriod)
        credential
      }
    }

    clue("The registry credential is renewed before it expires") {
      eventually((freePeriod.toSeconds + 30).seconds) {
        val renewed = registryCredential().value
        renewed.contractId should not be first.contractId
        renewed.payload.expiresAt should be > first.payload.expiresAt
        sv1Backend.appState.dsoStore.multiDomainAcsStore
          .containsArchived(Seq(first.contractId))
          .futureValue shouldBe true
      }
    }
  }
}

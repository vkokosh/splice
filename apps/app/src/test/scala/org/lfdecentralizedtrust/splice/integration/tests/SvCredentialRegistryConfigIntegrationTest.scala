// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.integration.tests

import com.digitalasset.canton.config.NonNegativeFiniteDuration
import com.digitalasset.canton.config.RequireTypes.PositiveNumeric
import org.lfdecentralizedtrust.splice.codegen.java.splice.externalpartyconfigstate.ExternalPartyConfigState
import org.lfdecentralizedtrust.splice.config.ConfigTransforms
import org.lfdecentralizedtrust.splice.integration.EnvironmentDefinition
import org.lfdecentralizedtrust.splice.integration.tests.SpliceTests.IntegrationTest
import org.lfdecentralizedtrust.splice.sv.config.InitialCredentialRegistryConfig

import java.time.Duration
import scala.jdk.OptionConverters.*

@org.lfdecentralizedtrust.splice.util.scalatesttags.SpliceAmulet_0_1_27
class SvCredentialRegistryConfigIntegrationTest extends IntegrationTest {

  // Both values differ from the CIP defaults (90 days, 1.0 USD per year),
  // so the test fails if the configured values are dropped on the way to the ledger.
  private val freePeriod = Duration.ofDays(30)
  private val extensionUsdPerYear = BigDecimal("2.5")

  override def environmentDefinition: SpliceEnvironmentDefinition =
    EnvironmentDefinition
      .simpleTopology1Sv(this.getClass.getSimpleName)
      .addConfigTransforms((_, config) =>
        ConfigTransforms.updateAllSvAppFoundDsoConfigs_(
          _.copy(
            initialCredentialRegistryConfig = Some(
              InitialCredentialRegistryConfig(
                freePeriod = Some(NonNegativeFiniteDuration.tryFromJavaDuration(freePeriod)),
                extensionUsdPerYear = Some(PositiveNumeric.tryCreate(extensionUsdPerYear)),
              )
            )
          )
        )(config)
      )

  "the DSO is founded with the credential registry config of the SV app" in { implicit env =>
    val credentialRegistryConfig = clue("AmuletRules carries the configured values") {
      val config = sv1ScanBackend
        .getAmuletRules()
        .payload
        .configSchedule
        .initialValue
        .credentialRegistryConfig
        .toScala
        .value
      config.freePeriod.toScala.value.microseconds shouldBe freePeriod.toNanos / 1000
      BigDecimal(config.extensionUsdPerYear.toScala.value) shouldBe extensionUsdPerYear
      config
    }

    clue("The config snapshot that credential publication reads carries the same values") {
      eventually() {
        val configStates =
          sv1Backend.participantClientWithAdminToken.ledger_api_extensions.acs
            .filterJava(ExternalPartyConfigState.COMPANION)(dsoParty, _ => true)
        configStates should not be empty
        forAll(configStates)(
          _.data.credentialRegistryConfig.toScala.value shouldBe credentialRegistryConfig
        )
      }
    }
  }
}

// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.integration.tests

import com.daml.ledger.api.v2.CommandsOuterClass
import com.daml.ledger.api.v2.value.Identifier.toJavaProto as identifierToJavaProto
import com.digitalasset.canton.admin.api.client.data.TemplateId
import com.digitalasset.canton.config.NonNegativeFiniteDuration
import com.digitalasset.canton.topology.PartyId
import org.lfdecentralizedtrust.splice.codegen.java.splice.api.credential.recordv1.Claim
import org.lfdecentralizedtrust.splice.codegen.java.splice.api.credential.registrypublicationv1.{
  CredentialFactory,
  CredentialFactory_UpdateCredentials,
  CredentialParams,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.api.token.metadatav1
import org.lfdecentralizedtrust.splice.codegen.java.splice.api.token.metadatav1.anyvalue.AV_ContractId
import org.lfdecentralizedtrust.splice.codegen.java.splice.credentials.CredentialRecord
import org.lfdecentralizedtrust.splice.codegen.java.splice.externalpartyamuletrules.ExternalPartyAmuletRules
import org.lfdecentralizedtrust.splice.codegen.java.splice.externalpartyconfigstate.ExternalPartyConfigState
import org.lfdecentralizedtrust.splice.config.ConfigTransforms
import org.lfdecentralizedtrust.splice.integration.EnvironmentDefinition
import org.lfdecentralizedtrust.splice.integration.tests.SpliceTests.{
  IntegrationTest,
  SpliceTestConsoleEnvironment,
}
import org.lfdecentralizedtrust.splice.sv.config.InitialCredentialRegistryConfig
import org.lfdecentralizedtrust.splice.util.{ChoiceContextWithDisclosures, WalletTestUtil}

import java.time.{Duration, Instant}
import java.util.Optional
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

@org.lfdecentralizedtrust.splice.util.scalatesttags.SpliceAmulet_0_1_27
class ExpiredCredentialRecordIntegrationTest extends IntegrationTest with WalletTestUtil {

  // A short free period, so that a record without a paid lease expires within the test.
  private val freePeriod = Duration.ofSeconds(15)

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

  "the SV automation archives a credential record once its registry lease has expired" in {
    implicit env =>
      val alice = onboardWalletUser(aliceWalletClient, aliceValidatorBackend)

      val record = clue("alice publishes a self-issued credential") {
        publishCredential(alice)
      }
      record.data.expiresAt should be > Instant.now()

      clue("the SV archives the record after its expiry") {
        eventually((freePeriod.toSeconds + 60).seconds) {
          aliceRecords(alice) shouldBe empty
        }
      }
  }

  private def aliceRecords(alice: PartyId)(implicit env: SpliceTestConsoleEnvironment) =
    aliceValidatorBackend.participantClientWithAdminToken.ledger_api_extensions.acs
      .filterJava(CredentialRecord.COMPANION)(alice)

  private def publishCredential(
      alice: PartyId
  )(implicit env: SpliceTestConsoleEnvironment): CredentialRecord.Contract = {
    val context = credentialFactoryContext()
    val update = context.factoryCid
      .toInterface(CredentialFactory.INTERFACE)
      .exerciseCredentialFactory_UpdateCredentials(
        new CredentialFactory_UpdateCredentials(
          dsoParty.toProtoPrimitive,
          alice.toProtoPrimitive,
          alice.toProtoPrimitive,
          Seq(alice.toProtoPrimitive).asJava,
          Seq.empty.asJava,
          Seq(
            new CredentialParams(
              Seq(new Claim(Optional.empty(), "test.example/role", "tester")).asJava,
              Optional.empty(),
              Optional.empty(),
              Optional.empty(),
            )
          ).asJava,
          Instant.now(),
          new metadatav1.ExtraArgs(context.choiceContext.choiceContext, emptyMetadata),
        )
      )
    aliceValidatorBackend.participantClientWithAdminToken.ledger_api_extensions.commands
      .submitJava(
        Seq(alice),
        commands = update.commands().asScala.toSeq,
        disclosedContracts = context.choiceContext.disclosedContracts,
      )
    inside(aliceRecords(alice)) { case Seq(record) => record }
  }

  private case class FactoryContext(
      factoryCid: ExternalPartyAmuletRules.ContractId,
      choiceContext: ChoiceContextWithDisclosures,
  )

  // Scan does not serve the credential factory yet (that is the Publication API),
  // so the test reads the DSO contracts from the SV participant and discloses them to alice.
  private def credentialFactoryContext()(implicit
      env: SpliceTestConsoleEnvironment
  ): FactoryContext = {
    val acs = sv1Backend.participantClientWithAdminToken.ledger_api.state.acs
      .of_party(
        party = dsoParty,
        filterTemplates = Seq(
          ExternalPartyAmuletRules.TEMPLATE_ID,
          ExternalPartyConfigState.TEMPLATE_ID,
        ).map(id =>
          TemplateId(id.getPackageId, id.getModuleName, id.getEntityName)
        ),
        includeCreatedEventBlob = true,
      )
    def single(entityName: String) =
      inside(acs.filter(_.templateId.entityName == entityName)) {
        case Seq(entry) => entry
        case entries => entries.maxByOption(_.event.createdAt.map(_.seconds)).value
      }
    val factory = single(ExternalPartyAmuletRules.TEMPLATE_ID.getEntityName)
    val configState = single(ExternalPartyConfigState.TEMPLATE_ID.getEntityName)
    val disclosed = Seq(factory, configState).map { entry =>
      CommandsOuterClass.DisclosedContract
        .newBuilder()
        .setContractId(entry.contractId)
        .setCreatedEventBlob(entry.event.createdEventBlob)
        .setSynchronizerId(entry.synchronizerId.value.toProtoPrimitive)
        .setTemplateId(identifierToJavaProto(entry.templateId.toIdentifier))
        .build()
    }
    FactoryContext(
      new ExternalPartyAmuletRules.ContractId(factory.contractId),
      ChoiceContextWithDisclosures(
        disclosed,
        new metadatav1.ChoiceContext(
          java.util.Map.of(
            "external-party-config-state",
            new AV_ContractId(new metadatav1.AnyContract.ContractId(configState.contractId)),
          )
        ),
      ),
    )
  }

  private val emptyMetadata = new metadatav1.Metadata(java.util.Map.of())
}

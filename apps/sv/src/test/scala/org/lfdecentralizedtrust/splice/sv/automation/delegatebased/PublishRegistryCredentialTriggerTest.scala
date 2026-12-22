// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.sv.automation.delegatebased

import com.digitalasset.canton.topology.PartyId
import org.lfdecentralizedtrust.splice.codegen.java.splice.api.credential.recordv1.Claim
import org.lfdecentralizedtrust.splice.codegen.java.splice.credentials.CredentialRecord
import org.lfdecentralizedtrust.splice.store.StoreTestBase
import org.lfdecentralizedtrust.splice.util.AssignedContract
import PublishRegistryCredentialTrigger.*

import java.time.{Duration, Instant}
import java.util.Optional
import scala.jdk.CollectionConverters.*

class PublishRegistryCredentialTriggerTest extends StoreTestBase {

  private val createdAt = Instant.parse("2026-01-01T00:00:00Z")
  private val lease = Duration.ofDays(80)
  private val urls = Seq("https://scan.a.example", "https://scan.b.example")

  private def record(
      scanUrls: Option[String] = Some(urls.mkString(",")),
      issuer: PartyId = dsoParty,
      holder: PartyId = dsoParty,
      createdAt: Instant = createdAt,
      contractId: String = nextCid(),
  ): AssignedContract[CredentialRecord.ContractId, CredentialRecord] =
    AssignedContract(
      contract(
        identifier = CredentialRecord.TEMPLATE_ID_WITH_PACKAGE_ID,
        contractId = new CredentialRecord.ContractId(contractId),
        payload = new CredentialRecord(
          dsoParty.toProtoPrimitive,
          issuer.toProtoPrimitive,
          holder.toProtoPrimitive,
          scanUrls.toList.map(new Claim(Optional.empty(), credentialRegistryUrlsProperty, _)).asJava,
          Optional.empty(),
          Optional.empty(),
          createdAt,
          createdAt.plus(lease),
        ),
      ),
      dummyDomain,
    )

  "isPublishableScanUrl" should {
    "accept the URLs that DsoRules publishes and reject the others" in {
      isPublishableScanUrl("https://scan.a.example") shouldBe true
      isPublishableScanUrl("") shouldBe false
      isPublishableScanUrl("https://a.example,https://b.example") shouldBe false
      isPublishableScanUrl("https://" + "a" * 247) shouldBe true // 255 characters
      isPublishableScanUrl("https://" + "a" * 248) shouldBe false
    }
  }

  "newestRegistryCredential" should {
    "pick the newest record that the DSO issues and holds with the Scan URL claim" in {
      val alice = mkPartyId("alice")
      val older = record()
      val newer = record(createdAt = createdAt.plusSeconds(60))
      val notIssuedByDso = record(issuer = alice, createdAt = createdAt.plusSeconds(120))
      val notHeldByDso = record(holder = alice, createdAt = createdAt.plusSeconds(120))
      val withoutClaim = record(scanUrls = None, createdAt = createdAt.plusSeconds(120))
      newestRegistryCredential(
        dsoParty,
        Seq(older, notIssuedByDso, newer, notHeldByDso, withoutClaim),
      ) shouldBe Some(newer)
      newestRegistryCredential(dsoParty, Seq(notIssuedByDso, withoutClaim)) shouldBe None
    }
  }

  "needsPublication" should {
    val current = record()
    val renewFrom = createdAt.plus(lease).minus(lease.dividedBy(4))

    "publish when there is no registry credential" in {
      needsPublication(None, urls, createdAt) shouldBe true
    }
    "not publish while the URLs match and more than a quarter of the lease is left" in {
      needsPublication(Some(current), urls, renewFrom.minusSeconds(1)) shouldBe false
    }
    "publish when the Scan URLs change" in {
      needsPublication(Some(current), urls.take(1), createdAt) shouldBe true
      needsPublication(Some(current), urls :+ "https://scan.c.example", createdAt) shouldBe true
    }
    "publish when a quarter of the lease is left" in {
      needsPublication(Some(current), urls, renewFrom) shouldBe true
    }
  }
}

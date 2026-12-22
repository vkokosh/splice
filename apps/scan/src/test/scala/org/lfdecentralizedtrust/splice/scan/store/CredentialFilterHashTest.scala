// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.scan.store

import com.digitalasset.canton.BaseTest
import org.scalatest.wordspec.AnyWordSpec

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.UUID

class CredentialFilterHashTest extends AnyWordSpec with BaseTest {

  // The first 16 bytes of the SHA-256 over the fields, each as 4-byte big-endian length and bytes
  private def expected(fields: String*): UUID = {
    val input = fields.flatMap { f =>
      val bytes = f.getBytes(StandardCharsets.UTF_8)
      ByteBuffer.allocate(4).putInt(bytes.length).array().toSeq ++ bytes.toSeq
    }
    val digest = MessageDigest.getInstance("SHA-256").digest(input.toArray)
    val buffer = ByteBuffer.wrap(digest.take(16))
    new UUID(buffer.getLong(), buffer.getLong())
  }

  "CredentialFilterHash" should {

    "hash the length-prefixed fields" in {
      CredentialFilterHash.hash("name", "issuer::1") shouldBe expected("name", "issuer::1")
      // the length of "ü" in UTF-8 is 2 bytes
      CredentialFilterHash.hash("ü") shouldBe expected("ü")
    }

    "use one hash per filter level" in {
      CredentialFilterHash.property("p") shouldBe expected("p")
      CredentialFilterHash.propertyIssuer("p", "i") shouldBe expected("p", "i")
      CredentialFilterHash.propertyIssuerHolder("p", "i", "h") shouldBe expected("p", "i", "h")
      CredentialFilterHash.propertyIssuerHolderSubject("p", "i", "h", "s") shouldBe
        expected("p", "i", "h", "s")
    }

    "tell apart fields that concatenate to the same string" in {
      CredentialFilterHash.hash("ab", "c") should not be CredentialFilterHash.hash("a", "bc")
      CredentialFilterHash.hash("", "a") should not be CredentialFilterHash.hash("a", "")
    }
  }
}

// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.scan.store

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.UUID

/** The hashes of the filter fields of a credential claim, stored as uuid in the filter table of
  * the credential store, see ScanCredentialTables.
  *
  * A hash is the first 16 bytes of the SHA-256 over the fields, each encoded as the 4-byte
  * big-endian length of its UTF-8 bytes followed by these bytes. The length prefix keeps
  * ("ab", "c") and ("a", "bc") apart. A claim without a subject is hashed with the holder as its
  * subject. Collisions are harmless, because every match is checked against the fields in the
  * create arguments of the record before it is returned.
  */
object CredentialFilterHash {

  def hash(fields: String*): UUID = {
    val digest = MessageDigest.getInstance("SHA-256")
    fields.foreach { field =>
      val bytes = field.getBytes(StandardCharsets.UTF_8)
      digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array())
      digest.update(bytes)
    }
    val buffer = ByteBuffer.wrap(digest.digest(), 0, 16)
    new UUID(buffer.getLong(), buffer.getLong())
  }

  def property(property: String): UUID = hash(property)

  def propertyIssuer(property: String, issuer: String): UUID = hash(property, issuer)

  def propertyIssuerHolder(property: String, issuer: String, holder: String): UUID =
    hash(property, issuer, holder)

  def propertyIssuerHolderSubject(
      property: String,
      issuer: String,
      holder: String,
      subject: String,
  ): UUID = hash(property, issuer, holder, subject)
}

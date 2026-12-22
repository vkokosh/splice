// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.scan.automation

import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.Materializer
import org.lfdecentralizedtrust.splice.automation.{PollingTrigger, TriggerContext}
import org.lfdecentralizedtrust.splice.environment.ParticipantAdminConnection
import org.lfdecentralizedtrust.splice.scan.store.CredentialStoreTimeModel

import scala.concurrent.{ExecutionContext, Future}

/** Polls the current ledgerTimeRecordTimeTolerance of the synchronizer for the credential store
  * time model.
  */
class CredentialStoreToleranceTrigger(
    timeModel: CredentialStoreTimeModel,
    participantAdminConnection: ParticipantAdminConnection,
    synchronizerId: SynchronizerId,
    override protected val context: TriggerContext,
)(implicit
    override val ec: ExecutionContext,
    override val tracer: Tracer,
    val mat: Materializer,
) extends PollingTrigger {

  override def performWorkIfAvailable()(implicit traceContext: TraceContext): Future[Boolean] =
    participantAdminConnection.getSynchronizerParametersState(synchronizerId).map { state =>
      timeModel.updateSynchronizerTolerance(state.mapping.parameters.ledgerTimeRecordTimeTolerance)
      false
    }
}

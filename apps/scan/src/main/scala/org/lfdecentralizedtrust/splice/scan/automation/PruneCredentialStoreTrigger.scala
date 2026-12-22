// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.scan.automation

import com.digitalasset.canton.config.NonNegativeFiniteDuration
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.tracing.TraceContext
import io.grpc.{Status, StatusRuntimeException}
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.Materializer
import org.lfdecentralizedtrust.splice.automation.{PollingTrigger, TriggerContext}
import org.lfdecentralizedtrust.splice.scan.store.{CredentialStoreTimeModel, ScanCredentialStore}

import scala.concurrent.{ExecutionContext, Future}

/** Deletes the archived credential records whose archived_at_let is older than the archive
  * retention before publishedUntil, in batches.
  *
  * While publishedUntil is unavailable (no processed time yet, e.g. after a restart, or a
  * tolerance larger than the margin), nothing is pruned, because the cutoff depends on it.
  */
class PruneCredentialStoreTrigger(
    store: ScanCredentialStore,
    timeModel: CredentialStoreTimeModel,
    archiveRetention: NonNegativeFiniteDuration,
    pruneBatchSize: Int,
    override protected val context: TriggerContext,
)(implicit
    override val ec: ExecutionContext,
    override val tracer: Tracer,
    val mat: Materializer,
) extends PollingTrigger {

  override def performWorkIfAvailable()(implicit traceContext: TraceContext): Future[Boolean] =
    timeModel.publishedUntil().map(Option(_)).recover {
      case e: StatusRuntimeException if e.getStatus.getCode == Status.Code.UNAVAILABLE =>
        logger.debug(s"Skipping pruning of the credential store: ${e.getMessage}")
        None
    }.flatMap {
      case None => Future.successful(false)
      case Some(publishedUntil) =>
        val cutoff = PruneCredentialStoreTrigger.cutoff(publishedUntil, archiveRetention)
        store.pruneArchivedBefore(cutoff, pruneBatchSize).map { deleted =>
          if (deleted > 0)
            logger.info(s"Pruned $deleted archived credential records before $cutoff")
          // the pruner already loops over the batches until nothing is left
          false
        }
    }
}

object PruneCredentialStoreTrigger {

  /** Archives with an archived_at_let before this time are not needed by any read. */
  def cutoff(
      publishedUntil: CantonTimestamp,
      archiveRetention: NonNegativeFiniteDuration,
  ): CantonTimestamp = publishedUntil.minus(archiveRetention.asJava)
}

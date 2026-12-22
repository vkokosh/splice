// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.scan.store

import com.digitalasset.canton.config.NonNegativeFiniteDuration as NonNegativeFiniteDurationConfig
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.time.NonNegativeFiniteDuration
import com.digitalasset.canton.tracing.TraceContext
import io.grpc.Status

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}

/** The time model of the credential store: up to which time Scan may answer, see the design
  * section "Time model: ordering by LET and the publication lag".
  *
  * @param processedTime the highest record time that the store ingested
  * @param storeStartTime the record time of the first transaction or checkpoint after the ACS
  * @param toleranceMargin the margin that Scan subtracts from the processed time
  */
class CredentialStoreTimeModel(
    processedTime: () => Option[CantonTimestamp],
    storeStartTime: TraceContext => Future[Option[CantonTimestamp]],
    toleranceMargin: NonNegativeFiniteDurationConfig,
    protected val loggerFactory: NamedLoggerFactory,
)(implicit ec: ExecutionContext)
    extends NamedLogging {

  def this(
      store: ScanCredentialStore,
      toleranceMargin: NonNegativeFiniteDurationConfig,
      loggerFactory: NamedLoggerFactory,
  )(implicit ec: ExecutionContext) =
    this(
      () => store.lastIngestedRecordTime,
      tc => store.lookupStoreStartTime()(tc),
      toleranceMargin,
      loggerFactory,
    )

  /** The current ledgerTimeRecordTimeTolerance of the synchronizer, None until it is first read.
    * While it is unknown Scan answers normally instead of blocking, because the tolerance is
    * almost always below the margin and reading it can fail transiently.
    */
  private val synchronizerTolerance = new AtomicReference[Option[NonNegativeFiniteDuration]](None)

  // The tolerance value for which the error was last logged, so that it is logged once per change.
  private val loggedTolerance = new AtomicReference[Option[NonNegativeFiniteDuration]](None)

  // The store start time never changes for a migration, so it is cached once known.
  private val cachedStoreStartTime = new AtomicReference[Option[CantonTimestamp]](None)

  def updateSynchronizerTolerance(tolerance: NonNegativeFiniteDuration): Unit =
    synchronizerTolerance.set(Some(tolerance))

  private def unavailable(description: String) =
    Status.UNAVAILABLE.withDescription(description).asRuntimeException()

  /** Scan answers only up to the processed time minus the margin: a transaction not seen yet has a
    * later record time, so its LET is at most the tolerance before the processed time, and
    * nothing before that point can change anymore.
    * Fails with UNAVAILABLE after a restart until the first record time is processed, and while
    * the synchronizer tolerance exceeds the margin, because then the answers might differ
    * between Scans.
    */
  def publishedUntil()(implicit tc: TraceContext): Future[CantonTimestamp] = {
    val margin = toleranceMargin.asJava
    synchronizerTolerance.get().filter(_.duration.compareTo(margin) > 0) match {
      case Some(tolerance) =>
        if (!loggedTolerance.getAndSet(Some(tolerance)).contains(tolerance)) {
          logger.error(
            s"The ledgerTimeRecordTimeTolerance of the synchronizer ($tolerance) is larger than the " +
              s"credential store tolerance margin ($toleranceMargin). Scan answers 503 to credential " +
              "queries until the tolerance margin is raised to at least the tolerance."
          )
        }
        Future.failed(
          unavailable(
            s"The synchronizer tolerance $tolerance exceeds the tolerance margin $toleranceMargin"
          )
        )
      case None =>
        loggedTolerance.set(None)
        processedTime() match {
          case Some(time) => Future.successful(time.minus(margin))
          case None =>
            Future.failed(unavailable("Scan has not processed any transaction or checkpoint yet"))
        }
    }
  }

  /** An asOf is answered only when it is final (not after publishedUntil) and when the store has
    * seen every archive that can affect it: archives before the store start time are missing and
    * their LETs reach up to the store start time plus the margin.
    */
  def checkAsOf(asOf: CantonTimestamp)(implicit tc: TraceContext): Future[Unit] =
    for {
      until <- publishedUntil()
      _ <-
        if (asOf > until)
          Future.failed(unavailable(s"asOf $asOf is after the published time $until"))
        else Future.unit
      start <- startTime()
      _ <-
        start match {
          case None => Future.failed(unavailable("The store start time is not known yet"))
          case Some(s) if asOf < s.plus(toleranceMargin.asJava) =>
            Future.failed(unavailable(s"asOf $asOf is before the store start time $s plus margin"))
          case Some(_) => Future.unit
        }
    } yield ()

  private def startTime()(implicit tc: TraceContext): Future[Option[CantonTimestamp]] =
    cachedStoreStartTime.get() match {
      case cached @ Some(_) => Future.successful(cached)
      case None =>
        storeStartTime(tc).map { start =>
          cachedStoreStartTime.set(start)
          start
        }
    }
}

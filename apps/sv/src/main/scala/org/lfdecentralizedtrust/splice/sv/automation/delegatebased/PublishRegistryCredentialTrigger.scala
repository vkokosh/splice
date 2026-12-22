// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.sv.automation.delegatebased

import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrinting}
import com.digitalasset.canton.topology.PartyId
import com.digitalasset.canton.tracing.TraceContext
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.Materializer
import org.lfdecentralizedtrust.splice.automation.{
  PollingParallelTaskExecutionTrigger,
  TaskOutcome,
  TaskSuccess,
  TriggerContext,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.credentials.CredentialRecord
import org.lfdecentralizedtrust.splice.codegen.java.splice.dso.svstate.SvNodeState
import org.lfdecentralizedtrust.splice.codegen.java.splice.externalpartyconfigstate.ExternalPartyConfigState
import org.lfdecentralizedtrust.splice.store.AppStoreWithIngestion.SpliceLedgerConnectionPriority
import org.lfdecentralizedtrust.splice.store.DsoRulesStore.DsoRulesWithSvNodeStates
import org.lfdecentralizedtrust.splice.util.AssignedContract
import org.lfdecentralizedtrust.splice.util.PrettyInstances.*

import java.time.{Duration, Instant}
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*

/** Keeps the registry credential of the DSO current: a credential record that the DSO holds and
  * issues, with the Scan URLs of all SVs for the active synchronizer.
  *
  * The delegate publishes it when there is none, when the Scan URLs in the SV node states differ
  * from the published ones, or when less than a quarter of its registry lease is left.
  * If several such records exist (after concurrent publications), the newest is replaced
  * and the others are not renewed, so they expire.
  */
class PublishRegistryCredentialTrigger(
    override protected val context: TriggerContext,
    override protected val svTaskContext: SvTaskBasedTrigger.Context,
)(implicit
    override val ec: ExecutionContext,
    mat: Materializer,
    tracer: Tracer,
) extends PollingParallelTaskExecutionTrigger[PublishRegistryCredentialTrigger.Task]
    with SvTaskBasedTrigger[PublishRegistryCredentialTrigger.Task] {
  import PublishRegistryCredentialTrigger.*

  private val store = svTaskContext.dsoStore
  private def dsoParty = store.key.dsoParty

  override protected def retrieveTasks()(implicit tc: TraceContext): Future[Seq[Task]] = {
    val now = context.clock.now
    svTaskContext.packageVersionSupport
      .supportsCredentialRegistry(Seq(dsoParty), Seq(dsoParty), now)
      .flatMap { support =>
        if (!support.supported) Future.successful(Seq.empty)
        else
          for {
            rulesAndStates <- store.getDsoRulesWithSvNodeStates()
            configState <- store.lookupLatestExternalPartyConfigState()
            dsoHeld <- store.listDsoHeldCredentialRecords()
          } yield {
            val scanUrls = publishableScanUrls(rulesAndStates)
            val current = newestRegistryCredential(dsoParty, dsoHeld)
            configState match {
              case Some(state) if scanUrls.nonEmpty && needsPublication(current, scanUrls, now.toInstant) =>
                Seq(
                  Task(
                    svNodeStateCids = rulesAndStates.svNodeStates.map { case (sv, state) =>
                      sv -> state.contractId
                    },
                    oldCredential = current.map(_.contractId),
                    configStateCid = state.contractId,
                    scanUrls = scanUrls,
                  )
                )
              case _ => Seq.empty
            }
          }
      }
  }

  override protected def isStaleTask(task: Task)(implicit tc: TraceContext): Future[Boolean] =
    store.multiDomainAcsStore.containsArchived(task.oldCredential.toList)

  override def completeTaskAsDsoDelegate(task: Task, controller: String)(implicit
      tc: TraceContext
  ): Future[TaskOutcome] =
    for {
      dsoRules <- store.getDsoRules()
      cmd = dsoRules.exercise(
        _.exerciseDsoRules_PublishRegistryCredential(
          task.svNodeStateCids.map { case (sv, cid) => sv.toProtoPrimitive -> cid }.asJava,
          task.oldCredential.toJava,
          task.configStateCid,
          java.util.Optional.of(controller),
        )
      )
      result <- svTaskContext
        .connection(SpliceLedgerConnectionPriority.Low)
        .submit(Seq(store.key.svParty), Seq(store.key.dsoParty), cmd)
        .noDedup
        .yieldResult()
    } yield TaskSuccess(
      s"Published the registry credential ${result.exerciseResult.credentialCid.contractId} with Scan URLs ${task.scanUrls
          .mkString(",")}"
    )
}

object PublishRegistryCredentialTrigger {

  /** Claim property with the Scan URLs, as `credentialRegistryUrlsProperty` in `Splice.Credentials`. */
  val credentialRegistryUrlsProperty = "FIXME/credential-registry-urls"

  /** As `maxPublishedScanUrlLength` in `Splice.DsoRules`. */
  private val maxPublishedScanUrlLength = 255

  /** As `isPublishableScanUrl` in `Splice.DsoRules`: the credential joins the URLs with commas. */
  def isPublishableScanUrl(url: String): Boolean =
    url.nonEmpty && !url.contains(",") && url.length <= maxPublishedScanUrlLength

  /** The Scan URLs that `DsoRules_PublishRegistryCredential` publishes: one per SV with a
    * publishable Scan URL for the active synchronizer, deduplicated and sorted.
    */
  def publishableScanUrls(rulesAndStates: DsoRulesWithSvNodeStates): Seq[String] = {
    val synchronizerId =
      rulesAndStates.dsoRules.payload.config.decentralizedSynchronizer.activeSynchronizerId
    rulesAndStates.svNodeStates.values.toSeq
      .flatMap(state => Option(state.payload.state.synchronizerNodes.get(synchronizerId)))
      .flatMap(_.scan.toScala)
      .map(_.publicUrl)
      .filter(isPublishableScanUrl)
      .distinct
      .sorted
  }

  def scanUrlsClaim(record: CredentialRecord): Option[String] =
    record.claims.asScala.find(_.property == credentialRegistryUrlsProperty).map(_.value)

  /** The newest record that the DSO issues and holds with the Scan URL claim. */
  def newestRegistryCredential(
      dsoParty: PartyId,
      dsoHeld: Seq[AssignedContract[CredentialRecord.ContractId, CredentialRecord]],
  ): Option[AssignedContract[CredentialRecord.ContractId, CredentialRecord]] =
    dsoHeld
      .filter(c =>
        c.payload.issuer == dsoParty.toProtoPrimitive && c.payload.holder == dsoParty.toProtoPrimitive && scanUrlsClaim(
          c.payload
        ).isDefined
      )
      .maxByOption(c => (c.payload.createdAt, c.contractId.contractId))

  def needsPublication(
      current: Option[AssignedContract[CredentialRecord.ContractId, CredentialRecord]],
      scanUrls: Seq[String],
      now: Instant,
  ): Boolean = current match {
    case None => true
    case Some(record) =>
      val lease = Duration.between(record.payload.createdAt, record.payload.expiresAt)
      val renewFrom = record.payload.expiresAt.minus(lease.dividedBy(4))
      !scanUrlsClaim(record.payload).contains(scanUrls.mkString(",")) || !now.isBefore(renewFrom)
  }

  final case class Task(
      svNodeStateCids: Map[PartyId, SvNodeState.ContractId],
      oldCredential: Option[CredentialRecord.ContractId],
      configStateCid: ExternalPartyConfigState.ContractId,
      scanUrls: Seq[String],
  ) extends PrettyPrinting {
    override def pretty: Pretty[this.type] =
      prettyOfClass(
        paramIfDefined("oldCredential", _.oldCredential.map(_.contractId.unquoted)),
        param("configStateCid", _.configStateCid.contractId.unquoted),
        param("scanUrls", _.scanUrls.map(_.unquoted)),
      )
  }
}

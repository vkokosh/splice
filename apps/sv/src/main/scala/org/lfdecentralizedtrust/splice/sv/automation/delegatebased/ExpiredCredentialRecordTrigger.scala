// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.sv.automation.delegatebased

import com.digitalasset.canton.tracing.TraceContext
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.Materializer
import org.lfdecentralizedtrust.splice.automation.*
import org.lfdecentralizedtrust.splice.codegen.java.splice.credentials.CredentialRecord
import org.lfdecentralizedtrust.splice.store.AppStoreWithIngestion.SpliceLedgerConnectionPriority
import org.lfdecentralizedtrust.splice.store.UnavailablePartiesStore
import org.lfdecentralizedtrust.splice.sv.config.SvAppBackendConfig
import org.lfdecentralizedtrust.splice.sv.util.ContractStakeholders
import org.lfdecentralizedtrust.splice.util.AssignedContract

import java.util.Optional
import scala.concurrent.{ExecutionContext, Future}
import ExpiredCredentialRecordTrigger.{Task, getStakeholders}

/** Archives credential records whose registry lease (`expiresAt`) has passed.
  *
  * The issuer and the holder sign the record, so their participants confirm the archival.
  * Records of parties that cannot confirm are skipped, as for expired transfer preapprovals.
  */
class ExpiredCredentialRecordTrigger(
    override protected val context: TriggerContext,
    override protected val svTaskContext: SvTaskBasedTrigger.Context,
    override protected val svConfig: SvAppBackendConfig,
    override protected val unavailablePartiesStore: UnavailablePartiesStore,
)(implicit
    override val ec: ExecutionContext,
    mat: Materializer,
    tracer: Tracer,
) extends MultiDomainExpiredContractTrigger.Template[
      CredentialRecord.ContractId,
      CredentialRecord,
    ](
      svTaskContext.dsoStore.multiDomainAcsStore,
      svTaskContext.dsoStore.listExpiredCredentialRecords(Some(unavailablePartiesStore)),
      CredentialRecord.COMPANION,
    )
    with SvTaskBasedTrigger[Task]
    with UnavailablePartiesGuard {

  private val store = svTaskContext.dsoStore

  override def completeTaskAsDsoDelegate(task: Task, controller: String)(implicit
      tc: TraceContext
  ): Future[TaskOutcome] =
    completeWithVettedAmuletVersion(
      getStakeholders(task.work.payload).toSet,
      Seq(task.work.contractId.contractId),
    )(completeExpiryTaskAsDsoDelegate(task, controller))

  private def completeExpiryTaskAsDsoDelegate(
      task: Task,
      controller: String,
  )(implicit
      tc: TraceContext
  ): Future[TaskOutcome] =
    for {
      dsoRules <- store.getDsoRules()
      cmd = dsoRules.exercise(
        _.exerciseDsoRules_Credential_Expire(
          task.work.contractId,
          Optional.of(controller),
        )
      )
      _ <- svTaskContext
        .connection(SpliceLedgerConnectionPriority.Low)
        .submit(Seq(store.key.svParty), Seq(store.key.dsoParty), cmd)
        .noDedup
        .yieldUnit()
    } yield TaskSuccess(
      s"Archived expired CredentialRecord with contractId ${task.work.contractId}"
    )
}

object ExpiredCredentialRecordTrigger extends ContractStakeholders[CredentialRecord] {
  type Task = ScheduledTaskTrigger.ReadyTask[
    AssignedContract[
      CredentialRecord.ContractId,
      CredentialRecord,
    ]
  ]

  override def informees(payload: CredentialRecord): Seq[String] =
    Seq(payload.issuer, payload.holder)

  override def dso(payload: CredentialRecord): String = payload.dso
}

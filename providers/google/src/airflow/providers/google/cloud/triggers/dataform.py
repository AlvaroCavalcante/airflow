#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""This module contains Google Dataform triggers."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterable, Sequence

from google.cloud.dataform_v1beta1.types import WorkflowInvocation

from airflow.providers.google.cloud.hooks.dataform import DataformAsyncHook
from airflow.triggers.base import BaseTrigger, TriggerEvent

DATAFORM_WORKFLOW_INVOCATION_TERMINAL_STATES = frozenset(
    {
        WorkflowInvocation.State.FAILED,
        WorkflowInvocation.State.SUCCEEDED,
        WorkflowInvocation.State.CANCELLED,
    }
)


class DataformWorkflowInvocationStateTrigger(BaseTrigger):
    """
    Trigger that monitors if a Dataform workflow invocation has reached an expected state.

    :param project_id: Required. The Google Cloud project ID.
    :param region: Required. The location of the Dataform workflow invocation.
    :param repository_id: Required. The ID of the Dataform repository.
    :param workflow_invocation_id: Required. ID of the workflow invocation to be checked.
    :param expected_statuses: The expected state(s) of the workflow invocation.
    :param failure_statuses: States that terminate polling with an error.
    :param gcp_conn_id: The connection ID to use connecting to Google Cloud.
    :param poll_interval: Time (seconds) to wait between consecutive status checks.
    :param impersonation_chain: Optional service account to impersonate using short-term
        credentials, or chained list of accounts required to get the access_token
        of the last account in the list, which will be impersonated in the request.
        If set as a string, the account must grant the originating account
        the Service Account Token Creator IAM role.
        If set as a sequence, the identities from the list must grant
        Service Account Token Creator IAM role to the directly preceding identity, with first
        account from the list granting this role to the originating account (templated).
    """

    def __init__(
        self,
        *,
        project_id: str,
        region: str,
        repository_id: str,
        workflow_invocation_id: str,
        expected_statuses: set[int],
        failure_statuses: Iterable[int] | None = None,
        gcp_conn_id: str = "google_cloud_default",
        poll_interval: int = 10,
        impersonation_chain: str | Sequence[str] | None = None,
    ):
        super().__init__()
        self.project_id = project_id
        self.region = region
        self.repository_id = repository_id
        self.workflow_invocation_id = workflow_invocation_id
        self.expected_statuses = expected_statuses
        self.failure_statuses = set(failure_statuses) if failure_statuses is not None else None
        self.gcp_conn_id = gcp_conn_id
        self.poll_interval = poll_interval
        self.impersonation_chain = impersonation_chain

    def serialize(self) -> tuple[str, dict]:
        return (
            "airflow.providers.google.cloud.triggers.dataform.DataformWorkflowInvocationStateTrigger",
            {
                "project_id": self.project_id,
                "region": self.region,
                "repository_id": self.repository_id,
                "workflow_invocation_id": self.workflow_invocation_id,
                "expected_statuses": self.expected_statuses,
                "failure_statuses": self.failure_statuses,
                "gcp_conn_id": self.gcp_conn_id,
                "poll_interval": self.poll_interval,
                "impersonation_chain": self.impersonation_chain,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        hook = DataformAsyncHook(
            gcp_conn_id=self.gcp_conn_id,
            impersonation_chain=self.impersonation_chain,
        )
        try:
            while True:
                workflow_invocation = await hook.get_workflow_invocation(
                    project_id=self.project_id,
                    region=self.region,
                    repository_id=self.repository_id,
                    workflow_invocation_id=self.workflow_invocation_id,
                )
                workflow_status = workflow_invocation.state
                if workflow_status is not None:
                    if self.failure_statuses and workflow_status in self.failure_statuses:
                        yield TriggerEvent(
                            {
                                "status": "error",
                                "message": (
                                    f"Workflow Invocation with id '{self.workflow_invocation_id}' "
                                    f"state is: {workflow_status}. Terminating sensor..."
                                ),
                            }
                        )
                        return
                    if workflow_status in self.expected_statuses:
                        yield TriggerEvent(
                            {
                                "status": "success",
                                "message": (
                                    f"Workflow Invocation with id '{self.workflow_invocation_id}' "
                                    f"has reached an expected state: "
                                    f"{WorkflowInvocation.State(workflow_status).name}"
                                ),
                            }
                        )
                        return
                    if workflow_status in DATAFORM_WORKFLOW_INVOCATION_TERMINAL_STATES:
                        yield TriggerEvent(
                            {
                                "status": "error",
                                "message": (
                                    f"Workflow Invocation with id '{self.workflow_invocation_id}' "
                                    f"is already in terminal state: "
                                    f"{WorkflowInvocation.State(workflow_status).name}"
                                ),
                            }
                        )
                        return
                self.log.info("Sleeping for %s seconds.", self.poll_interval)
                await asyncio.sleep(self.poll_interval)
        except Exception as e:
            self.log.error("Exception occurred while checking for workflow invocation status!")
            yield TriggerEvent(
                {
                    "status": "error",
                    "message": str(e),
                }
            )

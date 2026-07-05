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
from __future__ import annotations

import asyncio
from unittest import mock

import pytest
from google.cloud.dataform_v1beta1.types import WorkflowInvocation

from airflow.providers.google.cloud.triggers.dataform import DataformWorkflowInvocationStateTrigger
from airflow.triggers.base import TriggerEvent

TEST_PROJECT_ID = "test_project"
TEST_REGION = "us-central1"
TEST_REPOSITORY_ID = "test_repository_id"
TEST_WORKFLOW_INVOCATION_ID = "test_workflow_invocation_id"
TEST_GCP_CONN_ID = "test_gcp_conn_id"
TEST_POLL_INTERVAL = 5
HOOK_STR = "airflow.providers.google.cloud.hooks.dataform.DataformAsyncHook.{}"
TRIGGER_STR = "airflow.providers.google.cloud.triggers.dataform.DataformWorkflowInvocationStateTrigger.{}"


@pytest.fixture
def trigger():
    return DataformWorkflowInvocationStateTrigger(
        project_id=TEST_PROJECT_ID,
        region=TEST_REGION,
        repository_id=TEST_REPOSITORY_ID,
        workflow_invocation_id=TEST_WORKFLOW_INVOCATION_ID,
        expected_statuses={WorkflowInvocation.State.SUCCEEDED},
        failure_statuses={WorkflowInvocation.State.CANCELLED},
        gcp_conn_id=TEST_GCP_CONN_ID,
        poll_interval=TEST_POLL_INTERVAL,
    )


@pytest.fixture
def async_get_workflow_invocation():
    def func(**kwargs):
        workflow_invocation = mock.MagicMock()
        workflow_invocation.configure_mock(**kwargs)
        future = asyncio.Future()
        future.set_result(workflow_invocation)
        return future

    return func


class TestDataformWorkflowInvocationStateTrigger:
    def test_serialize(self, trigger):
        classpath, kwargs = trigger.serialize()
        assert classpath == (
            "airflow.providers.google.cloud.triggers.dataform.DataformWorkflowInvocationStateTrigger"
        )
        assert kwargs == {
            "project_id": TEST_PROJECT_ID,
            "region": TEST_REGION,
            "repository_id": TEST_REPOSITORY_ID,
            "workflow_invocation_id": TEST_WORKFLOW_INVOCATION_ID,
            "expected_statuses": {WorkflowInvocation.State.SUCCEEDED},
            "failure_statuses": {WorkflowInvocation.State.CANCELLED},
            "gcp_conn_id": TEST_GCP_CONN_ID,
            "poll_interval": TEST_POLL_INTERVAL,
            "impersonation_chain": None,
        }

    @pytest.mark.asyncio
    @mock.patch(HOOK_STR.format("get_workflow_invocation"))
    async def test_run_success(self, mock_hook, trigger, async_get_workflow_invocation):
        mock_hook.return_value = async_get_workflow_invocation(state=WorkflowInvocation.State.SUCCEEDED)

        actual_event = await trigger.run().__anext__()

        assert actual_event == TriggerEvent(
            {
                "status": "success",
                "message": (
                    f"Workflow Invocation with id '{TEST_WORKFLOW_INVOCATION_ID}' "
                    "has reached an expected state: SUCCEEDED"
                ),
            }
        )

    @pytest.mark.asyncio
    @mock.patch(HOOK_STR.format("get_workflow_invocation"))
    async def test_run_failure_status(self, mock_hook, trigger, async_get_workflow_invocation):
        mock_hook.return_value = async_get_workflow_invocation(state=WorkflowInvocation.State.CANCELLED)

        actual_event = await trigger.run().__anext__()

        assert actual_event.payload["status"] == "error"
        assert TEST_WORKFLOW_INVOCATION_ID in actual_event.payload["message"]

    @pytest.mark.asyncio
    @mock.patch(HOOK_STR.format("get_workflow_invocation"))
    async def test_run_unexpected_terminal_state(self, mock_hook, trigger, async_get_workflow_invocation):
        mock_hook.return_value = async_get_workflow_invocation(state=WorkflowInvocation.State.FAILED)

        actual_event = await trigger.run().__anext__()

        assert actual_event.payload["status"] == "error"
        assert "terminal state" in actual_event.payload["message"]

    @pytest.mark.asyncio
    @mock.patch(TRIGGER_STR.format("log"))
    @mock.patch(HOOK_STR.format("get_workflow_invocation"))
    async def test_run_polling(self, mock_hook, mock_log, trigger, async_get_workflow_invocation):
        mock_hook.side_effect = [
            async_get_workflow_invocation(state=WorkflowInvocation.State.RUNNING),
            async_get_workflow_invocation(state=WorkflowInvocation.State.SUCCEEDED),
        ]

        actual_event = await trigger.run().__anext__()

        assert actual_event.payload["status"] == "success"
        assert mock_hook.call_count == 2
        mock_log.info.assert_called_once_with("Sleeping for %s seconds.", TEST_POLL_INTERVAL)

    @pytest.mark.asyncio
    @mock.patch(HOOK_STR.format("get_workflow_invocation"))
    async def test_run_exception(self, mock_hook, trigger):
        mock_hook.side_effect = RuntimeError("API error")

        actual_event = await trigger.run().__anext__()

        assert actual_event == TriggerEvent({"status": "error", "message": "API error"})

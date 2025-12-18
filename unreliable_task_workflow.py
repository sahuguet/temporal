import asyncio
import random
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.common import RetryPolicy
from temporalio.worker import Worker


@activity.defn
async def unreliable_task(attempt_context: str) -> str:
    """
    Activity that has an 80% chance of failing.
    Temporal will automatically retry it based on the retry policy.
    """
    random_value = random.random()
    activity.logger.info(
        f"Attempt: {attempt_context} | Random value: {random_value:.2f}"
    )

    if random_value < 0.95:  # 95% chance of failure
        activity.logger.warning(f"Task failed! (random: {random_value:.2f})")
        raise Exception(f"Task failed with random value {random_value:.2f}")

    success_message = f"Task succeeded! (random: {random_value:.2f})"
    activity.logger.info(success_message)
    return success_message


@workflow.defn
class UnreliableTaskWorkflow:
    @workflow.run
    async def run(self, task_name: str) -> str:
        """
        Workflow that executes an unreliable task.
        The activity will be retried automatically until it succeeds.
        """
        workflow.logger.info(f"Starting workflow for task: {task_name}")

        result = await workflow.execute_activity(
            unreliable_task,
            task_name,
            start_to_close_timeout=timedelta(seconds=10),
            # Retry policy: keep trying until success
            retry_policy=RetryPolicy(
                initial_interval=timedelta(seconds=1),
                maximum_interval=timedelta(seconds=5),
                backoff_coefficient=1.5,
                maximum_attempts=0,  # 0 means unlimited retries
            ),
        )

        workflow.logger.info(f"Workflow completed: {result}")
        return result


async def main():
    # Connect to Temporal server
    client = await Client.connect("localhost:7233")

    # Start a workflow execution
    workflow_id = f"unreliable-task-{random.randint(1000, 9999)}"

    print(f"Starting workflow with ID: {workflow_id}")
    print("The task has an XX% chance of failing on each attempt.")
    print("Temporal will keep retrying until it succeeds...\n")

    # Start the workflow (non-blocking)
    handle = await client.start_workflow(
        UnreliableTaskWorkflow.run,
        "MyUnreliableTask",
        id=workflow_id,
        task_queue="unreliable-task-queue",
    )

    print(f"Workflow started! ID: {workflow_id}")
    print("Now starting worker to process the workflow...\n")

    # Start worker that will process the workflow
    async with Worker(
        client,
        task_queue="unreliable-task-queue",
        workflows=[UnreliableTaskWorkflow],
        activities=[unreliable_task],
    ):
        # Wait for workflow to complete
        result = await handle.result()
        print(f"\n{'=' * 60}")
        print(f"WORKFLOW COMPLETED SUCCESSFULLY!")
        print(f"Result: {result}")
        print(f"{'=' * 60}")


if __name__ == "__main__":
    asyncio.run(main())

"""
Orchestrator workflow engine.

Event-driven workflow coordination managing the complete lifecycle:
- Meeting preparation workflows
- Meeting summarization workflows
- Follow-up workflows
- Agent invocation and coordination
- State management and persistence
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import sys
import time
from datetime import datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import httpx
from pydantic import BaseModel, Field

from shared import (
    AgentCompletedEvent,
    AgentInvokedEvent,
    BaseEvent,
    EventBus,
    EventType,
    FollowupRequiredEvent,
    FollowupSentEvent,
    MeetingCompletedEvent,
    MeetingScheduledEvent,
    ServiceObservability,
    SummaryGeneratedEvent,
)

logger = logging.getLogger(__name__)


class WorkflowStatus(str, Enum):
    """Workflow execution status."""

    PENDING = "pending"
    RUNNING = "running"
    WAITING = "waiting"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class WorkflowType(str, Enum):
    """Types of workflows the orchestrator manages."""

    MEETING_PREP = "meeting_prep"
    MEETING_SUMMARY = "meeting_summary"
    FOLLOWUP = "followup"
    VOICE_CALL = "voice_call"


class WorkflowState(BaseModel):
    """Workflow execution state."""

    workflow_id: str
    workflow_type: WorkflowType
    status: WorkflowStatus = WorkflowStatus.PENDING
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    
    # Workflow data
    meeting_id: Optional[str] = None
    context: Dict[str, Any] = Field(default_factory=dict)
    
    # Execution tracking
    current_step: Optional[str] = None
    completed_steps: List[str] = Field(default_factory=list)
    error_message: Optional[str] = None
    retry_count: int = 0
    max_retries: int = 3


class OrchestratorEngine:
    """Event-driven workflow orchestration engine.

    Coordinates complex multi-agent workflows by:
    - Listening to events on the event bus
    - Managing workflow state machines
    - Invoking agents via HTTP/gRPC
    - Handling retries and error recovery
    - Publishing progress events
    """

    def __init__(
        self,
        event_bus: EventBus,
        observability: ServiceObservability,
        redis_client: Any,
        config: Dict[str, Any],
    ) -> None:
        """Initialize orchestrator engine.

        Args:
            event_bus: Event bus for pub/sub
            observability: Observability manager
            redis_client: Redis client for state storage
            config: Configuration dictionary
        """
        self.event_bus = event_bus
        self.observability = observability
        self.redis = redis_client
        self.config = config
        
        # Workflow state storage (Redis hash)
        self.workflows: Dict[str, WorkflowState] = {}
        
        # HTTP client for agent invocation
        self.http_client = httpx.AsyncClient(timeout=300.0)
        
        # Agent service URLs
        self.agent_urls = {
            "summarizer": config.get("agent_summarizer_url", "http://agent-summarizer:8002"),
            "followup": config.get("agent_followup_url", "http://agent-followup:8003"),
            "communicator": config.get("agent_communicator_url", "http://agent-communicator:8004"),
        }
        
        # Workflow handlers
        self._workflow_handlers: Dict[WorkflowType, Callable] = {
            WorkflowType.MEETING_PREP: self._handle_meeting_prep_workflow,
            WorkflowType.MEETING_SUMMARY: self._handle_meeting_summary_workflow,
            WorkflowType.FOLLOWUP: self._handle_followup_workflow,
        }

        self.slack_integration_url: Optional[str] = config.get("slack_integration_url")
        self.slack_signing_secret: Optional[str] = config.get("slack_signing_secret")
        
        # Running flag
        self._running = False
        self._tasks: List[asyncio.Task] = []

    async def start(self) -> None:
        """Start the orchestrator engine."""
        logger.info("Starting orchestrator engine")
        self._running = True
        
        # Subscribe to events
        self.event_bus.subscribe(EventType.MEETING_SCHEDULED, self._on_meeting_scheduled)
        self.event_bus.subscribe(EventType.MEETING_COMPLETED, self._on_meeting_completed)
        self.event_bus.subscribe(EventType.SUMMARY_GENERATED, self._on_summary_generated)
        self.event_bus.subscribe(EventType.AGENT_COMPLETED, self._on_agent_completed)
        
        # Start event consumer
        consumer_task = asyncio.create_task(
            self.event_bus.start_consuming("orchestrator-engine")
        )
        self._tasks.append(consumer_task)
        
        # Start workflow monitor (checks for stuck workflows)
        monitor_task = asyncio.create_task(self._workflow_monitor())
        self._tasks.append(monitor_task)
        
        logger.info("Orchestrator engine started")

    async def stop(self) -> None:
        """Stop the orchestrator engine."""
        logger.info("Stopping orchestrator engine")
        self._running = False
        
        # Cancel all tasks
        for task in self._tasks:
            task.cancel()
        
        # Wait for tasks to complete
        await asyncio.gather(*self._tasks, return_exceptions=True)
        
        # Close HTTP client
        await self.http_client.aclose()
        
        logger.info("Orchestrator engine stopped")

    async def _on_meeting_scheduled(self, event: MeetingScheduledEvent) -> None:
        """Handle meeting scheduled event - start prep workflow.

        Args:
            event: Meeting scheduled event
        """
        with self.observability.trace_operation("workflow.meeting_prep.start") as span:
            span.set_tag("meeting_id", event.meeting_id)
            
            logger.info("Meeting scheduled: %s - %s", event.meeting_id, event.title)
            
            # Create prep workflow
            workflow_id = f"prep-{event.meeting_id}"
            workflow = WorkflowState(
                workflow_id=workflow_id,
                workflow_type=WorkflowType.MEETING_PREP,
                status=WorkflowStatus.PENDING,
                meeting_id=event.meeting_id,
                context={
                    "title": event.title,
                    "starts_at": event.starts_at.isoformat(),
                    "attendees": event.attendees,
                    "conference_link": event.conference_link,
                },
            )
            
            await self._save_workflow_state(workflow)
            
            # Schedule prep workflow (15 minutes before meeting)
            prep_time = event.starts_at - timedelta(minutes=15)
            delay_seconds = (prep_time - datetime.utcnow()).total_seconds()
            
            if delay_seconds > 0:
                logger.info("Scheduling prep workflow for %s in %d seconds", event.meeting_id, delay_seconds)
                asyncio.create_task(self._schedule_workflow(workflow_id, delay_seconds))
            else:
                # Meeting is soon or has passed, execute immediately
                asyncio.create_task(self._execute_workflow(workflow_id))

    async def _on_meeting_completed(self, event: MeetingCompletedEvent) -> None:
        """Handle meeting completed event - start summary workflow.

        Args:
            event: Meeting completed event
        """
        with self.observability.trace_operation("workflow.meeting_summary.start") as span:
            span.set_tag("meeting_id", event.meeting_id)
            
            logger.info("Meeting completed: %s - %s", event.meeting_id, event.title)
            
            # Create summary workflow
            workflow_id = f"summary-{event.meeting_id}"
            workflow = WorkflowState(
                workflow_id=workflow_id,
                workflow_type=WorkflowType.MEETING_SUMMARY,
                status=WorkflowStatus.PENDING,
                meeting_id=event.meeting_id,
                context={
                    "title": event.title,
                    "transcript_url": event.transcript_url,
                    "fireflies_meeting_id": event.fireflies_meeting_id,
                    "attendees": event.attendees,
                    "duration_minutes": event.duration_minutes,
                },
            )
            
            await self._save_workflow_state(workflow)
            
            # Execute immediately
            asyncio.create_task(self._execute_workflow(workflow_id))

    async def _on_summary_generated(self, event: SummaryGeneratedEvent) -> None:
        """Handle summary generated event - trigger follow-up workflow.

        Args:
            event: Summary generated event
        """
        with self.observability.trace_operation("workflow.followup.start") as span:
            span.set_tag("meeting_id", event.meeting_id)
            
            logger.info("Summary generated for meeting: %s", event.meeting_id)
            
            # Create follow-up workflow
            workflow_id = f"followup-{event.meeting_id}"
            workflow = WorkflowState(
                workflow_id=workflow_id,
                workflow_type=WorkflowType.FOLLOWUP,
                status=WorkflowStatus.PENDING,
                meeting_id=event.meeting_id,
                context={
                    "summary": event.summary,
                    "action_items": event.action_items,
                    "risks": event.risks,
                    "summary_metadata": event.summary_metadata,
                },
            )
            
            await self._save_workflow_state(workflow)
            
            # Execute with delay (15 minutes after meeting ends)
            delay_seconds = self.config.get("followup_delay_seconds", 900)
            asyncio.create_task(self._schedule_workflow(workflow_id, delay_seconds))

    async def _on_agent_completed(self, event: AgentCompletedEvent) -> None:
        """Handle agent completion - update workflow state.

        Args:
            event: Agent completed event
        """
        logger.debug("Agent completed: %s - %s", event.agent_name, event.task_id)
        
        # Find workflows waiting for this agent
        for workflow in list(self.workflows.values()):
            if (
                workflow.status == WorkflowStatus.WAITING
                and workflow.current_step == event.task_id
            ):
                if event.status == "success":
                    workflow.completed_steps.append(event.task_id)
                    workflow.status = WorkflowStatus.RUNNING
                    await self._save_workflow_state(workflow)
                    asyncio.create_task(self._execute_workflow(workflow.workflow_id))
                else:
                    workflow.error_message = event.error_message
                    await self._handle_workflow_failure(workflow)

    async def _schedule_workflow(self, workflow_id: str, delay_seconds: float) -> None:
        """Schedule a workflow to execute after a delay.

        Args:
            workflow_id: Workflow ID
            delay_seconds: Delay in seconds
        """
        await asyncio.sleep(delay_seconds)
        await self._execute_workflow(workflow_id)

    async def _execute_workflow(self, workflow_id: str) -> None:
        """Execute a workflow.

        Args:
            workflow_id: Workflow ID
        """
        workflow = await self._load_workflow_state(workflow_id)
        if not workflow:
            logger.error("Workflow not found: %s", workflow_id)
            return
        
        if workflow.status == WorkflowStatus.CANCELLED:
            logger.info("Workflow cancelled: %s", workflow_id)
            return
        
        with self.observability.trace_operation(f"workflow.{workflow.workflow_type}.execute") as span:
            span.set_tag("workflow_id", workflow_id)
            span.set_tag("meeting_id", workflow.meeting_id)
            
            try:
                workflow.status = WorkflowStatus.RUNNING
                workflow.started_at = datetime.utcnow()
                await self._save_workflow_state(workflow)
                
                # Execute workflow handler
                handler = self._workflow_handlers.get(workflow.workflow_type)
                if handler:
                    await handler(workflow)
                else:
                    raise ValueError(f"No handler for workflow type: {workflow.workflow_type}")
                
                # Mark complete if not waiting
                if workflow.status == WorkflowStatus.RUNNING:
                    workflow.status = WorkflowStatus.COMPLETED
                    workflow.completed_at = datetime.utcnow()
                    await self._save_workflow_state(workflow)
                    
                    logger.info("Workflow completed: %s", workflow_id)
                    self.observability.emit_metric(
                        "workflow.completed",
                        1.0,
                        {"workflow_type": workflow.workflow_type.value},
                    )
            
            except Exception as exc:
                logger.exception("Workflow execution failed: %s - %s", workflow_id, exc)
                workflow.error_message = str(exc)
                await self._handle_workflow_failure(workflow)

    async def _handle_meeting_prep_workflow(self, workflow: WorkflowState) -> None:
        """Execute meeting preparation workflow.

        Args:
            workflow: Workflow state
        """
        logger.info("Executing meeting prep workflow: %s", workflow.workflow_id)
        
        # Step 1: Analyze meeting context
        workflow.current_step = "analyze_context"
        await self._save_workflow_state(workflow)
        
        # For now, just log - in full implementation, would call an agent
        logger.info("Meeting prep for: %s", workflow.context.get("title"))
        workflow.completed_steps.append("analyze_context")
        
        # Step 2: Generate prep summary (placeholder)
        workflow.current_step = "generate_prep"
        await self._save_workflow_state(workflow)
        
        prep_summary = {
            "meeting_title": workflow.context.get("title"),
            "attendees": workflow.context.get("attendees", []),
            "agenda": "Auto-generated agenda",
        }
        
        workflow.context["prep_summary"] = prep_summary
        workflow.completed_steps.append("generate_prep")
        await self._save_workflow_state(workflow)

    async def _handle_meeting_summary_workflow(self, workflow: WorkflowState) -> None:
        """Execute meeting summarization workflow.

        Args:
            workflow: Workflow state
        """
        logger.info("Executing meeting summary workflow: %s", workflow.workflow_id)
        
        # Step 1: Fetch transcript
        workflow.current_step = "fetch_transcript"
        await self._save_workflow_state(workflow)
        
        transcript_url = workflow.context.get("transcript_url")
        fireflies_id = workflow.context.get("fireflies_meeting_id")
        
        transcript_text = None
        if transcript_url:
            # Fetch from URL
            try:
                response = await self.http_client.get(transcript_url)
                response.raise_for_status()
                transcript_text = response.text
            except httpx.HTTPError as exc:
                logger.warning("Failed to fetch transcript from URL: %s", exc)
        
        if not transcript_text and fireflies_id:
            # Fetch from Fireflies
            # In full implementation, call Fireflies API
            transcript_text = "[Transcript would be fetched from Fireflies]"
        
        if not transcript_text:
            transcript_text = f"[No transcript available for {workflow.context.get('title')}]"
        
        workflow.context["transcript_text"] = transcript_text
        workflow.completed_steps.append("fetch_transcript")
        
        # Step 2: Invoke summarizer agent
        workflow.current_step = "invoke_summarizer"
        await self._save_workflow_state(workflow)
        
        task_id = f"summarize-{workflow.meeting_id}"
        
        if not self.slack_signing_secret:
            logger.warning(
                "Slack signing secret not configured; attempting unsigned Slack follow-up request."
            )

        try:
            # Publish agent invoked event
            invoked_event = AgentInvokedEvent(
                agent_name="summarizer",
                task_id=task_id,
                input_data={
                    "meeting_id": workflow.meeting_id,
                    "title": workflow.context.get("title"),
                    "transcript": transcript_text,
                },
                source_service="orchestrator",
                correlation_id=workflow.workflow_id,
            )
            await self.event_bus.publish(invoked_event)
            
            # Call summarizer agent
            response = await self.http_client.post(
                f"{self.agent_urls['summarizer']}/summarize",
                json={
                    "task_id": task_id,
                    "meeting_id": workflow.meeting_id,
                    "title": workflow.context.get("title"),
                    "transcript": transcript_text,
                },
            )
            response.raise_for_status()
            summary_result = response.json()
            
            workflow.context["summary"] = summary_result.get("summary")
            workflow.context["action_items"] = summary_result.get("action_items", [])
            workflow.context["risks"] = summary_result.get("risks", [])
            workflow.completed_steps.append("invoke_summarizer")
            
            # Publish summary generated event
            summary_event = SummaryGeneratedEvent(
                meeting_id=workflow.meeting_id,
                summary=summary_result.get("summary", ""),
                action_items=summary_result.get("action_items", []),
                risks=summary_result.get("risks", []),
                summary_metadata=summary_result.get("metadata", {}),
                source_service="orchestrator",
                correlation_id=workflow.workflow_id,
            )
            await self.event_bus.publish(summary_event)
            
            # Publish agent completed event
            completed_event = AgentCompletedEvent(
                agent_name="summarizer",
                task_id=task_id,
                output_data=summary_result,
                status="success",
                duration_seconds=response.elapsed.total_seconds(),
                source_service="orchestrator",
                correlation_id=workflow.workflow_id,
            )
            await self.event_bus.publish(completed_event)
            
            await self._save_workflow_state(workflow)
            
        except httpx.HTTPError as exc:
            logger.exception("Failed to invoke summarizer agent: %s", exc)
            raise

    async def _handle_followup_workflow(self, workflow: WorkflowState) -> None:
        """Execute follow-up workflow.

        Args:
            workflow: Workflow state
        """
        logger.info("Executing follow-up workflow: %s", workflow.workflow_id)
        
        # Step 1: Invoke follow-up agent
        workflow.current_step = "invoke_followup"
        await self._save_workflow_state(workflow)
        
        task_id = f"followup-{workflow.meeting_id}"
        
        try:
            # Publish event
            invoked_event = AgentInvokedEvent(
                agent_name="followup",
                task_id=task_id,
                input_data={
                    "meeting_id": workflow.meeting_id,
                    "summary": workflow.context.get("summary"),
                    "action_items": workflow.context.get("action_items", []),
                },
                source_service="orchestrator",
                correlation_id=workflow.workflow_id,
            )
            await self.event_bus.publish(invoked_event)
            
            # Call follow-up agent
            response = await self.http_client.post(
                f"{self.agent_urls['followup']}/followup",
                json={
                    "task_id": task_id,
                    "meeting_id": workflow.meeting_id,
                    "summary": workflow.context.get("summary"),
                    "action_items": workflow.context.get("action_items", []),
                },
            )
            response.raise_for_status()
            followup_result = response.json()
            
            workflow.completed_steps.append("invoke_followup")

            events_to_publish: List[FollowupSentEvent] = []

            email_event = FollowupSentEvent(
                meeting_id=workflow.meeting_id,
                followup_type="email",
                message_id=followup_result.get("message_id"),
                recipients=followup_result.get("recipients", []),
                status="sent",
                source_service="orchestrator",
                correlation_id=workflow.workflow_id,
            )
            events_to_publish.append(email_event)

            slack_payload = followup_result.get("slack") or {}
            if slack_payload.get("send"):
                slack_result = await self._send_slack_followup(workflow, slack_payload)
                events_to_publish.append(
                    FollowupSentEvent(
                        meeting_id=workflow.meeting_id,
                        followup_type="slack",
                        message_id=slack_result.get("message_ts"),
                        recipients=[slack_result["channel"]] if slack_result.get("channel") else [],
                        status=slack_result.get("status", "skipped"),
                        source_service="orchestrator",
                        correlation_id=workflow.workflow_id,
                    )
                )

            for followup_event in events_to_publish:
                await self.event_bus.publish(followup_event)
            
            await self._save_workflow_state(workflow)
            
        except httpx.HTTPError as exc:
            logger.exception("Failed to invoke follow-up agent: %s", exc)
            raise

    async def _send_slack_followup(
        self,
        workflow: WorkflowState,
        slack_payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        channel = slack_payload.get("channel")
        if not channel:
            logger.warning(
                "Slack follow-up requested but channel missing (workflow=%s)",
                workflow.workflow_id,
            )
            return {"status": "failed"}

        if not self.slack_integration_url:
            logger.warning(
                "Slack integration URL not configured; skipping Slack follow-up (workflow=%s)",
                workflow.workflow_id,
            )
            return {"status": "skipped", "channel": channel}

        payload = {
            "channel": channel,
            "text": slack_payload.get("message") or "Meeting follow-up summary available.",
            "blocks": slack_payload.get("blocks") or None,
            "metadata": {
                "workflow_id": workflow.workflow_id,
                "meeting_id": workflow.meeting_id,
            },
        }

        try:
            response_data = await self._post_to_slack_integration("/messages", payload)
            message_ts = response_data.get("ts") or response_data.get("message", {}).get("ts")
            logger.info(
                "Posted Slack follow-up for workflow %s (channel=%s, ts=%s)",
                workflow.workflow_id,
                channel,
                message_ts,
            )
            return {"status": "sent", "message_ts": message_ts, "channel": channel}
        except httpx.HTTPError as exc:
            logger.exception(
                "Failed to post Slack follow-up for workflow %s: %s",
                workflow.workflow_id,
                exc,
            )
            return {"status": "failed", "channel": channel}

    async def _post_to_slack_integration(self, path: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        url = self.slack_integration_url.rstrip("/") + path
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        headers = {"Content-Type": "application/json"}

        if self.slack_signing_secret:
            timestamp = str(int(time.time()))
            basestring = b"v0:" + timestamp.encode("utf-8") + b":" + body
            signature = hmac.new(
                self.slack_signing_secret.encode("utf-8"),
                basestring,
                hashlib.sha256,
            ).hexdigest()
            headers["X-Slack-Request-Timestamp"] = timestamp
            headers["X-Slack-Signature"] = f"v0={signature}"

        response = await self.http_client.post(url, content=body, headers=headers)
        response.raise_for_status()
        if not response.content:
            return {}
        return response.json()

    async def _handle_workflow_failure(self, workflow: WorkflowState) -> None:
        """Handle workflow failure with retry logic.

        Args:
            workflow: Failed workflow state
        """
        workflow.retry_count += 1
        
        if workflow.retry_count < workflow.max_retries:
            logger.warning(
                "Workflow %s failed, retrying (%d/%d): %s",
                workflow.workflow_id,
                workflow.retry_count,
                workflow.max_retries,
                workflow.error_message,
            )
            workflow.status = WorkflowStatus.PENDING
            await self._save_workflow_state(workflow)
            
            # Exponential backoff
            delay = 2 ** workflow.retry_count
            asyncio.create_task(self._schedule_workflow(workflow.workflow_id, delay))
        else:
            logger.error(
                "Workflow %s failed after %d retries: %s",
                workflow.workflow_id,
                workflow.max_retries,
                workflow.error_message,
            )
            workflow.status = WorkflowStatus.FAILED
            workflow.completed_at = datetime.utcnow()
            await self._save_workflow_state(workflow)
            
            self.observability.emit_metric(
                "workflow.failed",
                1.0,
                {"workflow_type": workflow.workflow_type.value},
            )

    async def _workflow_monitor(self) -> None:
        """Monitor workflows for timeouts and stuck states."""
        while self._running:
            try:
                await asyncio.sleep(60)  # Check every minute
                
                # Check for stuck workflows
                for workflow in list(self.workflows.values()):
                    if workflow.status == WorkflowStatus.RUNNING:
                        elapsed = (datetime.utcnow() - workflow.updated_at).total_seconds()
                        if elapsed > 3600:  # 1 hour timeout
                            logger.warning("Workflow %s appears stuck, marking as failed", workflow.workflow_id)
                            workflow.status = WorkflowStatus.FAILED
                            workflow.error_message = "Workflow timeout - no progress in 1 hour"
                            await self._save_workflow_state(workflow)
            
            except Exception as exc:
                logger.exception("Workflow monitor error: %s", exc)

    async def _save_workflow_state(self, workflow: WorkflowState) -> None:
        """Save workflow state to Redis.

        Args:
            workflow: Workflow state to save
        """
        workflow.updated_at = datetime.utcnow()
        self.workflows[workflow.workflow_id] = workflow
        
        # Persist to Redis
        key = f"budai:workflow:{workflow.workflow_id}"
        await self.redis.set(key, workflow.model_dump_json(), ex=86400 * 7)  # 7 day TTL

    async def _load_workflow_state(self, workflow_id: str) -> Optional[WorkflowState]:
        """Load workflow state from Redis.

        Args:
            workflow_id: Workflow ID

        Returns:
            Workflow state or None if not found
        """
        # Check in-memory cache
        if workflow_id in self.workflows:
            return self.workflows[workflow_id]
        
        # Load from Redis
        key = f"budai:workflow:{workflow_id}"
        data = await self.redis.get(key)
        if data:
            workflow = WorkflowState.model_validate_json(data)
            self.workflows[workflow_id] = workflow
            return workflow
        
        return None

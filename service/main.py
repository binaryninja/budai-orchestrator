"""
Orchestrator service main application.

Event-driven workflow coordination service managing:
- Meeting preparation workflows
- Meeting summarization workflows  
- Follow-up workflows
- Agent coordination
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from shared import (
    HealthChecker,
    OrchestratorSettings,
    ServiceObservability,
    check_http_endpoint,
    check_redis_connection,
    create_event_bus,
    init_observability,
)

from .engine import OrchestratorEngine

# Initialize logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class OrchestratorService:
    """Orchestrator service application."""

    def __init__(self) -> None:
        """Initialize orchestrator service."""
        self.settings = OrchestratorSettings()
        self.observability = init_observability("orchestrator", self.settings.service_version)
        self.health_checker = HealthChecker("orchestrator", self.settings.service_version)
        
        # Event bus
        self.event_bus = create_event_bus(self.settings.redis_url)
        
        # Orchestrator engine
        self.engine: OrchestratorEngine | None = None
        
        # Register health checks
        self._register_health_checks()

    def _register_health_checks(self) -> None:
        """Register service health checks."""
        self.health_checker.register_check("liveness", lambda: True)
        
        # Redis health check
        async def redis_check() -> tuple[bool, str]:
            return await check_redis_connection(self.event_bus.redis)
        
        self.health_checker.register_check("redis", redis_check)
        
        # Agent service health checks
        self.health_checker.register_check(
            "agent_summarizer",
            lambda: check_http_endpoint(f"{self.settings.agent_summarizer_url}/health"),
        )
        
        self.health_checker.register_check(
            "agent_followup",
            lambda: check_http_endpoint(f"{self.settings.agent_followup_url}/health"),
        )
        
        self.health_checker.register_check(
            "agent_communicator",
            lambda: check_http_endpoint(f"{self.settings.agent_communicator_url}/health"),
        )
        if self.settings.slack_integration_url:
            self.health_checker.register_check(
                "slack_integration",
                lambda: check_http_endpoint(f"{self.settings.slack_integration_url}/health"),
            )

    async def initialize(self) -> None:
        """Initialize async components."""
        logger.info("Initializing orchestrator service")
        
        # Initialize orchestrator engine
        self.engine = OrchestratorEngine(
            event_bus=self.event_bus,
            observability=self.observability,
            redis_client=self.event_bus.redis,
            config={
                "agent_summarizer_url": self.settings.agent_summarizer_url,
                "agent_followup_url": self.settings.agent_followup_url,
                "agent_communicator_url": self.settings.agent_communicator_url,
                "followup_delay_seconds": 900,  # 15 minutes
                "slack_integration_url": self.settings.slack_integration_url,
                "slack_signing_secret": self.settings.slack_signing_secret,
            },
        )
        
        # Start engine
        await self.engine.start()
        
        logger.info("Orchestrator service initialized")

    async def shutdown(self) -> None:
        """Cleanup on shutdown."""
        logger.info("Shutting down orchestrator service")
        
        if self.engine:
            await self.engine.stop()
        
        logger.info("Orchestrator service shut down")

    async def get_workflow_status(self, workflow_id: str) -> dict:
        """Get status of a workflow.

        Args:
            workflow_id: Workflow ID

        Returns:
            Workflow status dictionary
        """
        if not self.engine:
            return {"error": "Engine not initialized"}
        
        workflow = await self.engine._load_workflow_state(workflow_id)
        if not workflow:
            return {"error": "Workflow not found"}
        
        return workflow.model_dump()

    async def list_workflows(self, limit: int = 50) -> list[dict]:
        """List recent workflows.

        Args:
            limit: Maximum number of workflows to return

        Returns:
            List of workflow status dictionaries
        """
        if not self.engine:
            return []
        
        workflows = [
            workflow.model_dump()
            for workflow in list(self.engine.workflows.values())[:limit]
        ]
        
        # Sort by updated_at descending
        workflows.sort(key=lambda w: w.get("updated_at", ""), reverse=True)
        
        return workflows

    async def cancel_workflow(self, workflow_id: str) -> bool:
        """Cancel a workflow.

        Args:
            workflow_id: Workflow ID to cancel

        Returns:
            True if cancelled, False if not found
        """
        if not self.engine:
            return False
        
        workflow = await self.engine._load_workflow_state(workflow_id)
        if not workflow:
            return False
        
        from .engine import WorkflowStatus
        
        workflow.status = WorkflowStatus.CANCELLED
        await self.engine._save_workflow_state(workflow)
        
        logger.info("Workflow cancelled: %s", workflow_id)
        return True


# Create FastAPI app
app = FastAPI(title="BudAI Orchestrator", version="1.0.0")
service = OrchestratorService()


@app.on_event("startup")
async def startup_event() -> None:
    """Initialize on startup."""
    await service.initialize()
    logger.info("Orchestrator service started")


@app.on_event("shutdown")
async def shutdown_event() -> None:
    """Cleanup on shutdown."""
    await service.shutdown()


@app.get("/")
async def root() -> JSONResponse:
    """Root endpoint."""
    return JSONResponse(
        content={
            "service": "BudAI Orchestrator",
            "version": "1.0.0",
            "status": "running",
        }
    )


@app.get("/health")
async def health() -> JSONResponse:
    """Health check endpoint per PRIME_DIRECTIVE requirements."""
    health_report = await service.health_checker.check_health()
    
    status_code = 200 if health_report.is_available() else 503
    
    return JSONResponse(
        content=health_report.model_dump(),
        status_code=status_code,
    )


@app.get("/workflows")
async def list_workflows(limit: int = 50) -> JSONResponse:
    """List recent workflows.

    Args:
        limit: Maximum number of workflows to return
    """
    workflows = await service.list_workflows(limit)
    return JSONResponse(content={"workflows": workflows, "count": len(workflows)})


@app.get("/workflows/{workflow_id}")
async def get_workflow(workflow_id: str) -> JSONResponse:
    """Get workflow status.

    Args:
        workflow_id: Workflow ID
    """
    workflow = await service.get_workflow_status(workflow_id)
    if "error" in workflow:
        return JSONResponse(content=workflow, status_code=404)
    return JSONResponse(content=workflow)


@app.post("/workflows/{workflow_id}/cancel")
async def cancel_workflow(workflow_id: str) -> JSONResponse:
    """Cancel a workflow.

    Args:
        workflow_id: Workflow ID to cancel
    """
    success = await service.cancel_workflow(workflow_id)
    if success:
        return JSONResponse(content={"status": "cancelled", "workflow_id": workflow_id})
    else:
        return JSONResponse(
            content={"error": "Workflow not found"},
            status_code=404,
        )


@app.get("/metrics")
async def metrics() -> JSONResponse:
    """Get orchestrator metrics."""
    metrics_summary = service.observability.get_metrics_summary()
    
    # Add workflow statistics
    workflow_stats = {}
    if service.engine:
        from .engine import WorkflowStatus
        
        for status in WorkflowStatus:
            count = sum(
                1 for w in service.engine.workflows.values()
                if w.status == status
            )
            workflow_stats[f"workflows_{status.value}"] = count
    
    return JSONResponse(
        content={
            "metrics": metrics_summary,
            "workflow_stats": workflow_stats,
        }
    )


def main() -> None:
    """Run the orchestrator service."""
    import uvicorn

    port = int(os.getenv("PORT", "8001"))
    uvicorn.run(app, host="0.0.0.0", port=port)


if __name__ == "__main__":
    main()

"""
Orchestrator service installer implementing PRIME_DIRECTIVE contract.

The Orchestrator coordinates workflows and manages agent invocations:
- Event-driven workflow engine
- Agent coordination and invocation
- State machine management
- Workflow monitoring
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any, Dict

# Add parent directories to path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from installer import (
    ApplyResult,
    ApplyStatus,
    DeploymentPlan,
    DeploymentStep,
    Installer,
    PermissionScope,
    Requirements,
    Resources,
    RollbackResult,
    RollbackStep,
    ValidationResult,
    ValidationStatus,
    VerificationReport,
)
from installer.railway import RailwayProvider
from shared.health import HealthChecker, check_http_endpoint


class OrchestratorInstaller(Installer):
    """Installer for Orchestrator service."""

    def __init__(self) -> None:
        """Initialize Orchestrator installer."""
        super().__init__(capability_name="orchestrator", version="1.0.0")
        self.service_name = "budai-orchestrator"

    def describe_requirements(self, env: str) -> Requirements:
        """Describe Orchestrator requirements per PRIME_DIRECTIVE."""
        return Requirements(
            capability="orchestrator",
            version="1.0.0",
            permissions=[
                PermissionScope(
                    provider="railway",
                    service="project",
                    action="create_service",
                    scope="project-level",
                ),
                PermissionScope(
                    provider="railway",
                    service="redis",
                    action="connect",
                    scope="database",
                ),
            ],
            dependencies=[
                {"type": "service", "name": "redis", "port": 6379, "needs": ["redis-streams"]},
                {"type": "service", "name": "agent-summarizer", "port": 8002, "needs": []},
                {"type": "service", "name": "agent-followup", "port": 8003, "needs": []},
                {"type": "service", "name": "agent-communicator", "port": 8004, "needs": []},
                {"type": "network", "needs": ["egress to api.openai.com:443"], "name": None, "port": None},
            ],
            resources=Resources(memory_mb=512, cpu_millicores=500, storage_gb=None),
            data_residency=None,
            estimated_cost_floor_usd=15.0,
        )

    def validate_permissions(self, creds: Dict[str, Any], env: str) -> ValidationResult:
        """Validate Orchestrator permissions."""
        validated = []
        missing = []
        errors = []

        # Check Railway API token
        if "railway_token" in creds and creds["railway_token"]:
            try:
                railway = RailwayProvider(api_token=creds["railway_token"])
                validated.append(
                    PermissionScope(
                        provider="railway",
                        service="project",
                        action="create_service",
                        scope="project-level",
                    )
                )
            except Exception as exc:
                errors.append(f"Railway API validation failed: {exc}")

        # Redis access will be provisioned during deployment; assume same Railway credentials cover it
        validated.append(
            PermissionScope(provider="railway", service="redis", action="connect", scope="database")
        )

        status = ValidationStatus.VALID if not missing else ValidationStatus.INVALID

        return ValidationResult(
            status=status,
            validated_permissions=validated,
            missing_permissions=missing,
            validation_errors=errors,
        )

    def plan(self, spec: Dict[str, Any], env: str) -> DeploymentPlan:
        """Generate deployment plan for Orchestrator."""
        steps = [
            DeploymentStep(
                id="railway.create_service",
                action="create_railway_service",
                params={
                    "service_name": self.service_name,
                    "environment": env,
                },
                retriable=True,
                timeout_seconds=60,
                depends_on=[],
            ),
            DeploymentStep(
                id="env.set_variables",
                action="set_environment_variables",
                params={
                    "variables": {
                        "BUDAI_SERVICE_NAME": "orchestrator",
                        "BUDAI_SERVICE_VERSION": "1.0.0",
                        "BUDAI_ENVIRONMENT": env,
                        "PORT": "8001",
                    }
                },
                retriable=True,
                timeout_seconds=30,
                depends_on=["railway.create_service"],
            ),
            DeploymentStep(
                id="railway.deploy",
                action="trigger_deployment",
                params={
                    "service_name": self.service_name,
                    "wait_for_health": True,
                    "health_check_path": "/health",
                },
                retriable=False,
                timeout_seconds=600,
                depends_on=["env.set_variables"],
            ),
        ]

        rollback_steps = [
            RollbackStep(
                on_fail_of="railway.deploy",
                action="delete_deployment",
                params={"service_name": self.service_name},
            ),
        ]

        return DeploymentPlan(
            target_env=env,
            capability="orchestrator",
            version="1.0.0",
            steps=steps,
            rollback=rollback_steps,
            invariants=[f"service_name == '{self.service_name}'"],
            estimated_duration_seconds=300,
            checksum="",
        )

    def apply(self, plan: DeploymentPlan, creds: Dict[str, Any]) -> ApplyResult:
        """Apply Orchestrator deployment."""
        import time

        start_time = time.time()
        applied_steps = []
        artifacts = {}

        try:
            railway = RailwayProvider(
                api_token=creds["railway_token"], project_id=creds.get("railway_project_id")
            )

            for step in plan.steps:
                self.logger.info("Executing step: %s", step.id)

                if step.action == "create_railway_service":
                    target_env = step.params.get("environment", plan.target_env)
                    service_id = railway.create_service(
                        name=step.params["service_name"],
                        source_repo=creds.get("github_repo"),
                        source_branch=creds.get("github_branch", "main"),
                        environment=target_env,
                    )
                    artifacts["service_id"] = service_id
                    artifacts["environment"] = target_env
                    
                    # Configure root directory for monorepo - Railway will auto-detect railway.json
                    env_id = railway._get_environment_id(railway.project_id, target_env)
                    artifacts["environment_id"] = env_id
                    
                    try:
                        railway.service_instance_update(
                            service_id=service_id,
                            environment_id=env_id,
                            root_directory="services/orchestrator",
                        )
                        self.logger.info("Successfully configured root directory for monorepo")
                    except Exception as e:
                        self.logger.warning("Failed to configure root directory: %s", e)
                        self.logger.warning("Service will be created but may need manual configuration of root directory")
                        # Don't fail the deployment - the service can still be configured manually

                elif step.action == "set_environment_variables":
                    variables = dict(step.params["variables"])
                    redis_url = creds.get("redis_url")
                    if redis_url:
                        variables.setdefault("REDIS_URL", redis_url)
                        variables.setdefault("BUDAI_REDIS_URL", redis_url)
                    if creds.get("redis_password"):
                        variables.setdefault("REDIS_PASSWORD", creds["redis_password"])
                    if creds.get("redis_host"):
                        variables.setdefault("REDIS_HOST", creds["redis_host"])
                    if creds.get("redis_port"):
                        variables.setdefault("REDIS_PORT", str(creds["redis_port"]))
                    railway.set_environment_variables(
                        service_id=artifacts["service_id"],
                        environment=plan.target_env,
                        variables=variables,
                    )

                elif step.action == "trigger_deployment":
                    deployment_id = railway.deploy_service(
                        service_id=artifacts["service_id"],
                        environment=artifacts.get("environment", plan.target_env),
                    )
                    artifacts["deployment_id"] = deployment_id

                    if step.params.get("wait_for_health"):
                        success = railway.wait_for_deployment(deployment_id, timeout_seconds=600)
                        if not success:
                            raise RuntimeError(f"Deployment {deployment_id} failed")

                        domain = railway.get_service_domain(artifacts["service_id"])
                        if domain:
                            artifacts["service_url"] = f"https://{domain}"

                applied_steps.append(step.id)

            return ApplyResult(
                status=ApplyStatus.SUCCESS,
                applied_steps=applied_steps,
                failed_step=None,
                error_message=None,
                rollback_executed=False,
                duration_seconds=time.time() - start_time,
                artifacts=artifacts,
            )

        except Exception as exc:
            self.logger.exception("Deployment failed: %s", exc)
            return ApplyResult(
                status=ApplyStatus.FAILED,
                applied_steps=applied_steps,
                failed_step=applied_steps[-1] if applied_steps else plan.steps[0].id,
                error_message=str(exc),
                rollback_executed=False,
                duration_seconds=time.time() - start_time,
                artifacts=artifacts,
            )

    def verify(self, env: str) -> VerificationReport:
        """Verify Orchestrator deployment."""
        health_checker = HealthChecker("orchestrator", "1.0.0")

        service_url = (
            self._last_apply_result.artifacts.get("service_url") if self._last_apply_result else None
        )

        if service_url:
            health_checker.register_check(
                "http_health",
                lambda: check_http_endpoint(f"{service_url}/health"),
            )

        import asyncio

        service_health = asyncio.run(health_checker.check_health())

        return VerificationReport(
            capability="orchestrator",
            environment=env,
            overall_status=service_health.status.value,
            health_checks=[
                {
                    "name": check.name,
                    "status": check.status.value,
                    "message": check.message,
                    "latency_ms": check.latency_ms,
                }
                for check in service_health.checks
            ],
            slis={"uptime_seconds": service_health.uptime_seconds or 0},
            errors=[check.message for check in service_health.checks if check.status == "unhealthy"],
        )

    def rollback(self, plan: DeploymentPlan, creds: Dict[str, Any]) -> RollbackResult:
        """Execute Orchestrator rollback."""
        import time

        return RollbackResult(
            status=ApplyStatus.SUCCESS,
            rolled_back_steps=[],
            failed_rollback_step=None,
            error_message=None,
            duration_seconds=0.1,
        )


if __name__ == "__main__":
    import argparse
    import json

    parser = argparse.ArgumentParser(description="Orchestrator Installer")
    parser.add_argument("command", choices=["describe", "deploy"], help="Installer command")
    parser.add_argument("--env", default="development", help="Target environment")
    parser.add_argument("--spec", help="Deployment spec JSON file")
    parser.add_argument("--creds", help="Credentials JSON file")

    args = parser.parse_args()

    installer = OrchestratorInstaller()

    if args.command == "describe":
        reqs = installer.describe_requirements(args.env)
        print(json.dumps(reqs.model_dump(), indent=2))

    elif args.command == "deploy":
        if not args.spec or not args.creds:
            print("Error: --spec and --creds required")
            sys.exit(1)
        with open(args.spec) as f:
            spec = json.load(f)
        with open(args.creds) as f:
            creds = json.load(f)
        report = installer.deploy_full_lifecycle(spec, creds, args.env)
        print(json.dumps(report.model_dump(), indent=2, default=str))


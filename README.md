# BudAI Orchestrator

Event-driven workflow coordination engine for the BudAI system.

## Purpose

The Orchestrator coordinates complex workflows across multiple AI agents:
- Meeting prep workflows (15min before meeting)
- Meeting summarization workflows (after meeting ends)
- Follow-up workflows (15min after summary)
- Agent invocation and coordination
- Workflow state management

**Port:** 8001

## Environment Variables

Required environment variables:

```bash
# Service identity
BUDAI_SERVICE_NAME=orchestrator
BUDAI_SERVICE_VERSION=1.0.0
BUDAI_ENVIRONMENT=production

# Redis (event bus & state storage)
BUDAI_REDIS_URL=redis://...

# OpenAI
BUDAI_OPENAI_API_KEY=sk-...
BUDAI_OPENAI_DEFAULT_MODEL=gpt-4

# Agent service URLs
BUDAI_AGENT_SUMMARIZER_URL=https://agent-summarizer.up.railway.app
BUDAI_AGENT_FOLLOWUP_URL=https://agent-followup.up.railway.app
BUDAI_AGENT_COMMUNICATOR_URL=https://agent-communicator.up.railway.app

# Optional: Google Calendar integration
GOOGLE_CALENDAR_ENABLED=true
GOOGLE_CLIENT_ID=...
GOOGLE_CLIENT_SECRET=...
```

## Local Development

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Start Redis locally:
```bash
docker run -d -p 6379:6379 redis:7-alpine
```

3. Set environment variables:
```bash
export BUDAI_SERVICE_NAME=orchestrator
export BUDAI_REDIS_URL=redis://localhost:6379/0
export BUDAI_OPENAI_API_KEY=sk-...
export BUDAI_AGENT_SUMMARIZER_URL=http://localhost:8002
```

4. Run the service:
```bash
python service/main.py
```

The service will start on `http://localhost:8001`.

## Railway Deployment

Deploy directly from this repository:

```bash
# Using Railway CLI
railway up

# Or via Railway dashboard
# 1. Connect this repository
# 2. Set environment variables
# 3. Deploy
```

The Railway configuration is defined in `railway.json`.

## Health Check

```bash
curl http://localhost:8001/health
```

Expected response:
```json
{
  "status": "healthy",
  "service": "orchestrator",
  "version": "1.0.0",
  "dependencies": {
    "redis": "healthy",
    "agent_summarizer": "healthy"
  }
}
```

## API Endpoints

### Workflow Management
- `GET /workflows` - List all workflows
- `GET /workflows/{workflow_id}` - Get workflow status
- `POST /workflows/{workflow_id}/cancel` - Cancel a workflow

### Health
- `GET /health` - Health check endpoint

## Architecture

The Orchestrator:
1. Listens to Redis Streams for events (`MeetingCompletedEvent`, etc.)
2. Manages workflow state in Redis
3. Invokes AI agents via HTTP
4. Publishes completion events back to Redis
5. Handles retries and error recovery

## Event Bus

The orchestrator subscribes to these events:
- `MeetingScheduledEvent` - Triggers prep workflow
- `MeetingCompletedEvent` - Triggers summarization workflow
- `SummaryGeneratedEvent` - Triggers follow-up workflow
- `AgentInvokedEvent` - Tracks agent executions
- `AgentCompletedEvent` - Handles agent completions

## Workflows

### Meeting Prep Workflow
1. Fetch calendar event details
2. Retrieve previous meeting context
3. Generate prep brief
4. Send to user via Slack

### Summarization Workflow
1. Fetch meeting transcript
2. Invoke summarizer agent
3. Extract action items and risks
4. Store summary in database
5. Publish `SummaryGeneratedEvent`

### Follow-up Workflow
1. Wait 15 minutes after summary
2. Draft follow-up email
3. Invoke followup agent
4. Send email via Gmail
5. Post to Slack

## Dependencies

- **Redis:** Event bus and workflow state storage (required)
- **Agent Services:** HTTP endpoints for AI agents (required)
- **Google Calendar:** Meeting details (optional)

## License

MIT License - Part of the BudAI project


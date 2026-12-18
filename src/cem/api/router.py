from __future__ import annotations

from fastapi import APIRouter

from cem.api.v1 import agent, customers, feeds, health, ingest, offboarding

api_router = APIRouter()
# Health is deliberately unauthenticated (probes carry no key).
api_router.include_router(health.router, prefix="/health", tags=["health"])
api_router.include_router(customers.router, prefix="/customers", tags=["customers"])
api_router.include_router(feeds.router, prefix="/feeds", tags=["feeds"])
api_router.include_router(ingest.router, prefix="/ingest", tags=["ingest"])
api_router.include_router(offboarding.router, prefix="/offboarding", tags=["offboarding"])
api_router.include_router(agent.router, prefix="/agent", tags=["agent"])

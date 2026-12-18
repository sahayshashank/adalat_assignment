"""Shared app resources (set up in the app lifespan) as FastAPI dependencies."""
from fastapi import Request
from psycopg_pool import AsyncConnectionPool

from core.ml_client import MLClient


def get_pool(request: Request) -> AsyncConnectionPool:
    return request.app.state.pool


def get_ml(request: Request) -> MLClient:
    return request.app.state.ml

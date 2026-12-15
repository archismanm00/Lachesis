
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy import text

from backend.app import models  # noqa: F401
from backend.app.api.jobs import router as jobs_router
from backend.app.api.routes import router as main_router
from backend.app.core.config import settings
from backend.app.db.session import Base, engine
import os
from fastapi.middleware.cors import CORSMiddleware

@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    yield


app = FastAPI(
    title=settings.app_name,
    version="1.0.0",
    description="Distributed systems benchmarking platform",
    lifespan=lifespan,
)

cors_origins = [
    origin.strip()
    for origin in os.getenv(
        "CORS_ORIGINS",
        "http://localhost:5173,http://127.0.0.1:5173",
    ).split(",")
    if origin.strip()
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(main_router)
app.include_router(jobs_router)


@app.get("/api/v1/health")
def health():
    return {
        "success": True,
        "application": settings.app_name,
        "environment": settings.app_environment,
    }


@app.get("/api/v1/health/ready")
def readiness():
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        return {
            "success": True,
            "database": "connected",
        }
    except Exception:
        return {
            "success": False,
            "database": "unavailable",
        }

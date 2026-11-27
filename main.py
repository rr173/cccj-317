"""Root ASGI entry point for `uvicorn main:app`.

The implementation lives in the `app` package.
"""

from app.main import app, create_app

__all__ = ["app", "create_app"]

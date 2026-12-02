"""uvicorn entrypoint:  uvicorn mintbridge.asgi:app"""

from mintbridge.main import create_app

app = create_app()

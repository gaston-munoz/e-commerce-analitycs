from __future__ import annotations

import uvicorn

from ingestion.api.app import create_app
from shared.config.settings import Settings


def main() -> None:
    settings = Settings()
    uvicorn.run(
        create_app(settings),
        host="0.0.0.0",
        port=settings.ingestion_api_port,
        log_config=None,
    )


if __name__ == "__main__":
    main()

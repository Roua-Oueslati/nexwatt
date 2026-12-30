"""Point d'entrée des conteneurs : lance le service désigné par la variable SERVICE."""
import os

import uvicorn


def main():
    service = os.environ["SERVICE"]
    uvicorn.run(
        f"services.{service}.main:app",
        host=os.getenv("HOST", "0.0.0.0"),
        port=int(os.getenv("PORT", "8000")),
        log_level="info",
    )


if __name__ == "__main__":
    main()

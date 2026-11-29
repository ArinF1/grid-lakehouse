import os

from pydantic import BaseModel, SecretStr


class Settings(BaseModel):
    replay_mode: bool = True
    entsoe_api_key: SecretStr | None = None

    @classmethod
    def from_env(cls) -> "Settings":
        return cls.model_validate(
            {
                "replay_mode": os.getenv("REPLAY_MODE", "true"),
                "entsoe_api_key": os.getenv("ENTSOE_API_KEY") or None,
            }
        )

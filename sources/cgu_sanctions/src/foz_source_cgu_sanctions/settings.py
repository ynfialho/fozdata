from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class CguSettings(BaseSettings):
    """The Portal da Transparencia API key, read from FOZ_CGU_API_KEY."""

    model_config = SettingsConfigDict(
        env_file=".env",
        extra="ignore",
        frozen=True,
        populate_by_name=True,
        hide_input_in_errors=True,
    )

    api_key: SecretStr = Field(default=SecretStr(""), alias="FOZ_CGU_API_KEY")

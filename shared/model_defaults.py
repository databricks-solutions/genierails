"""Shared default model names and provider-specific environment overrides."""

DEFAULT_MODELS = {
    "databricks": "databricks-claude-sonnet-4-6",
    "anthropic": "claude-sonnet-4-20250514",
    "openai": "gpt-4o",
}

MODEL_ENV_VARS = {
    "databricks": "MODEL_ENDPOINT",
    "anthropic": "GENIERAILS_ANTHROPIC_MODEL",
    "openai": "GENIERAILS_OPENAI_MODEL",
}

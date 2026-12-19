"""Whitelist do vulture: o que framework, runtime ou código fora de src chamam."""

FRAMEWORK_DECORATORS = ("@*router.*", "@field_validator", "@model_validator")
PYDANTIC_BASES = ("BaseModel",)
PROTOCOL_BASES = ("Protocol",)
RUNTIME_HOOKS = ("__getattr__",)
EXTERNAL_ENTRYPOINTS = (
    "create_app",
    "describe_release_object",
    "export_all",
    "plan_static_release",
)

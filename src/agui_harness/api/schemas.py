from pydantic import BaseModel, ConfigDict, Field


class ForwardedProps(BaseModel):
    model_config = ConfigDict(extra="forbid")
    engine: str | None = None
    workspace: str = "default"
    model: str | None = None


class RunAgentInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    threadId: str
    runId: str
    messages: list[dict]
    forwardedProps: ForwardedProps
    resume: list[dict] | None = None

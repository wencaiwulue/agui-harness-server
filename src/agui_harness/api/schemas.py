from pydantic import BaseModel, ConfigDict, Field


class RunAgentInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    threadId: str
    runId: str
    messages: list[dict]
    forwardedProps: dict = Field(default_factory=dict)
    resume: list[dict] | None = None

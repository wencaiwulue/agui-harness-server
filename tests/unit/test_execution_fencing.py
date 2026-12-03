from agui_harness.domain import TurnCommand, TurnKind, WorkspaceLease


def test_continue_command_and_lease_carry_execution_fence():
    command = TurnCommand(
        session_id="s1", turn_id="t2", kind=TurnKind.CONTINUE,
        native_session_ref="native-1", generation=2, execution_token="attempt-2",
    )
    lease = WorkspaceLease("alice", "alice:default", "pvc-alice", 2, "attempt-2")
    assert command.kind.value == "continue"
    assert command.native_session_ref == "native-1"
    assert lease.generation == 2
    assert lease.execution_token == "attempt-2"

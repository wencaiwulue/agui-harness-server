"""Kubernetes gVisor adapter for credential-free Sandbox Pods."""

from kubernetes import client

from agui_harness.execution.kubernetes_gvisor import KubernetesGVisorBackend


class KubernetesSandboxBackend(KubernetesGVisorBackend):
    DEFAULT_IMAGE = "agui-harness-sandbox:local"
    POD_PREFIX = "sandbox"

    def pod_for(self, spec, name: str, secret_name: str) -> client.V1Pod:
        if not spec.lease:
            raise ValueError("SandboxSpec requires a workspace lease identifier")
        return client.V1Pod(
            metadata=client.V1ObjectMeta(
                name=name,
                labels={"app": "agui-harness-sandbox", "thread": spec.thread_id},
            ),
            spec=client.V1PodSpec(
                runtime_class_name=self.runtime_class_name,
                automount_service_account_token=False,
                containers=[
                    client.V1Container(
                        name="sandbox",
                        image=self.image,
                        ports=[client.V1ContainerPort(container_port=8080)],
                        resources=client.V1ResourceRequirements(
                            requests={"cpu": self.cpu_request, "memory": self.memory_request},
                            limits={"cpu": self.cpu_limit, "memory": self.memory_limit},
                        ),
                        security_context=client.V1SecurityContext(
                            allow_privilege_escalation=False,
                            read_only_root_filesystem=True,
                            capabilities=client.V1Capabilities(drop=["ALL"]),
                            seccomp_profile=client.V1SeccompProfile(type="RuntimeDefault"),
                        ),
                        env=[
                            client.V1EnvVar(
                                name="SANDBOX_TOKEN",
                                value_from=client.V1EnvVarSource(
                                    secret_key_ref=client.V1SecretKeySelector(
                                        name=secret_name,
                                        key="SANDBOX_TOKEN",
                                    )
                                ),
                            ),
                            client.V1EnvVar(name="AH_WORKSPACE_PATH", value=spec.workspace_path),
                            client.V1EnvVar(name="AH_WORKSPACE_LEASE", value=spec.lease.provider_ref),
                            client.V1EnvVar(name="AH_FENCING_GENERATION", value=spec.generation),
                        ],
                        volume_mounts=[
                            client.V1VolumeMount(name="user-data", mount_path="/workspaces"),
                        ],
                    )
                ],
                volumes=[
                    client.V1Volume(
                        name="user-data",
                        persistent_volume_claim=client.V1PersistentVolumeClaimVolumeSource(
                            claim_name=spec.pvc_name
                        ),
                    )
                ],
            ),
        )

    def secret_for(self, spec, name: str, runner_token: str, _upstream_token: str) -> client.V1Secret:
        return client.V1Secret(
            metadata=client.V1ObjectMeta(name=name),
            string_data={"SANDBOX_TOKEN": runner_token},
        )

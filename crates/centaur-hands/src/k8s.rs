use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use centaur_iron_control::IronControlClient;
use centaur_sandbox_core::ResourceRequirements;
use k8s_openapi::{
    ByteString,
    api::core::v1::{
        Capabilities, Container, ContainerPort, EmptyDirVolumeSource, EnvFromSource, EnvVar,
        EnvVarSource, HTTPGetAction, KeyToPath, LocalObjectReference, Pod, PodSecurityContext,
        PodSpec, Probe, ProjectedVolumeSource, SeccompProfile, Secret, SecretEnvSource,
        SecretKeySelector, SecretProjection, SecurityContext, Toleration, Volume, VolumeMount,
        VolumeProjection,
    },
    apimachinery::pkg::{
        api::resource::Quantity, apis::meta::v1::ObjectMeta, util::intstr::IntOrString,
    },
};
use k8s_openapi::{
    api::{
        core::v1::{Service, ServicePort, ServiceSpec},
        networking::v1::NetworkPolicy,
    },
    apimachinery::pkg::apis::meta::v1::OwnerReference,
};
use kube::{
    Api, Client,
    api::{DeleteParams, ListParams, Patch, PatchParams, PostParams},
};
use tokio::time::{Instant, sleep};
use tracing::{info, warn};

use crate::{
    model::{HandBox, pod_name_for_hand, secret_name_for_hand},
    store::{HandsError, HandsResult},
};

const HAND_LABEL: &str = "centaur.ai/workload";
const HAND_LABEL_VALUE: &str = "hand";
const HAND_ID_LABEL: &str = "centaur.ai/hand-id";
const MANAGED_BY_LABEL: &str = "centaur.ai/managed-by";
const MANAGED_BY_VALUE: &str = "api-rs";

/// Cluster Autoscaler treats bare pods and pods with `emptyDir` volumes as
/// unsafe to evict unless this annotation is `"true"`. Warm-pool hands set it
/// while unleased and clear/restore it when leased.
const SAFE_TO_EVICT_ANNOTATION: &str = "cluster-autoscaler.kubernetes.io/safe-to-evict";
/// Karpenter disruption-blocking annotation; held back while a hand is in the
/// warm pool and applied from `pod_annotations` once leased.
const KARPENTER_DO_NOT_DISRUPT_ANNOTATION: &str = "karpenter.sh/do-not-disrupt";

const HAND_PORT: u16 = 7070;
const HAND_HEALTH_PORT: u16 = 7071;
const PROXY_TUNNEL_PORT: u16 = 8080;
const PROXY_HEALTH_PORT: u16 = 9090;
/// Loopback only: the hand container shares the pod's network namespace and is
/// the tunnel's only client, so nothing outside the pod can send requests
/// through this hand's credentials, with or without NetworkPolicy.
const PROXY_TUNNEL_LISTEN: &str = "127.0.0.1:8080";
/// iron-proxy's plain HTTP and HTTPS listeners default to `:80` and `:443`
/// and apply the same credentials. The hand only uses the tunnel, so keep
/// both off the network, as the tenancy proxy does.
const PROXY_HTTP_LISTEN: &str = "127.0.0.1:18080";
const PROXY_HTTPS_LISTEN: &str = "127.0.0.1:18443";
const PROXY_TLS_MODE: &str = "mitm";
const PROXY_TLS_CA_CERT_PATH: &str = "/etc/iron-proxy/ca.crt";
const PROXY_TLS_CA_KEY_PATH: &str = "/etc/iron-proxy/ca.key";
const PROXY_UPSTREAM_RESPONSE_HEADER_TIMEOUT: &str = "120s";
const PROXY_LOG_LEVEL: &str = "info";
const PROXY_UPSTREAM_DENY_CIDRS_ENV: &str = "IRON_PROXY_UPSTREAM_DENY_CIDRS";
const HAND_TOKEN_FILE: &str = "/var/run/centaur-hand/token";
/// The sidecar's management API, as for sandbox iron-proxies; the chart's
/// NetworkPolicies open the same port.
const PROXY_MANAGEMENT_PORT: u16 = 9092;
/// The non-root uid/gid the `services/iron-proxy` image declares. Set on the
/// sidecar explicitly so the pod passes the Pod Security restricted profile,
/// as the hand container does with its own uid.
const PROXY_UID: i64 = 65532;

const PROXY_ACK_TIMEOUT: Duration = Duration::from_secs(10);
const PROXY_ACK_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// What the pool can see of a hand's pod right now. Only `Gone` is proof that
/// the hand is unusable; `Unknown` must never destroy anything.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HandObservation {
    Pending,
    Ready { pod_ip: String },
    Gone,
    Unknown(String),
}

/// The Kubernetes and iron-control operations the pool needs. Fakes in tests
/// implement this instead of talking to a cluster or the Console database.
#[async_trait]
pub trait HandInfra: Send + Sync {
    /// Register the hand's proxy and create its Secret and pod; returns the
    /// proxy id. The durable row already exists in `creating`, and a failed
    /// create leaves resources [`Self::delete_hand`] finds by the hand's label.
    async fn create_hand(&self, id: &str) -> HandsResult<String>;
    async fn observe_hand(&self, id: &str) -> HandObservation;
    /// Assign the lease principal to the hand's proxy, once, and wait until
    /// the proxy reports that principal's configuration applied. No requester
    /// is ever bound: a hand serves its thread's principal for its whole life.
    async fn bind_principal(&self, hand: &HandBox, principal: &str) -> HandsResult<()>;
    async fn read_token(&self, id: &str) -> HandsResult<String>;
    async fn delete_hand(&self, id: &str, proxy_id: Option<&str>) -> HandsResult<()>;
    /// Delete hand pods, Secrets, and proxies that no row owns, once they are
    /// older than `grace`.
    async fn sweep_orphans(&self, live: &BTreeSet<String>, grace: Duration) -> HandsResult<()>;
}

/// Configuration for the Kubernetes hand driver.
#[derive(Clone, Debug)]
pub struct HandK8sConfig {
    pub namespace: String,
    pub image: String,
    pub image_pull_policy: Option<String>,
    pub image_pull_secrets: Vec<String>,
    pub separate_proxy: bool,
    pub proxy_node_selector: Option<BTreeMap<String, String>>,
    pub proxy_tolerations: Option<Vec<Toleration>>,
    pub proxy_service_account: Option<String>,
    pub proxy_runtime: Option<Option<String>>,
    pub iron_proxy_image: String,
    pub iron_proxy_image_pull_policy: Option<String>,
    pub iron_proxy_resources: Option<ResourceRequirements>,
    pub iron_proxy_env_from_secret_names: Vec<String>,
    pub iron_proxy_extra_env: BTreeMap<String, String>,
    pub iron_proxy_upstream_deny_cidrs: Vec<String>,
    pub ca_cert_secret_name: String,
    pub ca_cert_secret_key: String,
    pub ca_key_secret_name: String,
    pub ca_key_secret_key: String,
    /// proxy-sync base URL the sidecar pulls its configuration from.
    pub control_url: String,
    /// Principal new, unleased hands register their proxy under.
    pub bootstrap_principal: String,
    /// The hand container's resources.
    pub resources: Option<ResourceRequirements>,
    pub extra_env: BTreeMap<String, String>,
    pub node_selector: BTreeMap<String, String>,
    pub tolerations: Vec<Toleration>,
    pub runtime_class_name: Option<String>,
    pub priority_class_name: Option<String>,
    pub pod_annotations: BTreeMap<String, String>,
}

/// Kubernetes-backed hand lifecycle and iron-control proxy binding.
pub struct KubernetesHandInfra {
    client: Client,
    iron_control: IronControlClient,
    config: HandK8sConfig,
    /// For the sidecars' management APIs, in-cluster and never proxied.
    management: reqwest::Client,
}

impl KubernetesHandInfra {
    #[must_use]
    pub fn new(client: Client, iron_control: IronControlClient, config: HandK8sConfig) -> Self {
        let management = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap_or_default();
        Self {
            client,
            iron_control,
            config,
            management,
        }
    }

    /// One value from a hand's Secret.
    async fn secret_value(&self, id: &str, key: &str) -> HandsResult<String> {
        self.secrets()
            .get(&if self.config.separate_proxy && key != "token" {
                format!("{}-proxy", pod_name_for_hand(id))
            } else {
                secret_name_for_hand(id)
            })
            .await
            .map_err(|error| backend("read hand Secret", error))?
            .data
            .as_ref()
            .and_then(|data| data.get(key))
            .map(|value| String::from_utf8_lossy(&value.0).into_owned())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| HandsError::Backend(format!("hand Secret has no {key}")))
    }

    fn pods(&self) -> Api<Pod> {
        Api::namespaced(self.client.clone(), &self.config.namespace)
    }

    fn secrets(&self) -> Api<Secret> {
        Api::namespaced(self.client.clone(), &self.config.namespace)
    }

    fn labels(id: &str) -> BTreeMap<String, String> {
        BTreeMap::from([
            (MANAGED_BY_LABEL.to_owned(), MANAGED_BY_VALUE.to_owned()),
            (HAND_LABEL.to_owned(), HAND_LABEL_VALUE.to_owned()),
            (HAND_ID_LABEL.to_owned(), id.to_owned()),
        ])
    }
}

#[async_trait]
impl HandInfra for KubernetesHandInfra {
    async fn create_hand(&self, id: &str) -> HandsResult<String> {
        let labels = Self::labels(id);
        let proxy = self
            .iron_control
            .create_proxy(id, &self.config.bootstrap_principal, None, labels.clone())
            .await
            .map_err(|error| HandsError::Backend(format!("register hand proxy: {error}")))?;
        let proxy_token = proxy.token.clone().ok_or_else(|| {
            HandsError::Backend("iron-control create proxy returned no token".to_owned())
        })?;
        let pod_name = pod_name_for_hand(id);
        let secret_name = secret_name_for_hand(id);
        let management_api_key = format!("mgmt-{}", uuid::Uuid::new_v4().simple());
        let hand_token = format!("hnd_{}", uuid::Uuid::new_v4().simple());

        let mut data = BTreeMap::from([
            (
                "token".to_owned(),
                ByteString(hand_token.as_bytes().to_vec()),
            ),
            (
                "proxy-token".to_owned(),
                ByteString(proxy_token.as_bytes().to_vec()),
            ),
            (
                "management-api-key".to_owned(),
                ByteString(management_api_key.as_bytes().to_vec()),
            ),
        ]);

        let proxy_data = self.config.separate_proxy.then(|| {
            let token = data.remove("token").expect("hand token");
            std::mem::replace(&mut data, BTreeMap::from([("token".to_owned(), token)]))
        });
        let secret = Secret {
            metadata: ObjectMeta {
                name: Some(secret_name.clone()),
                labels: Some(labels.clone()),
                ..Default::default()
            },
            data: Some(data),
            type_: Some("Opaque".to_owned()),
            ..Default::default()
        };
        let secret = self
            .secrets()
            .create(&PostParams::default(), &secret)
            .await
            .map_err(|e| backend("create hand Secret", e))?;
        let mut pod = self.build_pod(&pod_name, &secret_name, &labels);
        if let Some(data) = proxy_data {
            let owner = OwnerReference {
                api_version: "v1".into(),
                kind: "Secret".into(),
                name: secret_name.clone(),
                uid: secret
                    .metadata
                    .uid
                    .ok_or_else(|| HandsError::Backend("missing Secret UID".into()))?,
                ..Default::default()
            };
            if let Err(e) = self.create_proxy_resources(&mut pod, owner, data).await {
                let _ = self
                    .secrets()
                    .delete(&secret_name, &DeleteParams::default())
                    .await;
                return Err(e);
            }
        }
        if let Err(error) = self.pods().create(&PostParams::default(), &pod).await {
            let _ = self
                .secrets()
                .delete(&secret_name, &DeleteParams::default())
                .await;
            return Err(backend("create hand pod", error));
        }
        // The Secret is deleted with the hand, and the orphan sweep removes
        // one whose row is gone, so it needs no owner reference.
        Ok(proxy.id)
    }

    async fn observe_hand(&self, id: &str) -> HandObservation {
        let name = pod_name_for_hand(id);
        let pod = match self.pods().get(&name).await {
            Ok(pod) => pod,
            Err(error) if is_not_found(&error) => return HandObservation::Gone,
            Err(error) => return HandObservation::Unknown(format!("get hand pod: {error}")),
        };
        // Observe the actual topology across upgrades and rollbacks. A
        // missing companion must never cause a leased legacy Hand to retire.
        let split = pod
            .metadata
            .labels
            .as_ref()
            .is_some_and(|labels| labels.contains_key("centaur.ai/separate-proxy"));
        let hand = Self::pod_state(pod);
        if split && matches!(hand, HandObservation::Ready { .. }) {
            match self.observe_pod(&format!("{name}-proxy")).await {
                HandObservation::Ready { .. } => {}
                other => return other,
            }
        }
        hand
    }

    async fn bind_principal(&self, hand: &HandBox, principal: &str) -> HandsResult<()> {
        let proxy_id = hand
            .iron_proxy_id
            .as_deref()
            .ok_or_else(|| HandsError::Backend("hand has no iron-proxy".to_owned()))?;
        let pod_name = pod_name_for_hand(&hand.id);
        let patch = lease_pod_annotation_patch(&self.config.pod_annotations);
        self.pods()
            .patch(&pod_name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
            .map_err(|error| backend("patch hand pod annotations for lease", error))?;
        if self.config.separate_proxy {
            self.pods()
                .patch(
                    &format!("{pod_name}-proxy"),
                    &PatchParams::default(),
                    &Patch::Merge(&patch),
                )
                .await
                .map_err(|e| backend("protect leased proxy", e))?;
        }
        let labels = Self::labels(&hand.id);
        self.iron_control
            .assign_proxy_principal(proxy_id, principal, None, &labels)
            .await
            .map_err(|error| {
                HandsError::Backend(format!("assign hand proxy principal: {error}"))
            })?;
        self.wait_for_proxy_principal_applied(hand, principal).await
    }

    async fn read_token(&self, id: &str) -> HandsResult<String> {
        self.secret_value(id, "token").await
    }

    async fn delete_hand(&self, id: &str, proxy_id: Option<&str>) -> HandsResult<()> {
        let mut failures = Vec::new();
        // A crash between registering the proxy and recording its id leaves a
        // row that does not know it; find it by the hand's label instead.
        let proxy_ids = match proxy_id {
            Some(proxy_id) => vec![proxy_id.to_owned()],
            None => {
                let labels = BTreeMap::from([(HAND_ID_LABEL.to_owned(), id.to_owned())]);
                match self.iron_control.list_proxies_by_labels(&labels).await {
                    Ok(proxies) => proxies.into_iter().map(|proxy| proxy.id).collect(),
                    Err(error) => {
                        failures.push(format!("list hand proxies: {error}"));
                        Vec::new()
                    }
                }
            }
        };
        for proxy_id in proxy_ids {
            match self.iron_control.delete_proxy(&proxy_id).await {
                Ok(()) => {}
                Err(error) if error.is_not_found() => {}
                Err(error) => failures.push(format!("delete proxy {proxy_id}: {error}")),
            }
        }
        let pod_name = pod_name_for_hand(id);
        match self
            .pods()
            .delete(&pod_name, &DeleteParams::default())
            .await
        {
            Ok(_) => {}
            Err(error) if is_not_found(&error) => {}
            Err(error) => failures.push(format!("delete pod {pod_name}: {error}")),
        }
        let secret_name = secret_name_for_hand(id);
        match self
            .secrets()
            .delete(&secret_name, &DeleteParams::default())
            .await
        {
            Ok(_) => {}
            Err(error) if is_not_found(&error) => {}
            Err(error) => failures.push(format!("delete Secret {secret_name}: {error}")),
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(HandsError::Backend(failures.join("; ")))
        }
    }

    /// Delete hand pods, Secrets, and proxies that no row owns once they are
    /// older than `grace`. Each kind is swept on its own, by its own labels;
    /// objects already being deleted are left alone.
    async fn sweep_orphans(&self, live: &BTreeSet<String>, grace: Duration) -> HandsResult<()> {
        let now = SystemTime::now();
        let orphan = |metadata: &ObjectMeta| -> Option<(String, String)> {
            let id = metadata.labels.as_ref()?.get(HAND_ID_LABEL)?.clone();
            let name = metadata.name.clone()?;
            (metadata.deletion_timestamp.is_none()
                && !live.contains(&id)
                && old_enough(metadata, now, grace))
            .then_some((id, name))
        };
        let selector = ListParams::default().labels(&format!("{HAND_LABEL}={HAND_LABEL_VALUE}"));

        let pods = self
            .pods()
            .list(&selector)
            .await
            .map_err(|error| backend("list hand pods", error))?;
        for (id, name) in pods.items.iter().filter_map(|pod| orphan(&pod.metadata)) {
            match self.pods().delete(&name, &DeleteParams::default()).await {
                Ok(_) => info!(%id, %name, "deleted orphaned hand pod"),
                Err(error) if is_not_found(&error) => {}
                Err(error) => warn!(%name, %error, "failed to delete orphaned hand pod"),
            }
        }

        let secrets = self
            .secrets()
            .list(&selector)
            .await
            .map_err(|error| backend("list hand Secrets", error))?;
        for (id, name) in secrets
            .items
            .iter()
            .filter_map(|secret| orphan(&secret.metadata))
        {
            match self.secrets().delete(&name, &DeleteParams::default()).await {
                Ok(_) => info!(%id, %name, "deleted orphaned hand Secret"),
                Err(error) if is_not_found(&error) => {}
                Err(error) => warn!(%name, %error, "failed to delete orphaned hand Secret"),
            }
        }

        let proxy_labels = BTreeMap::from([(HAND_LABEL.to_owned(), HAND_LABEL_VALUE.to_owned())]);
        let proxies = match self
            .iron_control
            .list_proxies_by_labels(&proxy_labels)
            .await
        {
            Ok(proxies) => proxies,
            Err(error) => {
                warn!(%error, "failed to list hand proxies for orphan sweep");
                return Ok(());
            }
        };
        for proxy in proxies {
            let Some(id) = proxy.labels.get(HAND_ID_LABEL) else {
                continue;
            };
            let old_enough = proxy
                .created_at
                .is_some_and(|created| older_than(created.assume_utc(), now, grace));
            if live.contains(id) || !old_enough {
                continue;
            }
            match self.iron_control.delete_proxy(&proxy.id).await {
                Ok(()) => info!(%id, proxy_id = %proxy.id, "deleted orphaned hand proxy"),
                Err(error) if error.is_not_found() => {}
                Err(error) => {
                    warn!(%id, proxy_id = %proxy.id, %error, "failed to delete orphaned hand proxy")
                }
            }
        }
        Ok(())
    }
}

impl KubernetesHandInfra {
    async fn observe_pod(&self, name: &str) -> HandObservation {
        let pod = match self.pods().get(name).await {
            Ok(pod) => pod,
            Err(error) if is_not_found(&error) => return HandObservation::Gone,
            Err(error) => return HandObservation::Unknown(format!("get hand pod: {error}")),
        };
        Self::pod_state(pod)
    }

    fn pod_state(pod: Pod) -> HandObservation {
        if pod.metadata.deletion_timestamp.is_some() {
            return HandObservation::Gone;
        }
        let Some(status) = pod.status else {
            return HandObservation::Pending;
        };
        if status.phase.as_deref().is_some_and(|phase| {
            phase.eq_ignore_ascii_case("failed") || phase.eq_ignore_ascii_case("succeeded")
        }) {
            return HandObservation::Gone;
        }
        // Hand pods never restart a container (`restartPolicy: Never`), so a
        // terminated hand or iron-proxy container is permanent: without the
        // proxy the pod is never Ready again, and without the hand nothing
        // serves the brain. Either way the hand is gone.
        if any_container_terminated(&status) {
            return HandObservation::Gone;
        }
        let ready = status.conditions.as_ref().is_some_and(|conditions| {
            conditions
                .iter()
                .any(|condition| condition.type_ == "Ready" && condition.status == "True")
        });
        let pod_ip = status.pod_ip.filter(|ip| !ip.trim().is_empty());
        match (ready, pod_ip) {
            (true, Some(pod_ip)) => HandObservation::Ready { pod_ip },
            _ => HandObservation::Pending,
        }
    }

    // All companion objects share the per-hand Secret's lifetime, including
    // on partial creation, normal expiry and orphan collection.
    async fn create_proxy_resources(
        &self,
        hand: &mut Pod,
        owner: OwnerReference,
        data: BTreeMap<String, ByteString>,
    ) -> HandsResult<()> {
        let (proxy, service, policies) = self.split_proxy(hand, owner)?;
        let params = PostParams::default();
        self.secrets()
            .create(
                &params,
                &Secret {
                    metadata: proxy.metadata.clone(),
                    data: Some(data),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| backend("create proxy Secret", e))?;
        let net: Api<NetworkPolicy> = Api::namespaced(self.client.clone(), &self.config.namespace);
        for policy in policies {
            net.create(&params, &policy)
                .await
                .map_err(|e| backend("create hand tunnel policy", e))?;
        }
        let services: Api<Service> = Api::namespaced(self.client.clone(), &self.config.namespace);
        services
            .create(&params, &service)
            .await
            .map_err(|e| backend("create hand proxy Service", e))?;
        self.pods()
            .create(&params, &proxy)
            .await
            .map_err(|e| backend("create hand proxy", e))?;
        Ok(())
    }

    fn split_proxy(
        &self,
        hand: &mut Pod,
        owner: OwnerReference,
    ) -> HandsResult<(Pod, Service, Vec<NetworkPolicy>)> {
        let name = hand.metadata.name.clone().expect("built hand name");
        let proxy_name = format!("{name}-proxy");
        let mut proxy = hand.clone();
        hand.metadata
            .labels
            .as_mut()
            .expect("built labels")
            .insert("centaur.ai/separate-proxy".into(), "true".into());
        let labels = proxy.metadata.labels.as_mut().expect("built labels");
        labels.insert(HAND_LABEL.into(), "hand-proxy".into());
        labels.insert("centaur.ai/iron-proxy".into(), "true".into());
        let selector = labels.clone();
        proxy.metadata.name = Some(proxy_name.clone());
        proxy.metadata.owner_references = Some(vec![owner.clone()]);
        let spec = proxy.spec.as_mut().expect("built spec");
        spec.node_selector = self
            .config
            .proxy_node_selector
            .clone()
            .or_else(|| spec.node_selector.take());
        spec.tolerations = self
            .config
            .proxy_tolerations
            .clone()
            .or_else(|| spec.tolerations.take());
        spec.service_account_name = self.config.proxy_service_account.clone();
        if let Some(runtime) = &self.config.proxy_runtime {
            spec.runtime_class_name = runtime.clone();
        }
        spec.containers = vec![self.proxy_container(&proxy_name)];
        spec.volumes
            .as_mut()
            .expect("built volumes")
            .retain(|v| v.name.starts_with("iron-proxy-"));
        let client = hand.spec.as_mut().expect("built spec");
        client.containers.retain(|c| c.name == "hand");
        client
            .volumes
            .as_mut()
            .expect("built volumes")
            .retain(|v| v.name.starts_with("hand-"));
        for var in client.containers[0].env.iter_mut().flatten() {
            if matches!(
                var.name.as_str(),
                "HTTP_PROXY" | "HTTPS_PROXY" | "http_proxy" | "https_proxy"
            ) {
                var.value = Some(format!("http://{proxy_name}:{PROXY_TUNNEL_PORT}"));
            }
        }
        let service = Service {
            metadata: ObjectMeta {
                name: Some(proxy_name.clone()),
                owner_references: Some(vec![owner.clone()]),
                labels: Some(selector.clone()),
                ..Default::default()
            },
            spec: Some(ServiceSpec {
                selector: Some(selector.clone()),
                ports: Some(vec![ServicePort {
                    port: i32::from(PROXY_TUNNEL_PORT),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut policies = Vec::new();
        let client_labels = hand.metadata.labels.as_ref().expect("built labels");
        for (suffix, direction, peer, local, remote) in [
            ("in", "ingress", "from", &selector, client_labels),
            ("out", "egress", "to", client_labels, &selector),
        ] {
            let policy = serde_json::json!({
                "metadata":{"name":format!("{proxy_name}-{suffix}"),"ownerReferences":[owner]},
                "spec":{"podSelector":{"matchLabels":local},"policyTypes":[if direction=="ingress" {"Ingress"} else {"Egress"}],
                    (direction):[{(peer):[{"podSelector":{"matchLabels":remote}}],"ports":[{"protocol":"TCP","port":PROXY_TUNNEL_PORT}]}]}
            });
            policies.push(
                serde_json::from_value(policy)
                    .map_err(|e| backend("build hand tunnel policy", e))?,
            );
        }
        Ok((proxy, service, policies))
    }

    fn build_pod(
        &self,
        pod_name: &str,
        secret_name: &str,
        labels: &BTreeMap<String, String>,
    ) -> Pod {
        let annotations = warm_pod_annotations(&self.config.pod_annotations);
        Pod {
            metadata: ObjectMeta {
                name: Some(pod_name.to_owned()),
                labels: Some(labels.clone()),
                annotations: Some(annotations),
                ..Default::default()
            },
            spec: Some(PodSpec {
                automount_service_account_token: Some(false),
                share_process_namespace: Some(false),
                restart_policy: Some("Never".to_owned()),
                image_pull_secrets: (!self.config.image_pull_secrets.is_empty()).then(|| {
                    self.config
                        .image_pull_secrets
                        .iter()
                        .map(|name| LocalObjectReference { name: name.clone() })
                        .collect()
                }),
                node_selector: (!self.config.node_selector.is_empty())
                    .then(|| self.config.node_selector.clone()),
                tolerations: (!self.config.tolerations.is_empty())
                    .then(|| self.config.tolerations.clone()),
                runtime_class_name: clean(self.config.runtime_class_name.as_deref()),
                priority_class_name: clean(self.config.priority_class_name.as_deref()),
                security_context: Some(PodSecurityContext {
                    fs_group: Some(1001),
                    fs_group_change_policy: Some("OnRootMismatch".to_owned()),
                    ..Default::default()
                }),
                containers: vec![self.hand_container(), self.proxy_container(secret_name)],
                volumes: Some(vec![
                    secret_volume(
                        "hand-token",
                        secret_name,
                        &[KeyToPath {
                            key: "token".to_owned(),
                            path: "token".to_owned(),
                            ..Default::default()
                        }],
                    ),
                    // The CA comes straight from the deployment's CA Secrets:
                    // the hand container sees only the certificate, and the
                    // key never leaves the proxy container or gets copied.
                    secret_volume(
                        "hand-ca",
                        &self.config.ca_cert_secret_name,
                        &[KeyToPath {
                            key: self.config.ca_cert_secret_key.clone(),
                            path: "ca.crt".to_owned(),
                            ..Default::default()
                        }],
                    ),
                    empty_dir_volume("iron-proxy-config"),
                    empty_dir_volume("iron-proxy-certs"),
                    Volume {
                        name: "iron-proxy-ca".to_owned(),
                        projected: Some(ProjectedVolumeSource {
                            sources: Some(vec![
                                secret_projection(
                                    &self.config.ca_cert_secret_name,
                                    &self.config.ca_cert_secret_key,
                                    "ca-cert.pem",
                                ),
                                secret_projection(
                                    &self.config.ca_key_secret_name,
                                    &self.config.ca_key_secret_key,
                                    "ca-key.pem",
                                ),
                            ]),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ]),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn hand_container(&self) -> Container {
        let proxy_url = format!("http://127.0.0.1:{PROXY_TUNNEL_PORT}");
        let mut env_vars = BTreeMap::new();
        for (name, value) in [
            ("CENTAUR_HAND_LISTEN", format!("0.0.0.0:{HAND_PORT}")),
            (
                "CENTAUR_HAND_HEALTH_LISTEN",
                format!("0.0.0.0:{HAND_HEALTH_PORT}"),
            ),
            ("CENTAUR_HAND_TOKEN_FILE", HAND_TOKEN_FILE.to_owned()),
            ("CENTAUR_HAND_WORKSPACE", "/home/agent/workspace".to_owned()),
            ("HTTP_PROXY", proxy_url.clone()),
            ("HTTPS_PROXY", proxy_url.clone()),
            ("http_proxy", proxy_url.clone()),
            ("https_proxy", proxy_url),
            ("NO_PROXY", "localhost,127.0.0.1".to_owned()),
            ("no_proxy", "localhost,127.0.0.1".to_owned()),
        ] {
            env_vars.insert(name.to_owned(), env(name, &value));
        }
        for (name, value) in &self.config.extra_env {
            env_vars.insert(name.clone(), env(name, value));
        }
        Container {
            name: "hand".to_owned(),
            image: Some(self.config.image.clone()),
            image_pull_policy: self.config.image_pull_policy.clone(),
            env: Some(env_vars.into_values().collect()),
            ports: Some(vec![
                container_port("hand", HAND_PORT),
                container_port("health", HAND_HEALTH_PORT),
            ]),
            readiness_probe: Some(Probe {
                http_get: Some(HTTPGetAction {
                    path: Some("/healthz".to_owned()),
                    port: IntOrString::Int(i32::from(HAND_HEALTH_PORT)),
                    ..Default::default()
                }),
                period_seconds: Some(2),
                failure_threshold: Some(30),
                ..Default::default()
            }),
            security_context: Some(SecurityContext {
                allow_privilege_escalation: Some(false),
                capabilities: Some(Capabilities {
                    drop: Some(vec!["ALL".to_owned()]),
                    ..Default::default()
                }),
                run_as_group: Some(1001),
                run_as_non_root: Some(true),
                run_as_user: Some(1001),
                seccomp_profile: Some(SeccompProfile {
                    type_: "RuntimeDefault".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            volume_mounts: Some(vec![
                volume_mount("hand-token", "/var/run/centaur-hand", true),
                volume_mount("hand-ca", "/etc/centaur-hand", true),
            ]),
            resources: self.config.resources.as_ref().and_then(container_resources),
            ..Default::default()
        }
    }

    fn proxy_container(&self, secret_name: &str) -> Container {
        let mut env_vars = BTreeMap::new();
        env_vars.insert(
            "IRON_MANAGEMENT_API_KEY".to_owned(),
            secret_env(secret_name, "management-api-key", "IRON_MANAGEMENT_API_KEY"),
        );
        env_vars.insert(
            "IRON_MANAGEMENT_LISTEN".to_owned(),
            env(
                "IRON_MANAGEMENT_LISTEN",
                &format!(":{}", PROXY_MANAGEMENT_PORT),
            ),
        );
        env_vars.insert(
            "IRON_CONTROL_PLANE_URL".to_owned(),
            env("IRON_CONTROL_PLANE_URL", &self.config.control_url),
        );
        env_vars.insert(
            "IRON_PROXY_TOKEN".to_owned(),
            secret_env(secret_name, "proxy-token", "IRON_PROXY_TOKEN"),
        );
        for (name, value) in [
            (
                "IRON_PROXY_TUNNEL_LISTEN",
                (if self.config.separate_proxy {
                    ":8080"
                } else {
                    PROXY_TUNNEL_LISTEN
                })
                .to_owned(),
            ),
            ("IRON_PROXY_HTTP_LISTEN", PROXY_HTTP_LISTEN.to_owned()),
            ("IRON_PROXY_HTTPS_LISTEN", PROXY_HTTPS_LISTEN.to_owned()),
            (
                "IRON_PROXY_UPSTREAM_RESPONSE_HEADER_TIMEOUT",
                PROXY_UPSTREAM_RESPONSE_HEADER_TIMEOUT.to_owned(),
            ),
            // The hand resolves names through cluster DNS and reaches the
            // proxy through HTTP(S)_PROXY; the sidecar serves no DNS.
            ("IRON_DNS_ENABLED", "false".to_owned()),
            ("IRON_TLS_MODE", PROXY_TLS_MODE.to_owned()),
            ("IRON_TLS_CA_CERT", PROXY_TLS_CA_CERT_PATH.to_owned()),
            ("IRON_TLS_CA_KEY", PROXY_TLS_CA_KEY_PATH.to_owned()),
            ("IRON_LOG_LEVEL", PROXY_LOG_LEVEL.to_owned()),
        ] {
            env_vars.insert(name.to_owned(), env(name, &value));
        }
        if !self.config.iron_proxy_upstream_deny_cidrs.is_empty() {
            env_vars.insert(
                PROXY_UPSTREAM_DENY_CIDRS_ENV.to_owned(),
                env(
                    PROXY_UPSTREAM_DENY_CIDRS_ENV,
                    &self.config.iron_proxy_upstream_deny_cidrs.join(","),
                ),
            );
        }
        for (name, value) in &self.config.iron_proxy_extra_env {
            env_vars.insert(name.clone(), env(name, value));
        }
        Container {
            name: "iron-proxy".to_owned(),
            image: Some(self.config.iron_proxy_image.clone()),
            image_pull_policy: self.config.iron_proxy_image_pull_policy.clone(),
            env: Some(env_vars.into_values().collect()),
            env_from: (!self.config.iron_proxy_env_from_secret_names.is_empty()).then(|| {
                self.config
                    .iron_proxy_env_from_secret_names
                    .iter()
                    .map(|name| EnvFromSource {
                        secret_ref: Some(SecretEnvSource {
                            name: name.clone(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })
                    .collect()
            }),
            resources: self
                .config
                .iron_proxy_resources
                .as_ref()
                .and_then(container_resources),
            ports: Some(vec![
                container_port("management", PROXY_MANAGEMENT_PORT),
                container_port("health", PROXY_HEALTH_PORT),
            ]),
            readiness_probe: Some(proxy_health_probe(Some(1), Some(150))),
            liveness_probe: Some(proxy_health_probe(None, None)),
            security_context: Some(SecurityContext {
                allow_privilege_escalation: Some(false),
                capabilities: Some(Capabilities {
                    drop: Some(vec!["ALL".to_owned()]),
                    ..Default::default()
                }),
                run_as_group: Some(PROXY_UID),
                run_as_non_root: Some(true),
                run_as_user: Some(PROXY_UID),
                seccomp_profile: Some(SeccompProfile {
                    type_: "RuntimeDefault".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            volume_mounts: Some(vec![
                volume_mount("iron-proxy-config", "/etc/iron-proxy", false),
                volume_mount("iron-proxy-certs", "/certs", false),
                volume_mount("iron-proxy-ca", "/etc/iron-proxy-ca", true),
            ]),
            ..Default::default()
        }
    }

    /// Wait until the hand's sidecar reports the lease principal as its
    /// applied configuration. A hand is bound exactly once, away from the
    /// bootstrap principal, so the proxy reporting `principal` is proof it
    /// synced after the assignment. Each poll also asks it to sync now.
    async fn wait_for_proxy_principal_applied(
        &self,
        hand: &HandBox,
        principal: &str,
    ) -> HandsResult<()> {
        let proxy_ip;
        let pod_ip = if self.config.separate_proxy {
            let HandObservation::Ready { pod_ip } = self
                .observe_pod(&format!("{}-proxy", pod_name_for_hand(&hand.id)))
                .await
            else {
                return Err(HandsError::Backend("hand proxy unavailable".into()));
            };
            proxy_ip = pod_ip;
            &proxy_ip
        } else {
            hand.pod_ip
                .as_deref()
                .ok_or_else(|| HandsError::Backend(format!("hand {} has no pod IP", hand.id)))?
        };
        let host = if pod_ip.contains(':') {
            format!("[{pod_ip}]")
        } else {
            pod_ip.to_owned()
        };
        let base_url = format!("http://{host}:{}", PROXY_MANAGEMENT_PORT);
        let api_key = self.secret_value(&hand.id, "management-api-key").await?;
        let started = Instant::now();
        loop {
            let applied = match self
                .management
                .get(format!("{base_url}/v1/status"))
                .bearer_auth(&api_key)
                .send()
                .await
            {
                Ok(response) if response.status().is_success() => response
                    .json::<ProxyStatus>()
                    .await
                    .is_ok_and(|status| status.synced_once && status.principal_id == principal),
                _ => false,
            };
            if applied {
                info!(
                    hand_id = %hand.id,
                    principal,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "hand iron-proxy applied the lease principal"
                );
                return Ok(());
            }
            if started.elapsed() >= PROXY_ACK_TIMEOUT {
                return Err(HandsError::Backend(format!(
                    "hand {} iron-proxy did not apply the lease principal in time",
                    hand.id
                )));
            }
            let _ = self
                .management
                .post(format!("{base_url}/v1/sync"))
                .bearer_auth(&api_key)
                .send()
                .await;
            sleep(PROXY_ACK_POLL_INTERVAL).await;
        }
    }
}

/// The part of the sidecar's `/v1/status` the binding barrier reads.
#[derive(serde::Deserialize)]
struct ProxyStatus {
    #[serde(default)]
    principal_id: String,
    #[serde(default)]
    synced_once: bool,
}

fn old_enough(metadata: &ObjectMeta, now: SystemTime, grace: Duration) -> bool {
    let Some(created) = &metadata.creation_timestamp else {
        return false;
    };
    now.duration_since(SystemTime::from(created.0))
        .is_ok_and(|age| age >= grace)
}

fn older_than(created: time::OffsetDateTime, now: SystemTime, grace: Duration) -> bool {
    now.duration_since(SystemTime::from(created))
        .is_ok_and(|age| age >= grace)
}

fn is_not_found(error: &kube::Error) -> bool {
    matches!(error, kube::Error::Api(api_error) if api_error.code == 404)
}

fn backend(operation: &str, error: impl std::fmt::Display) -> HandsError {
    HandsError::Backend(format!("{operation}: {error}"))
}

fn clean(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn env(name: &str, value: &str) -> EnvVar {
    EnvVar {
        name: name.to_owned(),
        value: Some(value.to_owned()),
        ..Default::default()
    }
}

fn secret_env(secret_name: &str, key: &str, name: &str) -> EnvVar {
    EnvVar {
        name: name.to_owned(),
        value_from: Some(EnvVarSource {
            secret_key_ref: Some(SecretKeySelector {
                name: secret_name.to_owned(),
                key: key.to_owned(),
                optional: Some(false),
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn container_port(name: &str, port: u16) -> ContainerPort {
    ContainerPort {
        name: Some(name.to_owned()),
        container_port: i32::from(port),
        ..Default::default()
    }
}

fn proxy_health_probe(period_seconds: Option<i32>, failure_threshold: Option<i32>) -> Probe {
    Probe {
        http_get: Some(HTTPGetAction {
            path: Some("/healthz".to_owned()),
            port: IntOrString::Int(i32::from(PROXY_HEALTH_PORT)),
            ..Default::default()
        }),
        period_seconds,
        failure_threshold,
        ..Default::default()
    }
}

fn container_resources(
    resources: &ResourceRequirements,
) -> Option<k8s_openapi::api::core::v1::ResourceRequirements> {
    (!resources.is_empty()).then(|| k8s_openapi::api::core::v1::ResourceRequirements {
        claims: None,
        limits: (!resources.limits.is_empty()).then(|| {
            resources
                .limits
                .iter()
                .map(|(name, quantity)| (name.clone(), Quantity(quantity.clone())))
                .collect()
        }),
        requests: (!resources.requests.is_empty()).then(|| {
            resources
                .requests
                .iter()
                .map(|(name, quantity)| (name.clone(), Quantity(quantity.clone())))
                .collect()
        }),
    })
}

fn volume_mount(name: &str, mount_path: &str, read_only: bool) -> VolumeMount {
    VolumeMount {
        name: name.to_owned(),
        mount_path: mount_path.to_owned(),
        read_only: read_only.then_some(true),
        ..Default::default()
    }
}

fn empty_dir_volume(name: &str) -> Volume {
    Volume {
        name: name.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource::default()),
        ..Default::default()
    }
}

fn secret_volume(name: &str, secret_name: &str, items: &[KeyToPath]) -> Volume {
    Volume {
        name: name.to_owned(),
        secret: Some(k8s_openapi::api::core::v1::SecretVolumeSource {
            secret_name: Some(secret_name.to_owned()),
            items: Some(items.to_vec()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn secret_projection(secret_name: &str, key: &str, path: &str) -> VolumeProjection {
    VolumeProjection {
        secret: Some(SecretProjection {
            name: secret_name.to_owned(),
            items: Some(vec![KeyToPath {
                key: key.to_owned(),
                path: path.to_owned(),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Annotations for an unleased warm-pool hand pod: keeps non-autoscaler
/// operator annotations, omits `karpenter.sh/do-not-disrupt`, and marks the
/// pod `cluster-autoscaler.kubernetes.io/safe-to-evict: "true"` so autoscalers
/// can consolidate idle warm-pool nodes.
fn warm_pod_annotations(configured: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut annotations = configured.clone();
    annotations.remove(KARPENTER_DO_NOT_DISRUPT_ANNOTATION);
    annotations.insert(SAFE_TO_EVICT_ANNOTATION.to_owned(), "true".to_owned());
    annotations
}

/// Merge patch applied to a hand pod when it transitions from the warm pool to
/// a lease: removes `safe-to-evict: "true"` (or restores the operator's
/// configured value) and applies `karpenter.sh/do-not-disrupt` if configured.
fn lease_pod_annotation_patch(configured: &BTreeMap<String, String>) -> serde_json::Value {
    let mut annotations = serde_json::Map::new();
    match configured.get(SAFE_TO_EVICT_ANNOTATION) {
        Some(value) => {
            annotations.insert(
                SAFE_TO_EVICT_ANNOTATION.to_owned(),
                serde_json::Value::String(value.clone()),
            );
        }
        None => {
            annotations.insert(SAFE_TO_EVICT_ANNOTATION.to_owned(), serde_json::Value::Null);
        }
    }
    if let Some(value) = configured.get(KARPENTER_DO_NOT_DISRUPT_ANNOTATION) {
        annotations.insert(
            KARPENTER_DO_NOT_DISRUPT_ANNOTATION.to_owned(),
            serde_json::Value::String(value.clone()),
        );
    }
    serde_json::json!({
        "metadata": {
            "annotations": annotations,
        }
    })
}

/// Whether any container of the pod has terminated.
fn any_container_terminated(status: &k8s_openapi::api::core::v1::PodStatus) -> bool {
    status.container_statuses.as_ref().is_some_and(|statuses| {
        statuses.iter().any(|container| {
            container
                .state
                .as_ref()
                .is_some_and(|state| state.terminated.is_some())
        })
    })
}

#[cfg(test)]
mod tests {

    #[test]
    fn a_terminated_sidecar_makes_the_hand_gone() {
        use k8s_openapi::api::core::v1::{
            ContainerState, ContainerStateRunning, ContainerStateTerminated, ContainerStatus,
            PodStatus,
        };
        let container = |name: &str, terminated: bool| ContainerStatus {
            name: name.to_owned(),
            state: Some(ContainerState {
                running: (!terminated).then(ContainerStateRunning::default),
                terminated: terminated.then(|| ContainerStateTerminated {
                    exit_code: 137,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let status = |statuses| PodStatus {
            container_statuses: Some(statuses),
            ..Default::default()
        };
        assert!(!any_container_terminated(&status(vec![
            container("hand", false),
            container("iron-proxy", false),
        ])));
        assert!(any_container_terminated(&status(vec![
            container("hand", false),
            container("iron-proxy", true),
        ])));
        assert!(any_container_terminated(&status(vec![
            container("hand", true),
            container("iron-proxy", false),
        ])));
    }
    use super::*;
    use crate::model::new_hand_id;

    fn test_infra() -> KubernetesHandInfra {
        let client = Client::try_from(kube::Config::new(
            "http://127.0.0.1:1".parse().expect("test cluster URL"),
        ))
        .expect("kube client");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://127.0.0.1:1/unused")
            .expect("lazy pool");
        KubernetesHandInfra::new(
            client,
            IronControlClient::new(pool),
            HandK8sConfig {
                namespace: "hands".to_owned(),
                image: "hand:test".to_owned(),
                image_pull_policy: None,
                image_pull_secrets: Vec::new(),
                separate_proxy: false,
                proxy_node_selector: None,
                proxy_tolerations: None,
                proxy_service_account: None,
                proxy_runtime: None,
                iron_proxy_image: "iron-proxy:test".to_owned(),
                iron_proxy_image_pull_policy: None,
                iron_proxy_resources: None,
                iron_proxy_env_from_secret_names: Vec::new(),
                iron_proxy_extra_env: BTreeMap::new(),
                iron_proxy_upstream_deny_cidrs: Vec::new(),
                ca_cert_secret_name: "ca-cert".to_owned(),
                ca_cert_secret_key: "tls.crt".to_owned(),
                ca_key_secret_name: "ca-key".to_owned(),
                ca_key_secret_key: "tls.key".to_owned(),
                control_url: "http://proxy-sync:8080".to_owned(),
                bootstrap_principal: "bootstrap".to_owned(),
                resources: None,
                extra_env: BTreeMap::new(),
                node_selector: BTreeMap::new(),
                tolerations: Vec::new(),
                runtime_class_name: None,
                priority_class_name: None,
                pod_annotations: BTreeMap::new(),
            },
        )
    }

    /// The Pod Security "restricted" profile's checks, applied to the pod as
    /// built: every container non-root with no escalation, every capability
    /// dropped and a RuntimeDefault or Localhost seccomp profile (set on the
    /// container or inherited from the pod), and no host access.
    fn restricted_profile_violations(pod: &Pod) -> Vec<String> {
        let spec = pod.spec.as_ref().expect("pod spec");
        let pod_sc = spec.security_context.clone().unwrap_or_default();
        let mut violations = Vec::new();
        if spec.host_network == Some(true)
            || spec.host_pid == Some(true)
            || spec.host_ipc == Some(true)
        {
            violations.push("host namespaces".to_owned());
        }
        if pod_sc.run_as_user == Some(0) {
            violations.push("pod runAsUser 0".to_owned());
        }
        for volume in spec.volumes.iter().flatten() {
            let allowed = volume.secret.is_some()
                || volume.empty_dir.is_some()
                || volume.projected.is_some()
                || volume.config_map.is_some()
                || volume.downward_api.is_some()
                || volume.persistent_volume_claim.is_some()
                || volume.ephemeral.is_some()
                || volume.csi.is_some();
            if !allowed {
                violations.push(format!("volume {} has a disallowed type", volume.name));
            }
        }
        let containers = spec
            .init_containers
            .iter()
            .flatten()
            .chain(spec.containers.iter());
        for container in containers {
            let name = &container.name;
            let sc = container.security_context.clone().unwrap_or_default();
            if sc.privileged == Some(true) {
                violations.push(format!("{name}: privileged"));
            }
            if sc.allow_privilege_escalation != Some(false) {
                violations.push(format!("{name}: allowPrivilegeEscalation"));
            }
            let caps = sc.capabilities.clone().unwrap_or_default();
            if !caps.drop.iter().flatten().any(|cap| cap == "ALL") {
                violations.push(format!("{name}: capabilities not dropped"));
            }
            if caps
                .add
                .iter()
                .flatten()
                .any(|cap| cap != "NET_BIND_SERVICE")
            {
                violations.push(format!("{name}: capabilities added"));
            }
            if sc.run_as_non_root.or(pod_sc.run_as_non_root) != Some(true) {
                violations.push(format!("{name}: runAsNonRoot"));
            }
            if sc.run_as_user == Some(0) {
                violations.push(format!("{name}: runAsUser 0"));
            }
            let seccomp = sc
                .seccomp_profile
                .as_ref()
                .or(pod_sc.seccomp_profile.as_ref())
                .map(|profile| profile.type_.as_str());
            if !matches!(seccomp, Some("RuntimeDefault" | "Localhost")) {
                violations.push(format!("{name}: seccompProfile {seccomp:?}"));
            }
            if container
                .ports
                .iter()
                .flatten()
                .any(|port| port.host_port.is_some())
            {
                violations.push(format!("{name}: hostPort"));
            }
        }
        violations
    }

    #[tokio::test]
    async fn hand_pods_pass_the_restricted_pod_security_profile() {
        let infra = test_infra();
        let id = new_hand_id();
        let pod = infra.build_pod(
            &pod_name_for_hand(&id),
            &secret_name_for_hand(&id),
            &KubernetesHandInfra::labels(&id),
        );
        assert_eq!(restricted_profile_violations(&pod), Vec::<String>::new());

        let spec = pod.spec.expect("pod spec");
        let context = |name: &str| {
            spec.containers
                .iter()
                .find(|container| container.name == name)
                .and_then(|container| container.security_context.clone())
                .unwrap_or_else(|| panic!("{name} security context"))
        };
        let hand = context("hand");
        assert_eq!(hand.run_as_non_root, Some(true));
        assert_eq!(hand.run_as_user, Some(1001));
        let proxy = context("iron-proxy");
        assert_eq!(proxy.run_as_non_root, Some(true));
        assert_eq!(proxy.run_as_user, Some(PROXY_UID));
        assert_eq!(proxy.run_as_group, Some(PROXY_UID));
        assert_eq!(proxy.allow_privilege_escalation, Some(false));
        assert_eq!(
            proxy.seccomp_profile.map(|profile| profile.type_),
            Some("RuntimeDefault".to_owned())
        );
    }

    #[tokio::test]
    async fn split_proxy_is_private_to_one_hand() {
        let mut infra = test_infra();
        infra.config.separate_proxy = true;
        infra.config.proxy_node_selector =
            Some(BTreeMap::from([("pool".into(), "proxies".into())]));
        infra.config.proxy_service_account = Some("proxy".into());
        let id = "hnd_test";
        let mut pod = infra.build_pod(
            &pod_name_for_hand(id),
            &secret_name_for_hand(id),
            &KubernetesHandInfra::labels(id),
        );
        let owner = OwnerReference {
            api_version: "v1".into(),
            kind: "Secret".into(),
            name: secret_name_for_hand(id),
            uid: "test".into(),
            ..Default::default()
        };
        let (proxy, service, policies) = infra.split_proxy(&mut pod, owner.clone()).unwrap();
        for object in [
            &proxy.metadata,
            &service.metadata,
            &policies[0].metadata,
            &policies[1].metadata,
        ] {
            assert_eq!(
                object.owner_references.as_deref(),
                Some(std::slice::from_ref(&owner))
            );
        }
        for part in [&pod, &proxy] {
            assert!(restricted_profile_violations(part).is_empty());
            let spec = part.spec.as_ref().unwrap();
            assert_eq!(spec.containers.len(), 1);
            assert_eq!(spec.automount_service_account_token, Some(false));
        }
        let client = pod.spec.unwrap();
        assert!(client.node_selector.is_none());
        assert_eq!(client.containers[0].name, "hand");
        assert!(
            client
                .volumes
                .unwrap()
                .iter()
                .all(|v| v.name == "hand-token" || v.name == "hand-ca")
        );
        assert!(
            client.containers[0]
                .env
                .as_ref()
                .unwrap()
                .iter()
                .any(|v| v.name == "HTTPS_PROXY"
                    && v.value.as_deref() == Some("http://hand-hnd-test-proxy:8080"))
        );
        let server = proxy.spec.unwrap();
        assert_eq!(server.node_selector.unwrap()["pool"], "proxies");
        assert_eq!(server.service_account_name.as_deref(), Some("proxy"));
        assert_eq!(server.containers[0].name, "iron-proxy");
        assert!(
            server.containers[0]
                .env
                .as_ref()
                .unwrap()
                .iter()
                .any(
                    |v| v.name == "IRON_PROXY_TUNNEL_LISTEN" && v.value.as_deref() == Some(":8080")
                )
        );
        let svc = service.spec.unwrap();
        assert_eq!(svc.selector, proxy.metadata.labels);
        assert_eq!(svc.ports.unwrap().len(), 1);
        for (policy, dir, peer, local, remote) in [
            (
                &policies[0],
                "ingress",
                "from",
                &proxy.metadata,
                &pod.metadata,
            ),
            (&policies[1], "egress", "to", &pod.metadata, &proxy.metadata),
        ] {
            let obj = serde_json::to_value(policy).unwrap();
            assert_eq!(
                obj["spec"]["podSelector"]["matchLabels"],
                serde_json::json!(local.labels)
            );
            assert_eq!(
                obj["spec"][dir][0][peer][0]["podSelector"]["matchLabels"],
                serde_json::json!(remote.labels)
            );
            assert_eq!(obj["spec"][dir][0]["ports"][0]["port"], 8080);
        }
    }

    #[test]
    fn hand_ids_become_dns_label_safe_pod_names() {
        let id = new_hand_id();
        let pod = pod_name_for_hand(&id);
        assert!(id.starts_with("hnd_"));
        assert!(pod.starts_with("hand-hnd-"));
        assert!(!pod.contains('_'));
        assert!(pod.len() <= 63);
        assert_eq!(secret_name_for_hand(&id), format!("{pod}-secret"));
    }

    #[test]
    fn pod_name_keeps_spaces_out_of_label_values() {
        let id = new_hand_id();
        let labels = KubernetesHandInfra::labels(&id);
        assert_eq!(labels.get(HAND_ID_LABEL), Some(&id));
    }

    #[test]
    fn warm_pool_hands_are_safe_to_evict_and_leased_hands_restore_protection() {
        let empty = BTreeMap::new();
        let warm_default = warm_pod_annotations(&empty);
        assert_eq!(
            warm_default
                .get(SAFE_TO_EVICT_ANNOTATION)
                .map(String::as_str),
            Some("true")
        );
        assert!(!warm_default.contains_key(KARPENTER_DO_NOT_DISRUPT_ANNOTATION));
        assert_eq!(
            lease_pod_annotation_patch(&empty),
            serde_json::json!({
                "metadata": {
                    "annotations": {
                        "cluster-autoscaler.kubernetes.io/safe-to-evict": null
                    }
                }
            })
        );

        let configured = BTreeMap::from([
            ("example.com/custom".to_owned(), "keep".to_owned()),
            (SAFE_TO_EVICT_ANNOTATION.to_owned(), "false".to_owned()),
            (
                KARPENTER_DO_NOT_DISRUPT_ANNOTATION.to_owned(),
                "true".to_owned(),
            ),
        ]);
        let warm_configured = warm_pod_annotations(&configured);
        assert_eq!(
            warm_configured
                .get("example.com/custom")
                .map(String::as_str),
            Some("keep")
        );
        assert_eq!(
            warm_configured
                .get(SAFE_TO_EVICT_ANNOTATION)
                .map(String::as_str),
            Some("true")
        );
        assert!(!warm_configured.contains_key(KARPENTER_DO_NOT_DISRUPT_ANNOTATION));
        assert_eq!(
            lease_pod_annotation_patch(&configured),
            serde_json::json!({
                "metadata": {
                    "annotations": {
                        "cluster-autoscaler.kubernetes.io/safe-to-evict": "false",
                        "karpenter.sh/do-not-disrupt": "true"
                    }
                }
            })
        );
    }
}

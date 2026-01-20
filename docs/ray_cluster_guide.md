# Ray 集群架构与使用指南

本文档全面介绍了 Ray 的核心架构概念、使用模式以及两种主流的集群部署方式（手动 Docker 部署与 Kubernetes 部署）。

---

## 1. 核心架构概念

### 1.1 定位：应用层调度

Ray 的定位是 **应用层调度器 (Application-Level Scheduling)**。它并不替代 YARN 或 Kubernetes，而是与基础设施层互补：

* **资源层 (Infrastructure Layer)**: K8s, YARN, 物理机。职责是提供计算“容器”或 Pod。
* **应用层 (Application Layer)**: Ray。职责是在这些容器内，进一步调度细粒度的 **Tasks (函数)** 和 **Actors (有状态服务)**。

### 1.2 关键组件

1. **GCS (Global Control Store)**:
    * **角色**: 集群的“大脑”。
    * **职责**: 存储所有节点元数据、Actor 位置信息、全局资源视图。所有的 Raylet (Worker 节点代理) 都必须向 GCS 注册。

2. **Ray Autoscaler (自动伸缩器)**:
    * **核心功能**: Ray 的原生弹性伸缩能力。
    * **工作原理**: 运行在 Head 节点。监控集群的任务排队情况。当资源不足以运行 Pending 任务时，Autoscaler 会计算所需资源，并调用底层接口（如 AWS API 或 K8s API）请求新的机器或 Pod。
    * **缩容**: 当节点空闲超过阈值，自动释放资源。

### 1.3 部署模式对比

| 特性 | 本地模式 | 手动 Docker 集群 | KubeRay (K8s) |
| :--- | :--- | :--- | :--- |
| **场景** | 开发、调试、单机验证 | 静态物理机集群、POC | **生产环境**、云原生 |
| **Autoscaling** | 无 | 不支持 (通常是静态) | **支持** (结合 Autoscaler) |
| **网络要求** | 本地回环 | 需 Host 网络或端口打通 | K8s Overlay 网络 |
| **运维难度** | 低 | 中 (需管理每个容器) | 低 (Operator声明式管理) |

---

## 2. Ray 使用模式

### 2.1 本地模式 (Local Mode)

这是最简单的使用方式，无需配置集群。当你在代码中调用 `ray.init()` 且不指定地址时，Ray 会在当前机器上启动一个微型集群。

```python
import ray
# 启动本地单机集群 (包含 GCS, Raylet 等所有组件)
ray.init()
```

* **适用**: 笔记本开发、单元测试。
* **特点**: 所有进程在同一台机器，共享内存及文件系统。

### 2.2 集群模式 (Cluster Mode)

在集群模式下，Ray 包含一个 **Head Node** 和多个 **Worker Node**。

* **Head Node**: 运行 GCS, Dashboard, Autoscaler (可选), 以及 Raylet。
* **Worker Node**: 仅运行 Raylet，连接到 Head 节点。

---

## 3. 手动容器部署 (Docker & Host Network)

适用于物理机环境或简单的虚拟机集群验证。推荐使用 **Host 网络模式** (`--network=host`) 以避免复杂的端口映射。

假设环境：

* **Head Node**: `192.168.1.10`
* **Worker Node**: `192.168.1.11`

### 3.1 启动 Head Node

在机器 A (192.168.1.10) 上运行：

```bash
docker run -d --name ray-head \
    --network=host \
    --shm-size=2g \
    harbor.intra.ke.com/bigdata-test/ray:dev-nebulas \
    ray start --head \
    --port=6379 \
    --dashboard-host=0.0.0.0 \
    --block
```

* `--network=host`: 关键。共享宿主机 IP。
* `--port=6379`: GCS 端口，Worker 节点需要连接此端口。

### 3.2 启动 Worker Node

在机器 B (192.168.1.11) 上运行：

```bash
docker run -d --name ray-worker \
    --network=host \
    --shm-size=2g \
    harbor.intra.ke.com/bigdata-test/ray:dev-nebulas \
    ray start --address=10.201.1.11:6379 --block
```

* `--address`: 指向 Head 节点的 IP 和 GCS 端口。

---

## 4. Kubernetes 部署 (KubeRay)

在 K8s 生产环境中，**强烈推荐**使用 **KubeRay Operator**。它能与 Ray Autoscaler 完美结合，实现架构级自愈和弹性。

### 4.1 架构原理

* **RayCluster CRD**: 用户提交的 YAML 配置。
* **KubeRay Operator**: 监听 CRD，创建 Head Pod 和 Worker Pods。
* **Autoscaler**: 运行在 Head Pod 中。当算力不足时，它请求 Operator 修改 Worker Group 的 Replicas，Operator 进而创建新的 Pod。

### 4.2 部署步骤

1. **安装 Operator**:

   ```bash
   helm repo add kuberay https://ray-project.github.io/kuberay-helm/
   helm install kuberay-operator kuberay/kuberay-operator --version 1.0.0
   ```

2. **部署集群 (YAML)**:
   创建 `ray-cluster.yaml`:

   ```yaml
   apiVersion: ray.io/v1
   kind: RayCluster
   metadata:
     name: my-ray-cluster
   spec:
     rayVersion: '2.9.0'
     headGroupSpec:
       rayStartParams:
         dashboard-host: '0.0.0.0'
       template:
         spec:
           containers:
           - name: ray-head
             image: harbor.intra.ke.com/bigdata-test/ray:dev-nebulas
             resources: { limits: { cpu: "1", memory: "2G" } }
             ports:
             - { containerPort: 6379, name: gcs }
             - { containerPort: 8265, name: dashboard }
     workerGroupSpecs:
     - replicas: 1
       minReplicas: 1
       maxReplicas: 10          # 允许 Autoscaler 扩容到 10
       groupName: small-group
       rayStartParams: {}
       template:
         spec:
           containers:
           - name: ray-worker
             image: harbor.intra.ke.com/bigdata-test/ray:dev-nebulas
             resources: { limits: { cpu: "1", memory: "2G" } }
   ```

3. **应用**:

   ```bash
   kubectl apply -f ray-cluster.yaml
   ```

---

## 5. 任务提交与交互

### 5.1 Ray Job Submission (生产推荐)

通过 HTTP API 提交任务，不依赖本地环境。

```bash
# 1. 设置地址 (K8s 中需先 port-forward 8265)
export RAY_ADDRESS="http://localhost:8265"

# 2. 提交任务
ray job submit --working-dir . -- python script.py
```

### 5.2 Ray Client (开发调试)

交互式连接，要求本地 Python/Ray 版本与集群完全一致。

```python
# K8s 中需 port-forward 10001
ray.init("ray://localhost:10001")
```

### 5.3 使用 Docker 提交任务 (本地无 Ray 环境)

如果你本地没有安装 Python 或 Ray，可以使用 Docker 容器作为客户端来提交任务。

**注意**：必须使用 `-v` 挂载代码目录并设置 `-w` 工作目录，否则 `--working-dir .` 可能会错误地打包容器内的系统文件（如 Anaconda 环境），导致上传过慢或失败。同时保持代码目录的整洁，避免包含不必要的文件。

```bash
# 在包含脚本 (script.py) 的目录下运行：
docker run --rm -it \
    --network host \
    -v $(pwd):/app \
    -w /app \
    harbor.intra.ke.com/bigdata-test/ray:dev-nebulas \
    ray job submit --address http://localhost:8265 --working-dir . -- python script.py
```

* `-v $(pwd):/app`: 将当前代码目录挂载到容器内。
* `-w /app`: 切换容器工作目录，确保只上传代码文件。

### 5.4 Dashboard

访问 Head 节点 8265 端口。

* **Cluster**: 查看节点状态、Autoscaling 历史。
* **Jobs**: 查看任务日志和状态。
* **Actors**: 查看活跃的 Actor 分布。

---

## 6. 高可用架构 (High Availability)

你可能会问：**"如果 Head 节点（GCS Server）宕机，集群元数据不就丢失了吗？"**

是的，在默认配置下（`ray start --head` 自动启动本地 Redis），Head 节点确实是单点故障 (SPOF)。一旦 Head 挂掉，整个集群将不可用，正在运行的任务也会失败。

### 6.1 解决方案：外部 Redis + GCS 容错

为了实现生产级的高可用，Ray 支持将元数据存储与 Head 节点解耦。

1.  **外部 Redis (External Redis)**:
    不要使用 Head 节点自带的 Redis。请部署一个高可用的外部 Redis 集群（例如 AWS ElastiCache 或自行维护的 Redis Sentinel/Cluster）。

2.  **配置 Head 节点**:
    启动 Ray 时指明外部 Redis 地址：
    ```bash
    ray start --head --redis-address=<external-redis-ip>:<port>
    ```

### 6.2 故障恢复流程

当配置了外部 Redis 后，Head 节点的故障恢复流程如下：

1.  **宕机**: Head 节点（运行 GCS Server）崩溃。此时集群暂时不可控，但 Worker 上的任务可能还在运行。
2.  **重启**: KubeRay Operator 检测到 Head Pod 失败，自动拉起一个新的 Head Pod。
3.  **恢复**:
    *   新的 GCS Server 启动。
    *   它连接到外部 Redis，加载之前的集群状态（Actor 目录、节点列表等）。
    *   它向所有 Worker 广播自己是新的 Leader。
    *   集群恢复正常，无需重启整个集群。

**生产建议**: 始终使用 KubeRay + 外部 Redis 来保证 Head 节点的高可用。

### 6.3 性能考量：GCS 会成为瓶颈吗？

你可能会担心：*"如果使用远程 Redis，每次元数据操作都要走网络，会不会拖慢整个集群？"*

**答案是：几乎不会。** Ray 通过以下机制极大地降低了对 GCS（及其后端 Redis）的依赖：

1.  **数据平面直连 (Peer-to-Peer)**:
    *   **对象传输 (Object Transfer)**: Worker 之间传输大数据（Plasma Object）是**直接通信**的，完全不经过 GCS 或 Redis。
    *   Redis 仅用于并在首次查找对象位置时被查询，之后位置信息会被缓存。

2.  **激进的缓存 (Caching)**:
    *   Worker 会在本地缓存 Actor 和 Object 的位置信息。
    *   绝大多数的任务提交和对象获取操作都命中本地缓存，无需访问 GCS。

3.  **去中心化调度 (Decentralized Scheduling)**:
    *   Raylet (节点管理器) 优先进行**本地调度**。只有本地资源不足时，才会查询 GCS 进行全局调度。
    *   这意味着大部分任务分配是在毫秒级内由本地完成的。

因此，GCS 仅作为**控制平面 (Control Plane)**，负载非常低。即使是远程 Redis，其毫秒级的延迟对于控制信令来说也是完全可以忽略的。

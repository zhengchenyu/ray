# 在 Ray Docker 镜像中访问 Hive 表指南

你已经编译好了 Ray 的基础镜像（`rayproject/ray:dev-nebulas`），但是这个镜像默认只包含 Ray 的核心组件，**不包含 Java 环境和 Hive 相关的客户端库**。

要访问 Hive 表，通常有以下三种主流方式，建议根据你的具体需求选择。

## 前置条件：安装 Java

**无论使用哪种方式（除了纯 PyHive 某些情况），访问 Hive 通常都需要 Java 环境（JVM）。**

因为你使用的是基于 `ubuntu:22.04` 的镜像，你可以在启动容器时安装，或者构建一个新的 Docker 镜像。

### 方案 A：构建包含 Hive 支持的新镜像（推荐）

创建一个新的 `Dockerfile`，基于你刚编译的镜像进行扩展：

```dockerfile
# Dockerfile.hive
FROM rayproject/ray:dev-nebulas

USER root

# 1. 安装 Java (OpenJDK 8 或 11) 和 SASL 依赖 (PyHive 需要)
RUN apt-get update && \
    apt-get install -y openjdk-11-jdk libsasl2-dev libsasl2-modules && \
    apt-get clean

# 2. 设置 JAVA_HOME
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

# 3. 安装 Python 库
# - pyspark: 最通用的访问 Hive 方式
# - pyhive[hive] + thrift: 轻量级 SQL 查询
# - raydp: Intel 开发的 Ray + Spark 结合工具 (可选)
RUN pip install pyspark pyhive[hive] thrift sasl

USER ray
```

构建它：
```bash
docker build -t ray:hive-ready -f Dockerfile.hive .
```

---

## 方式 1：使用 PySpark (最稳健)

这是大数据领域最通用的方式。Spark 原生支持 Hive Catalog。

**代码示例：**

```python
from pyspark.sql import SparkSession
from os.path import abspath

# 确保你有 hive-site.xml，并且映射到了容器中
warehouse_location = abspath("spark-warehouse")

spark = SparkSession \
    .builder \
    .appName("RayHiveApp") \
    .config("spark.sql.warehouse.dir", warehouse_location) \
    .enableHiveSupport() \
    .getOrCreate()

# 读取 Hive 表
df = spark.sql("SELECT * FROM my_db.my_table LIMIT 10")
df.show()

# 转换为 Ray Dataset (如果需要 Ray 处理)
import ray
ds = ray.data.from_spark(df)
print(ds.take(5))
```

**运行命令：**
你需要把集群的 `hive-site.xml` 挂载进去，以便 Spark 知道 Hive Metastore 的地址。

```bash
docker run -it --rm \
    -v /path/to/your/hive-site.xml:/home/ray/hive-site.xml \
    -e SPARK_CONF_DIR=/home/ray \
    ray:hive-ready python verify_hive.py
```

## 方式 2：使用 PyHive (轻量级 SQL)

如果你只需要执行 SQL 查询，不需要 Spark 的计算引擎，可以用 PyHive 通过 Thrift 协议连接。

**代码示例：**

```python
from pyhive import hive

# 连接 HiveServer2
conn = hive.Connection(host="your-hive-server-ip", port=10000, username="user")
cursor = conn.cursor()

cursor.execute("SELECT * FROM my_table LIMIT 10")

for result in cursor.fetchall():
    print(result)
```

*注意：这需要你的集群启动了 HiveServer2 服务。*

## 方式 3：使用 Ray Data 直接读取 (Parquet/HDFS)

如果你的 Hive 表底层数据存储是 Parquet 格式，并且你知道 HDFS/S3 的路径，你可以绕过 Hive Metastore 直接读文件。这是最高效的 Ray 原生方式。

**代码示例：**

```python
import ray

# 假设你知道 Hive 表的数据在 HDFS 上的路径
# 需要确保环境中有 Hadoop classpath 或者 pyarrow 包含了 hdfs 支持
ds = ray.data.read_parquet("hdfs://namenode:9000/user/hive/warehouse/my_db.db/my_table")

ds.show(5)
```

要支持 `hdfs://` 协议，你通常需要设置 `HADOOP_HOME` 和 `CLASSPATH` 环境变量，指向 Hadoop 的 jar 包。

---

## 总结

| 需求 | 推荐方案 | 复杂度 | 依赖 |
| :--- | :--- | :--- | :--- |
| **通用数据处理 / ETL** | **PySpark** | 中 | Java, Spark, hive-site.xml |
| **仅执行 SQL 查询** | **PyHive** | 低 | HiveServer2, SASL |
| **高性能 / Ray 原生 ML** | **Ray Data (直接读文件)** | 高 (需配置HDFS) | Hadoop Env / S3 凭证 |

建议先尝试 **构建包含 Java 和 PySpark 的扩展镜像**，这是最容易通过验证的路径。

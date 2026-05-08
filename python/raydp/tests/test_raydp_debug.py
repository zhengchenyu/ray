"""
RayDP 调试测试用例

本文件包含用于调试 RayDP 核心流程的测试用例。
每个测试用例都设计为可以在 IDE 中设置断点进行调试。

使用方法：
    # 运行所有测试
    pytest python/raydp/tests/test_raydp_debug.py -v
    
    # 运行特定测试
    pytest python/raydp/tests/test_raydp_debug.py::test_spark_init -v
    
    # 在 IDE 中调试
    # 1. 在关键位置设置断点（见注释）
    # 2. 使用 Debug 模式运行测试

关键断点位置：
    - Spark 初始化：context.py - init_spark()
    - Master 创建：ray_cluster.py - _set_up_master()
    - 数据转换：dataset.py - spark_dataframe_to_ray_dataset()
"""

import pytest
import ray
import raydp
from pyspark.sql import SparkSession


@pytest.fixture(scope="module")
def ray_start():
    """启动 Ray 集群"""
    ray.init(num_cpus=4, object_store_memory=500 * 1024 * 1024)
    yield
    ray.shutdown()


class TestSparkInitialization:
    """Spark 初始化测试"""
    
    def test_spark_init(self, ray_start):
        """
        测试 Spark 初始化流程
        
        断点位置：
        1. context.py:189 - 检查 Ray 初始化
        2. context.py:208 - 创建 _SparkContext
        3. ray_cluster.py:51 - 准备 Spark 配置
        4. ray_cluster.py:70 - 创建 RayDPSparkMaster Actor
        5. ray_cluster_master.py:160 - 启动 JVM Gateway
        """
        # 断点 1：观察 Spark 初始化
        spark = raydp.init_spark(
            app_name="RayDP Test",
            num_executors=2,
            executor_cores=1,
            executor_memory="500MB"
        )
        
        # 断点 2：验证 SparkSession
        assert spark is not None
        assert isinstance(spark, SparkSession)
        
        # 断点 3：检查配置
        conf = spark.sparkContext.getConf()
        assert conf.get("spark.executor.instances") == "2"
        assert conf.get("spark.executor.cores") == "1"
        
        print("✓ Spark 初始化测试通过")
        print(f"  App Name: {spark.sparkContext.appName}")
        print(f"  Master URL: {spark.sparkContext.master}")
        
        # 清理
        raydp.stop_spark()
    
    def test_spark_init_with_placement_group(self, ray_start):
        """
        测试使用 Placement Group 初始化 Spark
        
        断点位置：
        1. context.py:105 - 创建 Placement Group
        2. context.py:111 - 写入 PG 配置
        """
        # 断点 1：观察 Placement Group 创建
        spark = raydp.init_spark(
            app_name="RayDP PG Test",
            num_executors=2,
            executor_cores=1,
            executor_memory="500MB",
            placement_group_strategy="SPREAD"
        )
        
        # 断点 2：验证 PG 配置
        conf = spark.sparkContext.getConf()
        assert "spark.ray.placement_group" in conf.getAll()
        
        print("✓ Placement Group 测试通过")
        
        # 清理
        raydp.stop_spark()
    
    def test_spark_init_with_configs(self, ray_start):
        """
        测试使用自定义配置初始化 Spark
        
        断点位置：
        1. ray_cluster.py:119 - 设置 Executor 配置
        2. ray_cluster.py:164 - 准备 Classpath
        """
        # 断点：观察配置合并
        custom_configs = {
            "spark.sql.shuffle.partitions": "10",
            "spark.default.parallelism": "4"
        }
        
        spark = raydp.init_spark(
            app_name="RayDP Config Test",
            num_executors=2,
            executor_cores=1,
            executor_memory="500MB",
            configs=custom_configs
        )
        
        # 验证配置
        conf = spark.sparkContext.getConf()
        assert conf.get("spark.sql.shuffle.partitions") == "10"
        assert conf.get("spark.default.parallelism") == "4"
        
        print("✓ 自定义配置测试通过")
        
        # 清理
        raydp.stop_spark()


class TestDataConversion:
    """数据转换测试"""
    
    @pytest.fixture(scope="class")
    def spark_session(self, ray_start):
        """创建 Spark Session"""
        spark = raydp.init_spark(
            app_name="RayDP Data Test",
            num_executors=2,
            executor_cores=1,
            executor_memory="500MB"
        )
        yield spark
        raydp.stop_spark()
    
    def test_dataframe_to_dataset(self, spark_session):
        """
        测试 Spark DataFrame 转 Ray Dataset
        
        断点位置：
        1. dataset.py:151 - 检查分区数
        2. dataset.py:155 - 保存到 Object Store
        3. dataset.py:132 - 创建 ObjectStoreWriter
        4. dataset.py:136 - 调用 save()
        5. dataset.py:140 - 注册 ObjectRef
        """
        # 创建 Spark DataFrame
        df = spark_session.range(1000)
        df = df.selectExpr("id", "id * 2 as value")
        
        # 断点 1：观察转换过程
        ds = ray.data.from_spark(df)
        
        # 断点 2：验证 Dataset
        assert ds is not None
        assert ds.count() == 1000
        
        # 断点 3：检查数据
        sample = ds.take(5)
        assert len(sample) == 5
        
        print("✓ DataFrame → Dataset 转换测试通过")
        print(f"  行数: {ds.count()}")
        print(f"  Block 数: {ds.num_blocks()}")
    
    def test_dataframe_to_dataset_with_owner(self, spark_session):
        """
        测试使用 Owner 的数据转换
        
        断点位置：
        1. dataset.py:98 - 获取 RayDP Master Owner
        2. dataset.py:143 - 存储到 Owner Actor
        """
        from raydp.spark import get_raydp_master_owner
        
        # 创建 DataFrame
        df = spark_session.range(1000)
        
        # 断点 1：获取 Owner
        owner = get_raydp_master_owner(spark_session)
        
        # 断点 2：转换并存储
        ds = ray.data.from_spark(df, owner=owner)
        
        assert ds.count() == 1000
        
        print("✓ 使用 Owner 的转换测试通过")
    
    def test_dataset_to_dataframe(self, spark_session):
        """
        测试 Ray Dataset 转 Spark DataFrame
        
        断点位置：
        1. dataset.py:241 - 获取 Block 位置
        2. dataset.py:247 - 转换 Schema
        3. dataset.py:253 - 选择转换方式
        """
        # 创建 Ray Dataset
        ds = ray.data.range(1000)
        ds = ds.map(lambda row: {"id": row["id"], "value": row["id"] * 2})
        
        # 断点 1：观察转换过程
        df = ds.to_spark(spark_session)
        
        # 断点 2：验证 DataFrame
        assert df is not None
        assert df.count() == 1000
        
        # 断点 3：检查数据
        rows = df.take(5)
        assert len(rows) == 5
        
        print("✓ Dataset → DataFrame 转换测试通过")
        print(f"  行数: {df.count()}")
        print(f"  分区数: {df.rdd.getNumPartitions()}")
    
    def test_bidirectional_conversion(self, spark_session):
        """
        测试双向转换
        
        断点位置：
        1. 观察数据一致性
        """
        # Spark DataFrame → Ray Dataset
        df1 = spark_session.range(100)
        ds = ray.data.from_spark(df1)
        
        # Ray Dataset → Spark DataFrame
        df2 = ds.to_spark(spark_session)
        
        # 验证数据一致性
        assert df1.count() == df2.count()
        
        # 验证数据内容
        data1 = sorted([row.id for row in df1.collect()])
        data2 = sorted([row.id for row in df2.collect()])
        assert data1 == data2
        
        print("✓ 双向转换测试通过")


class TestSparkOperations:
    """Spark 操作测试"""
    
    @pytest.fixture(scope="class")
    def spark_session(self, ray_start):
        """创建 Spark Session"""
        spark = raydp.init_spark(
            app_name="RayDP Ops Test",
            num_executors=2,
            executor_cores=1,
            executor_memory="500MB"
        )
        yield spark
        raydp.stop_spark()
    
    def test_spark_sql(self, spark_session):
        """
        测试 Spark SQL 操作
        """
        # 创建临时表
        df = spark_session.range(100)
        df.createOrReplaceTempView("numbers")
        
        # 执行 SQL
        result = spark_session.sql("SELECT id, id * 2 as double FROM numbers WHERE id > 50")
        
        assert result.count() == 49
        
        print("✓ Spark SQL 测试通过")
    
    def test_spark_transformations(self, spark_session):
        """
        测试 Spark 转换操作
        """
        df = spark_session.range(1000)
        
        # 转换
        df = df.filter("id % 2 = 0")
        df = df.selectExpr("id", "id * 2 as value")
        df = df.groupBy("value").count()
        
        result = df.collect()
        assert len(result) > 0
        
        print("✓ Spark 转换操作测试通过")


class TestResourceManagement:
    """资源管理测试"""
    
    def test_executor_resources(self, ray_start):
        """
        测试 Executor 资源配置
        """
        spark = raydp.init_spark(
            app_name="RayDP Resource Test",
            num_executors=2,
            executor_cores=2,
            executor_memory="1GB"
        )
        
        # 检查配置
        conf = spark.sparkContext.getConf()
        assert conf.get("spark.executor.instances") == "2"
        assert conf.get("spark.executor.cores") == "2"
        assert conf.get("spark.executor.memory") == "1GB"
        
        print("✓ Executor 资源配置测试通过")
        
        # 清理
        raydp.stop_spark()
    
    def test_ray_cluster_resources(self, ray_start):
        """
        测试 Ray 集群资源
        """
        # 检查 Ray 资源
        resources = ray.cluster_resources()
        
        assert "CPU" in resources
        assert resources["CPU"] >= 4
        
        print("✓ Ray 集群资源测试通过")
        print(f"  可用 CPU: {resources['CPU']}")
        print(f"  Object Store 内存: {resources.get('object_store_memory', 0) / 1024 / 1024:.0f} MB")


def test_debugging_workflow():
    """
    调试工作流示例
    
    这个测试展示了如何使用断点进行调试：
    1. 在关键位置设置断点
    2. 观察变量值
    3. 单步执行
    4. 查看调用栈
    """
    ray.init(num_cpus=2)
    
    try:
        # 断点 1：Spark 初始化
        spark = raydp.init_spark(
            app_name="Debug Workflow",
            num_executors=1,
            executor_cores=1,
            executor_memory="500MB"
        )
        
        # 断点 2：创建 DataFrame
        df = spark.range(100)
        
        # 断点 3：数据转换
        ds = ray.data.from_spark(df)
        
        # 断点 4：验证结果
        assert ds.count() == 100
        
        print("✓ RayDP 调试工作流测试通过")
        print(f"  Spark Session: {spark}")
        print(f"  Ray Dataset: {ds}")
        
    finally:
        raydp.stop_spark()
        ray.shutdown()


if __name__ == "__main__":
    """
    直接运行此文件进行快速测试
    """
    print("=" * 60)
    print("RayDP 调试测试用例")
    print("=" * 60)
    
    # 运行调试工作流示例
    test_debugging_workflow()
    
    print("\n" + "=" * 60)
    print("提示：使用 pytest 运行完整测试套件")
    print("  pytest python/raydp/tests/test_raydp_debug.py -v")
    print("=" * 60)

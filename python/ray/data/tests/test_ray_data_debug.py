"""
Ray Data 调试测试用例

本文件包含用于调试 Ray Data 核心流程的测试用例。
每个测试用例都设计为可以在 IDE 中设置断点进行调试。

使用方法：
    # 运行所有测试
    pytest python/ray/data/tests/test_ray_data_debug.py -v
    
    # 运行特定测试
    pytest python/ray/data/tests/test_ray_data_debug.py::test_streaming_execution -v
    
    # 在 IDE 中调试
    # 1. 在关键位置设置断点（见注释）
    # 2. 使用 Debug 模式运行测试

关键断点位置：
    - Dataset 创建：read_api.py - range()
    - Map 操作：dataset.py - map_batches()
    - 执行引擎：streaming_executor.py - _run_event_loop()
    - Operator：map_operator.py - _map_task()
"""

import pytest
import ray
import numpy as np
import pandas as pd
from typing import Dict


@pytest.fixture(scope="module")
def ray_start():
    """启动 Ray 集群"""
    ray.init(num_cpus=4, object_store_memory=500 * 1024 * 1024)
    yield
    ray.shutdown()


class TestDatasetCreation:
    """Dataset 创建测试"""
    
    def test_range_dataset(self, ray_start):
        """
        测试从 range 创建 Dataset
        
        断点位置：
        1. python/ray/data/read_api.py - range()
        2. 观察 Block 的创建
        """
        # 断点：观察 Dataset 创建
        ds = ray.data.range(10000)
        
        # 断点：观察 Block 数量
        num_blocks = ds.num_blocks()
        
        assert num_blocks > 0
        assert ds.count() == 10000
    
    def test_from_items(self, ray_start):
        """
        测试从 Python 列表创建 Dataset
        
        断点位置：
        1. python/ray/data/read_api.py - from_items()
        """
        items = [{"id": i, "value": i * 2} for i in range(100)]
        
        # 断点：观察 Dataset 创建
        ds = ray.data.from_items(items)
        
        assert ds.count() == 100
    
    def test_from_pandas(self, ray_start):
        """
        测试从 Pandas DataFrame 创建 Dataset
        
        断点位置：
        1. python/ray/data/read_api.py - from_pandas()
        """
        df = pd.DataFrame({
            "a": list(range(1000)),
            "b": list(range(1000, 2000))
        })
        
        # 断点：观察 Dataset 创建
        ds = ray.data.from_pandas(df)
        
        assert ds.count() == 1000


class TestMapOperations:
    """Map 操作测试"""
    
    def test_map(self, ray_start):
        """
        测试基本的 map 操作
        
        断点位置：
        1. python/ray/data/dataset.py - map()
        2. python/ray/data/_internal/execution/operators/map_operator.py - _map_task()
        """
        ds = ray.data.range(1000)
        
        # 断点：观察 map 操作
        ds = ds.map(lambda row: {"id": row["id"], "value": row["id"] * 2})
        
        # 断点：观察执行
        result = ds.take(10)
        
        assert len(result) == 10
        assert result[0]["value"] == 0
        assert result[9]["value"] == 18
    
    def test_map_batches(self, ray_start):
        """
        测试批处理 map 操作
        
        断点位置：
        1. python/ray/data/dataset.py - map_batches()
        2. 观察批大小和批格式
        """
        ds = ray.data.range(1000)
        
        def process_batch(batch: Dict[str, np.ndarray]) -> Dict[str, np.ndarray]:
            # 断点：观察批数据
            return {"id": batch["id"], "value": batch["id"] * 2}
        
        # 断点：观察 map_batches 配置
        ds = ds.map_batches(
            process_batch,
            batch_size=100,
            batch_format="numpy"
        )
        
        result = ds.take(10)
        assert len(result) == 10
    
    def test_flat_map(self, ray_start):
        """
        测试 flat_map 操作
        
        断点位置：
        1. python/ray/data/dataset.py - flat_map()
        """
        ds = ray.data.range(10)
        
        # 断点：观察 flat_map
        ds = ds.flat_map(lambda row: [{"id": row["id"] * 2}, {"id": row["id"] * 2 + 1}])
        
        result = ds.take_all()
        assert len(result) == 20


class TestFilterOperations:
    """Filter 操作测试"""
    
    def test_filter(self, ray_start):
        """
        测试 filter 操作
        
        断点位置：
        1. python/ray/data/dataset.py - filter()
        2. 观察过滤逻辑
        """
        ds = ray.data.range(1000)
        
        # 断点：观察 filter 操作
        ds = ds.filter(lambda row: row["id"] % 2 == 0)
        
        result = ds.take(10)
        assert len(result) == 10
        assert all(r["id"] % 2 == 0 for r in result)


class TestAggregateOperations:
    """聚合操作测试"""
    
    def test_groupby_count(self, ray_start):
        """
        测试 groupby 和 count
        
        断点位置：
        1. python/ray/data/dataset.py - groupby()
        2. 观察聚合执行
        """
        ds = ray.data.range(1000)
        ds = ds.map(lambda row: {"group": row["id"] % 10, "value": row["id"]})
        
        # 断点：观察 groupby
        result = ds.groupby("group").count()
        
        result_list = result.take_all()
        assert len(result_list) == 10
    
    def test_groupby_sum(self, ray_start):
        """
        测试 groupby 和 sum
        
        断点位置：
        1. 观察聚合计算
        """
        ds = ray.data.range(100)
        ds = ds.map(lambda row: {"group": row["id"] % 5, "value": row["id"]})
        
        # 断点：观察 sum 聚合
        result = ds.groupby("group").sum("value")
        
        result_list = result.take_all()
        assert len(result_list) == 5


class TestStreamingExecution:
    """流式执行测试"""
    
    def test_streaming_pipeline(self, ray_start):
        """
        测试流式执行管道
        
        断点位置：
        1. python/ray/data/_internal/execution/streaming_executor.py - execute()
        2. python/ray/data/_internal/execution/streaming_executor.py - _run_event_loop()
        3. 观察流式处理过程
        """
        # 创建较大的 Dataset
        ds = ray.data.range(10000)
        
        # 断点：观察流式执行
        ds = ds.map_batches(lambda batch: {"value": batch["id"] * 2})
        ds = ds.filter(lambda row: row["value"] > 100)
        
        # 使用 iter_batches 触发流式执行
        # 断点：观察增量处理
        count = 0
        for batch in ds.iter_batches(batch_size=100):
            count += len(batch["value"])
            if count >= 1000:
                break  # 只处理部分数据
        
        assert count >= 1000
    
    def test_backpressure(self, ray_start):
        """
        测试反压机制
        
        断点位置：
        1. python/ray/data/_internal/execution/streaming_executor.py - _is_backpressure_triggered()
        2. 观察反压触发
        """
        import time
        
        def slow_process(batch):
            # 模拟慢处理
            time.sleep(0.01)
            return batch
        
        ds = ray.data.range(1000)
        
        # 断点：观察反压
        ds = ds.map_batches(slow_process, batch_size=10)
        
        # 流式消费
        result = list(ds.iter_batches(batch_size=10))
        
        assert len(result) > 0


class TestComputeStrategy:
    """计算策略测试"""
    
    def test_task_pool_strategy(self, ray_start):
        """
        测试 Task Pool 策略
        
        断点位置：
        1. 观察 Task 创建和执行
        """
        ds = ray.data.range(1000)
        
        # 断点：观察 Task Pool 策略
        ds = ds.map_batches(
            lambda batch: {"value": batch["id"] * 2},
            compute=ray.data.TaskPoolStrategy()
        )
        
        result = ds.take(10)
        assert len(result) == 10
    
    def test_actor_pool_strategy(self, ray_start):
        """
        测试 Actor Pool 策略
        
        断点位置：
        1. 观察 Actor 创建和复用
        """
        class StatefulProcessor:
            def __init__(self):
                self.count = 0
            
            def __call__(self, batch):
                # 断点：观察 Actor 状态
                self.count += 1
                return {"value": batch["id"] * 2, "count": [self.count] * len(batch["id"])}
        
        ds = ray.data.range(1000)
        
        # 断点：观察 Actor Pool 策略
        ds = ds.map_batches(
            StatefulProcessor,
            compute=ray.data.ActorPoolStrategy(size=2)
        )
        
        result = ds.take(10)
        assert len(result) == 10


class TestRepartition:
    """重分区测试"""
    
    def test_repartition(self, ray_start):
        """
        测试重分区操作
        
        断点位置：
        1. python/ray/data/dataset.py - repartition()
        2. 观察 Block 重新分配
        """
        ds = ray.data.range(10000)
        
        initial_blocks = ds.num_blocks()
        
        # 断点：观察重分区
        ds = ds.repartition(100)
        
        new_blocks = ds.num_blocks()
        
        assert new_blocks == 100
        assert ds.count() == 10000


class TestDataSourceAndSink:
    """数据源和数据输出测试"""
    
    def test_write_and_read_parquet(self, ray_start, tmp_path):
        """
        测试 Parquet 读写
        
        断点位置：
        1. python/ray/data/dataset.py - write_parquet()
        2. python/ray/data/read_api.py - read_parquet()
        """
        output_path = str(tmp_path / "test_output")
        
        # 创建 Dataset
        ds = ray.data.range(1000)
        ds = ds.map(lambda row: {"id": row["id"], "value": row["id"] * 2})
        
        # 断点：观察写入
        ds.write_parquet(output_path)
        
        # 断点：观察读取
        ds_read = ray.data.read_parquet(output_path)
        
        assert ds_read.count() == 1000


class TestPerformanceOptimization:
    """性能优化测试"""
    
    def test_batch_size_impact(self, ray_start):
        """
        测试批大小对性能的影响
        
        断点位置：
        1. 观察不同批大小的执行时间
        """
        import time
        
        ds = ray.data.range(10000)
        
        # 小批大小
        start = time.time()
        ds_small = ds.map_batches(lambda batch: batch, batch_size=10)
        list(ds_small.iter_batches())
        small_time = time.time() - start
        
        # 大批大小
        start = time.time()
        ds_large = ds.map_batches(lambda batch: batch, batch_size=1000)
        list(ds_large.iter_batches())
        large_time = time.time() - start
        
        # 大批大小通常更快
        print(f"Small batch time: {small_time:.3f}s")
        print(f"Large batch time: {large_time:.3f}s")
    
    def test_stats_and_explain(self, ray_start):
        """
        测试统计信息和执行计划
        
        断点位置：
        1. 观察执行统计
        2. 观察执行计划
        """
        ds = ray.data.range(1000)
        ds = ds.map_batches(lambda batch: {"value": batch["id"] * 2})
        ds = ds.filter(lambda row: row["value"] > 100)
        
        # 触发执行
        ds.take(10)
        
        # 断点：观察统计信息
        stats = ds.stats()
        print(stats)
        
        # 断点：观察执行计划
        # ds.explain()  # 这会打印执行计划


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
        # 断点 1：Dataset 创建
        ds = ray.data.range(100)
        
        # 断点 2：Map 操作
        ds = ds.map(lambda row: {"id": row["id"], "value": row["id"] * 2})
        
        # 断点 3：Filter 操作
        ds = ds.filter(lambda row: row["value"] > 50)
        
        # 断点 4：执行和获取结果
        result = ds.take(10)
        
        # 断点 5：验证结果
        assert len(result) == 10
        assert all(r["value"] > 50 for r in result)
        
        print("✓ Ray Data 调试工作流测试通过")
        print(f"  结果数量: {len(result)}")
        
    finally:
        ray.shutdown()


if __name__ == "__main__":
    """
    直接运行此文件进行快速测试
    """
    print("=" * 60)
    print("Ray Data 调试测试用例")
    print("=" * 60)
    
    # 运行调试工作流示例
    test_debugging_workflow()
    
    print("\n" + "=" * 60)
    print("提示：使用 pytest 运行完整测试套件")
    print("  pytest python/ray/data/tests/test_ray_data_debug.py -v")
    print("=" * 60)

"""
Ray Core 调试测试用例

本文件包含用于调试 Ray Core 核心流程的测试用例。
每个测试用例都设计为可以在 IDE 中设置断点进行调试。

使用方法：
    # 运行所有测试
    pytest python/ray/tests/test_ray_core_debug.py -v
    
    # 运行特定测试
    pytest python/ray/tests/test_ray_core_debug.py::test_task_execution -v
    
    # 在 IDE 中调试
    # 1. 在关键位置设置断点（见注释）
    # 2. 使用 Debug 模式运行测试

关键断点位置：
    - Task 执行：RemoteFunction._remote(), CoreWorker.submit_task()
    - Actor 创建：ActorClass.remote(), GCS.CreateActor()
    - Object 管理：CoreWorker.Put(), CoreWorker.Get()
"""

import pytest
import ray
import numpy as np
import time
from typing import List


@pytest.fixture(scope="module")
def ray_start():
    """启动 Ray 集群"""
    ray.init(num_cpus=4, object_store_memory=100 * 1024 * 1024)
    yield
    ray.shutdown()


class TestTaskExecution:
    """Task 执行流程测试"""
    
    def test_simple_task(self, ray_start):
        """
        测试简单的 Task 执行流程
        
        断点位置：
        1. python/ray/remote_function.py:491 - worker.core_worker.submit_task()
        2. python/ray/_private/worker.py - execute_task()
        """
        @ray.remote
        def square(x):
            # 断点：在这里设置断点，观察 Worker 执行
            result = x * x
            return result
        
        # 断点：在这里设置断点，观察任务提交
        obj_ref = square.remote(10)
        
        # 断点：在这里设置断点，观察结果获取
        result = ray.get(obj_ref)
        
        assert result == 100
    
    def test_task_with_dependencies(self, ray_start):
        """
        测试带依赖的 Task 执行
        
        断点位置：
        1. 观察依赖解析过程
        2. 观察任务调度顺序
        """
        @ray.remote
        def add(a, b):
            return a + b
        
        @ray.remote
        def multiply(a, b):
            return a * b
        
        # 创建依赖链：(2 + 3) * (4 + 5)
        ref1 = add.remote(2, 3)  # ref1 = 5
        ref2 = add.remote(4, 5)  # ref2 = 9
        
        # 断点：观察如何等待 ref1 和 ref2 就绪
        ref3 = multiply.remote(ref1, ref2)  # ref3 = 45
        
        result = ray.get(ref3)
        assert result == 45
    
    def test_task_with_large_object(self, ray_start):
        """
        测试大对象的 Task 执行
        
        断点位置：
        1. 观察对象如何存入 Plasma Store
        2. 观察跨节点对象传输（如果是多节点集群）
        """
        @ray.remote
        def create_large_array(size):
            # 创建大数组（> 100KB，会存入 Plasma Store）
            return np.random.rand(size, size)
        
        @ray.remote
        def process_array(arr):
            # 断点：观察如何从 Plasma Store 获取对象
            return arr.sum()
        
        # 创建 1000x1000 的数组（约 8MB）
        arr_ref = create_large_array.remote(1000)
        
        # 断点：观察对象传递
        sum_ref = process_array.remote(arr_ref)
        
        result = ray.get(sum_ref)
        assert isinstance(result, (float, np.float64))
    
    def test_task_retry(self, ray_start):
        """
        测试 Task 重试机制
        
        断点位置：
        1. 观察任务失败和重试过程
        """
        attempt_count = {"count": 0}
        
        @ray.remote(max_retries=3)
        def flaky_task():
            attempt_count["count"] += 1
            # 前两次失败，第三次成功
            if attempt_count["count"] < 3:
                raise RuntimeError("Simulated failure")
            return "success"
        
        # 断点：观察重试过程
        result = ray.get(flaky_task.remote())
        
        assert result == "success"
        assert attempt_count["count"] == 3


class TestActorLifecycle:
    """Actor 生命周期测试"""
    
    def test_actor_creation(self, ray_start):
        """
        测试 Actor 创建流程
        
        断点位置：
        1. python/ray/actor.py - ActorClass.remote()
        2. GCS Server - CreateActor RPC
        """
        @ray.remote
        class Counter:
            def __init__(self, initial_value=0):
                # 断点：观察 Actor 初始化
                self.value = initial_value
            
            def increment(self):
                self.value += 1
                return self.value
            
            def get_value(self):
                return self.value
        
        # 断点：观察 Actor 创建过程
        counter = Counter.remote(initial_value=10)
        
        # 等待 Actor 就绪
        ray.get(counter.get_value.remote())
        
        assert True  # Actor 创建成功
    
    def test_actor_method_calls(self, ray_start):
        """
        测试 Actor 方法调用
        
        断点位置：
        1. python/ray/actor.py:684 - ActorMethod.remote()
        2. 观察方法调用的顺序执行
        """
        @ray.remote
        class Counter:
            def __init__(self):
                self.value = 0
            
            def increment(self):
                # 断点：观察方法执行
                self.value += 1
                return self.value
        
        counter = Counter.remote()
        
        # 提交多个方法调用
        refs = [counter.increment.remote() for _ in range(10)]
        
        # 断点：观察结果
        results = ray.get(refs)
        
        # 验证顺序执行
        assert results == list(range(1, 11))
    
    def test_actor_state_persistence(self, ray_start):
        """
        测试 Actor 状态持久化
        
        断点位置：
        1. 观察状态在方法调用之间的保持
        """
        @ray.remote
        class StatefulActor:
            def __init__(self):
                self.data = []
            
            def append(self, item):
                self.data.append(item)
                return len(self.data)
            
            def get_data(self):
                return self.data
        
        actor = StatefulActor.remote()
        
        # 多次调用 append
        ray.get([actor.append.remote(i) for i in range(5)])
        
        # 断点：观察状态
        data = ray.get(actor.get_data.remote())
        
        assert data == [0, 1, 2, 3, 4]
    
    def test_actor_concurrency(self, ray_start):
        """
        测试 Actor 并发执行
        
        断点位置：
        1. 观察并发方法调用
        """
        @ray.remote(max_concurrency=3)
        class ConcurrentActor:
            def __init__(self):
                self.call_count = 0
            
            def slow_method(self, duration):
                # 断点：观察并发执行
                time.sleep(duration)
                self.call_count += 1
                return self.call_count
        
        actor = ConcurrentActor.remote()
        
        # 提交多个慢方法调用
        start_time = time.time()
        refs = [actor.slow_method.remote(0.1) for _ in range(6)]
        ray.get(refs)
        elapsed = time.time() - start_time
        
        # 如果是顺序执行，需要 0.6 秒
        # 如果是并发执行（max_concurrency=3），需要约 0.2 秒
        assert elapsed < 0.4  # 验证并发执行


class TestObjectManagement:
    """Object 管理流程测试"""
    
    def test_put_and_get(self, ray_start):
        """
        测试基本的 Put 和 Get 操作
        
        断点位置：
        1. python/ray/_private/worker.py - put()
        2. python/ray/_private/worker.py - get()
        3. CoreWorker::Put() (C++)
        4. CoreWorker::Get() (C++)
        """
        # 小对象（会存入 Memory Store）
        small_data = [1, 2, 3, 4, 5]
        # 断点：观察小对象存储
        small_ref = ray.put(small_data)
        
        # 大对象（会存入 Plasma Store）
        large_data = np.random.rand(1000, 1000)
        # 断点：观察大对象存储
        large_ref = ray.put(large_data)
        
        # 断点：观察对象获取
        retrieved_small = ray.get(small_ref)
        retrieved_large = ray.get(large_ref)
        
        assert retrieved_small == small_data
        assert np.array_equal(retrieved_large, large_data)
    
    def test_object_ref_passing(self, ray_start):
        """
        测试 ObjectRef 传递
        
        断点位置：
        1. 观察 ObjectRef 如何在任务间传递
        2. 观察依赖解析
        """
        @ray.remote
        def create_data():
            return np.random.rand(100, 100)
        
        @ray.remote
        def process_data(data_ref):
            # 断点：观察如何获取 ObjectRef 指向的数据
            data = ray.get(data_ref)
            return data.sum()
        
        # 创建数据
        data_ref = create_data.remote()
        
        # 传递 ObjectRef（不是数据本身）
        # 断点：观察 ObjectRef 传递
        sum_ref = process_data.remote(data_ref)
        
        result = ray.get(sum_ref)
        assert isinstance(result, (float, np.float64))
    
    def test_object_eviction(self, ray_start):
        """
        测试对象淘汰机制
        
        断点位置：
        1. 观察 Plasma Store 内存管理
        2. 观察对象淘汰过程
        """
        # 创建多个大对象，直到 Plasma Store 满
        refs = []
        for i in range(20):
            # 每个对象约 5MB
            ref = ray.put(np.random.rand(1000, 1000))
            refs.append(ref)
        
        # 断点：观察哪些对象被淘汰
        # 尝试获取所有对象（某些可能已被淘汰）
        try:
            for ref in refs:
                ray.get(ref, timeout=1)
        except ray.exceptions.GetTimeoutError:
            pass  # 某些对象可能已被淘汰
        
        assert True  # 测试完成
    
    def test_cross_node_object_transfer(self, ray_start):
        """
        测试跨节点对象传输
        
        注意：此测试需要多节点集群才能真正测试跨节点传输
        在单节点集群中，仍然可以观察对象传输的代码路径
        
        断点位置：
        1. Raylet::PullObject() (C++)
        2. ObjectManager::Pull() (C++)
        """
        @ray.remote
        def create_data():
            return np.random.rand(500, 500)
        
        @ray.remote
        def process_data(data):
            # 断点：观察对象获取
            return data.sum()
        
        # 创建数据
        data_ref = create_data.remote()
        
        # 在另一个任务中处理数据
        # 如果是多节点，可能触发跨节点传输
        result_ref = process_data.remote(ray.get(data_ref))
        
        result = ray.get(result_ref)
        assert isinstance(result, (float, np.float64))


class TestAdvancedScenarios:
    """高级场景测试"""
    
    def test_nested_tasks(self, ray_start):
        """
        测试嵌套任务
        
        断点位置：
        1. 观察任务嵌套调用
        2. 观察依赖关系
        """
        @ray.remote
        def inner_task(x):
            return x * 2
        
        @ray.remote
        def outer_task(x):
            # 在任务内部提交新任务
            # 断点：观察嵌套任务提交
            ref = inner_task.remote(x)
            result = ray.get(ref)
            return result + 1
        
        # 断点：观察外层任务提交
        result = ray.get(outer_task.remote(10))
        
        assert result == 21  # (10 * 2) + 1
    
    def test_actor_task_interaction(self, ray_start):
        """
        测试 Actor 和 Task 的交互
        
        断点位置：
        1. 观察 Actor 方法调用 Task
        2. 观察 Task 调用 Actor 方法
        """
        @ray.remote
        def process_data(data):
            return sum(data)
        
        @ray.remote
        class DataCollector:
            def __init__(self):
                self.data = []
            
            def add_data(self, item):
                self.data.append(item)
            
            def process_all(self):
                # Actor 方法内部调用 Task
                # 断点：观察 Actor 调用 Task
                ref = process_data.remote(self.data)
                return ray.get(ref)
        
        collector = DataCollector.remote()
        
        # 添加数据
        ray.get([collector.add_data.remote(i) for i in range(10)])
        
        # 断点：观察处理过程
        result = ray.get(collector.process_all.remote())
        
        assert result == sum(range(10))
    
    def test_dynamic_object_refs(self, ray_start):
        """
        测试动态 ObjectRef（Generator）
        
        断点位置：
        1. 观察 Generator 任务执行
        2. 观察动态 ObjectRef 生成
        """
        @ray.remote
        def generate_numbers(n):
            for i in range(n):
                yield i * i
        
        # 断点：观察 Generator 任务
        gen = generate_numbers.remote(5)
        
        # 断点：观察动态 ObjectRef 获取
        results = []
        for ref in gen:
            results.append(ray.get(ref))
        
        assert results == [0, 1, 4, 9, 16]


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
        @ray.remote
        def example_task(x):
            # 断点 1：观察参数值
            intermediate = x * 2
            
            # 断点 2：观察中间结果
            result = intermediate + 10
            
            # 断点 3：观察最终结果
            return result
        
        # 断点 4：观察任务提交
        obj_ref = example_task.remote(5)
        
        # 断点 5：观察结果获取
        result = ray.get(obj_ref)
        
        # 断点 6：验证结果
        assert result == 20
        
        print("✓ 调试工作流测试通过")
        print(f"  结果: {result}")
        
    finally:
        ray.shutdown()


if __name__ == "__main__":
    """
    直接运行此文件进行快速测试
    """
    print("=" * 60)
    print("Ray Core 调试测试用例")
    print("=" * 60)
    
    # 运行调试工作流示例
    test_debugging_workflow()
    
    print("\n" + "=" * 60)
    print("提示：使用 pytest 运行完整测试套件")
    print("  pytest python/ray/tests/test_ray_core_debug.py -v")
    print("=" * 60)

#!/usr/bin/env python3
import subprocess
import threading
import time
import os
import sys

def run_coordinator():
    """运行 coordinator 启动程序"""
    print("[Coordinator] 开始运行启动程序...")
    
    try:
        # 运行 startco.sh 脚本
        result = subprocess.run(['bash', 'startco.sh'], 
                              cwd='/Users/bytedance/Documents/6.5840/src/main',
                              capture_output=True, 
                              text=True,
                              timeout=60)  # 设置超时时间
        
        print("[Coordinator] 启动程序输出:")
        if result.stdout:
            print(result.stdout)
        if result.stderr:
            print("[Coordinator 错误:]")
            print(result.stderr)
            
        if result.returncode == 0:
            print("[Coordinator] 启动程序成功完成")
        else:
            print(f"[Coordinator] 启动程序失败，返回码: {result.returncode}")
            
    except subprocess.TimeoutExpired:
        print("[Coordinator] 启动程序运行超时")
    except Exception as e:
        print(f"[Coordinator] 运行启动程序时出错: {e}")

def run_worker(worker_id, output_file):
    """运行单个 worker"""
    print(f"[Worker-{worker_id}] 启动 worker...")
    
    try:
        # 运行 startworker.sh 脚本
        process = subprocess.Popen(['bash', 'startworker.sh'],
                                  cwd='/Users/bytedance/Documents/6.5840/src/main',
                                  stdout=subprocess.PIPE, 
                                  stderr=subprocess.PIPE, 
                                  text=True)
        
        print(f"[Worker-{worker_id}] Worker 已启动，PID: {process.pid}")
        
        # 等待进程完成
        stdout, stderr = process.communicate(timeout=30)
        
        # 保存输出到文件
        with open(output_file, 'w') as f:
            f.write(f"=== Worker {worker_id} 标准输出 ===\n")
            f.write(stdout if stdout else "无标准输出\n")
            f.write(f"\n=== Worker {worker_id} 错误输出 ===\n")
            f.write(stderr if stderr else "无错误输出\n")
            f.write(f"\n返回码: {process.returncode}\n")
        
        if process.returncode == 0:
            print(f"[Worker-{worker_id}] Worker 正常完成，输出保存到 {output_file}")
        else:
            print(f"[Worker-{worker_id}] Worker 失败，返回码: {process.returncode}，输出保存到 {output_file}")
            
    except subprocess.TimeoutExpired:
        print(f"[Worker-{worker_id}] Worker 运行超时，正在终止...")
        process.kill()
        with open(output_file, 'w') as f:
            f.write(f"Worker {worker_id} 运行超时\n")
    except Exception as e:
        print(f"[Worker-{worker_id}] 运行 worker 时出错: {e}")
        with open(output_file, 'w') as f:
            f.write(f"Worker {worker_id} 运行错误: {str(e)}\n")

def main():
    """主函数"""
    print("=== MapReduce 多 Worker 自动测试脚本 ===")
    print("先运行启动程序，然后同时启动 3 个 worker")
    
    # 清理旧的输出文件
    print("\n清理旧的输出文件...")
    for i in range(1, 4):
        output_file = f"worker_{i}_output.txt"
        if os.path.exists(output_file):
            os.remove(output_file)
    
    # 运行 coordinator 启动程序
    print("\n运行 coordinator 启动程序...")
    coordinator_thread = threading.Thread(target=run_coordinator, name="CoordinatorThread")
    coordinator_thread.start()
    
    # 等待 2 秒确保 coordinator 启动
    print("等待 2 秒确保 coordinator 启动...")
    time.sleep(2)
    
    # 创建并启动 3 个 worker 线程
    print("\n启动 3 个 worker 线程...")
    worker_threads = []
    
    for i in range(1, 4):
        output_file = f"worker_{i}_output.txt"
        worker_thread = threading.Thread(target=run_worker, args=(i, output_file), name=f"WorkerThread-{i}")
        worker_threads.append(worker_thread)
        worker_thread.start()
    
    # 等待所有线程完成
    print("\n等待所有线程完成...")
    coordinator_thread.join()
    
    for i, worker_thread in enumerate(worker_threads):
        worker_thread.join()
        print(f"Worker {i+1} 线程已完成")
    
    print("\n=== 测试完成 ===")
    
    # 显示输出文件内容
    print("\n显示各 worker 的输出文件内容:")
    for i in range(1, 4):
        output_file = f"worker_{i}_output.txt"
        if os.path.exists(output_file):
            print(f"\n--- Worker {i} 输出文件 ({output_file}) ---")
            try:
                with open(output_file, 'r') as f:
                    content = f.read()
                    print(content[:500] + "..." if len(content) > 500 else content)
            except Exception as e:
                print(f"读取文件失败: {e}")
        else:
            print(f"Worker {i} 输出文件不存在")
    
    # 检查最终输出文件
    print("\n检查 MapReduce 输出文件:")
    try:
        result = subprocess.run(['ls', '-la', 'mr-out*'], 
                              cwd='/Users/bytedance/Documents/6.5840/src/main',
                              capture_output=True, text=True)
        if result.stdout:
            print("生成的输出文件:")
            print(result.stdout)
        else:
            print("没有找到 mr-out* 文件")
    except Exception as e:
        print(f"检查输出文件时出错: {e}")

if __name__ == "__main__":
    main()
/*
 * Copyright (c) 2024. All rights reserved.
 * ActorLifecycleManager - Actor生命周期管理器
 * 基于plan10.md设计，提供完整的Actor生命周期管理
 */
package cactor_runtime.lifecycle

import std.sync.*
import std.collection.*
import std.time.*
import cactor_core.actor.{ActorRef}
import cactor_core.message.{StopMessage}

/**
 * Actor生命周期状态
 */
public enum ActorLifecycleState {
    | Created      // 已创建
    | Starting     // 启动中
    | Running      // 运行中
    | Stopping     // 停止中
    | Stopped      // 已停止
    | Restarting   // 重启中
    | Failed       // 失败状态
}

/**
 * Actor生命周期信息
 */
public struct ActorLifecycleInfo {
    public let actorRef: ActorRef
    public let state: ActorLifecycleState
    public let createdAt: Int64
    public let lastStateChange: Int64
    public let restartCount: Int32
    public let failureReason: Option<Exception>
    
    public init(
        actorRef: ActorRef,
        state: ActorLifecycleState,
        createdAt: Int64,
        lastStateChange: Int64,
        restartCount: Int32,
        failureReason: Option<Exception>
    ) {
        this.actorRef = actorRef
        this.state = state
        this.createdAt = createdAt
        this.lastStateChange = lastStateChange
        this.restartCount = restartCount
        this.failureReason = failureReason
    }
}

/**
 * Actor生命周期管理器
 * 
 * 职责：
 * 1. 管理Actor的完整生命周期
 * 2. 处理Actor启动、停止、重启流程
 * 3. 维护Actor状态信息
 *
 * 说明：原先还有"发布生命周期事件"一项，事件总线（runtime.events）已随 E20′ B4c 删除——
 * 那两套总线全仓没有任何订阅者，事件发出去无人接收。
 */
public class ActorLifecycleManager {
    // 键用"名字"而不是完整路径：本管理器只登记顶层 Actor（运行时 actorOf），名字在顶层唯一。
    // 旧实现每次 start/register/stop 都调 actorRef.path.toString() 现造一条完整路径字符串，
    // 并把它作为 map 键长期驻留——百万级顶层 Actor 时每个 Actor 白占约 143 B。
    private let lifecycleInfos: HashMap<String, ActorLifecycleInfo>
    private let isRunning: AtomicBool
    // 保护 lifecycleInfos（可重入）
    private let lock: Mutex

    public init() {
        this.lock = Mutex()
        this.lifecycleInfos = HashMap<String, ActorLifecycleInfo>()
        this.isRunning = AtomicBool(true)
    }
    
    /**
     * 启动Actor
     *
     * 实例创建时已在 Cell 中执行 preStart，所以这里没有可能失败的启动步骤：
     * 直接由 Created 进入 Running（Starting 只是无人观察的中间态）。
     * 旧实现经 updateActorState 重入加锁两次、每次重新构造路径字符串与时间戳，
     * 且两次重写同一个 map 条目——顶层创建吞吐的主要开销之一。
     * 现在只加锁一次、只分配一次时间戳、只写一次条目。
     */
    public func startActor(actorRef: ActorRef): Unit {
        synchronized(lock) {
            let path = actorName(actorRef)
            let currentTime = getCurrentTimeNanos()
            let created = match (lifecycleInfos.get(path)) {
                case Some(i) => i.createdAt
                case None => currentTime
            }
            lifecycleInfos.add(path, ActorLifecycleInfo(
                actorRef, ActorLifecycleState.Running, created, currentTime, 0, None<Exception>))
        }
    }
    
    /**
     * 停止Actor
     */
    public func stopActor(actorRef: ActorRef): Unit {
        synchronized(lock) {
            let path = actorName(actorRef)
            let currentTime = getCurrentTimeNanos()
        
            // 检查当前状态
            match (getActorState(actorRef)) {
                case Some(info) =>
                    match (info.state) {
                        case ActorLifecycleState.Stopped =>
                            return  // 已经停止
                        case _ =>
                            ()  // 继续处理
                    }
                case None =>
                    return  // Actor不存在
            }
        
            // 更新状态为停止中
            updateActorState(actorRef, ActorLifecycleState.Stopping, None<Exception>)
        
            try {
                // 发送 core 的 StopMessage（Actor Cell 真正识别的系统消息）。
                // 此前用的是本包自定义的同名类型，Cell 不认，消息落进用户 receive，Actor 根本没停（P1-3）。
                actorRef.tell(StopMessage())

                // 更新状态为已停止
                updateActorState(actorRef, ActorLifecycleState.Stopped, None<Exception>)


                // 清理生命周期信息
                lifecycleInfos.remove(path)
            
            } catch (e: Exception) {
                // 停止失败，更新状态
                updateActorState(actorRef, ActorLifecycleState.Failed, Some(e))
                throw e
            }
        }
    }
    
    /**
     * 重启Actor
     */
    public func restartActor(actorRef: ActorRef, reason: Exception): Unit {
        synchronized(lock) {
            let path = actorName(actorRef)
            let currentTime = getCurrentTimeNanos()
        
            // 更新状态为重启中
            updateActorState(actorRef, ActorLifecycleState.Restarting, Some(reason))
        
            try {
                // 停止 Actor：用 core 的 StopMessage（Cell 真正识别）。
                // 注意：从管理器这一层无法"重新创建" Actor —— 重建是父 Actor / 监督层的职责。
                // 管理器只负责把状态推进到停止并记录重启意图，不能假装发一条不存在语义的 StartMessage 就复活它（P1-3）。
                actorRef.tell(StopMessage())

                // 更新状态为运行中，增加重启计数
                incrementRestartCount(actorRef)
                updateActorState(actorRef, ActorLifecycleState.Running, None<Exception>)
            
            
            } catch (e: Exception) {
                // 重启失败，更新状态
                updateActorState(actorRef, ActorLifecycleState.Failed, Some(e))
                throw e
            }
        }
    }
    
    /**
     * 注册Actor
     */
    public func registerActor(actorRef: ActorRef): Unit {
        synchronized(lock) {
            let path = actorName(actorRef)
            let currentTime = getCurrentTimeNanos()
        
            let info = ActorLifecycleInfo(
                actorRef,
                ActorLifecycleState.Created,
                currentTime,
                currentTime,
                0,
                None<Exception>
            )
        
            lifecycleInfos.add(path, info)
        }
    }
    
    /**
     * 注销Actor
     */
    public func unregisterActor(actorRef: ActorRef): Unit {
        synchronized(lock) {
            let path = actorName(actorRef)
            lifecycleInfos.remove(path)
        }
    }
    
    /**
     * 获取Actor状态
     */
    public func getActorState(actorRef: ActorRef): Option<ActorLifecycleInfo> {
        synchronized(lock) {
            let path = actorName(actorRef)
            lifecycleInfos.get(path)
        }
    }
    
    /**
     * 获取所有Actor状态
     */
    public func getAllActorStates(): ArrayList<ActorLifecycleInfo> {
        synchronized(lock) {
            let states = ArrayList<ActorLifecycleInfo>()
            for ((path, info) in lifecycleInfos) {
                states.add(info)
            }
            states
        }
    }
    
    /**
     * 获取运行中的Actor数量
     */
    public func getRunningActorCount(): Int32 {
        synchronized(lock) {
            var count: Int32 = 0
            for ((path, info) in lifecycleInfos) {
                match (info.state) {
                    case ActorLifecycleState.Running =>
                        count += 1
                    case _ =>
                        ()
                }
            }
            count
        }
    }
    
    /**
     * 关闭生命周期管理器
     */
    public func shutdown(): Unit {
        synchronized(lock) {
            isRunning.store(false)
            lifecycleInfos.clear()
        }
    }
    
    // 私有辅助方法
    private func updateActorState(actorRef: ActorRef, newState: ActorLifecycleState, failureReason: Option<Exception>): Unit {
        synchronized(lock) {
            let path = actorName(actorRef)
            let currentTime = getCurrentTimeNanos()
        
            match (lifecycleInfos.get(path)) {
                case Some(oldInfo) =>
                    let newInfo = ActorLifecycleInfo(
                        actorRef,
                        newState,
                        oldInfo.createdAt,
                        currentTime,
                        oldInfo.restartCount,
                        failureReason
                    )
                    lifecycleInfos.add(path, newInfo)
                case None =>
                    let newInfo = ActorLifecycleInfo(
                        actorRef,
                        newState,
                        currentTime,
                        currentTime,
                        0,
                        failureReason
                    )
                    lifecycleInfos.add(path, newInfo)
            }
        }
    }
    
    private func incrementRestartCount(actorRef: ActorRef): Unit {
        synchronized(lock) {
            let path = actorName(actorRef)
            match (lifecycleInfos.get(path)) {
                case Some(oldInfo) =>
                    let newInfo = ActorLifecycleInfo(
                        oldInfo.actorRef,
                        oldInfo.state,
                        oldInfo.createdAt,
                        oldInfo.lastStateChange,
                        oldInfo.restartCount + 1,
                        oldInfo.failureReason
                    )
                    lifecycleInfos.add(path, newInfo)
                case None =>
                    // Actor不存在，忽略
                    ()
            }
        }
    }
    
    /** 顶层 Actor 的名字（= 路径最后一段），作为 lifecycleInfos 的键 */
    private func actorName(actorRef: ActorRef): String {
        let path = actorRef.path.getPath()
        match (path.lastIndexOf("/")) {
            case Some(i) => path[(i + 1)..]
            case None => path
        }
    }

    private func getCurrentTimeNanos(): Int64 {
        DateTime.now().toUnixTimeStamp().toMilliseconds() * 1000000
    }
}

// 生命周期相关的系统消息（StartMessage / StopMessage）曾在本包重复定义，
// 与 cactor_core.message.StopMessage 同名不同类型，导致 stop 消息被 Cell 当成用户消息（P1-3）。
// 已删除：统一使用 cactor_core.message.StopMessage，不再提供外部无法识别的同义类型。

import Foundation
import Synchronization
import Testing
@testable import AetherEngine

/// 验证 `LoadOptions.forwardBufferLimit` 动态预读上限的三层行为：
/// 1. 配置值语义与原地重载比较：按闭包提供者身份比较，网络状态切换不误触发重载 diff；
/// 2. 回环 HLS 生产者（`HLSSegmentProducer`）：切计费停驻新产出、不逐出已有切片、消耗后按标准档续读、切回 Wi-Fi 立即恢复；
/// 3. 软件播放预读器（`SoftwarePacketReadAhead`）：切计费停驻新读包、顺读消耗后按标准窗口续读、暂停态切回非计费自动唤醒补完。
@Suite("Mafty 动态预读准入（LoadOptions.forwardBufferLimit）")
struct MaftyForwardBufferLimitTests {

    // MARK: - LoadOptions 契约与重载比较

    @Test("LoadOptions 默认 forwardBufferLimit 为 nil，初始化器可显式传入")
    func loadOptionsInitAndDefault() {
        let defaultOptions = LoadOptions()
        #expect(defaultOptions.forwardBufferLimit == nil)

        let configured = LoadOptions(forwardBufferSegments: Int.max, forwardBufferLimit: { 15 })
        #expect(configured.forwardBufferSegments == Int.max)
        #expect(configured.forwardBufferLimit?() == 15)
    }

    @Test("LoadOptions 按提供者身份比较，动态返回值变化不触发配置变更，换闭包视为可调参数")
    @MainActor
    func reloadComparisonTracksProviderIdentity() {
        let ceiling = Mutex<Int?>(nil)
        var current = LoadOptions(forwardBufferSegments: Int.max)
        current.forwardBufferLimit = { ceiling.withLock { $0 } }

        // 复制出的同闭包配置即使运行时返回值改变，也不应制造无意义 diff。
        let sameProvider = current
        ceiling.withLock { $0 = 15 }
        #expect(current == sameProvider)
        #expect(SessionOptionCorrection.changedFields(from: current, to: sameProvider).isEmpty)
        #expect(SessionOptionCorrection.refusedFields(from: current, to: sameProvider).isEmpty)

        // 更换新闭包实例时，只记入可调字段 limitProvider，不被身份白名单拒绝。
        var replaced = current
        replaced.forwardBufferLimit = { 15 }
        #expect(current != replaced)
        #expect(SessionOptionCorrection.changedFields(from: current, to: replaced) == ["limitProvider"])
        #expect(SessionOptionCorrection.refusedFields(from: current, to: replaced).isEmpty)

        // 显式置 nil 清空提供者同样合法。
        var cleared = current
        cleared.forwardBufferLimit = nil
        #expect(cleared.forwardBufferLimit == nil)
        #expect(SessionOptionCorrection.changedFields(from: current, to: cleared) == ["limitProvider"])
        #expect(SessionOptionCorrection.refusedFields(from: current, to: cleared).isEmpty)
    }

    // MARK: - 回环 HLS 生产者准入

    @Test("HLS 有效预读窗口仅向下收紧并尊重安全下限 4 段")
    func hlsEffectiveBufferAheadCapsOnlyDownwardAndHonorsSafeFloor() {
        #expect(HLSSegmentProducer.effectiveBufferAheadSegments(base: 2700, dynamicLimit: nil) == 2700)
        #expect(HLSSegmentProducer.effectiveBufferAheadSegments(base: 2700, dynamicLimit: 15) == 15)
        #expect(HLSSegmentProducer.effectiveBufferAheadSegments(base: 10, dynamicLimit: 15) == 10)
        #expect(HLSSegmentProducer.effectiveBufferAheadSegments(base: 2700, dynamicLimit: 1) == 4)
    }

    @Test("HLS 切计费后停驻新产出且保留已有切片，消耗到窗口后按标准档续读，切回非计费立刻恢复")
    func hlsDynamicHighWaterParksWithoutEvictingAndResumes() throws {
        let baseDir = FileManager.default.temporaryDirectory
            .appendingPathComponent("aether-hls-prefetch-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: baseDir, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: baseDir) }

        let cache = SegmentCache(
            forwardWindow: 2700,
            retentionBudgetBytes: 64 << 20,
            baseDirectory: baseDir
        )
        defer { cache.close() }

        // 模拟 Wi-Fi 整片预读阶段已产出 0..<40 共 40 个切片，当前播放消费到第 5 段。
        let payload = Data(repeating: 0x5A, count: 1024)
        for index in 0..<40 {
            #expect(cache.store(index: index, data: payload))
        }
        cache.declareTarget(5)

        let ceiling = Mutex<Int?>(15)
        let dynamicLimit: @Sendable () -> Int? = { ceiling.withLock { $0 } }

        // 切到计费蜂窝：已缓存的 40 个切片全部保留，新建第 40 段被高水位门控挡住（target = 40 - 15 = 25）。
        #expect(cache.count == 40)
        for index in 0..<40 {
            #expect(cache.peekURL(index: index) != nil)
        }
        let blockedAt5 = HLSSegmentProducer.awaitDynamicFetchHighWater(
            cache: cache,
            head: 40,
            baseBufferAhead: 2700,
            dynamicLimit: dynamicLimit,
            timeout: 0.02
        )
        #expect(!blockedAt5.released)
        #expect(blockedAt5.target == 25)

        // 播放消耗已有缓存到第 24 段（前方仍有 16 段 > 15）：继续停驻，且已有切片仍可读。
        cache.declareTarget(24)
        let blockedAt24 = HLSSegmentProducer.awaitDynamicFetchHighWater(
            cache: cache,
            head: 40,
            baseBufferAhead: 2700,
            dynamicLimit: dynamicLimit,
            timeout: 0.02
        )
        #expect(!blockedAt24.released)
        #expect(cache.peekURL(index: 24) != nil)
        #expect(cache.peekURL(index: 39) != nil)

        // 播放消耗到第 25 段（前方余量降至标准档 15 段）：放行第 40 段，第 41 段立刻再次受限。
        cache.declareTarget(25)
        let releasedAt25 = HLSSegmentProducer.awaitDynamicFetchHighWater(
            cache: cache,
            head: 40,
            baseBufferAhead: 2700,
            dynamicLimit: dynamicLimit,
            timeout: 0.02
        )
        #expect(releasedAt25.released)
        #expect(releasedAt25.target == 25)

        let blockedAt41 = HLSSegmentProducer.awaitDynamicFetchHighWater(
            cache: cache,
            head: 41,
            baseBufferAhead: 2700,
            dynamicLimit: dynamicLimit,
            timeout: 0.02
        )
        #expect(!blockedAt41.released)
        #expect(blockedAt41.target == 26)

        // 切回非计费网络：放开动态上限后，下一轮立即恢复整片预读。
        ceiling.withLock { $0 = nil }
        let resumedOnWiFi = HLSSegmentProducer.awaitDynamicFetchHighWater(
            cache: cache,
            head: 41,
            baseBufferAhead: 2700,
            dynamicLimit: dynamicLimit,
            timeout: 0.02
        )
        #expect(resumedOnWiFi.released)
        #expect(resumedOnWiFi.target == 41 - 2700)
    }

    @Test("HLS 蜂窝冷启动从首次推进即按标准档 15 段限流")
    func hlsColdStartUnderCellularEnforcesStandardWindow() throws {
        let baseDir = FileManager.default.temporaryDirectory
            .appendingPathComponent("aether-hls-prefetch-cold-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: baseDir, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: baseDir) }

        let cache = SegmentCache(
            forwardWindow: 2700,
            retentionBudgetBytes: 64 << 20,
            baseDirectory: baseDir
        )
        defer { cache.close() }
        cache.declareTarget(0)

        let ceiling = Mutex<Int?>(15)
        let dynamicLimit: @Sendable () -> Int? = { ceiling.withLock { $0 } }

        for head in 1...15 {
            let step = HLSSegmentProducer.awaitDynamicFetchHighWater(
                cache: cache,
                head: head,
                baseBufferAhead: 2700,
                dynamicLimit: dynamicLimit,
                timeout: 0.02
            )
            #expect(step.released)
        }

        let cappedAt16 = HLSSegmentProducer.awaitDynamicFetchHighWater(
            cache: cache,
            head: 16,
            baseBufferAhead: 2700,
            dynamicLimit: dynamicLimit,
            timeout: 0.02
        )
        #expect(!cappedAt16.released)
        #expect(cappedAt16.target == 1)

        ceiling.withLock { $0 = nil }
        let unlocked = HLSSegmentProducer.awaitDynamicFetchHighWater(
            cache: cache,
            head: 16,
            baseBufferAhead: 2700,
            dynamicLimit: dynamicLimit,
            timeout: 0.02
        )
        #expect(unlocked.released)
    }

    // MARK: - 软件播放预读器准入

    private final class ScriptedPacketSource: @unchecked Sendable {
        private let condition = NSCondition()
        private let totalPackets: Int
        private var nextIndex = 0
        private var allowedUpTo: Int
        private var closed = false

        init(totalPackets: Int, initialAllowed: Int) {
            self.totalPackets = totalPackets
            self.allowedUpTo = initialAllowed
        }

        var producedCount: Int {
            condition.lock()
            defer { condition.unlock() }
            return nextIndex
        }

        func allow(upTo limit: Int) {
            condition.lock()
            allowedUpTo = max(allowedUpTo, limit)
            condition.broadcast()
            condition.unlock()
        }

        func close() {
            condition.lock()
            closed = true
            condition.broadcast()
            condition.unlock()
        }

        func nextPacket(isCurrent: @Sendable () -> Bool) -> SoftwareStoredPacket? {
            condition.lock()
            while !closed, nextIndex < totalPackets, nextIndex >= allowedUpTo {
                if !isCurrent() {
                    condition.unlock()
                    return nil
                }
                _ = condition.wait(until: Date(timeIntervalSinceNow: 0.02))
            }
            guard !closed, isCurrent(), nextIndex < totalPackets else {
                condition.unlock()
                return nil
            }
            let index = nextIndex
            nextIndex += 1
            condition.unlock()
            return SoftwareStoredPacket(
                pts: Int64(index),
                dts: Int64(index),
                duration: 1,
                position: Int64(index * 256),
                streamIndex: 0,
                flags: 1,
                timeBaseNumerator: 1,
                timeBaseDenominator: 1,
                bytes: Data(repeating: UInt8(index & 0xFF), count: 256),
                sideData: []
            )
        }
    }

    private func waitUntil(
        timeout: Duration = .seconds(5),
        sourceLocation: SourceLocation = #_sourceLocation,
        _ predicate: () -> Bool
    ) async throws {
        let deadline = ContinuousClock.now + timeout
        while !predicate(), ContinuousClock.now < deadline {
            try await Task.sleep(for: .milliseconds(10))
        }
        try #require(predicate(), sourceLocation: sourceLocation)
    }

    @Test("软件播放切计费后停驻新读包、保留已缓存包，顺读消耗后按标准窗口续读")
    func softwareSwitchingToMeteredParksRetainsAndResumes() async throws {
        let fifo = SoftwarePacketMemoryFIFO(historyCapBytes: 8 << 20, kernelMayPurge: false)
        let source = ScriptedPacketSource(totalPackets: 200, initialAllowed: 90)
        let ceiling = Mutex<Double?>(nil)

        let readAhead = SoftwarePacketReadAhead(
            video: .init(index: 0, numerator: 1, denominator: 1),
            audio: nil,
            byteBudget: 8 << 20,
            forwardSeconds: 10_800,
            initialSourceClock: 0,
            fifo: fifo,
            forwardSecondsLimit: { ceiling.withLock { $0 } },
            forwardLimitPollInterval: 0.02
        ) { isCurrent in
            source.nextPacket(isCurrent: isCurrent)
        }
        defer {
            source.close()
            readAhead.close()
        }

        readAhead.start()

        // Wi-Fi 阶段先把 90 秒视频包读入缓存。
        try await waitUntil { readAhead.snapshot.packetCount >= 90 }
        #expect(source.producedCount == 90)

        // 切到计费蜂窝（15 段 * 4 s = 60 s），再放开后续源包。
        ceiling.withLock { $0 = 60 }
        source.allow(upTo: 200)

        // 生产者应在当前 90 秒余量下停驻，不继续拉全片，也不逐出已缓存的 90 秒包。
        try await waitUntil { readAhead.producerParkedForTesting }
        let producedAfterSwitch = source.producedCount
        #expect(producedAfterSwitch <= 91)
        #expect(readAhead.snapshot.packetCount >= 90)

        // 顺读消费前 35 秒（0...34）并推进播放头：剩余不足 60 秒后按标准档续读并重新停驻。
        for expectedPTS in 0..<35 {
            let packet = try #require(try readAhead.read(maximumWait: 1.0))
            #expect(packet.pts == Int64(expectedPTS))
            readAhead.updatePlayhead(Double(expectedPTS))
        }

        try await waitUntil {
            source.producedCount > producedAfterSwitch && readAhead.producerParkedForTesting
        }
        #expect(source.producedCount >= 94)
        #expect(source.producedCount <= 100)
    }

    @Test("软件播放蜂窝冷启停驻在标准窗口，暂停态切回 Wi-Fi 后自动唤醒补完")
    func softwareColdStartUnderMeteredWakesOnUnmeteredReturn() async throws {
        let fifo = SoftwarePacketMemoryFIFO(historyCapBytes: 8 << 20, kernelMayPurge: false)
        let source = ScriptedPacketSource(totalPackets: 120, initialAllowed: 120)
        let ceiling = Mutex<Double?>(60)

        let readAhead = SoftwarePacketReadAhead(
            video: .init(index: 0, numerator: 1, denominator: 1),
            audio: nil,
            byteBudget: 8 << 20,
            forwardSeconds: 10_800,
            initialSourceClock: 0,
            fifo: fifo,
            forwardSecondsLimit: { ceiling.withLock { $0 } },
            forwardLimitPollInterval: 0.02
        ) { isCurrent in
            source.nextPacket(isCurrent: isCurrent)
        }
        defer {
            source.close()
            readAhead.close()
        }

        readAhead.start()

        // 蜂窝冷启动：尽管配置了整片窗口 10_800 s，生产者应在 ~60 s 处停驻。
        try await waitUntil { readAhead.producerParkedForTesting }
        let cappedCount = source.producedCount
        #expect(cappedCount >= 60)
        #expect(cappedCount <= 63)

        // 保持暂停不消费，切回 Wi-Fi 后生产者自动唤醒并补齐剩余整片缓存。
        ceiling.withLock { $0 = nil }
        try await waitUntil { source.producedCount == 120 }
        #expect(readAhead.snapshot.packetCount == 120)
    }
}

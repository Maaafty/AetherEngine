import Foundation
import Testing
@testable import AetherEngine

@Suite("Mafty: dynamic VOD read-ahead admission", .timeLimit(.minutes(3)))
struct MaftyForwardBufferLimitTests {
    @Test("LoadOptions accepts an optional runtime limit")
    func loadOptionsInitAndDefault() {
        #expect(LoadOptions().forwardBufferLimit == nil)
        let configured = LoadOptions(forwardBufferSegments: Int.max, forwardBufferLimit: { 15 })
        #expect(configured.forwardBufferSegments == Int.max)
        #expect(configured.forwardBufferLimit?() == 15)
    }

    @Test("Changing the network is not a reload, replacing or clearing the provider is tunable")
    @MainActor
    func reloadComparisonTracksProviderIdentity() {
        let ceiling = Mutex<Int?>(nil)
        var current = LoadOptions(forwardBufferSegments: Int.max)
        current.forwardBufferLimit = { ceiling.withLock { $0 } }
        let sameProvider = current
        ceiling.withLock { $0 = 15 }
        #expect(current == sameProvider)
        #expect(SessionOptionCorrection.changedFields(from: current, to: sameProvider).isEmpty)
        #expect(SessionOptionCorrection.refusedFields(from: current, to: sameProvider).isEmpty)

        var replaced = current
        replaced.forwardBufferLimit = { 15 }
        #expect(current != replaced)
        #expect(SessionOptionCorrection.changedFields(from: current, to: replaced) == ["limitProvider"])
        #expect(SessionOptionCorrection.refusedFields(from: current, to: replaced).isEmpty)

        var cleared = current
        cleared.forwardBufferLimit = nil
        #expect(cleared.forwardBufferLimit == nil)
        #expect(SessionOptionCorrection.changedFields(from: current, to: cleared) == ["limitProvider"])
        #expect(SessionOptionCorrection.refusedFields(from: current, to: cleared).isEmpty)
    }

    @Test("The ceiling only tightens the plan-sized window and respects the safe minimum")
    func hlsEffectiveBufferAheadCapsOnlyDownwardAndHonorsSafeFloor() {
        #expect(HLSSegmentProducer.effectiveBufferAheadSegments(base: 2700, dynamicLimit: nil) == 2700)
        #expect(HLSSegmentProducer.effectiveBufferAheadSegments(base: 2700, dynamicLimit: 15) == 15)
        #expect(HLSSegmentProducer.effectiveBufferAheadSegments(base: 10, dynamicLimit: 15) == 10)
        #expect(HLSSegmentProducer.effectiveBufferAheadSegments(base: 2700, dynamicLimit: 1) == 4)
        let fine = HLSVideoEngine.clampedForwardWindow(.max, scale: 4)
        #expect(HLSSegmentProducer.effectiveBufferAheadSegments(base: fine, dynamicLimit: .max) == fine)
        #expect(HLSSegmentProducer.effectiveBufferAheadSegments(base: fine, dynamicLimit: 15) == 15)
    }

    private func withCache(_ body: (SegmentCache) throws -> Void) throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString, isDirectory: true)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }
        let cache = SegmentCache(forwardWindow: 2700, retentionBudgetBytes: 64 << 20, baseDirectory: root)
        defer { cache.close() }
        try body(cache)
    }

    @Test("A tighter HLS window parks new reads without evicting segments, then follows consumption")
    func hlsDynamicHighWaterParksWithoutEvictingAndResumes() throws {
        try withCache { cache in
            let payload = Data(repeating: 0x5A, count: 1024)
            for index in 0..<40 { #expect(cache.store(index: index, data: payload)) }
            let ceiling = Mutex<Int?>(nil)
            func step(_ head: Int) -> (released: Bool, target: Int, skipped: Bool) {
                HLSSegmentProducer.awaitDynamicFetchHighWater(
                    cache: cache, head: head, baseBufferAhead: 2700,
                    dynamicLimit: { ceiling.withLock { $0 } }, timeout: 0)
            }
            cache.declareTarget(5)
            #expect(step(40).released)
            ceiling.withLock { $0 = 15 }
            let blocked = step(40)
            #expect(!blocked.released)
            #expect(blocked.target == 25)
            #expect(cache.count == 40)
            for index in 0..<40 { #expect(cache.peekURL(index: index) != nil) }
            cache.declareTarget(24)
            #expect(!step(40).released)
            #expect(cache.peekURL(index: 24) != nil)
            #expect(cache.peekURL(index: 39) != nil)
            cache.declareTarget(25)
            let released = step(40)
            #expect(released.released)
            #expect(released.target == 25)
            let next = step(41)
            #expect(!next.released)
            #expect(next.target == 26)
            ceiling.withLock { $0 = nil }
            let resumed = step(41)
            #expect(resumed.released)
            #expect(resumed.target == 41 - 2700)
        }
    }

    @Test("Cold HLS starts inside the ceiling, except for a sequential target it cannot advertise")
    func hlsColdStartUnderCellularEnforcesStandardWindow() throws {
        try withCache { cache in
            cache.declareTarget(0)
            let ceiling = Mutex<Int?>(15)
            func step(_ head: Int, highestAdvertised: Int? = nil) -> (released: Bool, target: Int, skipped: Bool) {
                HLSSegmentProducer.awaitDynamicFetchHighWater(
                    cache: cache, head: head, baseBufferAhead: 2700,
                    dynamicLimit: { ceiling.withLock { $0 } }, highestAdvertised: highestAdvertised, timeout: 0)
            }
            for head in 1...15 { #expect(step(head).released) }
            let capped = step(16)
            #expect(!capped.released)
            #expect(capped.target == 1)
            #expect(step(16, highestAdvertised: 0).skipped)
            #expect(!step(16, highestAdvertised: 1).released)
            ceiling.withLock { $0 = nil }
            #expect(step(16).released)
        }
    }

    /// One second per packet. Change the ceiling while the 90th read is in flight so the
    /// producer cannot win a race against the test task and read the entire source first.
    private func makeReader(ceiling: Mutex<Double?>, produced: Mutex<Int>, total: Int,
                            tightenAt: Int? = nil) -> SoftwarePacketReadAhead {
        SoftwarePacketReadAhead(
            video: .init(index: 0, numerator: 1, denominator: 1), audio: nil,
            byteBudget: 8 << 20, forwardSeconds: 10_800, initialSourceClock: 0,
            fifo: SoftwarePacketMemoryFIFO(historyCapBytes: 8 << 20, kernelMayPurge: false),
            forwardSecondsLimit: { ceiling.withLock { $0 } }
        ) { _ in
            let index = produced.withLock { count in
                if count < total { count += 1; return count - 1 }
                return total
            }
            guard index < total else { return nil }
            if index + 1 == tightenAt { ceiling.withLock { $0 = 60 } }
            return SoftwareStoredPacket(
                pts: Int64(index), dts: Int64(index), duration: 1, position: Int64(index * 256),
                streamIndex: 0, flags: 1, timeBaseNumerator: 1, timeBaseDenominator: 1,
                bytes: Data(repeating: UInt8(index), count: 256), sideData: [])
        }
    }

    @Test("A metered switch retains queued packets and resumes reading as the viewer consumes them")
    func softwareSwitchingToMeteredParksRetainsAndResumes() async throws {
        let produced = Mutex(0)
        let reader = makeReader(ceiling: Mutex(nil), produced: produced, total: 200, tightenAt: 90)
        defer { reader.close() }
        reader.start()
        try await waitFor { reader.producerParkedForTesting }
        #expect(produced.withLock { $0 } == 90)
        #expect(reader.snapshot.packetCount == 90)

        let consumed = Mutex<[Int64]>([])
        let done = runOnOwnThread {
            do {
                for index in 0..<35 {
                    guard let packet = try reader.read(maximumWait: 0) else { break }
                    consumed.withLock { $0.append(packet.pts) }
                    reader.updatePlayhead(Double(index))
                }
            } catch { Issue.record(error) }
        }
        try await waitFor { done.isSet }
        try #require(consumed.withLock { $0 } == Array(Int64(0)..<35))
        try await waitFor { produced.withLock { $0 } >= 94 && reader.producerParkedForTesting }
        #expect(produced.withLock { $0 } <= 100)
    }

    @Test("A metered cold start wakes on an unmetered network without consumer activity")
    func softwareColdStartUnderMeteredWakesOnUnmeteredReturn() async throws {
        let ceiling = Mutex<Double?>(60)
        let produced = Mutex(0)
        let reader = makeReader(ceiling: ceiling, produced: produced, total: 120)
        defer { reader.close() }
        reader.start()
        try await waitFor { reader.producerParkedForTesting }
        #expect((60...63).contains(produced.withLock { $0 }))
        ceiling.withLock { $0 = nil }
        try await waitFor { reader.snapshot.sourceEnded }
        #expect(produced.withLock { $0 } == 120)
        #expect(reader.snapshot.packetCount == 120)
    }
}

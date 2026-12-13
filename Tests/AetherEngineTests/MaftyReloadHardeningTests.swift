import AVFoundation
import Combine
import Darwin
import Foundation
import Testing
@testable import AetherEngine

/// 验证保持会话原地重载的两项内核根治：
/// 1. 音轨/配置重载期间用户新下达的关字幕或换字幕操作，收尾时必须优先落实，不再被旧快照盖回；
/// 2. 自定义源（如 BDMV 目录原盘）支持通过 `reloadAtCurrentPosition(applying:)` 原地刷新动态范围与 `videoFormat`，
///    且无论自定义源还是普通 URL 源，新配置探测失败时都不拆旧管线、不进入 `.error`、原子回滚配置。
@Suite("Mafty 内核重载强化：字幕最新意图与动态范围无损切换", .serialized, .timeLimit(.minutes(2)))
@MainActor
struct MaftyReloadHardeningTests {

    /// 可控阻塞门控：用于精准模拟挂起预探测并在外部 `load()` / `stop()` 之后才放行（异步等待进入，不阻塞主线程）。
    private final class ProbeGate: @unchecked Sendable {
        private let condition = NSCondition()
        private var entered = false
        private var released = false
        private var resultSuccess = true
        private var enteredWaiters: [CheckedContinuation<Void, Never>] = []

        func waitUntilEntered() async {
            await withCheckedContinuation { continuation in
                condition.lock()
                if entered {
                    condition.unlock()
                    continuation.resume()
                    return
                }
                enteredWaiters.append(continuation)
                condition.unlock()
            }
        }

        func blockInProbe(timeout: TimeInterval = 10) -> Bool {
            condition.lock()
            entered = true
            let waiters = enteredWaiters
            enteredWaiters.removeAll()
            condition.broadcast()
            let deadline = Date().addingTimeInterval(timeout)
            condition.unlock()

            for waiter in waiters {
                waiter.resume()
            }

            condition.lock()
            defer { condition.unlock() }
            while !released {
                if !condition.wait(until: deadline) { return false }
            }
            return resultSuccess
        }

        func release(succeeds: Bool) {
            condition.lock()
            resultSuccess = succeeds
            released = true
            condition.broadcast()
            condition.unlock()
        }
    }

    /// 支持独立克隆、按需失败与挂起门控的内存读取器。
    private final class ControlledForkableReader: IOReader, @unchecked Sendable {
        private let bytes: Data
        private let lock = NSLock()
        private var position = 0
        private var failReads: Bool
        private let probeGate: ProbeGate?
        private var gateConsumed = false
        private var forkFailsReads = false
        private var forkGate: ProbeGate?

        init(bytes: Data, failReads: Bool = false, probeGate: ProbeGate? = nil) {
            self.bytes = bytes
            self.failReads = failReads
            self.probeGate = probeGate
        }

        func setForkFailsReads(_ fails: Bool) {
            lock.withLock { forkFailsReads = fails }
        }

        func setForkGate(_ gate: ProbeGate?) {
            lock.withLock { forkGate = gate }
        }

        func read(_ buffer: UnsafeMutablePointer<UInt8>?, size: Int32) -> Int32 {
            guard let buffer, size > 0 else { return -1 }
            let gateToWait: ProbeGate? = lock.withLock {
                if let probeGate, !gateConsumed {
                    gateConsumed = true
                    return probeGate
                }
                return nil
            }
            if let gateToWait {
                let ok = gateToWait.blockInProbe()
                if !ok {
                    lock.withLock { failReads = true }
                    return -1
                }
            }
            return lock.withLock {
                if failReads { return -1 }
                guard position < bytes.count else { return 0 }
                let count = min(Int(size), bytes.count - position)
                bytes.copyBytes(
                    to: UnsafeMutableBufferPointer(start: buffer, count: count),
                    from: position..<(position + count)
                )
                position += count
                return Int32(count)
            }
        }

        func seek(offset: Int64, whence: Int32) -> Int64 {
            if whence == 65536 {
                return lock.withLock { failReads ? -1 : Int64(bytes.count) }
            }
            return lock.withLock {
                if failReads { return -1 }
                let target: Int64
                switch whence {
                case SEEK_SET: target = offset
                case SEEK_CUR: target = Int64(position) + offset
                case SEEK_END: target = Int64(bytes.count) + offset
                default: return -1
                }
                guard target >= 0 else { return -1 }
                position = Int(min(target, Int64(bytes.count)))
                return Int64(position)
            }
        }

        func close() {}

        func makeIndependentReader() -> IOReader? {
            let (shouldFail, gate) = lock.withLock { (forkFailsReads, forkGate) }
            return ControlledForkableReader(bytes: bytes, failReads: shouldFail, probeGate: gate)
        }

        var discImageProbeEnabled: Bool { false }
    }

    /// 模拟带真实标题 ID 的远端 BDMV 文件夹自定义源，用于验证预探测复用与探测失败保活。
    private final class ControlledBDMVFolderReader: DiscDirectoryReader, @unchecked Sendable {
        private let files: [String: Data]
        private let order: [String]
        let preferredPlaylist: String?
        private let stateLock = NSLock()
        private let failsOpen: Bool
        private var forkFailsOpen = false
        private var independentForkCount = 0

        init(files: [(String, Data)], preferredPlaylist: String? = nil, failsOpen: Bool = false) {
            self.files = Dictionary(files, uniquingKeysWith: { first, _ in first })
            self.order = files.map(\.0)
            self.preferredPlaylist = preferredPlaylist
            self.failsOpen = failsOpen
        }

        var discFiles: [(path: String, size: Int64)] {
            order.map { ($0, Int64(files[$0]!.count)) }
        }

        var forkCount: Int {
            stateLock.withLock { independentForkCount }
        }

        func setForkFailsOpen(_ fails: Bool) {
            stateLock.withLock { forkFailsOpen = fails }
        }

        func openDiscFile(_ path: String) -> IOReader? {
            if failsOpen { return nil }
            guard let key = order.first(where: { $0.caseInsensitiveCompare(path) == .orderedSame }),
                  let data = files[key] else { return nil }
            return DataIOReader(data: data)
        }

        func read(_ buffer: UnsafeMutablePointer<UInt8>?, size: Int32) -> Int32 { -1 }
        func seek(offset: Int64, whence: Int32) -> Int64 { -1 }
        func close() {}

        func makeIndependentReader() -> IOReader? {
            let shouldFail = stateLock.withLock {
                independentForkCount += 1
                return forkFailsOpen
            }
            return ControlledBDMVFolderReader(
                files: order.map { ($0, files[$0]!) },
                preferredPlaylist: preferredPlaylist,
                failsOpen: shouldFail
            )
        }
    }

    /// 极简本地 HTTP 服务：正常响应首次加载，进入挂起门控后拦截 URL 预探测直至测试显式放行。
    private final class StallableLocalHTTPServer: @unchecked Sendable {
        private let data: Data
        private let listenFD: Int32
        let port: UInt16
        private let lock = NSLock()
        private var stopped = false
        private var stallGate: ProbeGate?
        private var acceptThread: Thread?

        init(data: Data) throws {
            self.data = data
            let fd = Darwin.socket(AF_INET, SOCK_STREAM, 0)
            guard fd >= 0 else { throw POSIXError(.EIO) }
            var one: Int32 = 1
            setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, socklen_t(MemoryLayout<Int32>.size))
            var addr = sockaddr_in()
            addr.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
            addr.sin_family = sa_family_t(AF_INET)
            addr.sin_addr.s_addr = inet_addr("127.0.0.1")
            addr.sin_port = 0
            let bindResult = withUnsafePointer(to: &addr) {
                $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                    Darwin.bind(fd, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
                }
            }
            guard bindResult == 0, Darwin.listen(fd, 16) == 0 else {
                Darwin.close(fd)
                throw POSIXError(.EIO)
            }
            var bound = sockaddr_in()
            var boundLen = socklen_t(MemoryLayout<sockaddr_in>.size)
            _ = withUnsafeMutablePointer(to: &bound) {
                $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                    Darwin.getsockname(fd, $0, &boundLen)
                }
            }
            self.listenFD = fd
            self.port = UInt16(bigEndian: bound.sin_port)

            let thread = Thread { [weak self] in
                self?.acceptLoop()
            }
            self.acceptThread = thread
            thread.start()
        }

        var url: URL { URL(string: "http://127.0.0.1:\(port)/video.mp4")! }

        func setStallGate(_ gate: ProbeGate?) {
            lock.withLock { stallGate = gate }
        }

        func stop() {
            let gate: ProbeGate? = lock.withLock {
                stopped = true
                return stallGate
            }
            gate?.release(succeeds: false)
            Darwin.shutdown(listenFD, SHUT_RDWR)
            Darwin.close(listenFD)
        }

        private func acceptLoop() {
            while true {
                var clientAddr = sockaddr_in()
                var clientLen = socklen_t(MemoryLayout<sockaddr_in>.size)
                let clientFD = withUnsafeMutablePointer(to: &clientAddr) {
                    $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                        Darwin.accept(listenFD, $0, &clientLen)
                    }
                }
                if clientFD < 0 { break }
                var noSigPipe: Int32 = 1
                setsockopt(clientFD, SOL_SOCKET, SO_NOSIGPIPE, &noSigPipe, socklen_t(MemoryLayout<Int32>.size))
                DispatchQueue.global(qos: .userInitiated).async { [weak self] in
                    self?.handle(clientFD: clientFD)
                }
            }
        }

        private func handle(clientFD: Int32) {
            defer { Darwin.close(clientFD) }
            var reqBuffer = [UInt8](repeating: 0, count: 4096)
            let readCount = Darwin.recv(clientFD, &reqBuffer, reqBuffer.count, 0)
            guard readCount > 0 else { return }
            let requestText = String(decoding: reqBuffer[0..<readCount], as: UTF8.self)

            let gate: ProbeGate? = lock.withLock {
                if let current = stallGate {
                    stallGate = nil
                    return current
                }
                return nil
            }
            if let gate {
                let ok = gate.blockInProbe()
                if !ok {
                    let fail = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    _ = fail.utf8.withContiguousStorageIfAvailable { ptr in
                        Darwin.send(clientFD, ptr.baseAddress, ptr.count, 0)
                    }
                    return
                }
            }

            let total = data.count
            var start = 0
            var end = total - 1
            var isPartial = false
            for line in requestText.split(separator: "\r\n") {
                if line.lowercased().hasPrefix("range: bytes=") {
                    let spec = line.dropFirst("range: bytes=".count)
                    let parts = spec.split(separator: "-", omittingEmptySubsequences: false)
                    if let first = parts.first, let s = Int(first) {
                        start = max(0, min(s, total - 1))
                        if parts.count > 1, let e = Int(parts[1]) {
                            end = max(start, min(e, total - 1))
                        }
                        isPartial = true
                    }
                }
            }
            let slice = data[start...end]
            let header: String
            if isPartial {
                header =
                    "HTTP/1.1 206 Partial Content\r\n"
                    + "Content-Type: video/mp4\r\n"
                    + "Accept-Ranges: bytes\r\n"
                    + "Content-Range: bytes \(start)-\(end)/\(total)\r\n"
                    + "Content-Length: \(slice.count)\r\n"
                    + "Connection: close\r\n\r\n"
            } else {
                header =
                    "HTTP/1.1 200 OK\r\n"
                    + "Content-Type: video/mp4\r\n"
                    + "Accept-Ranges: bytes\r\n"
                    + "Content-Length: \(slice.count)\r\n"
                    + "Connection: close\r\n\r\n"
            }
            _ = header.utf8.withContiguousStorageIfAvailable { ptr in
                Darwin.send(clientFD, ptr.baseAddress, ptr.count, 0)
            }
            slice.withUnsafeBytes { raw in
                guard let base = raw.baseAddress else { return }
                var sent = 0
                while sent < raw.count {
                    let n = Darwin.send(clientFD, base.advanced(by: sent), raw.count - sent, 0)
                    if n <= 0 { break }
                    sent += n
                }
            }
        }
    }

    /// 在重载刚发布 `.loading` 后的第一个主线程挂起点注入用户操作，与真实界面点击时序一致。
    private static func duringRebuild(
        of engine: AetherEngine,
        _ action: @escaping @MainActor () -> Void,
        rebuild: () async throws -> Void
    ) async throws {
        var fired: Task<Void, Never>?
        let observer = engine.$state.sink { next in
            MainActor.assumeIsolated {
                guard fired == nil, next == .loading else { return }
                fired = Task { @MainActor in
                    #expect(engine.sessionPreservingReloadInFlight)
                    action()
                }
            }
        }
        defer { observer.cancel() }
        try await rebuild()
        await fired?.value
        #expect(fired != nil)
    }

    // MARK: - 纯决策逻辑

    @Test("reloadWithAudioOverride 主/副字幕恢复决策优先落实重载期间的最新用户意图")
    func pureRebuildSubtitleActionsHonorInFlightIntent() {
        let sidecarURL = URL(fileURLWithPath: "/tmp/old.srt")
        let newSidecarURL = URL(fileURLWithPath: "/tmp/new.srt")

        // 无重载期新意图：沿用快照（内嵌轨保留位图）
        #expect(
            AetherEngine.resolveRebuildPrimarySubtitleAction(
                snapshotSidecarURL: nil,
                snapshotActiveTrackID: 1,
                snapshotExternalTrackExists: false,
                snapshotEmbeddedStreamIndex: 1,
                intentDuringRebuild: nil
            ) == .selectTrack(1, preservesImageCues: true)
        )

        // 重载期间显式关闭：无论快照原来是内嵌还是外挂，都收尾为关闭
        #expect(
            AetherEngine.resolveRebuildPrimarySubtitleAction(
                snapshotSidecarURL: sidecarURL,
                snapshotActiveTrackID: 1000,
                snapshotExternalTrackExists: true,
                snapshotEmbeddedStreamIndex: 1,
                intentDuringRebuild: .cleared
            ) == .clear
        )

        // 重载期间主动换轨：切到新轨且不复用旧轨位图快照
        #expect(
            AetherEngine.resolveRebuildPrimarySubtitleAction(
                snapshotSidecarURL: nil,
                snapshotActiveTrackID: 1,
                snapshotExternalTrackExists: false,
                snapshotEmbeddedStreamIndex: 1,
                intentDuringRebuild: .track(2)
            ) == .selectTrack(2, preservesImageCues: false)
        )

        // 重载期间选择外挂字幕：落实最新外挂文件与请求头
        #expect(
            AetherEngine.resolveRebuildPrimarySubtitleAction(
                snapshotSidecarURL: nil,
                snapshotActiveTrackID: 1,
                snapshotExternalTrackExists: false,
                snapshotEmbeddedStreamIndex: 1,
                intentDuringRebuild: .sidecar(url: newSidecarURL, httpHeaders: ["X-Sub": "1"])
            ) == .selectSidecar(url: newSidecarURL, httpHeaders: ["X-Sub": "1"])
        )

        // 副字幕同样优先落实重载期间的最新意图
        #expect(
            AetherEngine.resolveRebuildSecondarySubtitleAction(
                snapshotExternalID: nil,
                snapshotExternalTrackExists: false,
                snapshotSidecarURL: nil,
                snapshotEmbeddedIndex: 2,
                intentDuringRebuild: .cleared
            ) == .clear
        )
        #expect(
            AetherEngine.resolveRebuildSecondarySubtitleAction(
                snapshotExternalID: nil,
                snapshotExternalTrackExists: false,
                snapshotSidecarURL: nil,
                snapshotEmbeddedIndex: 1,
                intentDuringRebuild: .track(2)
            ) == .selectTrack(2)
        )
    }

    @Test("refreshesDisplayFormat 精确区分动态范围/显示匹配项与普通配置项")
    func refreshesDisplayFormatDetection() {
        let base = LoadOptions()

        var dvChanged = base
        dvChanged.dolbyVisionHandling = .baseLayerOnly
        #expect(SessionOptionCorrection.refreshesDisplayFormat(from: base, to: dvChanged))

        var audioDelayChanged = base
        audioDelayChanged.audioDelaySeconds = 0.25
        #expect(!SessionOptionCorrection.refreshesDisplayFormat(from: base, to: audioDelayChanged))

        var headersChanged = base
        headersChanged.httpHeaders["Authorization"] = "Bearer next"
        #expect(!SessionOptionCorrection.refreshesDisplayFormat(from: base, to: headersChanged))
    }

    // MARK: - 端到端：重载期间的字幕意图（R32）

    @Test("音轨管线重载期间关闭字幕，重载收尾后保持关闭不再恢复旧快照")
    func clearSubtitleDuringAudioRebuildStaysCleared() async throws {
        let url = try MultiSubtitleContainerFixture.write()
        defer { try? FileManager.default.removeItem(at: url) }
        let bytes = try Data(contentsOf: url)
        let reader = ControlledForkableReader(bytes: bytes)

        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.preferredDecodePath = .software
        _ = try await engine.load(source: .custom(reader, formatHint: "matroska"), options: options)

        let englishTrack = Int(MultiSubtitleContainerFixture.englishStreamIndex)
        engine.selectSubtitleTrack(index: englishTrack)
        #expect(engine.activeSubtitleTrackIndex == englishTrack)
        #expect(engine.isSubtitleActive)

        let placeholderURL = try #require(engine.loadedURL)
        var failure: Error?
        try await Self.duringRebuild(of: engine, { engine.clearSubtitle() }) {
            failure = await engine.reloadWithAudioOverride(
                url: placeholderURL,
                audioStreamIndex: nil,
                expectedGeneration: engine.loadGeneration
            )
        }
        #expect(failure == nil)
        #expect(engine.activeSubtitleTrackIndex == nil)
        #expect(!engine.isSubtitleActive)
        #expect(engine.activeEmbeddedSubtitleStreamIndex == -1)
    }

    @Test("音轨管线重载期间先关字幕再重选另一条字幕，重载收尾后落到最新选择")
    func clearThenReselectSubtitleDuringAudioRebuildHonorsLatestChoice() async throws {
        let url = try MultiSubtitleContainerFixture.write()
        defer { try? FileManager.default.removeItem(at: url) }
        let bytes = try Data(contentsOf: url)
        let reader = ControlledForkableReader(bytes: bytes)

        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.preferredDecodePath = .software
        _ = try await engine.load(source: .custom(reader, formatHint: "matroska"), options: options)

        let englishTrack = Int(MultiSubtitleContainerFixture.englishStreamIndex)
        let spanishTrack = Int(MultiSubtitleContainerFixture.spanishStreamIndex)
        engine.selectSubtitleTrack(index: englishTrack)
        #expect(engine.activeSubtitleTrackIndex == englishTrack)

        let placeholderURL = try #require(engine.loadedURL)
        var failure: Error?
        try await Self.duringRebuild(of: engine, {
            engine.clearSubtitle()
            engine.selectSubtitleTrack(index: spanishTrack)
        }) {
            failure = await engine.reloadWithAudioOverride(
                url: placeholderURL,
                audioStreamIndex: nil,
                expectedGeneration: engine.loadGeneration
            )
        }
        #expect(failure == nil)
        #expect(engine.activeSubtitleTrackIndex == spanishTrack)
        #expect(engine.isSubtitleActive)
        #expect(engine.activeEmbeddedSubtitleStreamIndex == Int32(spanishTrack))
    }

    @Test("URL 重载期间首次手动关闭按语言自动选中的字幕，收尾保持关闭不再被旧快照或偏好语言盖回")
    func urlReloadHonorsClearOfAutoSelectedSubtitle() async throws {
        let url = try MultiSubtitleContainerFixture.write()
        defer { try? FileManager.default.removeItem(at: url) }

        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.preferredDecodePath = .software
        options.preferredSubtitleLanguages = ["eng"]
        _ = try await engine.load(url: url, options: options)

        let englishTrack = Int(MultiSubtitleContainerFixture.englishStreamIndex)
        #expect(engine.activeSubtitleTrackIndex == englishTrack)
        #expect(!engine.hostExplicitSubtitleAction)

        try await Self.duringRebuild(of: engine, { engine.clearSubtitle() }) {
            try await engine.reloadAtCurrentPosition()
        }

        #expect(engine.activeSubtitleTrackIndex == nil)
        #expect(!engine.isSubtitleActive)
        #expect(engine.hostExplicitSubtitleAction)
    }

    // MARK: - 端到端：自定义源原地动态范围切换与探测失败零损伤（R33①）

    @Test("自定义源通过 reloadAtCurrentPosition 原地互切杜比视界与 HDR10 基础层并同步刷新 videoFormat")
    func customSourceReloadRefreshesDolbyVisionAndHDR10Format() async throws {
        let data = try SupersededProbeGeometryTests.dolbyVisionProfile5OverHDR10()
        let reader = ControlledForkableReader(bytes: data)

        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.dolbyVisionHandling = .automatic
        options.panelPresentsDolbyVision = true
        _ = try await engine.load(source: .custom(reader, formatHint: "mp4"), options: options)

        #expect(engine.sourceVideoFormat == .dolbyVision)
        #expect(engine.sourceDolbyVisionBaseLayerPresentable)
        let formatBeforeSwitch = engine.videoFormat

        let toBase = try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        #expect(toBase.rebuilt)
        #expect(engine.loadedOptions.dolbyVisionHandling == .baseLayerOnly)
        if formatBeforeSwitch == .dolbyVision {
            // 该夹具基础层携带 HDR10+ T.35 元数据，切到基础层后会落到 .hdr10 或自动升级为 .hdr10Plus。
            #expect(engine.videoFormat == .hdr10 || engine.videoFormat == .hdr10Plus)
        }

        let backToDV = try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .automatic }
        #expect(backToDV.rebuilt)
        #expect(engine.loadedOptions.dolbyVisionHandling == .automatic)
        #expect(engine.videoFormat == formatBeforeSwitch)
    }

    @Test("自定义源切换动态范围时预探测失败：不拆旧管线、不进入错误态、保留原状态并回滚配置")
    func customSourceOptionCorrectionProbeFailurePreservesRunningSession() async throws {
        let data = try SupersededProbeGeometryTests.dolbyVisionProfile5OverHDR10()
        let reader = ControlledForkableReader(bytes: data)

        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.dolbyVisionHandling = .automatic
        options.panelPresentsDolbyVision = true
        _ = try await engine.load(source: .custom(reader, formatHint: "mp4"), options: options)
        engine.pause()
        try await waitFor { engine.state == .paused }

        let beforeGeneration = engine.loadGeneration
        let beforeState = engine.state
        let beforeVideoFormat = engine.videoFormat
        let beforeHandling = engine.loadedOptions.dolbyVisionHandling

        // 模拟新档探测时网络/源不可达，而旧会话仍存活。
        reader.setForkFailsReads(true)
        await #expect(throws: Error.self) {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }

        // 未执行 stopInternal（世代不变）、状态绝不进入 .error、选项原子回滚、画质标签不变。
        #expect(engine.loadGeneration == beforeGeneration)
        #expect(engine.state == beforeState)
        #expect(engine.videoFormat == beforeVideoFormat)
        #expect(engine.loadedOptions.dolbyVisionHandling == beforeHandling)
    }

    @Test("普通 URL 源切换动态范围时预探测失败：同样不拆旧管线、不进入错误态并回滚配置")
    func urlOptionCorrectionProbeFailurePreservesRunningSession() async throws {
        let data = try SupersededProbeGeometryTests.dolbyVisionProfile5OverHDR10()
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("mafty-dv-probe-fail-\(UUID().uuidString).mp4")
        try data.write(to: fileURL)
        defer { try? FileManager.default.removeItem(at: fileURL) }

        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.dolbyVisionHandling = .automatic
        options.panelPresentsDolbyVision = true
        _ = try await engine.load(url: fileURL, options: options)
        engine.pause()
        try await waitFor { engine.state == .paused }

        let beforeGeneration = engine.loadGeneration
        let beforeState = engine.state
        let beforeVideoFormat = engine.videoFormat

        // 移除源文件，模拟切换新档位时重新探测失败。
        try FileManager.default.removeItem(at: fileURL)

        await #expect(throws: Error.self) {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }

        #expect(engine.loadGeneration == beforeGeneration)
        #expect(engine.state == beforeState)
        #expect(engine.videoFormat == beforeVideoFormat)
        #expect(engine.loadedOptions.dolbyVisionHandling == .automatic)
    }

    @Test("带真实标题 ID 的 BDMV 文件夹原地互切 DV ↔ HDR10：复用预开读取器不打开占位 URL，探测失败保活")
    func bdmvDirectoryWithTitleIDReloadsInPlaceAndPreservesOnFailure() async throws {
        let (baseFolder, _) = BluRayFolderTests.tinyStreamFolder()
        let folder = ControlledBDMVFolderReader(
            files: baseFolder.order.map { ($0, baseFolder.files[$0]!) }
        )

        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.preferredDecodePath = .software
        options.dolbyVisionHandling = .automatic
        options.panelPresentsDolbyVision = true
        _ = try await engine.load(source: .custom(folder), options: options)

        let titleID = try #require(engine.activeDiscTitleID)
        #expect(engine.discTitles.count == 2)
        let forksBeforeSwitch = folder.forkCount

        let toBase = try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        #expect(toBase.rebuilt)
        #expect(engine.activeDiscTitleID == titleID)
        #expect(engine.loadedOptions.dolbyVisionHandling == .baseLayerOnly)
        #expect(folder.forkCount == forksBeforeSwitch + 1)

        let backToDV = try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .automatic }
        #expect(backToDV.rebuilt)
        #expect(engine.activeDiscTitleID == titleID)
        #expect(engine.loadedOptions.dolbyVisionHandling == .automatic)
        #expect(folder.forkCount == forksBeforeSwitch + 2)

        // 模拟 BDMV 预探测失败：不拆旧管线、不进入 .error、保留标题与原配置。
        engine.pause()
        try await waitFor { engine.state == .paused }
        let beforeGen = engine.loadGeneration
        let beforeState = engine.state
        folder.setForkFailsOpen(true)

        await #expect(throws: Error.self) {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }

        #expect(engine.loadGeneration == beforeGen)
        #expect(engine.state == beforeState)
        #expect(engine.activeDiscTitleID == titleID)
        #expect(engine.loadedOptions.dolbyVisionHandling == .automatic)
    }

    @Test("挂起自定义源预探测：在完成新集 load 或 stop 后释放，绝不误报成功或覆盖新集配置")
    func supersededCustomSourceProbeThrowsCancellationAndNeverOverwritesNewLoad() async throws {
        let data = try SupersededProbeGeometryTests.dolbyVisionProfile5OverHDR10()
        let reader1 = ControlledForkableReader(bytes: data)
        let reader2 = ControlledForkableReader(bytes: data)

        let engine = try AetherEngine()
        defer { engine.stop() }
        var episode1Options = LoadOptions(autoplay: false)
        episode1Options.dolbyVisionHandling = .automatic
        episode1Options.panelPresentsDolbyVision = true
        episode1Options.httpHeaders = ["X-Episode": "1"]
        _ = try await engine.load(source: .custom(reader1, formatHint: "mp4"), options: episode1Options)

        // 情形 1：预探测挂起，新集完成 load 后才释放旧探测（放行成功数据）→ 必须抛出 CancellationError 且不覆写第 2 集配置。
        let gateForNewLoad = ProbeGate()
        reader1.setForkGate(gateForNewLoad)
        let oldReloadTask = Task {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }
        await gateForNewLoad.waitUntilEntered()

        var episode2Options = LoadOptions(autoplay: false)
        episode2Options.dolbyVisionHandling = .automatic
        episode2Options.panelPresentsDolbyVision = true
        episode2Options.httpHeaders = ["X-Episode": "2"]
        _ = try await engine.load(source: .custom(reader2, formatHint: "mp4"), options: episode2Options)

        gateForNewLoad.release(succeeds: true)
        await #expect(throws: CancellationError.self) {
            _ = try await oldReloadTask.value
        }
        #expect(engine.loadedOptions.httpHeaders["X-Episode"] == "2")
        #expect(engine.loadedOptions.dolbyVisionHandling == .automatic)

        // 情形 2：预探测挂起，调用 stop() 后释放旧探测（模拟探测失败）→ 同样抛出 CancellationError，绝不误报成功。
        let gateForStop = ProbeGate()
        reader2.setForkGate(gateForStop)
        let stopReloadTask = Task {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }
        await gateForStop.waitUntilEntered()

        engine.stop()
        gateForStop.release(succeeds: false)
        await #expect(throws: CancellationError.self) {
            _ = try await stopReloadTask.value
        }
        #expect(engine.state == .idle)
    }

    @Test("挂起 URL 预探测：在新集完成 load 或 stop 后释放，绝不把旧集整包 loadedOptions 盖回新集")
    func supersededURLProbeNeverOverwritesSuccessorOptionsOrReportsSuccess() async throws {
        let data = try SupersededProbeGeometryTests.dolbyVisionProfile5OverHDR10()
        let server = try StallableLocalHTTPServer(data: data)
        defer { server.stop() }
        let episode2URL = FileManager.default.temporaryDirectory
            .appendingPathComponent("mafty-ep2-\(UUID().uuidString).mp4")
        try data.write(to: episode2URL)
        defer { try? FileManager.default.removeItem(at: episode2URL) }

        let engine = try AetherEngine()
        defer { engine.stop() }
        var episode1Options = LoadOptions(autoplay: false)
        episode1Options.dolbyVisionHandling = .automatic
        episode1Options.panelPresentsDolbyVision = true
        episode1Options.httpHeaders = ["X-Episode": "1"]
        _ = try await engine.load(url: server.url, options: episode1Options)

        // 挂起第 1 集的 URL 预探测，在完成第 2 集 load 之后再释放旧探测。
        let gateForNewLoad = ProbeGate()
        server.setStallGate(gateForNewLoad)
        let oldReloadTask = Task {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }
        await gateForNewLoad.waitUntilEntered()

        var episode2Options = LoadOptions(autoplay: false)
        episode2Options.dolbyVisionHandling = .automatic
        episode2Options.panelPresentsDolbyVision = true
        episode2Options.httpHeaders = ["X-Episode": "2"]
        _ = try await engine.load(url: episode2URL, options: episode2Options)

        gateForNewLoad.release(succeeds: false)
        await #expect(throws: CancellationError.self) {
            _ = try await oldReloadTask.value
        }
        #expect(engine.loadedURL == episode2URL)
        #expect(engine.loadedOptions.httpHeaders["X-Episode"] == "2")
        #expect(engine.loadedOptions.dolbyVisionHandling == .automatic)

        // 再次加载 HTTP 源并挂起预探测，调用 stop() 后释放，确认抛出 CancellationError 且保持 .idle。
        _ = try await engine.load(url: server.url, options: episode1Options)
        let gateForStop = ProbeGate()
        server.setStallGate(gateForStop)
        let stopReloadTask = Task {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }
        await gateForStop.waitUntilEntered()

        engine.stop()
        gateForStop.release(succeeds: false)
        await #expect(throws: CancellationError.self) {
            _ = try await stopReloadTask.value
        }
        #expect(engine.state == .idle)
    }

    // MARK: - R32 第二轮补全：后台恢复自定义源字幕、PiP/AirPlay 原生渲染与预探测失败音轨补切

    /// 生成含 1 路 H.264 视频与 3 路独立 AAC 音轨的真实 MP4 数据，用于验证多音轨排队与失败补切。
    private static func makeThreeAudioTrackMP4Data() async throws -> Data {
        let url = FileManager.default.temporaryDirectory
            .appendingPathComponent("mafty-3audio-\(UUID().uuidString).mp4")
        defer { try? FileManager.default.removeItem(at: url) }

        let writer = try AVAssetWriter(outputURL: url, fileType: .mp4)
        let videoInput = AVAssetWriterInput(
            mediaType: .video,
            outputSettings: [
                AVVideoCodecKey: AVVideoCodecType.h264,
                AVVideoWidthKey: 64,
                AVVideoHeightKey: 64,
            ]
        )
        let adaptor = AVAssetWriterInputPixelBufferAdaptor(
            assetWriterInput: videoInput,
            sourcePixelBufferAttributes: [
                kCVPixelBufferPixelFormatTypeKey as String: kCVPixelFormatType_32BGRA,
                kCVPixelBufferWidthKey as String: 64,
                kCVPixelBufferHeightKey as String: 64,
            ]
        )
        writer.add(videoInput)

        let audioSettings: [String: Any] = [
            AVFormatIDKey: kAudioFormatMPEG4AAC,
            AVSampleRateKey: 48_000,
            AVNumberOfChannelsKey: 1,
            AVEncoderBitRateKey: 64_000,
        ]
        var audioInputs: [AVAssetWriterInput] = []
        for lang in ["eng", "jpn", "zho"] {
            let input = AVAssetWriterInput(mediaType: .audio, outputSettings: audioSettings)
            input.extendedLanguageTag = lang
            writer.add(input)
            audioInputs.append(input)
        }

        var pixelBuffer: CVPixelBuffer?
        let status = CVPixelBufferCreate(
            kCFAllocatorDefault, 64, 64, kCVPixelFormatType_32BGRA, nil, &pixelBuffer
        )
        try #require(status == kCVReturnSuccess)
        let frame = try #require(pixelBuffer)

        var asbd = AudioStreamBasicDescription(
            mSampleRate: 48_000,
            mFormatID: kAudioFormatLinearPCM,
            mFormatFlags: kAudioFormatFlagIsFloat | kAudioFormatFlagIsPacked,
            mBytesPerPacket: 4,
            mFramesPerPacket: 1,
            mBytesPerFrame: 4,
            mChannelsPerFrame: 1,
            mBitsPerChannel: 32,
            mReserved: 0
        )
        var formatDesc: CMAudioFormatDescription?
        let fmtStatus = CMAudioFormatDescriptionCreate(
            allocator: kCFAllocatorDefault,
            asbd: &asbd,
            layoutSize: 0,
            layout: nil,
            magicCookieSize: 0,
            magicCookie: nil,
            extensions: nil,
            formatDescriptionOut: &formatDesc
        )
        try #require(fmtStatus == noErr)
        let audioFormat = try #require(formatDesc)

        func makeAudioBuffer(at frameOffset: Int64, frameCount: Int) throws -> CMSampleBuffer {
            let byteCount = frameCount * 4
            var block: CMBlockBuffer?
            try #require(
                CMBlockBufferCreateWithMemoryBlock(
                    allocator: kCFAllocatorDefault,
                    memoryBlock: nil,
                    blockLength: byteCount,
                    blockAllocator: kCFAllocatorDefault,
                    customBlockSource: nil,
                    offsetToData: 0,
                    dataLength: byteCount,
                    flags: kCMBlockBufferAssureMemoryNowFlag,
                    blockBufferOut: &block
                ) == noErr
            )
            let buffer = try #require(block)
            try #require(CMBlockBufferFillDataBytes(with: 0, blockBuffer: buffer, offsetIntoDestination: 0, dataLength: byteCount) == noErr)
            var timing = CMSampleTimingInfo(
                duration: CMTime(value: 1, timescale: 48_000),
                presentationTimeStamp: CMTime(value: frameOffset, timescale: 48_000),
                decodeTimeStamp: .invalid
            )
            var sample: CMSampleBuffer?
            try #require(
                CMSampleBufferCreate(
                    allocator: kCFAllocatorDefault,
                    dataBuffer: buffer,
                    dataReady: true,
                    makeDataReadyCallback: nil,
                    refcon: nil,
                    formatDescription: audioFormat,
                    sampleCount: frameCount,
                    sampleTimingEntryCount: 1,
                    sampleTimingArray: &timing,
                    sampleSizeEntryCount: 0,
                    sampleSizeArray: nil,
                    sampleBufferOut: &sample
                ) == noErr
            )
            return try #require(sample)
        }

        try #require(writer.startWriting())
        writer.startSession(atSourceTime: .zero)
        // 多轨 AVAssetWriter 必须按时间交错喂入视频与各音轨，避免交错缓冲等待其他轨道而卡死。
        for step in 0..<10 {
            while !videoInput.isReadyForMoreMediaData {
                try await Task.sleep(for: .milliseconds(2))
            }
            try #require(adaptor.append(frame, withPresentationTime: CMTime(value: Int64(step), timescale: 10)))
            for input in audioInputs {
                while !input.isReadyForMoreMediaData {
                    try await Task.sleep(for: .milliseconds(2))
                }
                let sample = try makeAudioBuffer(at: Int64(step * 4_800), frameCount: 4_800)
                try #require(input.append(sample))
            }
        }
        videoInput.markAsFinished()
        for input in audioInputs {
            input.markAsFinished()
        }

        await writer.finishWriting()
        if let error = writer.error { throw error }
        try #require(writer.status == .completed)
        return try Data(contentsOf: url)
    }

    @Test("自定义源后台释放后恢复期间关闭或重选字幕：不再被后台前旧快照二次覆盖")
    func customSourceBackgroundRestoreHonorsInFlightSubtitleIntent() async throws {
        let url = try MultiSubtitleContainerFixture.write()
        defer { try? FileManager.default.removeItem(at: url) }
        let bytes = try Data(contentsOf: url)
        let reader = ControlledForkableReader(bytes: bytes)

        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.preferredDecodePath = .software
        _ = try await engine.load(source: .custom(reader, formatHint: "matroska"), options: options)

        let englishTrack = Int(MultiSubtitleContainerFixture.englishStreamIndex)
        let spanishTrack = Int(MultiSubtitleContainerFixture.spanishStreamIndex)
        engine.selectSubtitleTrack(index: englishTrack)
        #expect(engine.activeSubtitleTrackIndex == englishTrack)

        // 1. 后台释放后恢复期间关闭字幕：最终保持关闭，不被后台前英文快照盖回。
        engine.captureBackgroundTeardownSelection()
        engine.stopInternal(resetDisplayCriteria: false, keepNativeHost: true, keepCustomReader: true)
        #expect(engine.needsForegroundVideoRestore)

        try await Self.duringRebuild(of: engine, { engine.clearSubtitle() }) {
            try await engine.reloadAtCurrentPosition()
        }
        #expect(engine.activeSubtitleTrackIndex == nil)
        #expect(!engine.isSubtitleActive)

        // 2. 再次选英文后后台释放，恢复期间改选西班牙语：最终落到西班牙语。
        engine.selectSubtitleTrack(index: englishTrack)
        engine.captureBackgroundTeardownSelection()
        engine.stopInternal(resetDisplayCriteria: false, keepNativeHost: true, keepCustomReader: true)

        try await Self.duringRebuild(of: engine, {
            engine.clearSubtitle()
            engine.selectSubtitleTrack(index: spanishTrack)
        }) {
            try await engine.reloadAtCurrentPosition()
        }
        #expect(engine.activeSubtitleTrackIndex == spanishTrack)
        #expect(engine.isSubtitleActive)

        // 3. 恢复期间不改字幕：正常恢复后台前的西班牙语快照。
        engine.captureBackgroundTeardownSelection()
        engine.stopInternal(resetDisplayCriteria: false, keepNativeHost: true, keepCustomReader: true)

        try await engine.reloadAtCurrentPosition()
        #expect(engine.activeSubtitleTrackIndex == spanishTrack)
        #expect(engine.isSubtitleActive)
    }

    @Test("PiP / AirPlay 原生字幕渲染：重载收尾立刻提交最新轨或关闭状态，不再再次挂起")
    func nativeSubtitleRenderingAppliesAtRebuildEndWithoutRelatching() async throws {
        let dir = FileManager.default.temporaryDirectory
            .appendingPathComponent("mafty-pip-sub-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: dir) }

        let mp4Data = try await Self.makeThreeAudioTrackMP4Data()
        let engSRT = dir.appendingPathComponent("en.srt")
        let spaSRT = dir.appendingPathComponent("es.srt")
        try "1\n00:00:00,100 --> 00:00:01,000\nEnglish line\n".write(to: engSRT, atomically: true, encoding: .utf8)
        try "1\n00:00:00,100 --> 00:00:01,000\nSpanish line\n".write(to: spaSRT, atomically: true, encoding: .utf8)

        let reader = ControlledForkableReader(bytes: mp4Data)
        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.externalSubtitles = [
            ExternalSubtitleTrack(url: engSRT, name: "English", language: "eng"),
            ExternalSubtitleTrack(url: spaSRT, name: "Spanish", language: "spa"),
        ]
        _ = try await engine.load(source: .custom(reader, formatHint: "mp4"), options: options)
        try #require(engine.playbackBackend == .native)
        try #require(engine.nativeSubtitleTrackTable.count >= 2)

        let englishTrack = AetherEngine.externalSubtitleTrackIDBase
        let spanishTrack = AetherEngine.externalSubtitleTrackIDBase + 1
        let expectedEnglishOrdinal = try #require(
            AetherEngine.nativeSubtitleOrdinal(forActiveTrack: englishTrack, in: engine.nativeSubtitleTrackTable)
        )
        let expectedSpanishOrdinal = try #require(
            AetherEngine.nativeSubtitleOrdinal(forActiveTrack: spanishTrack, in: engine.nativeSubtitleTrackTable)
        )
        engine.selectSubtitleTrack(index: englishTrack)
        engine.setNativeSubtitleRendering(true)
        #expect(engine.nativeSubtitleReapplyOrdinal == expectedEnglishOrdinal)

        // 1. 重载期间既挂起新的原生渲染请求又改选西班牙语：收尾后 pending 清零且原生轨立刻切到西班牙语 ordinal。
        let placeholderURL = try #require(engine.loadedURL)
        try await Self.duringRebuild(of: engine, {
            engine.setNativeSubtitleRendering(true)
            engine.selectSubtitleTrack(index: spanishTrack)
        }) {
            let outcome = await engine.reloadWithAudioOverrideOutcome(
                url: placeholderURL,
                audioStreamIndex: nil,
                expectedGeneration: engine.loadGeneration
            )
            if case .succeeded = outcome {} else {
                Issue.record("expected reload to succeed")
            }
        }
        #expect(engine.pendingNativeRenderingRequest == nil)
        #expect(engine.activeSubtitleTrackIndex == spanishTrack)
        #expect(engine.nativeSubtitleReapplyOrdinal == expectedSpanishOrdinal)

        // 2. 原生渲染仍开启时，重载期间关闭字幕：收尾后 pending 清零且原生轨取消。
        try await Self.duringRebuild(of: engine, {
            engine.clearSubtitle()
        }) {
            let outcome = await engine.reloadWithAudioOverrideOutcome(
                url: placeholderURL,
                audioStreamIndex: nil,
                expectedGeneration: engine.loadGeneration
            )
            if case .succeeded = outcome {} else {
                Issue.record("expected reload to succeed")
            }
        }
        #expect(engine.pendingNativeRenderingRequest == nil)
        #expect(engine.activeSubtitleTrackIndex == nil)
        #expect(engine.nativeSubtitleReapplyOrdinal == nil)
    }

    @Test("动态范围预探测失败但旧源存活时：期间依次改选音轨 B → C 会自动补切至 C，绝不丢弃")
    func failedOptionProbeStillAppliesDeferredAudioTrackSelection() async throws {
        let mp4Data = try await Self.makeThreeAudioTrackMP4Data()
        let reader = ControlledForkableReader(bytes: mp4Data)

        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.preferredDecodePath = .software
        options.dolbyVisionHandling = .automatic
        _ = try await engine.load(source: .custom(reader, formatHint: "mp4"), options: options)

        let tracks = engine.audioTracks
        try #require(tracks.count >= 3)
        let trackA = tracks[0].id
        let trackB = tracks[1].id
        let trackC = tracks[2].id
        #expect(engine.activeAudioTrackIndex == trackA)

        // 1. 挂起动态范围预探测，期间依次选音轨 B、C，再令预探测失败：旧源继续存活且自动补切至音轨 C。
        let failGate = ProbeGate()
        reader.setForkGate(failGate)
        let failedReload = Task {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }
        await failGate.waitUntilEntered()
        engine.selectAudioTrack(index: trackB)
        engine.selectAudioTrack(index: trackC)
        failGate.release(succeeds: false)

        await #expect(throws: Error.self) {
            _ = try await failedReload.value
        }
        #expect(engine.loadedOptions.dolbyVisionHandling == .automatic)
        if case .error = engine.state {
            Issue.record("expected active session to stay alive on probe failure")
        }

        await engine.audioSelectionTask?.value
        #expect(engine.activeAudioTrackIndex == trackC)
        #expect(!engine.isAudioTrackSwitching)

        // 2. 预探测成功期间改选音轨 B：直接合并进本次重载，无需二次补切。
        let successGate = ProbeGate()
        reader.setForkGate(successGate)
        let okReload = Task {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }
        await successGate.waitUntilEntered()
        engine.selectAudioTrack(index: trackB)
        successGate.release(succeeds: true)

        let outcome = try await okReload.value
        #expect(outcome.rebuilt)
        await engine.audioSelectionTask?.value
        #expect(engine.loadedOptions.dolbyVisionHandling == .baseLayerOnly)
        #expect(engine.activeAudioTrackIndex == trackB)
    }

    @Test("R32 ① 回归：旧集预探测挂起期间选 C，新集先加载并选 A，释放旧探测后新集始终保持 A")
    func supersededReloadDoesNotReplayOldDeferredAudioOntoNewEpisode() async throws {
        let mp4Data = try await Self.makeThreeAudioTrackMP4Data()
        let oldReader = ControlledForkableReader(bytes: mp4Data)
        let newReader = ControlledForkableReader(bytes: mp4Data)

        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.preferredDecodePath = .software
        _ = try await engine.load(source: .custom(oldReader, formatHint: "mp4"), options: options)

        let tracks = engine.audioTracks
        try #require(tracks.count >= 3)
        let trackA = tracks[0].id
        let trackB = tracks[1].id
        let trackC = tracks[2].id
        #expect(engine.activeAudioTrackIndex == trackA)

        // 1. 挂起旧集预探测并排队音轨 C。
        let oldGate = ProbeGate()
        oldReader.setForkGate(oldGate)
        let oldReload = Task {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }
        await oldGate.waitUntilEntered()
        engine.selectAudioTrack(index: trackC)
        #expect(engine.deferredAudioSelectionDuringReload == trackC)

        // 2. 在旧重载尚未退出时直接加载新集，先切到 B 再切回 A，确认新集切轨不受旧重载拦截。
        _ = try await engine.load(source: .custom(newReader, formatHint: "mp4"), options: options)
        #expect(engine.deferredAudioSelectionDuringReload == nil)
        #expect(engine.activeAudioTrackIndex == trackA)
        engine.selectAudioTrack(index: trackB)
        await engine.audioSelectionTask?.value
        #expect(engine.activeAudioTrackIndex == trackB)
        engine.selectAudioTrack(index: trackA)
        await engine.audioSelectionTask?.value
        #expect(engine.activeAudioTrackIndex == trackA)

        // 3. 释放旧集探测：旧重载以取消退出，绝不把旧集排队的 C 补切到新集上。
        oldGate.release(succeeds: true)
        await #expect(throws: CancellationError.self) {
            _ = try await oldReload.value
        }
        await engine.audioSelectionTask?.value
        #expect(engine.activeAudioTrackIndex == trackA)
        #expect(!engine.isAudioTrackSwitching)
    }

    @Test("R32 ② 回归：拆前预探测期间关闭字幕及关后重选，PiP/AirPlay 原生字幕轨严格与最新意图一致")
    func clearSubtitleDuringPreTeardownProbeDoesNotReplayNativeRendition() async throws {
        let mp4Data = try await Self.makeThreeAudioTrackMP4Data()
        let reader = ControlledForkableReader(bytes: mp4Data)
        let tmp = FileManager.default.temporaryDirectory
            .appendingPathComponent("mafty-preprobe-sub-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: tmp, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: tmp) }
        let engSRT = tmp.appendingPathComponent("eng.srt")
        let spaSRT = tmp.appendingPathComponent("spa.srt")
        try "1\n00:00:00,000 --> 00:00:02,000\nHello\n".write(to: engSRT, atomically: true, encoding: .utf8)
        try "1\n00:00:00,000 --> 00:00:02,000\nHola\n".write(to: spaSRT, atomically: true, encoding: .utf8)

        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.externalSubtitles = [
            ExternalSubtitleTrack(url: engSRT, name: "English", language: "eng"),
            ExternalSubtitleTrack(url: spaSRT, name: "Spanish", language: "spa"),
        ]
        _ = try await engine.load(source: .custom(reader, formatHint: "mp4"), options: options)
        try #require(engine.playbackBackend == .native)
        try #require(engine.nativeSubtitleTrackTable.count >= 2)

        let englishTrack = AetherEngine.externalSubtitleTrackIDBase
        let spanishTrack = AetherEngine.externalSubtitleTrackIDBase + 1
        let expectedEnglishOrdinal = try #require(
            AetherEngine.nativeSubtitleOrdinal(forActiveTrack: englishTrack, in: engine.nativeSubtitleTrackTable)
        )
        let expectedSpanishOrdinal = try #require(
            AetherEngine.nativeSubtitleOrdinal(forActiveTrack: spanishTrack, in: engine.nativeSubtitleTrackTable)
        )
        engine.selectSubtitleTrack(index: englishTrack)
        engine.setNativeSubtitleRendering(true)
        #expect(engine.nativeSubtitleReapplyOrdinal == expectedEnglishOrdinal)

        // 1. 拆前预探测挂起（此时尚未进入 sessionPreservingReloadInFlight）期间关闭字幕：重建完绝不重放旧原生轨。
        let clearGate = ProbeGate()
        reader.setForkGate(clearGate)
        let clearReload = Task {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }
        await clearGate.waitUntilEntered()
        #expect(!engine.sessionPreservingReloadInFlight)
        engine.clearSubtitle()
        #expect(engine.nativeSubtitleReapplyOrdinal == nil)
        clearGate.release(succeeds: true)

        let clearOutcome = try await clearReload.value
        #expect(clearOutcome.rebuilt)
        #expect(engine.activeSubtitleTrackIndex == nil)
        #expect(engine.nativeSubtitleReapplyOrdinal == nil)

        // 2. 拆前预探测期间先开启英语 → 关闭 → 重选西班牙语：重建完精准落到西班牙语原生轨。
        engine.selectSubtitleTrack(index: englishTrack)
        #expect(engine.nativeSubtitleReapplyOrdinal == expectedEnglishOrdinal)
        let reselectGate = ProbeGate()
        reader.setForkGate(reselectGate)
        let reselectReload = Task {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .automatic }
        }
        await reselectGate.waitUntilEntered()
        engine.clearSubtitle()
        engine.selectSubtitleTrack(index: spanishTrack)
        reselectGate.release(succeeds: true)

        let reselectOutcome = try await reselectReload.value
        #expect(reselectOutcome.rebuilt)
        #expect(engine.activeSubtitleTrackIndex == spanishTrack)
        #expect(engine.nativeSubtitleReapplyOrdinal == expectedSpanishOrdinal)
    }

    @Test("R33 ② 回归：动态范围预探测单独被取消且旧会话存活时，必须回滚未生效的拟用档位")
    func standaloneCancellationOfOptionReloadRollsBackProposedOptionsWhileSessionLives() async throws {
        let mp4Data = try await Self.makeThreeAudioTrackMP4Data()
        let reader = ControlledForkableReader(bytes: mp4Data)

        let engine = try AetherEngine()
        defer { engine.stop() }
        var options = LoadOptions(autoplay: false)
        options.preferredDecodePath = .software
        options.dolbyVisionHandling = .automatic
        _ = try await engine.load(source: .custom(reader, formatHint: "mp4"), options: options)
        let tracks = engine.audioTracks
        try #require(tracks.count >= 2)
        let trackB = tracks[1].id

        let cancelGate = ProbeGate()
        reader.setForkGate(cancelGate)
        let reloadTask = Task {
            try await engine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }
        await cancelGate.waitUntilEntered()
        // 单独取消切换任务，不触发新片 load() 也不 stop()，旧会话仍继续存活。
        reloadTask.cancel()
        cancelGate.release(succeeds: true)

        await #expect(throws: CancellationError.self) {
            _ = try await reloadTask.value
        }
        #expect(engine.loadedOptions.dolbyVisionHandling == .automatic)
        if case .error = engine.state {
            Issue.record("expected live session to survive standalone reload cancellation")
        }

        // 随后在旧会话上正常切音轨，确认档位仍是原自动档而非残留的 baseLayerOnly。
        engine.selectAudioTrack(index: trackB)
        await engine.audioSelectionTask?.value
        #expect(engine.activeAudioTrackIndex == trackB)
        #expect(engine.loadedOptions.dolbyVisionHandling == .automatic)
    }

    @Test("R32 换片准备回归：URL 与自定义源在旧探测挂起期间选 C 后明确换片，释放旧探测绝不补切旧片或消耗交接标记")
    func prepareForItemReplacementDropsDeferredAudioAndPreservesHandoverAcrossURLAndCustomSources() async throws {
        // 1. 自定义源路径（3 音轨 MP4）
        let mp4Data = try await Self.makeThreeAudioTrackMP4Data()
        let customReader = ControlledForkableReader(bytes: mp4Data)
        let customEngine = try AetherEngine()
        defer { customEngine.stop() }
        var options = LoadOptions(autoplay: false)
        options.preferredDecodePath = .software
        options.dolbyVisionHandling = .automatic
        _ = try await customEngine.load(source: .custom(customReader, formatHint: "mp4"), options: options)
        let tracks = customEngine.audioTracks
        try #require(tracks.count >= 3)
        let trackA = tracks[0].id
        let trackC = tracks[2].id
        let genBeforeCustom = customEngine.loadGeneration

        let customGate = ProbeGate()
        customReader.setForkGate(customGate)
        let customReload = Task {
            try await customEngine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }
        await customGate.waitUntilEntered()
        customEngine.selectAudioTrack(index: trackC)
        #expect(customEngine.deferredAudioSelectionDuringReload == trackC)

        // 明确换片准备（此时尚未调用新集 load），同时取消旧动态范围重载。
        customEngine.prepareForItemReplacement()
        customReload.cancel()
        #expect(customEngine.deferredAudioSelectionDuringReload == nil)

        customGate.release(succeeds: true)
        await #expect(throws: CancellationError.self) {
            _ = try await customReload.value
        }
        await customEngine.audioSelectionTask?.value
        #expect(customEngine.activeAudioTrackIndex == trackA)
        #expect(customEngine.loadGeneration == genBeforeCustom)
        #expect(!customEngine.isAudioTrackSwitching)
        #expect(customEngine.consumeInPlaceItemHandoverRequest(priorBackendWasNative: true))
        #expect(customEngine.loadedOptions.dolbyVisionHandling == .automatic)

        // 2. HTTP URL 路径
        let server = try StallableLocalHTTPServer(data: mp4Data)
        defer { server.stop() }
        let urlEngine = try AetherEngine()
        defer { urlEngine.stop() }
        _ = try await urlEngine.load(url: server.url, options: options)
        let urlTracks = urlEngine.audioTracks
        try #require(urlTracks.count >= 3)
        let urlTrackA = urlTracks[0].id
        let urlTrackC = urlTracks[2].id
        let genBeforeURL = urlEngine.loadGeneration

        let urlGate = ProbeGate()
        server.setStallGate(urlGate)
        let urlReload = Task {
            try await urlEngine.reloadAtCurrentPosition { $0.dolbyVisionHandling = .baseLayerOnly }
        }
        await urlGate.waitUntilEntered()
        urlEngine.selectAudioTrack(index: urlTrackC)
        #expect(urlEngine.deferredAudioSelectionDuringReload == urlTrackC)

        urlEngine.prepareForItemReplacement()
        urlReload.cancel()
        #expect(urlEngine.deferredAudioSelectionDuringReload == nil)

        urlGate.release(succeeds: true)
        await #expect(throws: CancellationError.self) {
            _ = try await urlReload.value
        }
        await urlEngine.audioSelectionTask?.value
        #expect(urlEngine.activeAudioTrackIndex == urlTrackA)
        #expect(urlEngine.loadGeneration == genBeforeURL)
        #expect(!urlEngine.isAudioTrackSwitching)
        #expect(urlEngine.consumeInPlaceItemHandoverRequest(priorBackendWasNative: true))
        #expect(urlEngine.loadedOptions.dolbyVisionHandling == .automatic)
    }
}

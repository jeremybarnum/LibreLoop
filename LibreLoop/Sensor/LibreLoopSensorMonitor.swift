import Foundation
import CoreBluetooth
import RoundWhiteDiscKit
import os.log
import UserNotifications


/// Developer-facing runtime flags persisted in UserDefaults.
public enum LibreLoopDebugSettings {
    /// Keep the clinical channel CCCD subscribed for the whole session so the
    /// Glucose Streams debug view's clinical/raw charts update live. OFF by
    /// default — it adds per-reconnect clinical churn and is only needed for
    /// stream inspection; normal operation uses realtime + on-reconnect
    /// clinical backfill.
    public static let continuousClinicalKey = "org.loopkit.LibreLoop.continuousClinical"
    public static var continuousClinicalEnabled: Bool {
        get { UserDefaults.standard.bool(forKey: continuousClinicalKey) }
        set { UserDefaults.standard.set(newValue, forKey: continuousClinicalKey) }
    }
}


/// Wraps a live `SensorSession` after pairing has succeeded. Decrypts
/// glucose-channel notifications using the session keys (`kEnc`/`ivEnc`)
/// and surfaces usable readings via a callback.
///
/// Lifetime: monitor is alive only while the underlying BLE session is
/// connected. LibreCRKit has no reconnect-with-saved-keys API, so an
/// app kill or out-of-range disconnect requires a re-pair to resume.
public final class LibreLoopSensorMonitor: @unchecked Sendable {
    public typealias ReadingHandler = @Sendable (LibreLoopGlucoseSample) -> Void
    public typealias DisconnectHandler = @Sendable () -> Void
    public typealias StatusHandler = @Sendable (String) -> Void
    public typealias HistoricalPageHandler = @Sendable (HistoricalReadingPage) -> Void
    public typealias ClinicalRecordHandler = @Sendable (ClinicalReadingRecord) -> Void
    /// Every realtime glucose packet carries a paired 5-min historical
    /// sample (lifeCount + mg/dL) that the sensor commits at the same
    /// time as the current-minute realtime value. Surfacing these
    /// continuously means the historical buffer self-fills at realtime
    /// cadence, so a later reconnect's dedicated history backfill only
    /// needs to cover the actual outage window — not the sensor's
    /// ~15-min commit lag on top.
    public typealias EmbeddedHistoricalHandler = @Sendable (UInt16, UInt16) -> Void
    /// Patch-status frames arrive on their own characteristic ~once per
    /// minute *independent of glucose data*. Field observation shows the
    /// sensor doesn't reliably broadcast on this channel during initial
    /// warmup -- it sends realtime-glucose frames with nil mgdl instead
    /// (see LifeCountHandler). Kept as a fallback if a sensor variant
    /// behaves differently.
    public typealias PatchStatusHandler = @Sendable (PatchStatus) -> Void
    /// Fires on every realtime-glucose frame, including warmup frames
    /// that carry no mgdl. We can't form a glucose sample yet (no value),
    /// but the lifeCount lets us back-derive activatedAt before warmup
    /// completes -- which is the only signal we get during the first
    /// hour of a fresh sensor's life.
    public typealias LifeCountHandler = @Sendable (UInt16) -> Void
    /// Fires once the post-auth CCCD refresh completes and the monitor is
    /// ready to accept commands (backfill, etc) and stream data. Use this
    /// instead of a fixed-delay Task — CCCD refresh duration varies with
    /// BLE conditions.
    public typealias ReadyHandler = @Sendable () -> Void
    public typealias RawReadHandler = @Sendable (LibreLoopStreamReadRecord) -> Void

    private let session: SensorSession
    // Held strongly so the underlying CBCentralManager survives past pairing.
    // SensorScannerNG owns the central manager + a [UUID: SensorSession] strong
    // map; dropping it tears the BLE connection down.
    private let scanner: SensorScannerNG
    private let crypto: DataPlaneCrypto
    private let decoder: DataPlaneDecoder
    private let assembler = DataPlaneNotificationAssembler()
    private let lock = NSLock()

    private var task: Task<Void, Never>?
    /// Per-channel data-plane silence watchdog: re-arms only the specific channel
    /// that goes quiet, instead of blanket-toggling every CCCD on reconnect.
    private var silenceWatchdog: Task<Void, Never>?
    /// Last time a patchStatus frame arrived (notify or read-fallback).
    private var lastPatchStatusAt: Date?
    /// Last time a glucose frame arrived.
    private var lastGlucoseAt: Date?
    private var readingHandler: ReadingHandler?
    private var disconnectHandler: DisconnectHandler?
    private var statusHandler: StatusHandler?
    private var historicalPageHandler: HistoricalPageHandler?
    private var clinicalRecordHandler: ClinicalRecordHandler?
    private var embeddedHistoricalHandler: EmbeddedHistoricalHandler?
    private var patchStatusHandler: PatchStatusHandler?
    private var lifeCountHandler: LifeCountHandler?
    private var readyHandler: ReadyHandler?
    private var rawReadHandler: RawReadHandler?
    /// Monotonic id for captured read records (debug inspector).
    private var readSequence = 0
    /// Per-session outbound write sequence counter, used for AES-CCM nonce
    /// construction on PatchControl writes.
    private var outboundSequence: UInt16 = 0

    init(scanner: SensorScannerNG, session: SensorSession, kEnc: Data, ivEnc: Data) throws {
        self.scanner = scanner
        self.session = session
        let crypto = try DataPlaneCrypto(kEnc: kEnc, ivEnc: ivEnc)
        self.crypto = crypto
        self.decoder = DataPlaneDecoder(crypto: crypto)
        BenchStayRunning.shared.adopt(self)   // BENCH CHECK 7
    }

    /// BENCH CHECK 6: one small read of the sensor, for the Bluetooth event its answer brings.
    func benchRead() async throws {
        _ = try await session.readPatchStatus()
    }

    /// BENCH CHECK 7: the sensor's notifications other than the reading itself. Quiet turns them off, so
    /// the sensor pushes only the reading (two packets a minute) and patch status comes by the 8-s read.
    static let benchQuietable: [CBUUID] = [
        LibreSensorGATT.Char.patchStatus, LibreSensorGATT.Char.clinicalData, LibreSensorGATT.Char.historicData,
        LibreSensorGATT.Char.eventLog, LibreSensorGATT.Char.factoryData,
    ]

    /// BENCH CHECK 9: the reading's own notifications. While they are held off, the silence watchdog
    /// leaves them alone.
    private var benchGlucoseHeld = false

    func benchGlucose(_ on: Bool) async -> Bool {
        lock.lock()
        benchGlucoseHeld = !on
        if on { lastGlucoseAt = Date() }
        lock.unlock()
        do {
            try await session.setNotify(on, for: LibreSensorGATT.Char.glucoseData, timeout: 5)
            return true
        } catch {
            llog("[five] the reading's notifications \(on ? "on" : "off") failed: \(error)")
            return false
        }
    }

    func benchSetQuiet(_ quiet: Bool, keep: [CBUUID] = []) async {
        var failed: [String] = []
        for uuid in Self.benchQuietable where !(quiet && keep.contains(uuid)) {
            do { try await session.setNotify(!quiet, for: uuid, timeout: 5) }
            catch { failed.append("\(uuid.uuidString.prefix(8)): \(error)") }
        }
        let kept = (quiet && !keep.isEmpty) ? " (left on: " + keep.map { String($0.uuidString.prefix(8)) }.joined(separator: ", ") + ")" : ""
        llog("[stay] notifications other than the reading turned \(quiet ? "off" : "back on")" + kept + (failed.isEmpty ? "" : "; failed: \(failed.joined(separator: ", "))"))
    }

    public func setHandlers(onReading: @escaping ReadingHandler,
                            onDisconnect: @escaping DisconnectHandler,
                            onStatus: @escaping StatusHandler = { _ in },
                            onHistoricalPage: @escaping HistoricalPageHandler = { _ in },
                            onClinicalRecord: @escaping ClinicalRecordHandler = { _ in },
                            onEmbeddedHistorical: @escaping EmbeddedHistoricalHandler = { _, _ in },
                            onPatchStatus: @escaping PatchStatusHandler = { _ in },
                            onLifeCount: @escaping LifeCountHandler = { _ in },
                            onReady: @escaping ReadyHandler = {},
                            onRawRead: @escaping RawReadHandler = { _ in }) {
        lock.lock()
        defer { lock.unlock() }
        self.readingHandler = onReading
        self.disconnectHandler = onDisconnect
        self.statusHandler = onStatus
        self.historicalPageHandler = onHistoricalPage
        self.clinicalRecordHandler = onClinicalRecord
        self.embeddedHistoricalHandler = onEmbeddedHistorical
        self.patchStatusHandler = onPatchStatus
        self.lifeCountHandler = onLifeCount
        self.readyHandler = onReady
        self.rawReadHandler = onRawRead
    }

    /// Build + emit a captured read record (debug inspector). Thread-safe.
    private func emitRead(_ channel: String, summary: String, at receivedAt: Date,
                          _ properties: [(String, String)]) {
        lock.lock()
        readSequence += 1
        let seq = readSequence
        let handler = rawReadHandler
        lock.unlock()
        guard let handler else { return }
        handler(LibreLoopStreamReadRecord(id: seq, receivedAt: receivedAt, channel: channel,
                                          summary: summary, properties: properties))
    }

    private func emitStatus(_ text: String) {
        lock.lock()
        let h = statusHandler
        lock.unlock()
        h?(text)
    }

    public func start() {
        lock.lock()
        let alreadyRunning = task != nil
        lock.unlock()
        guard !alreadyRunning else { return }

        let newTask = Task { [weak self] in
            guard let self else { return }
            llog("monitor starting; refreshing post-auth notifications")
            self.emitStatus("Refreshing notifications")
            // Listen before the notifications are switched on. The sensor sends its
            // latest reading the moment the glucose notification is enabled, seconds
            // before the refresh below returns; a listener opened afterwards never
            // sees it. On a link the sensor ends after a minute (real sensor on the
            // watch, 2026-12-12) that reading is the only one the link offers.
            let stream = self.session.notifications()
            let consumer = Task { [weak self] () -> Int in
                var eventCount = 0
                for await event in stream {
                    guard let self else { break }
                    eventCount += 1
                    llog("notify #\(eventCount) char=\(event.characteristic.uuidString) len=\(event.fragment.count)")
                    BenchStayRunning.shared.noteEvent(event.characteristic)   // BENCH CHECK 7
                    self.handle(event)
                    if Task.isCancelled { break }
                }
                return eventCount
            }
            let refreshOK = await withTaskCancellationHandler {
                await self.refreshPostAuthNotifications()
            } onCancel: {
                consumer.cancel()
            }
            // If this monitor was stopped while the (not cancellation-aware)
            // CCCD refresh was still awaiting its acks, it has been superseded
            // by a newer connection. Bail before touching the link: otherwise
            // this stale monitor's close path would cancelConnection the *new*
            // attempt's peripheral (same identifier) and fire the disconnect
            // handler, derailing the live reconnect (field log 2026-07-25
            // 15:53: a refresh started at :37, monitor stopped at :47, refresh
            // failed at :53 and dropped the fresh attempt mid-connect).
            if Task.isCancelled {
                consumer.cancel()
                llog("monitor superseded during CCCD refresh; not touching the link")
                return
            }
            // If CCCD refresh failed because the BLE link died between
            // handshake-complete and our first CCCD write, the session is
            // already dead. session.notifications() on a dead session
            // doesn't terminate in a useful timeframe — without this short-
            // circuit we'd sit silently in the consume loop indefinitely
            // (verified: 55-minute hang in field log after a 14:23 CCCD
            // failure that wasn't propagated). Fire disconnect immediately
            // so the CGMManager re-enters the reconnect loop.
            if !refreshOK {
                llog("CCCD refresh failed; closing the link so the reconnect is a fresh connect + full re-subscribe")
                // We never finished setup (post-auth CCCD arm), so don't sit on the
                // still-open link -- close it. Reusing a half-set-up connection
                // re-arms cached, un-acked CCCD state and relivelocks
                // (connect→adopt→arm-fail, repeat); a fresh connect forces a full
                // re-discover + re-arm -- the "clears only on a fresh characteristic
                // discovery" the livelock note describes, without an app restart.
                // Critically, a half-set-up link can stay connected while the
                // regular-data channels (glucose/patchStatus) never armed, so iOS
                // gets no notification to wake us on: closing avoids that dead state.
                consumer.cancel()
                self.scanner.cancelConnection(self.session.peripheral)
                self.lock.lock()
                let handler = self.disconnectHandler
                self.lock.unlock()
                handler?()
                return
            }
            // Fire ready BEFORE consuming notifications so consumers (e.g.
            // backfill request) can race ahead of the first realtime packet
            // and not miss notifications. Both are on the same session queue
            // so order is preserved.
            self.lock.lock()
            let ready = self.readyHandler
            self.lock.unlock()
            ready?()
            await BenchStayRunning.shared.monitorReady(self)   // BENCH CHECK 7
            llog("monitor ready; notifications consumed since before the CCCD refresh")
            self.emitStatus("Waiting for first reading")
            self.startSilenceWatchdog()
            let eventCount = await withTaskCancellationHandler {
                await consumer.value
            } onCancel: {
                consumer.cancel()
            }
            self.stopSilenceWatchdog()
            llog("monitor notification stream ended after \(eventCount) events; invoking disconnect handler")
            BenchStayRunning.shared.linkEnded()   // BENCH CHECK 7
            self.lock.lock()
            let handler = self.disconnectHandler
            self.lock.unlock()
            handler?()
        }
        lock.lock()
        task = newTask
        lock.unlock()
    }

    /// Per-channel data-plane silence watchdog. Instead of blanket-toggling every
    /// CCCD on each reconnect (churn that briefly interrupts healthy channels), we
    /// arm minimally on connect and recover a *specific* channel only once it has
    /// actually gone quiet:
    ///  - patchStatus quiet ≥60s → a direct `readPatchStatus()` (no CCCD churn;
    ///    the result returns via `notifications()` and is handled like any
    ///    patchStatus frame, keeping `activatedAt`/lifecycle flowing). Still quiet
    ///    ≥150s → a targeted off→on CCCD re-arm of patchStatus.
    ///  - glucose quiet ≥150s (≈2+ missed ~1-min frames) → a targeted off→on
    ///    re-arm of glucoseData (glucose has no read fallback).
    /// Vendor parity: Abbott's app reads patchStatus when the notify stream goes
    /// quiet. Churn is spent only on a channel proven un-armed.
    private func startSilenceWatchdog() {
        lock.lock()
        let now = Date()
        lastPatchStatusAt = now   // grace from the start of consumption
        lastGlucoseAt = now
        silenceWatchdog?.cancel()
        let wd = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(nanoseconds: 20_000_000_000)   // check every 20s
                guard let self, !Task.isCancelled else { return }
                self.lock.lock()
                let psLast = self.lastPatchStatusAt
                let glLast = self.lastGlucoseAt
                let glucoseHeld = self.benchGlucoseHeld   // BENCH CHECK 9
                self.lock.unlock()
                let t = Date()
                let psQuiet = psLast.map { t.timeIntervalSince($0) } ?? .greatestFiniteMagnitude
                let glQuiet = glLast.map { t.timeIntervalSince($0) } ?? .greatestFiniteMagnitude

                if psQuiet >= 60 {
                    if psQuiet >= 150 {
                        llog("patchStatus quiet \(Int(psQuiet))s; targeted CCCD re-arm")
                        try? await self.session.refreshDataPlaneNotifications(
                            characteristics: [LibreSensorGATT.Char.patchStatus],
                            forceReArm: [LibreSensorGATT.Char.patchStatus]
                        )
                    }
                    llog("patchStatus quiet \(Int(psQuiet))s; issuing direct read (vendor-parity fallback)")
                    do {
                        _ = try await self.session.readPatchStatus()
                    } catch {
                        llog("readPatchStatus failed: \(String(describing: error))")
                    }
                    // Bump so we don't re-issue every tick while awaiting the
                    // result; a real patchStatus frame (read or notify) resets it.
                    self.lock.lock()
                    self.lastPatchStatusAt = Date()
                    self.lock.unlock()
                }

                if glQuiet >= 150 && !glucoseHeld {
                    llog("glucose quiet \(Int(glQuiet))s; targeted CCCD re-arm")
                    try? await self.session.refreshDataPlaneNotifications(
                        characteristics: [LibreSensorGATT.Char.glucoseData],
                        forceReArm: [LibreSensorGATT.Char.glucoseData]
                    )
                    self.lock.lock()
                    self.lastGlucoseAt = Date()
                    self.lock.unlock()
                }
            }
        }
        silenceWatchdog = wd
        lock.unlock()
    }

    private func stopSilenceWatchdog() {
        lock.lock()
        let wd = silenceWatchdog
        silenceWatchdog = nil
        lock.unlock()
        wd?.cancel()
    }

    /// After Phase 6 the sensor's data-plane characteristics need a CCCD
    /// off→on cycle before the sensor will start streaming. Without this
    /// the BLE session stays open but no glucose notifications arrive, and
    /// eventually iOS or the sensor drops the link.
    ///
    /// Delegated to RoundWhiteDiscKit's `SensorSession.refreshDataPlaneNotifications()`
    /// (added in the refresh-data-plane-notifications branch); LibreLoop
    /// previously implemented this inline.
    private func refreshPostAuthNotifications() async -> Bool {
        do {
            llog("CCCD refresh starting")
            // Reproduce the 2026-05-06 working-backfill post-handshake state:
            // force off→on on the FULL data-plane response set, INCLUDING
            // historicData + clinicalData. The sensor appears to inspect the CCCD
            // state of all data-plane response channels before accepting a
            // patchControl command — an un-armed one yields ATT 0xFD ("CCCD
            // improperly configured") on the backfill write. The current failing
            // captures never armed historicData/clinicalData (they're not in
            // dataPlaneNotifying); the 05-06 working trace did.
            //
            // This arms DESCRIPTORS only; it does NOT widen how much clinical/
            // historical we forward to Loop — clinical backfill stays windowed
            // (recentClinicalWindow), so the historical-drain mitigation holds.
            // Arming historicData may trigger an automatic post-auth historical
            // burst; that's backfill data we want and it's deduped by
            // backfillForwardedLifeCounts. This is a one-time post-handshake cost
            // (not the per-retry churn that was backed out); it also restores a
            // real CCCD write to patchStatus/glucose that forceReArm:[] had left
            // to a retention short-circuit.
            let backfillReadyChars: [CBUUID] = LibreSensorGATT.Char.dataPlaneNotifying + [
                LibreSensorGATT.Char.historicData,
                LibreSensorGATT.Char.clinicalData,
            ]
            try await session.refreshDataPlaneNotifications(
                characteristics: backfillReadyChars,
                forceReArm: Set(backfillReadyChars)
            )
            llog("CCCD refresh complete (05-06 backfill-ready set: +historicData +clinicalData)")
            // Optionally keep the clinical channel subscribed for the whole
            // session so the Streams debug view's clinical/raw charts update
            // live. OFF by default (it adds per-reconnect clinical churn and is
            // only needed for stream inspection). Best-effort either way.
            if LibreLoopDebugSettings.continuousClinicalEnabled {
                do {
                    try await session.setNotify(true, for: LibreSensorGATT.Char.clinicalData, timeout: 5)
                    llog("clinicalData notifications enabled (continuous)")
                } catch {
                    llog("continuous clinicalData enable failed: \(String(describing: error))")
                }
            }
            return true
        } catch {
            llog("CCCD refresh failed: \(String(describing: error))")
            return false
        }
    }

    /// Request the sensor stream all historical samples with
    /// `lifeCount >= fromLifeCount`. Responses arrive asynchronously on
    /// the historicData channel and are routed via `onHistoricalPage`.
    /// Sensor stops on its own when the range is exhausted; no terminator.
    public func requestHistoricalBackfill(fromLifeCount: UInt16) async throws {
        try await issueBackfill(stream: .historical, fromLifeCount: fromLifeCount)
    }

    /// Diagnostic: also ask the sensor for the clinical stream. Same decode
    /// shape as historical but delivered on `clinicalData`. RoundWhiteDiscKit's
    /// protocol notes don't ground what's in it; we send the request,
    /// subscribe to the CCCD, and route the pages with `source: .clinical`
    /// so the manager can compare them against historical/realtime.
    public func requestClinicalBackfill(fromLifeCount: UInt16) async throws {
        try await issueBackfill(stream: .clinical, fromLifeCount: fromLifeCount)
    }

    private func issueBackfill(stream: BackfillStream, fromLifeCount: UInt16) async throws {
        // Realtime monitoring doesn't need historicData/clinicalData
        // subscribed, so the default refreshDataPlaneNotifications list
        // skips them. Enable the appropriate channel's CCCD here or the
        // writes go through but the pages never reach us.
        let chr: CBUUID
        let label: String
        switch stream {
        case .historical:
            chr = LibreSensorGATT.Char.historicData
            label = "historicData"
        case .clinical:
            chr = LibreSensorGATT.Char.clinicalData
            label = "clinicalData"
        }
        do {
            // Enable the response channel so backfill pages can stream in. NOTE:
            // a forced off→on re-arm of this channel + patchControl was tried to
            // clear the sensor's ATT 0xFD ("CCCD Improperly Configured") rejection
            // of the command write and did NOT help — 0xFD persists with both
            // CCCDs freshly written. So 0xFD is an application-level rejection
            // (likely command sequence/nonce or state), not a literal CCCD issue;
            // re-arming here only churns CCCDs every retry. Plain enable only.
            try await session.setNotify(true, for: chr, timeout: 5)
            llog("\(label) notifications enabled for backfill")
        } catch {
            llog("failed to enable \(label) notifications: \(String(describing: error))")
        }

        let command: PatchControlCommand
        switch stream {
        case .historical:
            command = PatchControlCommand.historicalBackfillGreaterEqual(lifeCount: fromLifeCount)
        case .clinical:
            command = PatchControlCommand.clinicalBackfillGreaterEqual(lifeCount: fromLifeCount)
        }
        lock.lock()
        outboundSequence &+= 1
        let sequence = outboundSequence
        lock.unlock()
        let frame = try crypto.encrypt(
            plaintext: command.plaintext,
            sequence: sequence,
            kind: .patchControlWrite
        )
        llog("\(label) backfill request seq=\(sequence) >= lifeCount \(fromLifeCount)")
        try await session.writeRaw(
            frame.raw,
            to: LibreSensorGATT.Char.patchControl,
            timeout: 5.0
        )
    }

    /// Also drops the handlers: a stopped monitor's stream ends on cancellation,
    /// and it must not report that as a disconnect of whatever replaced it.
    public func stop() {
        lock.lock()
        let t = task
        task = nil
        let wd = silenceWatchdog
        silenceWatchdog = nil
        readingHandler = nil
        disconnectHandler = nil
        statusHandler = nil
        historicalPageHandler = nil
        clinicalRecordHandler = nil
        embeddedHistoricalHandler = nil
        patchStatusHandler = nil
        lifeCountHandler = nil
        readyHandler = nil
        rawReadHandler = nil
        lock.unlock()
        t?.cancel()
        wd?.cancel()
    }

    private func handle(_ event: NotifyEvent) {
        guard let channel = DataPlaneChannel(uuidString: event.characteristic.uuidString) else {
            llog("notify on unmapped char \(event.characteristic.uuidString)")
            return
        }
        guard let fullFrame = assembler.feed(fragment: event.fragment, channel: channel) else {
            llog("\(channel.rawValue) partial fragment buffered, waiting for completion")
            return
        }
        do {
            let frame = try DataFrame.parse(fullFrame)
            let packet = try decoder.decrypt(frame: frame, channel: channel)
            switch packet.payload {
            case .patchStatus(let status):
                // currentLifeCount is the sensor's age in minutes, broadcast
                // every minute on the patchStatus characteristic. Critical
                // during initial warmup, where the realtime glucose stream
                // is silent for ~60 min after activation -- without this
                // path activatedAt stays nil for the entire warmup window.
                llog("patch status currentLC=\(status.currentLifeCount) lifeCount=\(status.lifeCount) state=\(status.patchStateKind)")
                lock.lock()
                let handler = patchStatusHandler
                lastPatchStatusAt = event.receivedAt   // feed the read-fallback watchdog
                lock.unlock()
                handler?(status)
                emitRead("Patch status", summary: "LC \(status.currentLifeCount) \(status.patchStateKind)", at: event.receivedAt, [
                    ("currentLifeCount", "\(status.currentLifeCount)"),
                    ("lifeCount", "\(status.lifeCount)"),
                    ("state", "\(status.patchStateKind)"),
                    ("errorData", "\(status.errorData)"),
                    ("eventData", "\(status.eventData)"),
                    ("index/total", "\(status.index)/\(status.totalEvents)"),
                    ("stackDisconnectReason", "\(status.stackDisconnectReason)"),
                    ("appDisconnectReason", "\(status.appDisconnectReason)"),
                ])
            case .historicalReadingPage(let page):
                llog("historical page startLC=\(page.startLifeCount) endLC=\(page.endLifeCount) samples=\(page.samples.count)")
                lock.lock()
                let handler = historicalPageHandler
                lock.unlock()
                handler?(page)
                var pageProps: [(String, String)] = [
                    ("startLifeCount", "\(page.startLifeCount)"),
                    ("endLifeCount", "\(page.endLifeCount)"),
                    ("sampleCount", "\(page.samples.count)"),
                ]
                for s in page.samples {
                    pageProps.append(("LC \(s.lifeCount)", s.glucoseMgDL.map { "\($0) mg/dL" } ?? "raw \(s.rawValue)"))
                }
                emitRead("Historic page", summary: "\(page.startLifeCount)–\(page.endLifeCount) (\(page.samples.count))", at: event.receivedAt, pageProps)
            case .clinicalReadingRecord(let record):
                let cur = record.currentGlucoseMgDL.map(String.init) ?? "nil"
                let hist = record.historicGlucoseMgDL.map(String.init) ?? "nil"
                llog("clinical record lifeCount=\(record.lifeCount) current=\(cur) mg/dL historicRaw=\(hist) mg/dL")
                lock.lock()
                let handler = clinicalRecordHandler
                lock.unlock()
                handler?(record)
                emitRead("Clinical", summary: "LC \(record.lifeCount) cur \(cur)", at: event.receivedAt, [
                    ("lifeCount", "\(record.lifeCount)"),
                    ("currentGlucose", record.currentGlucoseMgDL.map { "\($0) mg/dL" } ?? "—"),
                    ("currentGlucoseRaw (word5)", "\(record.currentGlucoseRaw)"),
                    ("historicGlucose", record.historicGlucoseMgDL.map { "\($0) mg/dL" } ?? "—"),
                    ("historicGlucoseRaw (word6)", "\(record.historicGlucoseRaw)"),
                    ("historicLifeCountEst", record.historicLifeCountEstimate.map(String.init) ?? "—"),
                    ("rawSensorWord1", "\(record.rawSensorWord1)"),
                    ("rawSensorWord2", "\(record.rawSensorWord2)"),
                    ("rawSensorWord3", "\(record.rawSensorWord3)"),
                    ("reservedWord", "\(record.reservedWord)"),
                ])
            case .realtimeGlucose(let reading):
                // Build a SensorLifecycle from the reading's own age counter so
                // the quality assessment can correctly attribute "not actionable"
                // to warmup when applicable (and report remaining warmup minutes).
                let lifecycle = SensorLifecycle(currentLifeCountMinutes: Int(reading.lifeCount))
                let assessment = reading.currentGlucoseQualityAssessment(lifecycle: lifecycle)
                // The plaintext hex replays the exact frame through
                // RealtimeGlucoseReading(plaintext:) when reviewing a report.
                let byte14 = String(format: "0x%02x", reading.trendAndStatusByte)
                let plaintextHex = packet.plaintext.map { String(format: "%02x", $0) }.joined()
                let mgdlStr = reading.currentGlucoseMgDL.map(String.init) ?? "nil"
                let word = String(format: "0x%04x", reading.currentWord)
                let dqInfo = "word=\(word) dq=\(reading.dqError) cond=\(reading.sensorCondition) act=\(reading.actionability)"
                if assessment.issues.isEmpty {
                    llog("glucose mgdl=\(mgdlStr) lifeCount=\(reading.lifeCount) trend=\(String(describing: reading.trendKind)) byte14=\(byte14) rest=\(reading.rest) \(dqInfo) plaintext=\(plaintextHex)")
                } else {
                    let issueText = assessment.issues.map { String(describing: $0) }.joined(separator: ", ")
                    llog("glucose mgdl=\(mgdlStr) lifeCount=\(reading.lifeCount) byte14=\(byte14) rest=\(reading.rest) \(dqInfo) issues=[\(issueText)] plaintext=\(plaintextHex)")
                }
                // Surface lifeCount unconditionally -- warmup readings have
                // valid lifeCount but nil mgdl, and that's still enough to
                // pin activatedAt.
                lock.lock()
                let lcHandler = lifeCountHandler
                lastGlucoseAt = event.receivedAt   // feed the silence watchdog
                lock.unlock()
                lcHandler?(reading.lifeCount)
                BenchStayRunning.shared.noteReading(lifeCount: reading.lifeCount, at: event.receivedAt)   // BENCH CHECK 9
                if let sample = Self.makeSample(from: reading, assessment: assessment, receivedAt: event.receivedAt) {
                    lock.lock()
                    let handler = readingHandler
                    lock.unlock()
                    handler?(sample)
                }
                // Surface the realtime packet's paired 5-min historical
                // sample. Sensor commits this at the same time as the
                // current-minute realtime value; harvesting it here is
                // what keeps the historical buffer aligned to "now" and
                // makes reconnect-time gap-fill mostly unnecessary.
                if reading.isHistoricalGlucoseValid,
                   let histMgDL = reading.historicalGlucoseMgDL,
                   reading.historicalLifeCount > 0 {
                    lock.lock()
                    let embedded = embeddedHistoricalHandler
                    lock.unlock()
                    embedded?(reading.historicalLifeCount, histMgDL)
                }
                let histLag = Int(reading.lifeCount) - Int(reading.historicalLifeCount)
                emitRead("Realtime", summary: "\(reading.currentGlucoseMgDL.map(String.init) ?? "—") mg/dL  LC \(reading.lifeCount)", at: event.receivedAt, [
                    ("currentGlucose", reading.currentGlucoseMgDL.map { "\($0) mg/dL" } ?? "—"),
                    ("currentValid", "\(reading.isCurrentGlucoseValid)"),
                    ("uncappedCurrent", "\(reading.uncappedCurrentMgDL)"),
                    ("lifeCount", "\(reading.lifeCount)"),
                    ("trend", "\(reading.trendKind) (raw \(reading.trendRaw))"),
                    ("rateOfChange", reading.rateOfChangeMgDLPerMinute.map { String(format: "%+.2f mg/dL/min", $0) } ?? "—"),
                    ("projectedGlucose", "\(reading.projectedGlucose)"),
                    ("temperature", "\(reading.temperature) (status \(reading.temperatureStatus))"),
                    ("dqError", "\(reading.dqError)"),
                    ("sensorCondition", "\(reading.sensorCondition)"),
                    ("actionability", "\(reading.actionability)"),
                    ("esaDuration", "\(reading.esaDuration)"),
                    ("historicalLifeCount", "\(reading.historicalLifeCount)"),
                    ("historical lag (min)", "\(histLag)"),
                    ("historicalGlucose", reading.historicalGlucoseMgDL.map { "\($0) mg/dL" } ?? "—"),
                    ("historicalValid", "\(reading.isHistoricalGlucoseValid)"),
                    ("uncappedHistoric", "\(reading.uncappedHistoricMgDL)"),
                    ("historicRangeStatus", "\(reading.historicResultRangeStatus)"),
                    ("trendAndStatusByte", byte14),
                    ("rest", "\(reading.rest)"),
                    ("wordsLE", reading.wordsLE.map { String(format: "%04x", $0) }.joined(separator: " ")),
                    ("plaintext", plaintextHex),
                ])
            default:
                llog("\(channel.rawValue) packet kind=\(packet.kind.rawValue) (no sample)")
                emitRead(channel.rawValue, summary: "kind \(packet.kind.rawValue) (no sample)", at: event.receivedAt, [
                    ("kind", "\(packet.kind.rawValue)"),
                    ("plaintext", packet.plaintext.map { String(format: "%02x", $0) }.joined()),
                ])
            }
        } catch {
            llog("\(channel.rawValue) decode failed: \(String(describing: error))")
        }
    }

    /// Make a sample whenever we get a numeric mg/dL value, regardless of
    /// the sensor's actionability/quality flags. The flags are propagated to
    /// the manager via `isActionable` (which decides whether to forward the
    /// sample to Loop) and `qualityIssue` (UI text). Lower layers still see
    /// the reading so the link is proven alive even during not-actionable
    /// windows.
    private static func makeSample(
        from reading: RealtimeGlucoseReading,
        assessment: Libre3GlucoseQualityAssessment,
        receivedAt: Date
    ) -> LibreLoopGlucoseSample? {
        guard let mgdl = reading.currentGlucoseMgDL else { return nil }
        // mgdl from currentGlucoseMgDL is the *display* value: capped at
        // 39 / 501 when the sensor pegs out. We surface that censoring
        // via `condition` so downstream consumers (chart, NS upload) can
        // mark these distinctly from in-range readings.
        let condition: LibreLoopGlucoseSample.Condition?
        switch reading.currentGlucoseStatus {
        case .belowDisplayRange: condition = .belowRange
        case .aboveDisplayRange: condition = .aboveRange
        case .valid, .unavailable: condition = nil
        }
        // LibreCRKit 88508ae classified issues as advisory vs. usability-
        // blocking. `.notActionable` is advisory (Abbott's own app still
        // displays the value, the bit only drives an icon overlay); DQ
        // errors, sensor condition faults, expiry, warmup, and value-
        // unavailable are usability-blocking. We forward sample state
        // accordingly:
        //   isActionable = no issues at all (clean reading)
        //   hasBlockingIssue = sensor-reported fault, skip forwarding
        //   else (advisories only) = forward as isDisplayOnly
        let isActionable = assessment.issues.isEmpty
        let hasBlockingIssue = !assessment.blockingIssues.isEmpty
        return LibreLoopGlucoseSample(
            date: receivedAt,
            valueMgDL: Double(mgdl),
            trend: mapTrend(reading.trendKind),
            rateOfChangeMgDLPerMinute: reading.rateOfChangeMgDLPerMinute.map(Double.init),
            lifeCount: reading.lifeCount,
            sensorTemperatureRaw: reading.temperature,
            isActionable: isActionable,
            hasBlockingIssue: hasBlockingIssue,
            condition: condition,
            qualityIssue: describeIssues(assessment.issues)
        )
    }

    /// Pick the most user-relevant issue and render it as a short UI string.
    /// Warmup and expiration are the most actionable signals to a user; we
    /// surface those preferentially and fall back to a one-line summary of
    /// the rest.
    private static func describeIssues(_ issues: [Libre3GlucoseQualityIssue]) -> String? {
        guard !issues.isEmpty else { return nil }
        for issue in issues {
            switch issue {
            case .sensorWarmup(let remaining):
                return "Warming up — \(remaining) min remaining"
            case .sensorExpired:
                return "Sensor expired"
            default:
                continue
            }
        }
        // No warmup/expired; describe the first remaining issue compactly.
        // Use Loop terminology ("Display only") for the actionability flag
        // since it maps directly to NewGlucoseSample.isDisplayOnly on the
        // forwarded sample.
        switch issues[0] {
        case .currentGlucoseUnavailable:
            return "Glucose unavailable"
        case .currentDataQuality(let dq):
            return "Data quality: \(dq)"
        case .sensorCondition(let cond):
            return "Sensor condition: \(cond)"
        case .notActionable:
            return "Display only"
        default:
            return "Display only"
        }
    }

    private static func mapTrend(_ libre: Libre3Trend) -> LibreLoopGlucoseSample.Trend {
        switch libre {
        case .notDetermined: return .notDetermined
        case .fallingQuickly: return .fallingQuickly
        case .falling: return .falling
        case .stable: return .stable
        case .rising: return .rising
        case .risingQuickly: return .risingQuickly
        case .raw: return .notDetermined
        }
    }
}

extension LibreLoopSensorMonitor {
    /// Internal builder used by `LibreLoopPairingService`.
    static func make(scanner: SensorScannerNG, session: SensorSession, kEnc: Data, ivEnc: Data) throws -> LibreLoopSensorMonitor {
        try LibreLoopSensorMonitor(scanner: scanner, session: session, kEnc: kEnc, ivEnc: ivEnc)
    }
}


/// BENCH CHECK 7 adds: while switched on, every sensor notification other than the reading is turned off
/// (patch status still comes, by the read), the reading's packets are counted, and when the link is lost
/// the watch shows a notification asking for a sysdiagnose, so the Bluetooth log still holds the moment.
///
/// BENCH CHECK 6 (sensor loan trial, not for a pull request): can the watch app stay running behind the
/// clock? While switched on, the sensor is read every 8 s. Each answer is a Bluetooth event, and the watch's
/// Bluetooth service keeps the app running about 10 s after each one, so the app should not be suspended
/// between the sensor's own packets a minute apart. One process hold stands behind the reads; when the
/// watch ends it, another is taken only after a read has been answered on time, never while the app is
/// running on borrowed seconds. Switched by the watch app with the notification
/// "LibreLoopBenchStayRunning", userInfo ["on": Bool].
final class BenchStayRunning: @unchecked Sendable {
    static let shared = BenchStayRunning()
    static let gap: TimeInterval = 8
    /// BENCH CHECK 8: the manager swap. With the reading every minute (check 9 off) it comes after 15
    /// readings; with the 5-minute reading (check 9 on) after the fourth one, once per launch.
    /// 100 readings (two packets each): half of the watch's limit of about 200 counted packets per manager.
    /// Counted across stints behind the clock, because the watch's own count does not restart when Loop
    /// comes to the front; it restarts with a new manager (loan 233).
    static let swapAfterPackets = 200
    /// The first swap of a launch comes early (15 readings), so that a sysdiagnose taken about 10 minutes
    /// later holds the watch's count lines from both sides of it.
    static let firstSwapAfterPackets = 30
    private var packetsSinceSwap = 0
    private var swaps = 0
    static let swapAfterTakes = 4
    static let swapEnabled = true
    private var swapDone = false

    /// BENCH CHECK 9 (sensor loan trial, not for a pull request): behind the clock, take one reading
    /// every 5 minutes instead of one a minute. The watch's Bluetooth service counts each pushed
    /// reading against a limit of about 200 per launch of the app; answers to reads are not counted.
    /// So the reading's notifications stay off, and are switched on only when a reading is due and
    /// off again as soon as one has arrived. The 8-s reads keep the app running in between, as before.
    static let fiveMinute = true

    /// BENCH CHECK 10 (sensor loan trial, not for a pull request): the real sensor ended every link about
    /// 31 s after its connect when the reading's notifications were off and nothing else was on (loan 232).
    /// Does it hold the link if something else stays on, or if the reading's notifications go off later?
    /// The options are tried in order within one loan: when the sensor ends a link with the reading's
    /// notifications off, the next link tries the next option. The last one is the reading every minute,
    /// so the loan keeps looping whatever the answer.
    private struct BenchOption {
        let name: String
        let keep: [CBUUID]
        /// The reading's notifications stay on until this long after the link started.
        let offAfterLinkStart: TimeInterval
        let everyMinute: Bool
    }
    private static let options: [BenchOption] = [
        BenchOption(name: "event log left on", keep: [LibreSensorGATT.Char.eventLog], offAfterLinkStart: 0, everyMinute: false),
        BenchOption(name: "patch status left on", keep: [LibreSensorGATT.Char.patchStatus], offAfterLinkStart: 0, everyMinute: false),
        BenchOption(name: "event log, patch status and factory data left on",
                    keep: [LibreSensorGATT.Char.eventLog, LibreSensorGATT.Char.patchStatus, LibreSensorGATT.Char.factoryData],
                    offAfterLinkStart: 0, everyMinute: false),
        BenchOption(name: "nothing else left on, the reading's notifications kept on until 45 s into the link",
                    keep: [], offAfterLinkStart: 45, everyMinute: false),
        BenchOption(name: "the reading every minute (no option held)", keep: [], offAfterLinkStart: 0, everyMinute: true),
    ]
    private var optionIndex = 0
    private var optionLosses = 0
    private var optionHeldLogged = false
    private var glucoseOffAt: Date?
    private var linkStartedAt: Date?
    private var swapInFlight = false
    static let takeEvery: TimeInterval = 300
    /// How long after the sensor's minute turns a reading is asked for.
    static let afterTick: TimeInterval = 15
    private enum FivePhase { case starting, listening, closing, off }
    private var fivePhase = FivePhase.listening
    private var fiveNext: Date?
    private var fiveListeningSince: Date?
    private var fiveStartReadingAt: Date?
    /// When the sensor's minute was last seen to turn (or, until that is seen, the first reading).
    private var fiveAnchor: Date?
    private var fiveTakes = 0

    /// BENCH CHECK 11 (sensor loan trial, not for a pull request): no keep-running reads and no switching
    /// of notifications. Behind the clock the app is suspended between the sensor's packets, the watch
    /// retimes the link, the sensor ends it at its minute and the standing connect brings it back: a link
    /// about every 2 minutes, a reading at each sign-in. Every packet pushed behind the clock is counted
    /// here, as the watch counts it, and the manager is swapped at a hang-up, when the link is down
    /// anyway, once the count passes the threshold. The first swap of a launch comes early so that one
    /// sysdiagnose can hold the watch's count lines from both sides of it.
    static let cycling = true
    static let cycleFirstSwapAfter = 40
    static let cycleSwapAfter = 100
    private var linkPackets = 0
    private var cycleSwapStartedAt: Date?

    /// BENCH CHECK 12 (sensor loan trial, not for a pull request): readings reach Loop about every 5 minutes.
    /// The cycling link brings a reading every 2–4 minutes, so the driver's 4.5-minute limit let through
    /// one every 5 to 6¼ minutes (loan 239). At a sign-in from `cycleHoldFrom` after the last reading
    /// for Loop, the link is held with the 8-s reads (the sensor then sends a reading every minute) until
    /// the next reading reaches Loop; then the reads stop and the link is left to cycle again. Nothing
    /// switches notifications off, so the sensor's 30-second check is never met with the reading off.
    static let cycleHold = true
    static let cycleHoldFrom: TimeInterval = 150
    /// A hold longer than this is given up (by the next read after it): something other than the
    /// driver's limit is keeping readings from Loop.
    static let cycleHoldMax: TimeInterval = 210
    private var lastForwardedAt: Date?
    private var cycleHoldingSince: Date?

    private let lock = NSLock()
    private weak var monitor: LibreLoopSensorMonitor?
    private var on = false
    private var loop: Task<Void, Never>?
    private var letGoOfHold: (() -> Void)?
    private var holds = 0
    private var reads = 0
    private var readingPackets = 0
    private var otherEvents = 0
    private var onSince: Date?

    private init() {
        NotificationCenter.default.addObserver(forName: Notification.Name("LibreLoopBenchStayRunning"), object: nil, queue: nil) { [weak self] note in
            self?.set((note.userInfo?["on"] as? Bool) ?? false)
        }
        // This object is made with the first sensor link. If the watch app switched on before that,
        // the notification reached nobody (loan 231): take the switch's kept state.
        if UserDefaults.standard.bool(forKey: "LibreLoopBenchStayRunningOn") {
            llog("[stay] switched on before the first sensor link; taking it up now")
            set(true)
        }
    }

    func adopt(_ monitor: LibreLoopSensorMonitor) {
        lock.lock()
        self.monitor = monitor
        // BENCH CHECK 9: a new link. Its sign-in sets every notification; wait for that to finish.
        if on { fivePhase = .starting; fiveStartReadingAt = nil }
        linkStartedAt = Date(); glucoseOffAt = nil   // BENCH CHECK 10
        linkPackets = 0   // BENCH CHECK 11
        lock.unlock()
    }

    private func set(_ nowOn: Bool) {
        lock.lock()
        let was = on
        on = nowOn
        let oldLoop = loop
        let letGo = letGoOfHold
        if !nowOn { loop = nil; letGoOfHold = nil }
        lock.unlock()
        guard was != nowOn else { return }
        if Self.cycling {
            // BENCH CHECK 11: nothing is started and nothing is switched; only the counting goes on and off.
            lock.lock()
            if nowOn { readingPackets = 0; otherEvents = 0; onSince = Date() }
            let wasHolding = cycleHoldingSince != nil
            cycleHoldingSince = nil
            lock.unlock()
            if !nowOn { oldLoop?.cancel(); letGo?() }   // BENCH CHECK 12: in front, no hold is needed
            llog(nowOn ? "[cycle] on: behind the clock with no keep-running reads; the link is left to cycle"
                       : "[cycle] off: in front" + (wasHolding ? "; the hold for the next reading ends" : ""))
            return
        }
        lock.lock()
        let monitorNow = monitor
        if nowOn {
            readingPackets = 0; otherEvents = 0; onSince = Date()
            fivePhase = .listening; fiveListeningSince = Date(); fiveNext = nil; fiveAnchor = nil; fiveTakes = 0
            fiveStartReadingAt = nil
        }
        glucoseOffAt = nil
        let keep = Self.options[optionIndex].keep
        lock.unlock()
        Task {
            // BENCH CHECK 9: back in front, the reading every minute again.
            if !nowOn && Self.fiveMinute { _ = await monitorNow?.benchGlucose(true) }
            await monitorNow?.benchSetQuiet(nowOn, keep: keep)
        }
        if nowOn {
            llog("[stay] on: a read every \(Int(Self.gap)) s")
            takeHoldIfNone(why: "switched on")
            let task = Task<Void, Never> { [weak self] in
                guard let self else { return }
                await self.run()
            }
            lock.lock(); loop = task; lock.unlock()
        } else {
            oldLoop?.cancel()
            letGo?()
            llog("[stay] off")
        }
    }

    /// A new link while switched on: quiet it as well.
    func monitorReady(_ monitor: LibreLoopSensorMonitor) async {
        guard !Self.cycling else { cycleSignInDone(); return }   // BENCH CHECK 11, 12
        lock.lock(); let isOn = on; let index = optionIndex; lock.unlock()
        let option = Self.options[index]
        if isOn { await monitor.benchSetQuiet(true, keep: option.keep) }
        guard isOn, Self.fiveMinute else { return }
        llog("[ten] this link tries option \(index + 1) of \(Self.options.count): \(option.name)")
        guard !option.everyMinute else { return }
        // BENCH CHECK 9: the sign-in is done. If it brought a reading, that is this link's first one.
        lock.lock()
        guard fivePhase == .starting else { lock.unlock(); return }
        if let got = fiveStartReadingAt {
            if fiveAnchor == nil { fiveAnchor = got }
            fivePhase = .closing
            fiveTakes += 1
            let n = fiveTakes
            lock.unlock()
            llog("[five] reading \(n) came with the sign-in; switching the reading's notifications off")
            closeTake(monitor: monitor)
        } else {
            fivePhase = .listening
            fiveListeningSince = Date()
            lock.unlock()
            llog("[five] sign-in brought no reading; waiting for one")
        }
    }

    /// BENCH CHECK 9: a complete reading has arrived.
    func noteReading(lifeCount: UInt16, at: Date) {
        guard Self.fiveMinute, !Self.cycling else { return }
        lock.lock()
        guard on, !Self.options[optionIndex].everyMinute else { lock.unlock(); return }
        let monitorNow = monitor
        switch fivePhase {
        case .starting:
            fiveStartReadingAt = at
            lock.unlock()
        case .listening:
            if fiveAnchor == nil { fiveAnchor = at }
            fivePhase = .closing
            fiveTakes += 1
            let n = fiveTakes
            let waited = fiveListeningSince.map { at.timeIntervalSince($0) } ?? 0
            lock.unlock()
            llog(String(format: "[five] reading %d taken (lifeCount %d) %.1f s after listening began; switching the reading's notifications off", n, Int(lifeCount), waited))
            closeTake(monitor: monitorNow)
        case .closing, .off:
            // A second reading before the notifications were off: the sensor's minute has just turned.
            let meantOff = fivePhase == .off
            fiveAnchor = at
            fivePhase = .closing
            lock.unlock()
            llog("[five] a second reading arrived (lifeCount \(lifeCount)) " + (meantOff ? "with the notifications meant to be off" : "before the notifications were off") + "; the sensor's minute turns now, timing set from it")
            closeTake(monitor: monitorNow)
        }
    }

    private func closeTake(monitor: LibreLoopSensorMonitor?) {
        Task { [weak self] in
            guard let self, let monitor else { return }
            // BENCH CHECK 10: an option may keep the reading's notifications on for the link's first seconds.
            self.lock.lock()
            let option = Self.options[self.optionIndex]
            let started = self.linkStartedAt
            self.lock.unlock()
            if let started, option.offAfterLinkStart > 0 {
                let wait = option.offAfterLinkStart - Date().timeIntervalSince(started)
                if wait > 0 {
                    llog(String(format: "[ten] keeping the reading's notifications on %.0f s more", wait))
                    try? await Task.sleep(nanoseconds: UInt64(wait * 1_000_000_000))
                    self.lock.lock()
                    let still = self.on && self.fivePhase == .closing && self.monitor === monitor
                    self.lock.unlock()
                    guard still else { return }
                }
            }
            let confirmed = await monitor.benchGlucose(false)
            self.lock.lock()
            guard self.on, self.fivePhase == .closing else { self.lock.unlock(); return }
            let now = Date()
            if confirmed { self.glucoseOffAt = now }
            var next = (self.fiveAnchor ?? now).addingTimeInterval(Self.afterTick)
            while next < now.addingTimeInterval(240) { next.addTimeInterval(Self.takeEvery) }
            self.fivePhase = .off
            self.fiveNext = next
            let swapNow = false   // the swap goes by counted reading packets (noteEvent), in every mode
            let taken = self.fiveTakes
            self.lock.unlock()
            llog(String(format: "[five] the reading's notifications are off%@; next reading due in %.0f s", confirmed ? "" : " (not confirmed)", next.timeIntervalSince(now)))
            if swapNow {
                llog("[swap] \(taken) readings taken behind the clock: replacing the sensor's Bluetooth manager")
                LibreLoopCGMManager.benchSwapCentral()
            }
        }
    }

    /// BENCH CHECK 9: called after each 8-s read. Switches the reading's notifications on when one is due.
    private func fiveTick(_ monitor: LibreLoopSensorMonitor) async {
        lock.lock()
        let now = Date()
        var due = false
        var slow: TimeInterval?
        var held: (Int, String, TimeInterval)?
        if on, !optionHeldLogged, let offAt = glucoseOffAt, now.timeIntervalSince(offAt) >= 120 {
            optionHeldLogged = true
            held = (optionIndex + 1, Self.options[optionIndex].name, now.timeIntervalSince(offAt))
        }
        if on, fivePhase == .off, let next = fiveNext, now >= next {
            fivePhase = .listening
            fiveListeningSince = now
            glucoseOffAt = nil
            due = true
        } else if on, fivePhase == .listening, let since = fiveListeningSince, now.timeIntervalSince(since) > 90 {
            slow = now.timeIntervalSince(since)
            fiveListeningSince = now
        }
        lock.unlock()
        if let held {
            llog(String(format: "[ten] option %d HELD (%@): the link is alive %.0f s after the reading's notifications went off", held.0, held.1, held.2))
        }
        if due {
            llog("[five] a reading is due: switching the reading's notifications on")
            _ = await monitor.benchGlucose(true)
        } else if let slow {
            llog(String(format: "[five] no reading %.0f s after listening began; still listening", slow))
        }
    }

    func noteEvent(_ uuid: CBUUID) {
        lock.lock()
        guard on else { lock.unlock(); return }
        if Self.cycling {
            // BENCH CHECK 11: every pushed packet counts; the swap waits for the hang-up.
            packetsSinceSwap += 1; linkPackets += 1
            if uuid == LibreSensorGATT.Char.glucoseData { readingPackets += 1 } else { otherEvents += 1 }
            lock.unlock()
            return
        }
        let isReading = uuid == LibreSensorGATT.Char.glucoseData
        if isReading { readingPackets += 1; packetsSinceSwap += 1 } else { otherEvents += 1 }
        let n = readingPackets, other = otherEvents, r = reads
        let threshold = swaps == 0 ? Self.firstSwapAfterPackets : Self.swapAfterPackets
        let swapNow = Self.swapEnabled && isReading && packetsSinceSwap >= threshold
        if swapNow { packetsSinceSwap = 0; swaps += 1; swapInFlight = true }
        let swapNumber = swaps
        let minutes = onSince.map { Date().timeIntervalSince($0) / 60 } ?? 0
        lock.unlock()
        // BENCH CHECK 8: after 15 readings behind the clock (two packets each), swap the sensor's
        // Bluetooth manager once, to see whether the watch's background packet count starts again.
        if swapNow {
            llog("[swap] \(swapNumber == 1 ? Self.firstSwapAfterPackets : Self.swapAfterPackets) reading packets behind the clock since the last manager was made: replacing the sensor's Bluetooth manager (swap \(swapNumber) of this launch)")
            LibreLoopCGMManager.benchSwapCentral()
        }
        if isReading && n % 20 == 0 {
            llog(String(format: "[stay] count: %d reading packets in %.0f min since on; %d other events (read answers and anything else); %d reads", n, minutes, other, r))
        }
    }

    func linkEnded() {
        lock.lock()
        guard on else { lock.unlock(); return }
        if Self.cycling {
            // BENCH CHECK 11: a hang-up is the normal end of a link here; no notification for it.
            let onLink = linkPackets, sinceSwap = packetsSinceSwap
            let lasted = linkStartedAt.map { Date().timeIntervalSince($0) } ?? -1
            let heldSince = cycleHoldingSince
            lock.unlock()
            llog(String(format: "[cycle] link ended %.0f s after its sign-in: %d packet(s) pushed on it behind the clock, %d since the last manager was made", lasted, onLink, sinceSwap))
            if let heldSince {
                cycleStopHold(String(format: "the link ended %.0f s into the hold, before the next reading for Loop", Date().timeIntervalSince(heldSince)))
            }
            return
        }
        let n = readingPackets, other = otherEvents
        let minutes = onSince.map { Date().timeIntervalSince($0) / 60 } ?? 0
        // BENCH CHECK 10: a link that ends with the reading's notifications off counts against the option.
        var verdict: String?
        let now = Date()
        let wasSwap = swapInFlight
        swapInFlight = false
        if Self.fiveMinute, !wasSwap, let offAt = glucoseOffAt {
            let sinceOff = now.timeIntervalSince(offAt)
            let sinceStart = linkStartedAt.map { now.timeIntervalSince($0) } ?? -1
            let index = optionIndex
            optionLosses += 1
            if sinceOff < 120 || optionLosses >= 2 {
                optionIndex = min(index + 1, Self.options.count - 1)
                optionLosses = 0
                optionHeldLogged = false
                verdict = String(format: "[ten] option %d FAILED (%@): the link ended %.1f s after the reading's notifications went off, %.1f s into the link; the next link tries option %d (%@)",
                                 index + 1, Self.options[index].name, sinceOff, sinceStart, optionIndex + 1, Self.options[optionIndex].name)
            } else {
                verdict = String(format: "[ten] option %d (%@): the link ended %.0f s after the reading's notifications went off, having held; one more such loss moves to the next option",
                                 index + 1, Self.options[index].name, sinceOff)
            }
        }
        glucoseOffAt = nil
        lock.unlock()
        if let verdict { llog(verdict) }
        let line = String(format: "sensor link lost after %d reading packets in %.0f min (%d other events)", n, minutes, other)
        llog("[stay] " + line)
        let content = UNMutableNotificationContent()
        content.title = "Bench check 7: sensor link lost"
        content.body = "Take a watch sysdiagnose now. " + line
        content.sound = .default
        let request = UNNotificationRequest(identifier: "bench-check-7-link-lost", content: content, trigger: nil)
        UNUserNotificationCenter.current().add(request) { error in
            llog("[stay] link-lost notification " + (error.map { "failed: \($0)" } ?? "posted"))
        }
    }

    /// BENCH CHECK 11: asked when a link has ended, before the reconnect is asked for. True when the
    /// manager is to be swapped now; the reconnect then waits for the new manager to power on.
    func cycleSwapDueAtHangUp() -> Bool {
        lock.lock()
        guard Self.cycling, on else { lock.unlock(); return false }
        let threshold = swaps == 0 ? Self.cycleFirstSwapAfter : Self.cycleSwapAfter
        guard packetsSinceSwap >= threshold else { lock.unlock(); return false }
        let counted = packetsSinceSwap
        packetsSinceSwap = 0; swaps += 1; cycleSwapStartedAt = Date()
        let n = swaps
        lock.unlock()
        let line = "\(counted) packets pushed behind the clock since the last manager was made: replacing the sensor's Bluetooth manager at this hang-up (swap \(n) of this launch)"
        llog("[swap] " + line)
        let content = UNMutableNotificationContent()
        content.title = "Bench check 11: manager swapped"
        content.body = "Take a watch sysdiagnose in about 10 minutes. Swap \(n) after \(counted) packets."
        content.sound = .default
        let request = UNNotificationRequest(identifier: "bench-check-11-swap", content: content, trigger: nil)
        UNUserNotificationCenter.current().add(request) { error in
            llog("[swap] notification " + (error.map { "failed: \($0)" } ?? "posted"))
        }
        return true
    }

    /// BENCH CHECK 12: a link's sign-in is done (its reading, if any, has already been passed on or held
    /// back by the driver). Hold the link if the last reading for Loop is `cycleHoldFrom` old or more.
    private func cycleSignInDone() {
        guard Self.cycleHold else { return }
        lock.lock()
        guard on, cycleHoldingSince == nil else { lock.unlock(); return }
        guard let last = lastForwardedAt else {
            lock.unlock()
            llog("[hold] sign-in with no reading for Loop seen yet this launch: not holding")
            return
        }
        let since = Date().timeIntervalSince(last)
        guard since >= Self.cycleHoldFrom else {
            lock.unlock()
            llog(String(format: "[hold] sign-in %.0f s after the last reading for Loop: not holding (from %.0f s)", since, Self.cycleHoldFrom))
            return
        }
        cycleHoldingSince = Date()
        lock.unlock()
        llog(String(format: "[hold] sign-in %.0f s after the last reading for Loop: holding the link with a read every %.0f s until the next one", since, Self.gap))
        takeHoldIfNone(why: "holding for the next reading")
        let task = Task<Void, Never> { [weak self] in
            guard let self else { return }
            await self.run()
        }
        lock.lock()
        if cycleHoldingSince != nil { loop = task } else { task.cancel() }
        lock.unlock()
    }

    /// BENCH CHECK 12: a reading has been passed to Loop. Called by the driver whether or not this is on.
    func cycleNoteForwarded(at date: Date) {
        lock.lock()
        lastForwardedAt = date
        let heldSince = cycleHoldingSince
        lock.unlock()
        if let heldSince {
            cycleStopHold(String(format: "the reading for Loop came %.0f s into the hold", date.timeIntervalSince(heldSince)))
        }
    }

    /// BENCH CHECK 12: stop the reads and let go of the process hold; the link is left to cycle.
    private func cycleStopHold(_ why: String) {
        lock.lock()
        guard cycleHoldingSince != nil else { lock.unlock(); return }
        cycleHoldingSince = nil
        let task = loop, letGo = letGoOfHold
        loop = nil; letGoOfHold = nil
        let r = reads
        lock.unlock()
        task?.cancel()
        letGo?()
        llog("[hold] ended: \(why); reads stopped (\(r) this launch), the link is left to cycle")
    }

    /// BENCH CHECK 12: after each read while holding: give up a hold that has gone on too long.
    private func cycleHoldCheck() {
        lock.lock()
        let heldSince = cycleHoldingSince
        lock.unlock()
        if let heldSince, Date().timeIntervalSince(heldSince) > Self.cycleHoldMax {
            cycleStopHold(String(format: "no reading for Loop %.0f s into the hold, given up", Date().timeIntervalSince(heldSince)))
        }
    }

    /// BENCH CHECK 11: true from a swap at a hang-up until its new manager has powered on (5 s at most).
    func cycleSwapHoldsReconnect() -> Bool {
        lock.lock(); defer { lock.unlock() }
        guard let started = cycleSwapStartedAt else { return false }
        if Date().timeIntervalSince(started) > 5 { cycleSwapStartedAt = nil; return false }
        return true
    }

    /// BENCH CHECK 11: the new manager is powered on; the reconnect may go ahead.
    func cycleSwapPoweredOn() {
        lock.lock(); let was = cycleSwapStartedAt; cycleSwapStartedAt = nil; lock.unlock()
        if let was { llog(String(format: "[swap] new manager powered on %.0f ms after the swap; asking for the link again", Date().timeIntervalSince(was) * 1000)) }
    }

    private func run() async {
        var due = Date().addingTimeInterval(Self.gap)
        while !Task.isCancelled {
            let wait = due.timeIntervalSinceNow
            if wait > 0 { try? await Task.sleep(nanoseconds: UInt64(wait * 1_000_000_000)) }
            if Task.isCancelled { return }
            let late = Date().timeIntervalSince(due)
            if late > 3 {
                // The app was suspended: the chain broke. No read and no hold now; start the gap again.
                llog(String(format: "[stay] chain broken: the read came due %.0f s ago, the app had been suspended", late))
                due = Date().addingTimeInterval(Self.gap)
                continue
            }
            lock.lock(); let monitor = self.monitor; reads += 1; let n = reads; lock.unlock()
            guard let monitor else {
                llog("[stay] read #\(n) skipped: no sensor link")
                due = Date().addingTimeInterval(Self.gap)
                continue
            }
            let asked = Date()
            do {
                try await monitor.benchRead()
                llog(String(format: "[stay] read #%d answered in %.2f s", n, Date().timeIntervalSince(asked)))
                takeHoldIfNone(why: "read #\(n) answered")
                if Self.cycling { cycleHoldCheck() }   // BENCH CHECK 12
                else if Self.fiveMinute { await fiveTick(monitor) }   // BENCH CHECK 9
            } catch {
                llog(String(format: "[stay] read #%d failed after %.2f s: %@", n, Date().timeIntervalSince(asked), String(describing: error)))
            }
            due = Date().addingTimeInterval(Self.gap)
        }
    }

    private func takeHoldIfNone(why: String) {
        lock.lock()
        guard on, letGoOfHold == nil else { lock.unlock(); return }
        holds += 1
        let n = holds
        let gate = DispatchSemaphore(value: 0)
        letGoOfHold = { gate.signal() }
        lock.unlock()

        let asked = Date()
        let ended = BenchHoldEnd()
        DispatchQueue.global(qos: .userInitiated).async { [weak self] in
            ProcessInfo.processInfo.performExpiringActivity(withReason: "bench check 7 hold \(n)") { expired in
                if expired {
                    // Refused (the only call) or ended by the watch (the granted call below returns now).
                    if ended.setIfFirst() {
                        llog(String(format: "[stay] hold #%d (%@) ended by the watch %.1f s after it was asked for", n, why, Date().timeIntervalSince(asked)))
                        self?.holdGone()
                    }
                    gate.signal()
                    return
                }
                gate.wait()
                if ended.setIfFirst() {
                    llog(String(format: "[stay] hold #%d (%@) let go after %.1f s", n, why, Date().timeIntervalSince(asked)))
                    self?.holdGone()
                }
            }
        }
    }

    private func holdGone() {
        lock.lock(); letGoOfHold = nil; lock.unlock()
    }
}

private final class BenchHoldEnd: @unchecked Sendable {
    private let lock = NSLock()
    private var done = false
    func setIfFirst() -> Bool { lock.lock(); defer { lock.unlock() }; if done { return false }; done = true; return true }
}

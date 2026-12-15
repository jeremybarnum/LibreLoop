import Foundation
#if os(watchOS)
import WatchKit
#endif

/// Carries out `WatchLinkPolicy` for the sensor link of a watch app that is behind the clock: counts
/// the packets the sensor pushes, holds a link when a reading for Loop is due, and says at a hang-up
/// whether the Bluetooth manager is to be replaced. It decides nothing; every choice is the policy's.
///
/// There is one, because the watch's packet count belongs to the app's one Bluetooth manager
/// (`LibreLoopCGMManager.sharedScanner`), whichever sensor manager is using it.
///
/// On a phone the app is never "behind the clock", so every entry point returns at its first check, and
/// the two answers below that hold on a watch in front as well are "as before". This file is the one place
/// the platform difference is decided.
///
/// Nothing here depends on a timer in a suspended app. The entry points are called from Bluetooth
/// events (a sign-in, a pushed packet, a hang-up, a manager powering on), each of which the system
/// delivers by waking the app. During a hold the app is kept running by the sensor's answers to the
/// reads; if it is suspended anyway, the next read finds itself late and starts over.
final class WatchLinkKeeper: @unchecked Sendable {
    static let shared = WatchLinkKeeper()

    private let policy: WatchLinkPolicy
    private let lock = NSLock()

    private var behindClock = false
    private weak var monitor: LibreLoopSensorMonitor?
    private var linkStartedAt: Date?
    private var packetsOnLink = 0
    /// Packets pushed behind the clock since the current Bluetooth manager was made. Kept across
    /// links and across stints in front, as the watch keeps its own count.
    private var packetsOnManager = 0
    private var managersReplaced = 0
    private var replacingManagerSince: Date?

    private var lastReadingForLoopAt: Date?
    private var holdingSince: Date?
    private var reads: Task<Void, Never>?
    private var readsDone = 0
    private var letGoOfProcessHold: (() -> Void)?
    private var processHolds = 0

    init(policy: WatchLinkPolicy = .standard) {
        self.policy = policy
        #if os(watchOS)
        let center = NotificationCenter.default
        center.addObserver(forName: WKApplication.didEnterBackgroundNotification, object: nil, queue: nil) { [weak self] _ in
            self?.setBehindClock(true)
        }
        center.addObserver(forName: WKApplication.willEnterForegroundNotification, object: nil, queue: nil) { [weak self] _ in
            self?.setBehindClock(false)
        }
        readWhereTheAppIs()
        #endif
    }

    // MARK: - Decisions that hold on a watch whether or not the app is behind the clock

    #if os(watchOS)
    private static let linkCycles = true
    #else
    private static let linkCycles = false
    #endif

    /// On a new link: ask the sensor for its stored readings? On a watch the link cycles, and each sign-in
    /// would ask again for readings Loop already has, so the policy decides. A phone asks on every link.
    func asksForBackfill(sincePreviousReading: TimeInterval?, requestFailedOnThisLink: Bool) -> Bool {
        guard Self.linkCycles else { return true }
        return policy.asksForBackfill(sincePreviousReading: sincePreviousReading, requestFailedOnThisLink: requestFailedOnThisLink)
    }

    /// At a sign-in: wait on a connect request already pending for this link, rather than ask again? On a
    /// watch a second request is a second connection and is refused at times ("maximum number of
    /// connections"), which costs a 5-second back-off. A phone asks again.
    var reusesPendingConnect: Bool { Self.linkCycles }

    /// Runs `work` on main after `delay`, with the process held for the wait, so a suspension inside it cannot
    /// strand the work. If the system refuses or ends the hold, the work is still run once, after the delay.
    static func keepRunning(for delay: TimeInterval, reason: String, then work: @escaping () -> Void) {
        let once = OnceFlag()
        let run = { if once.setIfFirst() { DispatchQueue.main.async(execute: work) } }
        DispatchQueue.global(qos: .userInitiated).async {
            ProcessInfo.processInfo.performExpiringActivity(withReason: reason) { expired in
                if expired {
                    DispatchQueue.main.asyncAfter(deadline: .now() + delay) { run() }
                    return
                }
                Thread.sleep(forTimeInterval: delay)
                run()
            }
        }
    }

    // MARK: - Where the app is

    #if os(watchOS)
    /// The app's place is also read at each new link, so a missed notification is put right within
    /// one cycle of the link.
    private func readWhereTheAppIs() {
        Task { @MainActor [weak self] in
            self?.setBehindClock(WKApplication.shared().applicationState == .background)
        }
    }
    #endif

    private func setBehindClock(_ now: Bool) {
        lock.lock()
        let was = behindClock
        behindClock = now
        lock.unlock()
        guard was != now else { return }
        if now {
            llog("[link] behind the clock: the link is left to cycle")
        } else {
            llog("[link] in front")
            stopHold("the app came to the front")
        }
    }

    // MARK: - Called by the sensor monitor

    /// A link has been made and its sign-in is starting.
    func linkStarted(_ monitor: LibreLoopSensorMonitor) {
        lock.lock()
        self.monitor = monitor
        linkStartedAt = Date()
        packetsOnLink = 0
        lock.unlock()
        #if os(watchOS)
        readWhereTheAppIs()
        #endif
    }

    /// The sensor pushed a packet (a notification). Answers to the app's own reads are not packets in
    /// this sense: the watch does not count them, and the monitor does not report them here.
    func packetPushed() {
        lock.lock()
        if behindClock {
            packetsOnManager += 1
            packetsOnLink += 1
        }
        lock.unlock()
    }

    /// The sign-in is done; the reading it brought, if any, has already been given to Loop or held back.
    func signInDone() {
        lock.lock()
        guard behindClock, holdingSince == nil else { lock.unlock(); return }
        let since = lastReadingForLoopAt.map { Date().timeIntervalSince($0) }
        guard policy.holdsLink(sinceLastReadingForLoop: since) else {
            lock.unlock()
            llog("[link] sign-in " + (since.map { String(format: "%.0f s after the last reading for Loop", $0) } ?? "with no reading for Loop yet") + ": not held")
            return
        }
        holdingSince = Date()
        lock.unlock()
        llog(String(format: "[link] sign-in %.0f s after the last reading for Loop: held with a read every %.0f s until the next one", since ?? 0, policy.readInterval))
        takeProcessHoldIfNone(why: "holding for the next reading")
        let task = Task<Void, Never> { [weak self] in
            guard let self else { return }
            await self.readWhileHolding()
        }
        lock.lock()
        if holdingSince != nil { reads = task } else { task.cancel() }
        lock.unlock()
    }

    /// The link has ended.
    func linkEnded() {
        lock.lock()
        guard behindClock else { lock.unlock(); return }
        let lasted = linkStartedAt.map { Date().timeIntervalSince($0) } ?? -1
        let onLink = packetsOnLink, onManager = packetsOnManager
        let heldSince = holdingSince
        lock.unlock()
        llog(String(format: "[link] ended %.0f s after its sign-in: %d packet(s) pushed on it behind the clock, %d since the Bluetooth manager was made", lasted, onLink, onManager))
        if let heldSince {
            stopHold(String(format: "the link ended %.0f s into the hold, before the next reading for Loop", Date().timeIntervalSince(heldSince)))
        }
    }

    // MARK: - Called by the sensor manager

    /// A reading has been given to Loop. Called on every platform and wherever the app is.
    func readingReachedLoop(at date: Date) {
        lock.lock()
        lastReadingForLoopAt = date
        let heldSince = holdingSince
        lock.unlock()
        if let heldSince {
            stopHold(String(format: "the reading for Loop came %.0f s into the hold", date.timeIntervalSince(heldSince)))
        }
    }

    /// Asked when a link has ended, before the link is asked for again. True when the Bluetooth manager
    /// is to be replaced now; the reconnect then waits for the new manager to power on.
    func replacesManagerAtHangUp() -> Bool {
        lock.lock()
        guard behindClock, policy.replacesManager(packetsPushedBehindClock: packetsOnManager) else {
            lock.unlock()
            return false
        }
        let counted = packetsOnManager
        packetsOnManager = 0
        managersReplaced += 1
        replacingManagerSince = Date()
        let n = managersReplaced
        lock.unlock()
        llog("[link] \(counted) packets pushed behind the clock since the Bluetooth manager was made: replacing it at this hang-up (replacement \(n) of this launch)")
        return true
    }

    /// True from a replacement until the new manager has powered on (five seconds at most).
    func reconnectWaitsForNewManager() -> Bool {
        lock.lock(); defer { lock.unlock() }
        guard let since = replacingManagerSince else { return false }
        if Date().timeIntervalSince(since) > 5 { replacingManagerSince = nil; return false }
        return true
    }

    /// A Bluetooth manager has powered on; if it is a replacement, the reconnect may go ahead.
    func managerPoweredOn() {
        lock.lock()
        let since = replacingManagerSince
        replacingManagerSince = nil
        lock.unlock()
        if let since {
            llog(String(format: "[link] new Bluetooth manager powered on %.0f ms after the replacement; asking for the link again", Date().timeIntervalSince(since) * 1000))
        }
    }

    // MARK: - The hold

    private func stopHold(_ why: String) {
        lock.lock()
        guard holdingSince != nil else { lock.unlock(); return }
        holdingSince = nil
        let task = reads, letGo = letGoOfProcessHold
        reads = nil
        letGoOfProcessHold = nil
        let done = readsDone
        lock.unlock()
        task?.cancel()
        letGo?()
        llog("[link] hold ended: \(why); reads stopped (\(done) this launch), the link is left to cycle")
    }

    /// One small read of the sensor every `readInterval`. Each answer is a Bluetooth event, and the watch
    /// keeps the app running about ten seconds after one.
    private func readWhileHolding() async {
        var due = Date().addingTimeInterval(policy.readInterval)
        while !Task.isCancelled {
            let wait = due.timeIntervalSinceNow
            if wait > 0 { try? await Task.sleep(nanoseconds: UInt64(wait * 1_000_000_000)) }
            if Task.isCancelled { return }
            let late = Date().timeIntervalSince(due)
            if late > 3 {
                // The app was suspended in spite of the reads. No read and no process hold now: start over.
                llog(String(format: "[link] the read came due %.0f s ago, the app had been suspended; starting the reads over", late))
                due = Date().addingTimeInterval(policy.readInterval)
                continue
            }
            let (monitor, n) = nextRead()
            guard let monitor else {
                llog("[link] read #\(n) skipped: no sensor link")
                due = Date().addingTimeInterval(policy.readInterval)
                continue
            }
            let asked = Date()
            do {
                try await monitor.readPatchStatusOnce()
                llog(String(format: "[link] read #%d answered in %.2f s", n, Date().timeIntervalSince(asked)))
                takeProcessHoldIfNone(why: "read #\(n) answered")
                if let heldSince = heldSince(), policy.givesUpHold(heldFor: Date().timeIntervalSince(heldSince)) {
                    stopHold(String(format: "no reading for Loop %.0f s into the hold, given up", Date().timeIntervalSince(heldSince)))
                }
            } catch {
                llog(String(format: "[link] read #%d failed after %.2f s: %@", n, Date().timeIntervalSince(asked), String(describing: error)))
            }
            due = Date().addingTimeInterval(policy.readInterval)
        }
    }

    private func nextRead() -> (LibreLoopSensorMonitor?, Int) {
        lock.lock(); defer { lock.unlock() }
        readsDone += 1
        return (monitor, readsDone)
    }

    private func heldSince() -> Date? {
        lock.lock(); defer { lock.unlock() }
        return holdingSince
    }

    /// One process hold stands behind the reads. When the watch ends it, another is taken only after a
    /// read has been answered on time, never while the app is running on borrowed seconds.
    private func takeProcessHoldIfNone(why: String) {
        lock.lock()
        guard holdingSince != nil, letGoOfProcessHold == nil else { lock.unlock(); return }
        processHolds += 1
        let n = processHolds
        let gate = DispatchSemaphore(value: 0)
        letGoOfProcessHold = { gate.signal() }
        lock.unlock()

        let asked = Date()
        let ended = OnceFlag()
        DispatchQueue.global(qos: .userInitiated).async { [weak self] in
            ProcessInfo.processInfo.performExpiringActivity(withReason: "Libre link hold \(n)") { expired in
                if expired {
                    // Refused (the only call) or ended by the watch (the granted call below returns now).
                    if ended.setIfFirst() {
                        llog(String(format: "[link] process hold #%d (%@) ended by the watch %.1f s after it was asked for", n, why, Date().timeIntervalSince(asked)))
                        self?.processHoldGone()
                    }
                    gate.signal()
                    return
                }
                gate.wait()
                if ended.setIfFirst() {
                    llog(String(format: "[link] process hold #%d (%@) let go after %.1f s", n, why, Date().timeIntervalSince(asked)))
                    self?.processHoldGone()
                }
            }
        }
    }

    private func processHoldGone() {
        lock.lock()
        letGoOfProcessHold = nil
        lock.unlock()
    }
}

private final class OnceFlag: @unchecked Sendable {
    private let lock = NSLock()
    private var done = false
    func setIfFirst() -> Bool {
        lock.lock(); defer { lock.unlock() }
        if done { return false }
        done = true
        return true
    }
}
